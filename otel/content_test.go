package otel

import (
	"context"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/wefttest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// keptSpans keeps an in-memory span exporter's spans past Shutdown.
type keptSpans struct{ *tracetest.InMemoryExporter }

func (keptSpans) Shutdown(context.Context) error { return nil }

var contentMark = regexp.MustCompile(`[A-Z]+-MARK`)

// contentSeen runs one agent whose every content field carries a
// marker — system prompt, user prompt, reasoning, tool arguments, tool
// result, reply — through a pipeline of opts plus one Exporters
// destination built with dest, and returns where a marker (or the
// redactor's "-gone") reached that destination, as sorted
// "<signal> <name> <field>\t<marker>" lines.
func contentSeen(t *testing.T, dest []DestOption, opts ...Option) []string {
	t.Helper()
	spans, logs := tracetest.NewInMemoryExporter(), newMemExporter()
	p, err := Start(context.Background(), append(opts, Exporters(keptSpans{spans}, logs, dest...),
		NoGlobal(), NoEnv(), Heartbeat(0))...)
	if err != nil {
		t.Fatal(err)
	}
	tool := core.Tool("slow", "x", func(_ context.Context, in struct {
		Note string `json:"note"`
	}) (string, error) {
		return "RESULT-MARK " + in.Note, nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(
		wefttest.Think("THINK-MARK", wefttest.ToolCalls(wefttest.Call{Name: "slow", Args: `{"note":"ARGS-MARK"}`})),
		wefttest.Say("REPLY-MARK"),
	), core.Name("content"), core.Instructions("SYSTEM-MARK"),
		core.TracerProvider(p.TracerProvider()), core.LoggerProvider(p.LoggerProvider()), tool)
	if _, err := agt.Generate(context.Background(), core.Prompt("PROMPT-MARK")); err != nil {
		t.Fatal(err)
	}
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	set := map[string]bool{}
	add := func(where, s string) {
		for _, m := range contentMark.FindAllString(s, -1) {
			set[where+"\t"+m] = true
		}
		if strings.Contains(s, "-gone") {
			set[where+"\tREDACTED"] = true
		}
	}
	for _, r := range logs.snapshot() {
		add("log "+r.EventName()+" body", r.Body().String())
		r.WalkAttributes(func(kv attribute.KeyValue) bool {
			add("log "+r.EventName()+" attr "+string(kv.Key), kv.Value.String())
			return true
		})
	}
	for _, s := range spans.GetSpans() {
		for _, a := range s.Attributes {
			add("span "+s.Name+" attr "+string(a.Key), a.Value.String())
		}
		for _, e := range s.Events {
			for _, a := range e.Attributes {
				add("span "+s.Name+" event "+e.Name+" "+string(a.Key), a.Value.String())
			}
		}
	}
	if len(logs.snapshot()) == 0 || len(spans.GetSpans()) == 0 {
		t.Fatal("the destination received no record or no span")
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func redactMarks(_ core.ContentKind, s string) string { return strings.ReplaceAll(s, "-MARK", "-gone") }

// The privacy default: a destination without Content gets no content
// field at all — a third party by default, under ContentLimits (which
// never turns content on), and a first-party one under NoContent.
func TestContentOffByDefault(t *testing.T) {
	cases := map[string]struct {
		dest []DestOption
		opts []Option
	}{
		"third party":                  {nil, nil},
		"third party, ContentLimits":   {nil, []Option{ContentLimits(ContentConfig{MaxBytes: Unlimited})}},
		"first party, NoContent":       {[]DestOption{FirstParty(), NoContent()}, nil},
		"Content then NoContent":       {[]DestOption{Content(ContentConfig{}), NoContent()}, nil},
		"first party, NoContent, caps": {[]DestOption{FirstParty(), NoContent()}, []Option{ContentLimits(ContentConfig{MaxBytes: Unlimited})}},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			if got := contentSeen(t, c.dest, c.opts...); len(got) != 0 {
				t.Errorf("content reached a content-off destination:\n%s", strings.Join(got, "\n"))
			}
		})
	}
}

// Content turns content on for its destination, and a first-party
// destination has it on by default; every content field arrives.
func TestContentOn(t *testing.T) {
	want := []string{
		"log weft.delta body\tREPLY-MARK",
		"log weft.delta body\tTHINK-MARK",
		"log weft.event body\tARGS-MARK",
		"log weft.event body\tRESULT-MARK",
		"log weft.messages body\tARGS-MARK",
		"log weft.messages body\tPROMPT-MARK",
		"log weft.messages body\tREPLY-MARK",
		"log weft.messages body\tRESULT-MARK",
		"log weft.messages body\tTHINK-MARK",
		"log weft.prompt body\tSYSTEM-MARK",
	}
	for name, dest := range map[string][]DestOption{
		"Content":                {Content(ContentConfig{})},
		"FirstParty":             {FirstParty()},
		"NoContent then Content": {NoContent(), Content(ContentConfig{})},
	} {
		t.Run(name, func(t *testing.T) {
			if got := contentSeen(t, dest); strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Errorf("content seen:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

// A destination's Content lays its set fields over ContentLimits: a
// zero Redact keeps the pipeline's redactor (0.26's WithContent(cfg)
// replaced the pipeline config whole and dropped it), a set MaxBytes
// caps this destination alone.
func TestContentKeepsTheLimitsRedactor(t *testing.T) {
	for name, dest := range map[string][]DestOption{
		"Content{}":           {Content(ContentConfig{})},
		"Content{MaxBytes:8}": {Content(ContentConfig{MaxBytes: 8})},
		"FirstParty":          {FirstParty()},
	} {
		t.Run(name, func(t *testing.T) {
			for _, line := range contentSeen(t, dest, ContentLimits(ContentConfig{Redact: redactMarks})) {
				if !strings.HasSuffix(line, "\tREDACTED") {
					t.Errorf("unredacted content: %s", line)
				}
			}
		})
	}
	own := func(_ core.ContentKind, s string) string { return strings.ReplaceAll(s, "-MARK", "-own-gone") }
	d := newDest(destExporters, "x")
	d.apply([]DestOption{Content(ContentConfig{MaxBytes: 8, Redact: own})})
	got := d.contentConfig(ContentConfig{MaxBytes: 100, Redact: redactMarks})
	if got.MaxBytes != 8 || got.Redact("", "A-MARK") != "A-own-gone" {
		t.Errorf("a destination's own fields lose: MaxBytes %d, Redact %q", got.MaxBytes, got.Redact("", "A-MARK"))
	}
	d = newDest(destExporters, "x")
	d.apply([]DestOption{Content(ContentConfig{})})
	if got := d.contentConfig(ContentConfig{MaxBytes: 100, Redact: redactMarks}); got.MaxBytes != 100 || got.Redact == nil {
		t.Errorf("zero fields do not take ContentLimits': %+v", got)
	}
}

// ContentLimits given twice merges field by field, as a destination's
// Content does: a later option that names no redactor keeps the
// earlier one's, and a later field that is set wins.
func TestContentLimitsTwiceKeepsTheRedactor(t *testing.T) {
	for name, dest := range map[string][]DestOption{
		"FirstParty": {FirstParty()},
		"Content{}":  {Content(ContentConfig{})},
	} {
		t.Run(name, func(t *testing.T) {
			got := contentSeen(t, dest, ContentLimits(ContentConfig{Redact: redactMarks}), ContentLimits(ContentConfig{MaxBytes: 100}))
			if len(got) == 0 {
				t.Fatal("no content reached a content-on destination")
			}
			for _, line := range got {
				if !strings.HasSuffix(line, "\tREDACTED") {
					t.Errorf("unredacted content: %s", line)
				}
			}
		})
	}
	var c config
	other := func(_ core.ContentKind, s string) string { return s + "!" }
	for _, o := range []Option{ContentLimits(ContentConfig{Redact: redactMarks, MaxBytes: 64}), ContentLimits(ContentConfig{MaxBytes: 100}), ContentLimits(ContentConfig{Redact: other})} {
		o.apply(&c)
	}
	if c.content.MaxBytes != 100 || c.content.Redact == nil || c.content.Redact("", "x") != "x!" {
		t.Errorf("merged limits: MaxBytes %d, Redact set %v", c.content.MaxBytes, c.content.Redact != nil)
	}
}

// An environment destination that
// OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT turns content on
// keeps ContentLimits' redactor and caps.
func TestEnvironmentContentKeepsTheRedactor(t *testing.T) {
	env := map[string]string{
		"OTEL_EXPORTER_OTLP_ENDPOINT":                        "https://collector:4318",
		"OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT": "true",
	}
	ds := envDestinations(func(k string) string { return env[k] })
	if len(ds) != 1 || !ds[0].contentOn() {
		t.Fatalf("env destination: %+v, want one with content on", ds)
	}
	got := ds[0].contentConfig(ContentConfig{MaxBytes: 64, Redact: redactMarks})
	if got.MaxBytes != 64 || got.Redact == nil || got.Redact("", "A-MARK") != "A-gone" {
		t.Errorf("env destination's content config = %+v, want ContentLimits'", got)
	}
}
