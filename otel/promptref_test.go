package otel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// A run whose instructions came from a prompt file
// (seam.PromptInstructions) reports its text to a content-on
// destination alone, in the prompt record alone, and a hash of the text
// to nobody: not on a span, an event, a record, a log line, the run's
// events or its step records. weft emits no metrics.
func TestPromptRunLeaksNoHashOfItsText(t *testing.T) {
	const secret = "Zebulon-Quux"
	const text = "You help " + secret + ". Be brief."
	snippets := []string{"Use lookup first.", "Use lookup last."}
	texts := []string{text, text + "\n\n" + snippets[0], text + "\n\n" + snippets[1]}

	for _, fails := range []bool{false, true} {
		t.Run(fmt.Sprintf("fails=%v", fails), func(t *testing.T) {
			onSpans, offSpans := tracetest.NewInMemoryExporter(), tracetest.NewInMemoryExporter()
			on, off := newMemExporter(), newMemExporter()
			p, err := Start(testCtx(t), NoGlobal(), NoEnv(), Heartbeat(0),
				Exporters(keptSpans{onSpans}, on, Content(ContentConfig{MaxBytes: Unlimited})),
				Exporters(keptSpans{offSpans}, off))
			if err != nil {
				t.Fatal(err)
			}
			reads := 0
			var seen []string // what the program itself is handed
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			keep := func(v any) {
				b, err := json.Marshal(v)
				if err != nil {
					t.Error(err)
				}
				seen = append(seen, string(b))
			}
			last := wefttest.Say("done")
			if fails {
				last = wefttest.Fail(errors.New("the provider is down"))
			}
			model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup"}), last)
			agt := core.New(model, core.Name("prompted"),
				core.TracerProvider(p.TracerProvider()), core.LoggerProvider(p.LoggerProvider()), core.Logger(logger),
				core.WrapModel(mw.Log(logger)),
				core.Tap(func(_ context.Context, ev core.Event) { keep(ev) }),
				core.ToolSource(func() []*core.ToolDef {
					s := snippets[min(reads, 1)]
					reads++
					return []*core.ToolDef{core.Tool("lookup", "Looks up.", func(context.Context, struct{}) (string, error) { return "found", nil }, core.PromptSnippet(s), core.NoApproval())}
				}))
			res, err := agt.Generate(context.Background(), core.Prompt("go"), core.MaxSteps(5),
				seam.PromptInstructions(text, seam.PromptRef{Name: "support", VersionID: "p1:abc", InstructionsID: "turn-1"}))
			var re *core.RunError
			switch {
			case fails && errors.As(err, &re):
				seen = append(seen, err.Error())
				res = re.Result
			case fails || err != nil:
				t.Fatalf("run: %v", err)
			}
			keep(res.Steps)
			if err := p.Shutdown(context.Background()); err != nil {
				t.Fatal(err)
			}
			if reqs := model.Requests(); len(reqs) != 2 || reqs[0].System != texts[1] || reqs[1].System != texts[2] {
				t.Fatalf("the model was not sent the two texts: %+v", reqs)
			}

			// Every plain hash of the text: of the text itself and of the
			// two forms an override hash or a record body gives it.
			var hashes []string
			for _, s := range texts {
				quoted, _ := json.Marshal(s)
				for _, form := range []string{s, string(quoted), `{"instructions":` + string(quoted) + `}`, `{"instructions":` + string(quoted) + `,"max_steps":5}`} {
					sum := sha256.Sum256([]byte(form))
					hashes = append(hashes, hex.EncodeToString(sum[:]), base64.StdEncoding.EncodeToString(sum[:]), base64.RawURLEncoding.EncodeToString(sum[:]))
				}
			}
			check := func(where, s string, textAllowed bool) {
				for _, h := range hashes {
					if strings.Contains(strings.ToLower(s), strings.ToLower(h)) {
						t.Errorf("%s holds a hash of the text: %s", where, s)
					}
				}
				if !textAllowed && strings.Contains(s, secret) {
					t.Errorf("%s holds the text: %s", where, s)
				}
			}
			for _, s := range seen {
				check("the program's events, result and error", s, false)
			}
			check("the log lines", logs.String(), false)
			for dest, d := range map[string]struct {
				spans *tracetest.InMemoryExporter
				logs  *memExporter
			}{"content on": {onSpans, on}, "content off": {offSpans, off}} {
				named, prompts := 0, 0
				count := func(attrs []attribute.KeyValue) {
					for _, kv := range attrs {
						if string(kv.Key) == "weft.prompt.name" && kv.Value.AsString() == "support" {
							named++
						}
					}
				}
				for _, s := range d.spans.GetSpans() {
					check(dest+", span "+s.Name, fmt.Sprintf("%+v", s), false)
					count(s.Attributes)
				}
				for _, r := range d.logs.snapshot() {
					var attrs []attribute.KeyValue
					r.WalkAttributes(func(kv attribute.KeyValue) bool { attrs = append(attrs, kv); return true })
					count(attrs)
					isPrompt := attrOf(r, "weft.record") == "prompt"
					check(dest+", record "+r.EventName(), fmt.Sprintf("%s %v %+v", r.Body().String(), attrs, r.Resource()), isPrompt && dest == "content on")
					if isPrompt {
						prompts++
						if dest == "content on" && !strings.Contains(r.Body().AsString(), secret) {
							t.Errorf("the prompt record has no text: %s", r.Body().AsString())
						}
					}
				}
				if want := map[string]int{"content on": 2}[dest]; prompts != want {
					t.Errorf("%s: %d prompt records, want %d", dest, prompts, want)
				}
				if named != 2 {
					t.Errorf("%s: weft.prompt.name on %d of the run's span and run_start record", dest, named)
				}
			}
		})
	}
}
