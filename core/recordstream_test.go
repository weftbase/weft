package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
)

// awkward holds what JSON encoders treat apart: HTML's characters, the
// line separators, control characters.
// No invalid UTF-8: Go 1.26 and 1.27 write it differently
// (TestWireFormsEncodeAlike has it).
const awkward = "a <b> & \"c\" \\ \u2028 é 🙂 \x00\t\r\n end \ufffd"

// recordStream writes every record of lp in order: name, severity, body
// and each attribute with its type, the measured times left out.
func recordStream(lp *recLogProvider) []byte {
	var b bytes.Buffer
	for _, r := range lp.records {
		fmt.Fprintf(&b, "%s %s %q\n", r.eventName, r.severity, r.body)
		for _, kv := range r.attrs {
			if kv.Key == "weft.latency_ms" || kv.Key == "weft.ttft_ms" || kv.Key == "weft.version" {
				kv.Value = attribute.StringValue("-")
			}
			fmt.Fprintf(&b, "\t%s %s %q\n", kv.Key, kv.Value.Type(), kv.Value.String())
		}
	}
	return b.Bytes()
}

// TestRecordStreamBytes pins every record a run emits, byte for byte and
// in order, with content, without it, and with the content question left
// to the destination: every event and part type, text JSON escapes, a cut
// result, a failed call, a rewritten request, metadata.
func TestRecordStreamBytes(t *testing.T) {
	timings := regexp.MustCompile(`\\"(latency_ms|ttft_ms)\\":\d+`)
	for name, content := range map[string]core.Option{"full": core.Content(true), "off": core.Content(false), "destination": nil} {
		t.Run(name, func(t *testing.T) {
			lp := newRecLogProvider()
			if name == "destination" {
				lp.enabled = func(n string) bool { return n != "weft.messages" }
			}
			model := wefttest.Script(wefttest.Raw(
				core.ModelReasoningDelta{Text: awkward}, core.ModelReasoningDelta{Signature: "s<1>", Provider: "p"},
				core.ModelTextDelta{Text: awkward}, core.ModelTextDelta{Text: ""},
				core.ModelToolCallDelta{Name: "echo", Args: `{"msg":"<` + "\u2029"},
				core.ModelToolCall{ID: "c0", Name: "echo", Args: json.RawMessage(`{ "msg" : "<b> & \u003c \u2028" }`)},
				core.ModelToolCall{ID: "c1", Name: "long", Args: json.RawMessage(`{}`)},
				core.ModelToolCall{ID: "c2", Name: "echo", Args: json.RawMessage(`{"msg":`), Signature: "sig&", Provider: "p"},
				core.ModelToolCall{ID: "c3", Name: "fails"},
				core.ModelFinish{Reason: core.StopToolCalls, Usage: core.Usage{InputTokens: 7, OutputTokens: 3}},
			), wefttest.Say("done "+awkward))
			str := func(name string, fn func(string) (string, error), opts ...core.ToolOption) *core.ToolDef {
				return core.Tool(name, "The <"+name+"> tool.", func(_ context.Context, in struct {
					Msg string `json:"msg" jsonschema:"what to <say>"`
				}) (string, error) {
					return fn(in.Msg)
				}, append(opts, core.NoApproval())...)
			}
			opts := []core.Option{
				core.Name("bot"), core.Instructions("Be <terse> & kind."), core.LoggerProvider(lp), core.Parallelism(1),
				core.PrepareStep(func(_ context.Context, step int, req core.ModelRequest) (core.ModelRequest, error) {
					if step == 1 {
						req.Messages = req.Messages[1:]
					}
					return req, nil
				}),
				core.Params(core.RequestParams{Stop: []string{"<end>"}}),
				str("echo", func(s string) (string, error) { return s + awkward, nil }, core.PromptSnippet("Use <echo>.")),
				str("long", func(string) (string, error) { return strings.Repeat("é<", 200), nil }, core.MaxResultBytes(64)),
				str("fails", func(string) (string, error) { return "", errors.New("down <&>") }),
			}
			if content != nil {
				opts = append(opts, content)
			}
			steered := false
			_, err := core.New(model, opts...).Generate(context.Background(), core.RunID("run-1"),
				core.Metadata(map[string]string{"weft.session.id": "s1", "enduser.id": "u<1>", "zone": "b", "a": "é"}),
				core.Messages(core.Message{Role: core.RoleUser, Content: []core.Part{
					core.TextPart{Text: awkward}, core.FilePart{MediaType: "image/png", Data: []byte{0, 1, 2, 254}}, core.FilePart{MediaType: "a/b", URL: "https://x/?a=1&b=<2>"}}}),
				core.Prompt("go"),
				core.Steering(func(_ context.Context, at core.SteerPoint) []core.Message {
					if steered || at.Final {
						return nil
					}
					steered = true
					return []core.Message{core.User("also <this>")}
				}))
			if err != nil {
				t.Fatal(err)
			}
			got := timings.ReplaceAll(recordStream(lp), []byte(`\"$1\":0`))
			wefttest.Golden(t, "testdata/records/stream-"+name+".golden.txt", got)
		})
	}
}

// TestDeltaRecordBody: a delta's record body is its json.Marshal, whatever
// the text.
func TestDeltaRecordBody(t *testing.T) {
	texts := []string{"", "word ", awkward, "<", "\u2028", "\xf0\x9f", strings.Repeat("x<", 5000)}
	for r := range rune(0x3000) {
		if r < 0x100 || r > 0x2000 {
			texts = append(texts, string(r))
		}
	}
	for b := range 256 {
		texts = append(texts, string([]byte{byte(b)}))
	}
	lp := newRecLogProvider()
	var want []string
	var evs []core.ModelEvent
	for _, s := range texts {
		evs = append(evs, core.ModelTextDelta{Text: s}, core.ModelReasoningDelta{Text: s}, core.ModelToolCallDelta{Name: s, Args: s})
	}
	agt := core.New(wefttest.Script(wefttest.Raw(append(evs, core.ModelFinish{Reason: core.StopEndTurn})...)), core.LoggerProvider(lp), core.Content(true), core.Tap(func(_ context.Context, ev core.Event) {
		switch ev.(type) {
		case core.TextDelta, core.ReasoningDelta, core.ToolArgsDelta:
			b, err := json.Marshal(ev)
			if err != nil {
				t.Error(err)
			}
			want = append(want, string(b))
		}
	}))
	if _, err := agt.Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	got := lp.ofKind(t, "delta")
	if len(got) != len(want) || len(got) != 3*len(texts) {
		t.Fatalf("%d delta records, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].body != want[i] {
			t.Fatalf("delta %d: body %q, want %q", i, got[i].body, want[i])
		}
		if got[i].severity != log.SeverityInfo {
			t.Fatalf("delta %d: severity %v", i, got[i].severity)
		}
	}
}
