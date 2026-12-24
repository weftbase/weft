package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// TestApprovalAnswersDoNotMix: what a rule answers (a Verdict) and what
// a person answers (a Decision) are separate types, so a rule returning
// a person's answer, a person answering "ask" and an explicit conversion
// of a Verdict to a Decision do not compile. Each
// fixture in testdata/compilefail is type-checked against this module
// and must fail with exactly the error its first line names.
func TestApprovalAnswersDoNotMix(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("testdata", "compilefail", "*.go.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 2 {
		t.Fatalf("found %d fixtures, want the rule fixture and the person fixture", len(files))
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			src, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			first, _, _ := bytes.Cut(src, []byte("\n"))
			want, ok := strings.CutPrefix(string(first), "// want: ")
			if !ok {
				t.Fatalf("the first line must be %q followed by the expected error", "// want: ")
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, file, src, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			conf := types.Config{
				Importer: importer.ForCompiler(fset, "source", nil),
				Error:    func(err error) { got = append(got, err.(types.Error).Msg) },
			}
			_, _ = conf.Check("fixture", fset, []*ast.File{f}, nil)
			if len(got) != 1 || got[0] != want {
				t.Fatalf("type errors:\n%s\nwant exactly:\n%s", strings.Join(got, "\n"), want)
			}
		})
	}
}

type refundIn struct {
	Amount int `json:"amount"`
}

// approvalAgent is an agent whose "refund" tool needs approval, whose
// "lookup" tool does not, and whose model asks for calls in its first
// step and answers "done" after. ran records each refund the handler ran,
// by call id, with the arguments it ran on.
func approvalAgent(calls []wefttest.Call, opts ...core.Option) (*core.Agent, *wefttest.Model, func() map[string]int) {
	var mu sync.Mutex
	ran := map[string]int{}
	refund := core.Tool("refund", "Refund an order.", func(ctx context.Context, in refundIn) (string, error) {
		c, _ := core.CallFromContext(ctx)
		mu.Lock()
		ran[c.CallID] = in.Amount
		mu.Unlock()
		return "refunded", nil
	}, core.RequireApproval())
	lookup := core.Tool("lookup", "Look up an order.", func(context.Context, struct{}) (string, error) {
		return "order 7", nil
	}, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(calls...), wefttest.Say("done"))
	agent := core.New(model, append([]core.Option{refund, lookup}, opts...)...)
	return agent, model, func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		return cloneCounts(ran)
	}
}

func cloneCounts(m map[string]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func refundCall(id string, amount int) wefttest.Call {
	return wefttest.Call{Name: "refund", ID: id, Args: `{"amount":` + itoa(amount) + `}`}
}

func itoa(n int) string { b, _ := json.Marshal(n); return string(b) }

// resultsByCall returns the transcript's tool results by call id.
func resultsByCall(msgs []core.Message) map[string]core.ToolResultPart {
	out := map[string]core.ToolResultPart{}
	for _, m := range msgs {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				out[r.CallID] = r
			}
		}
	}
	return out
}

// A parked run resumed with res.Resume: one decision per waiting call.
// Approve runs the tool; deny gives the model "DENIED: <reason>"; edit
// runs the tool on the edited arguments, its result led by the pinned
// EDITED line; resolve and resolve-error supply the result and the tool
// never runs.
func TestResumeDecidesEveryWaitingCall(t *testing.T) {
	ctx := context.Background()
	agent, model, ran := approvalAgent([]wefttest.Call{
		refundCall("a", 1), refundCall("b", 2), refundCall("c", 3), refundCall("d", 4), refundCall("e", 5),
		{Name: "lookup", ID: "f", Args: `{}`},
	})
	res, err := agent.Generate(ctx, core.Prompt("refund them"))
	if err != nil {
		t.Fatal(err)
	}
	var waiting []string
	for _, a := range res.ToolApprovals {
		waiting = append(waiting, a.Call.ID)
	}
	if !slices.Equal(waiting, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("ToolApprovals = %v, want a..e (lookup needs no approval)", waiting)
	}
	if got := ran(); len(got) != 0 {
		t.Fatalf("parked calls ran: %v", got)
	}
	if res.ToolApprovals[2].Call.Name != "refund" || string(res.ToolApprovals[2].Call.Args) != `{"amount":3}` {
		t.Fatalf("ToolApprovals[2].Call = %+v, want the model's call", res.ToolApprovals[2].Call)
	}

	res2, err := agent.Generate(ctx, res.Resume(
		core.ApproveToolCall("a"),
		core.DenyToolCall("b", "over budget"),
		core.EditToolCall("c", json.RawMessage(`{"amount":30}`)),
		core.ResolveToolCall("d", "refunded by hand"),
		core.ResolveToolCallError("e", "the bank refused"),
	))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := ran(), map[string]int{"a": 1, "c": 30}; !equalMaps(got, want) {
		t.Fatalf("ran %v, want %v (approve on the model's arguments, edit on the edited ones)", got, want)
	}
	if len(res2.ToolApprovals) != 0 || res2.Text() != "done" {
		t.Fatalf("resume: approvals %v, text %q", res2.ToolApprovals, res2.Text())
	}
	got := resultsByCall(res2.Messages)
	want := map[string]core.ToolResultPart{
		"a": {CallID: "a", Name: "refund", Content: "refunded"},
		"b": {CallID: "b", Name: "refund", Content: "DENIED: over budget", IsError: true},
		"c": {CallID: "c", Name: "refund", Content: "EDITED: the call ran with the arguments {\"amount\":30}\nrefunded"},
		"d": {CallID: "d", Name: "refund", Content: "refunded by hand"},
		"e": {CallID: "e", Name: "refund", Content: "the bank refused", IsError: true},
		"f": {CallID: "f", Name: "lookup", Content: "order 7"},
	}
	for id, w := range want {
		if got[id] != w {
			t.Errorf("result %s = %+v, want %+v", id, got[id], w)
		}
	}
	// The model's second call sees the whole tool message, in call order.
	last := model.LastRequest().Messages
	tm := last[len(last)-1]
	var order []string
	for _, p := range tm.Content {
		order = append(order, p.(core.ToolResultPart).CallID)
	}
	if !slices.Equal(order, []string{"a", "b", "c", "d", "e", "f"}) {
		t.Fatalf("tool message order = %v", order)
	}
}

func equalMaps(a, b map[string]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// A resume is refused before any model call and before any tool runs
// when its decisions do not answer the waiting calls exactly once each.
func TestResumeRefusesBadDecisions(t *testing.T) {
	cases := []struct {
		name string
		ds   []core.Decision
		want error
		text string
	}{
		{"undecided", []core.Decision{core.ApproveToolCall("a")}, core.ErrUndecided, `call "b" (tool "refund")`},
		{"none", nil, core.ErrUndecided, `call "a" (tool "refund")`},
		{"unknown id", []core.Decision{core.ApproveToolCall("a"), core.ApproveToolCall("b"), core.DenyToolCall("zz", "no")}, core.ErrInvalidDecision, `call "zz" is not waiting`},
		{"duplicate", []core.Decision{core.ApproveToolCall("a"), core.DenyToolCall("a", "no"), core.ApproveToolCall("b")}, core.ErrInvalidDecision, `call "a" is decided twice`},
		{"edit not an object", []core.Decision{core.EditToolCall("a", json.RawMessage(`[1]`)), core.ApproveToolCall("b")}, core.ErrInvalidDecision, `edit of call "a": the arguments are not a JSON object`},
		{"edit not JSON", []core.Decision{core.EditToolCall("a", json.RawMessage(`{"amount":`)), core.ApproveToolCall("b")}, core.ErrInvalidDecision, `edit of call "a": the arguments are not a JSON object`},
		{"empty call id", []core.Decision{{}, core.ApproveToolCall("a"), core.ApproveToolCall("b")}, core.ErrInvalidDecision, `a decision names no call`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			agent, model, ran := approvalAgent([]wefttest.Call{refundCall("a", 1), refundCall("b", 2)})
			res, err := agent.Generate(ctx, core.Prompt("go"))
			if err != nil {
				t.Fatal(err)
			}
			_, err = agent.Generate(ctx, res.Resume(tc.ds...))
			if !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
			var re *core.RunError
			if !errors.As(err, &re) || re.Step != 0 {
				t.Fatalf("err = %#v, want a *RunError at step 0", err)
			}
			if !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("err = %q, want it to name %q", err, tc.text)
			}
			if n := len(model.Requests()); n != 1 {
				t.Fatalf("model called %d times, want only the parked run's call", n)
			}
			if got := ran(); len(got) != 0 {
				t.Fatalf("a refused resume ran %v", got)
			}
		})
	}
}

// A quorum (RequireApprovers above one) needs a session to count
// approvers: a run without one is refused before its first model call.
// A ReturnCalls run decides nothing, so it is not refused.
func TestQuorumNeedsSession(t *testing.T) {
	ctx := context.Background()
	refund := core.Tool("refund", "Refund.", func(context.Context, refundIn) (string, error) { return "ok", nil },
		core.RequireApprovers(2))
	model := wefttest.Script(wefttest.ToolCalls(refundCall("a", 1)), wefttest.Say("done"))
	agent := core.New(model, refund)
	_, err := agent.Generate(ctx, core.Prompt("go"))
	if !errors.Is(err, core.ErrQuorumNeedsSession) {
		t.Fatalf("err = %v, want ErrQuorumNeedsSession", err)
	}
	if !strings.Contains(err.Error(), `tool "refund" needs 2 approvers`) {
		t.Fatalf("err = %q, want it to name the tool and its quorum", err)
	}
	var re *core.RunError
	if !errors.As(err, &re) || len(model.Requests()) != 0 {
		t.Fatalf("err = %#v after %d model calls, want a *RunError before any", err, len(model.Requests()))
	}
	res, err := agent.Generate(ctx, core.Prompt("go"), seam.ReturnCalls())
	if err != nil || len(res.ToolApprovals) != 1 {
		t.Fatalf("ReturnCalls: %v, %+v", err, res)
	}
}

// approvalEvents collects a run's approval and tool events, in order,
// as "kind:id" (Nested events are skipped).
func approvalEvents(evs []core.Event) []string {
	var out []string
	for _, ev := range evs {
		switch e := ev.(type) {
		case core.ToolApprovalRequested:
			out = append(out, "requested:"+e.ID)
		case core.ToolApprovalDecided:
			out = append(out, "decided:"+e.ID+":"+string(e.Outcome))
		case core.ToolStart:
			out = append(out, "start:"+e.CallID)
		case core.ToolFinish:
			out = append(out, "finish:"+e.CallID)
		}
	}
	return out
}

// A gated call emits ToolApprovalRequested, not ToolStart, once; its
// resume echoes each decision as ToolApprovalDecided, once, before the
// call's ToolStart (a call that is denied or resolved never starts).
// Streaming and non-streaming runs emit the same events.
func TestApprovalEvents(t *testing.T) {
	for _, mode := range []string{"generate", "stream"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			var mu sync.Mutex
			var tapped []core.Event
			tap := core.Tap(func(_ context.Context, ev core.Event) {
				mu.Lock()
				tapped = append(tapped, ev)
				mu.Unlock()
			})
			agent, _, _ := approvalAgent([]wefttest.Call{refundCall("a", 1), refundCall("c", 3), {Name: "lookup", ID: "b", Args: `{}`}}, tap)
			run := func(opts ...core.RunOption) (*core.RunResult, []core.Event) {
				t.Helper()
				mu.Lock()
				tapped = nil
				mu.Unlock()
				var res *core.RunResult
				var streamed []core.Event
				if mode == "generate" {
					var err error
					if res, err = agent.Generate(ctx, opts...); err != nil {
						t.Fatal(err)
					}
				} else {
					r := agent.Stream(ctx, opts...)
					for ev, err := range r.Events() {
						if err != nil {
							t.Fatal(err)
						}
						streamed = append(streamed, ev)
					}
					var err error
					if res, err = r.Wait(); err != nil {
						t.Fatal(err)
					}
				}
				mu.Lock()
				defer mu.Unlock()
				if mode == "stream" && !slices.EqualFunc(streamed, tapped, func(a, b core.Event) bool { return eventJSON(t, a) == eventJSON(t, b) }) {
					t.Fatalf("Events and Tap differ")
				}
				return res, slices.Clone(tapped)
			}

			res, evs := run(core.Prompt("go"))
			if got, want := approvalEvents(evs), []string{"requested:a", "requested:c", "start:b", "finish:b"}; !slices.Equal(got, want) {
				t.Fatalf("parked run events = %v, want %v", got, want)
			}
			var req core.ToolApprovalRequested
			for _, ev := range evs {
				if e, ok := ev.(core.ToolApprovalRequested); ok && e.ID == "c" {
					req = e
				}
			}
			if req.RunID != res.ID || req.Seq == 0 || req.Call.ID != "c" || req.Call.Name != "refund" ||
				string(req.Call.Args) != `{"amount":3}` || req.Approvers != 1 || !req.ExpiresAt.IsZero() {
				t.Fatalf("ToolApprovalRequested = %+v", req)
			}
			fin := evs[len(evs)-1].(core.RunFinish)
			if len(fin.ToolApprovals) != 2 || fin.ToolApprovals[0].Call.ID != "a" || fin.ToolApprovals[1].Call.ID != "c" {
				t.Fatalf("RunFinish.ToolApprovals = %+v", fin.ToolApprovals)
			}

			res2, evs := run(res.Resume(core.DenyToolCall("a", "no"), core.ApproveToolCall("c")))
			if got, want := approvalEvents(evs), []string{"decided:a:deny", "decided:c:approve", "start:c", "finish:c"}; !slices.Equal(got, want) {
				t.Fatalf("resume events = %v, want %v", got, want)
			}
			for _, ev := range evs {
				if e, ok := ev.(core.ToolApprovalDecided); ok {
					if e.RunID != res2.ID || e.Seq == 0 || e.CallID != e.ID || e.Actor != "" {
						t.Fatalf("ToolApprovalDecided = %+v", e)
					}
				}
			}
		})
	}
}

func eventJSON(t *testing.T, ev core.Event) string {
	t.Helper()
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// The approval events round-trip through their wire form, and
// StripContent empties the requested call's arguments (content) and
// keeps the ids.
func TestApprovalEventsWire(t *testing.T) {
	evs := []core.Event{
		core.ToolApprovalRequested{RunID: "r", Seq: 3, ID: "c1", Call: core.ToolCallPart{ID: "c1", Name: "refund", Args: json.RawMessage(`{"amount":3}`)}, Approvers: 1},
		core.ToolApprovalDecided{RunID: "r", Seq: 4, ID: "c1", CallID: "c1", Outcome: core.OutcomeEdit, Actor: "user:ann"},
	}
	wants := []string{
		`{"type":"tool_approval_requested","run_id":"r","seq":3,"id":"c1","call":{"type":"tool_call","id":"c1","name":"refund","args":{"amount":3}},"approvers":1,"allow_always":false}`,
		`{"type":"tool_approval_decided","run_id":"r","seq":4,"id":"c1","call_id":"c1","outcome":"edit","actor":"user:ann"}`,
	}
	for i, ev := range evs {
		b := eventJSON(t, ev)
		if b != wants[i] {
			t.Fatalf("wire:\n got %s\nwant %s", b, wants[i])
		}
		back, err := core.UnmarshalEvent([]byte(b))
		if err != nil {
			t.Fatal(err)
		}
		if eventJSON(t, back) != b {
			t.Fatalf("round trip: %s", eventJSON(t, back))
		}
	}
	stripped := core.StripContent(evs[0]).(core.ToolApprovalRequested)
	if stripped.Call.Args != nil || stripped.Call.ID != "c1" || stripped.ID != "c1" {
		t.Fatalf("StripContent = %+v", stripped)
	}
}

// A call a Subagent's child run parks ends the delegating call with
// SUBAGENT_PENDING; the child's ToolApprovalRequested reaches the
// parent's stream inside Nested.
func TestSubagentChildApprovalEvent(t *testing.T) {
	ctx := context.Background()
	child, _, _ := approvalAgent([]wefttest.Call{refundCall("k1", 9)})
	var mu sync.Mutex
	var nested []string
	parent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "helper", ID: "p1", Args: `{"task":"refund"}`}),
		wefttest.Say("done"),
	), core.Subagent("helper", "Helps.", child, core.NoApproval()), core.Tap(func(_ context.Context, ev core.Event) {
		if n, ok := ev.(core.Nested); ok {
			if r, ok := n.Event.(core.ToolApprovalRequested); ok {
				mu.Lock()
				nested = append(nested, n.CallID+">"+r.ID)
				mu.Unlock()
			}
		}
	}))
	res, err := parent.Generate(ctx, core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if r := resultsByCall(res.Messages)["p1"]; !r.IsError || !strings.HasPrefix(r.Content, core.CodeSubagentPending+":") {
		t.Fatalf("delegating call result = %+v", r)
	}
	if !slices.Equal(nested, []string{"p1>k1"}) {
		t.Fatalf("nested approval events = %v", nested)
	}
}

// A person's edit is checked against the tool's input before anything
// runs, as part of the decision set: an edit the tool's own decode would
// refuse fails the resume with ErrInvalidDecision (wrapping the decode's
// ErrInvalidToolInput), no tool runs, the model is not called, and the
// same result resumes again with a corrected set. A tool with no input
// type of its own (RawTool, as an MCP import is) takes any JSON object.
func TestResumeRefusesAnEditTheToolCannotTake(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	ran := map[string]string{}
	note := func(ctx context.Context, args string) {
		c, _ := core.CallFromContext(ctx)
		mu.Lock()
		ran[c.CallID] = args
		mu.Unlock()
	}
	refund := core.Tool("refund", "Refund an order.", func(ctx context.Context, in refundIn) (string, error) {
		note(ctx, itoa(in.Amount))
		return "refunded", nil
	}, core.RequireApproval())
	strictRefund := core.Tool("strict_refund", "Refund, strictly.", func(ctx context.Context, in refundIn) (string, error) {
		note(ctx, itoa(in.Amount))
		return "refunded", nil
	}, core.RequireApproval(), core.StrictInput())
	raw := core.RawTool("raw", "No schema.", nil, func(ctx context.Context, args json.RawMessage) (string, error) {
		note(ctx, string(args))
		return "ok", nil
	}, core.RequireApproval())
	remote := core.RawTool("remote", "An imported tool.", &core.Schema{Type: "object", Properties: map[string]*core.Schema{"q": {Type: "string"}}},
		func(ctx context.Context, args json.RawMessage) (string, error) {
			note(ctx, string(args))
			return "found", nil
		}, core.RequireApproval())
	model := wefttest.Script(wefttest.ToolCalls(
		refundCall("a", 1),
		wefttest.Call{Name: "strict_refund", ID: "s", Args: `{"amount":2}`},
		wefttest.Call{Name: "raw", ID: "r", Args: `{}`},
		wefttest.Call{Name: "remote", ID: "m", Args: `{"q":"x"}`},
	), wefttest.Say("done"))
	agent := core.New(model, refund, strictRefund, raw, remote)
	res, err := agent.Generate(ctx, core.Prompt("go"))
	if err != nil || len(res.ToolApprovals) != 4 {
		t.Fatalf("park: %v, %d waiting", err, len(res.ToolApprovals))
	}
	ok := func(id string) []core.Decision {
		var ds []core.Decision
		for _, w := range []string{"a", "s", "r", "m"} {
			if w != id {
				ds = append(ds, core.ApproveToolCall(w))
			}
		}
		return ds
	}
	for _, tc := range []struct {
		name, id, args string
	}{
		{"wrong type", "a", `{"amount":"lots"}`},
		{"fraction for an integer", "a", `{"amount":1.5}`},
		{"undeclared field under StrictInput", "s", `{"amount":2,"note":"x"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := len(model.Requests())
			_, err := agent.Generate(ctx, res.Resume(append(ok(tc.id), core.EditToolCall(tc.id, json.RawMessage(tc.args)))...))
			if !errors.Is(err, core.ErrInvalidDecision) || !errors.Is(err, core.ErrInvalidToolInput) {
				t.Fatalf("err = %v, want ErrInvalidDecision wrapping ErrInvalidToolInput", err)
			}
			if !strings.Contains(err.Error(), `"`+tc.id+`"`) {
				t.Errorf("err = %v, want it to name call %q", err, tc.id)
			}
			var re *core.RunError
			if !errors.As(err, &re) || re.Step != 0 {
				t.Errorf("err = %v, want a RunError at step 0", err)
			}
			mu.Lock()
			n := len(ran)
			mu.Unlock()
			if n != 0 || len(model.Requests()) != before {
				t.Fatalf("ran %v, model asked %d more times; want nothing run", ran, len(model.Requests())-before)
			}
		})
	}
	// Corrected, the same result resumes; the raw and the imported tool
	// take any JSON object as an edit.
	res2, err := agent.Generate(ctx, res.Resume(
		core.EditToolCall("a", json.RawMessage(`{"amount":10}`)),
		core.EditToolCall("s", json.RawMessage(`{"amount":20}`)),
		core.EditToolCall("r", json.RawMessage(`{"anything":[1,2]}`)),
		core.EditToolCall("m", json.RawMessage(`{"q":7,"extra":true}`)),
	))
	if err != nil || res2.Text() != "done" {
		t.Fatalf("corrected resume: %v, %q", err, res2.Text())
	}
	mu.Lock()
	defer mu.Unlock()
	want := map[string]string{"a": "10", "s": "20", "r": `{"anything":[1,2]}`, "m": `{"q":7,"extra":true}`}
	if len(ran) != len(want) {
		t.Fatalf("ran %v, want %v", ran, want)
	}
	for k, v := range want {
		if ran[k] != v {
			t.Errorf("ran[%s] = %s, want %s", k, ran[k], v)
		}
	}
}

// Two waiting calls that share an id cannot be told apart by a decision
// (a transcript written by hand: the loop refuses such a step), so the
// resume is refused before either runs.
func TestResumeRefusesTwoWaitingCallsOfOneID(t *testing.T) {
	ran := 0
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { ran++; return "paid", nil }, core.RequireApproval())
	call := core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}
	res := &core.RunResult{ID: "r", Messages: []core.Message{core.User("pay twice"), {Role: core.RoleAssistant, Content: []core.Part{call, call}}}}
	_, err := core.New(wefttest.Script(wefttest.Say("x")), pay).Generate(context.Background(), res.Resume(core.ApproveToolCall("c1")))
	if ran != 0 || !errors.Is(err, core.ErrInvalidDecision) {
		t.Errorf("ran %d, err %v; want 0 and ErrInvalidDecision", ran, err)
	}
}

// Resume carries its transcript: the same messages passed again beside
// it, in either order, or a second Resume, are refused before the
// approved call runs, not after.
func TestResumeTakesNoSecondTranscript(t *testing.T) {
	ctx := context.Background()
	for name, opts := range map[string]func(*core.RunResult) []core.RunOption{
		"messages first": func(r *core.RunResult) []core.RunOption {
			return []core.RunOption{core.Messages(r.Messages...), r.Resume(core.ApproveToolCall("c1"))}
		},
		"messages last": func(r *core.RunResult) []core.RunOption {
			return []core.RunOption{r.Resume(core.ApproveToolCall("c1")), core.Messages(r.Messages...)}
		},
		"two resumes": func(r *core.RunResult) []core.RunOption {
			return []core.RunOption{r.Resume(core.ApproveToolCall("c1")), r.Resume()}
		},
	} {
		t.Run(name, func(t *testing.T) {
			ran := 0
			pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { ran++; return "paid", nil }, core.RequireApproval())
			agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "pay"}), wefttest.Say("done")), pay)
			res, err := agent.Generate(ctx, core.Prompt("pay"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := agent.Generate(ctx, opts(res)...); ran != 0 || !errors.Is(err, core.ErrInvalidRunOption) {
				t.Fatalf("ran %d, err %v; want 0 and ErrInvalidRunOption", ran, err)
			}
			// What a person adds beside the answer is new input.
			if _, err := agent.Generate(ctx, res.Resume(core.ApproveToolCall("c1")), core.Messages(core.User("and hurry"))); err != nil || ran != 1 {
				t.Errorf("ran %d, err %v; want 1 and none", ran, err)
			}
		})
	}
}

// Providers repeat call ids: an interrupted call further up with the id
// of the waiting one still gets its result, so the model is sent a
// transcript in which every call is answered.
func TestResumeAnswersAnOlderCallOfTheSameID(t *testing.T) {
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
	call := core.Message{Role: core.RoleAssistant, Content: []core.Part{core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}}}
	res := &core.RunResult{ID: "r", Messages: []core.Message{core.User("pay"), call, core.User("again"), call}}
	model := wefttest.Script(wefttest.Say("done"))
	if _, err := core.New(model, pay).Generate(context.Background(), res.Resume(core.ApproveToolCall("c1"))); err != nil {
		t.Fatal(err)
	}
	sent := model.LastRequest().Messages
	if repaired := core.Repair(sent); len(sent) != 6 || len(repaired) != len(sent) {
		t.Errorf("the model was sent %d messages, %d once repaired: %+v", len(sent), len(repaired), sent)
	}
}

// A resume is refused before anything runs when the run offers a tool
// that needs a quorum, whatever the decision, the waiting call's tool
// and the way the agent got the tool: one person's answer is not two,
// and an approved call must not run in a run that then fails.
func TestResumeNeedsSessionForQuorum(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		call string // the waiting call's tool
		by   func(refund, pay *core.ToolDef) []core.Option
		d    core.Decision
	}{
		{"approve", "refund", nil, core.ApproveToolCall("a")},
		{"edit", "refund", nil, core.EditToolCall("a", json.RawMessage(`{"amount":2}`))},
		{"deny", "refund", nil, core.DenyToolCall("a", "no")},
		{"resolve", "refund", nil, core.ResolveToolCall("a", "done by hand")},
		{"another tool's call", "pay", nil, core.ApproveToolCall("a")},
		{"tool source", "refund", func(refund, pay *core.ToolDef) []core.Option {
			return []core.Option{core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{refund, pay} })}
		}, core.ApproveToolCall("a")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ran := 0
			tool := func(name string, n int) *core.ToolDef {
				return core.Tool(name, name+".", func(context.Context, refundIn) (string, error) { ran++; return "ok", nil }, core.RequireApprovers(n))
			}
			refund, pay := tool("refund", 2), tool("pay", 1)
			opts := []core.Option{refund, pay}
			if tc.by != nil {
				opts = tc.by(refund, pay)
			}
			call := refundCall("a", 1)
			call.Name = tc.call
			model := wefttest.Script(wefttest.ToolCalls(call), wefttest.Say("done"))
			agent := core.New(model, opts...)
			res, err := agent.Generate(ctx, core.Prompt("go"), seam.ReturnCalls())
			if err != nil {
				t.Fatal(err)
			}
			_, err = agent.Generate(ctx, res.Resume(tc.d))
			if ran != 0 || !errors.Is(err, core.ErrQuorumNeedsSession) || len(model.Requests()) != 1 {
				t.Errorf("ran %d, %d model calls, err %v; want 0, the first run's 1 and ErrQuorumNeedsSession", ran, len(model.Requests()), err)
			}
		})
	}
}

// A tool a PrepareStep function adds is held to the same rule: the step
// that would offer it fails before its model call.
func TestPreparedToolNeedsSessionForQuorum(t *testing.T) {
	refund := core.Tool("refund", "Refund.", func(context.Context, refundIn) (string, error) { return "ok", nil }, core.RequireApprovers(2))
	model := wefttest.Script(wefttest.Say("done"))
	agent := core.New(model, core.PrepareStep(func(_ context.Context, _ int, req core.ModelRequest) (core.ModelRequest, error) {
		req.Tools = append(req.Tools, refund)
		return req, nil
	}))
	_, err := agent.Generate(context.Background(), core.Prompt("go"))
	if !errors.Is(err, core.ErrQuorumNeedsSession) || len(model.Requests()) != 0 {
		t.Errorf("err %v after %d model calls, want ErrQuorumNeedsSession before any", err, len(model.Requests()))
	}
}

// A waiting result a program stores as JSON and resumes in another
// process keeps the park rule its run ran under: the next call to a
// parked tool waits again. A result with no rule keeps the bytes it had
// before the rule was written, and one written then still loads.
func TestStoredResultKeepsTheParkRule(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		rule core.RunOption
		park string // the rule's JSON
	}{
		{"ParkOn", seam.ParkOn("pay"), `"ParkRule":{"on":["pay"]}`},
		{"ParkAllExcept", seam.ParkAllExcept("look"), `"ParkRule":{"all":true,"all_except":["look"]}`},
		{"ParkAllExcept nothing", seam.ParkAllExcept(), `"ParkRule":{"all":true}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ran := 0
			pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { ran++; return "paid", nil }, core.NoApproval())
			agent := core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{ID: "a", Name: "pay"}),
				wefttest.ToolCalls(wefttest.Call{ID: "b", Name: "pay"}),
				wefttest.Say("done")), pay)
			res, err := agent.Generate(ctx, core.Prompt("go"), tc.rule)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"a", "b"} {
				if len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.ID != id {
					t.Fatalf("waiting: %+v, want call %q", res.ToolApprovals, id)
				}
				b, err := json.Marshal(res)
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(string(b), tc.park) {
					t.Errorf("stored result has no %s: %s", tc.park, b)
				}
				var back core.RunResult
				if err := json.Unmarshal(b, &back); err != nil {
					t.Fatal(err)
				}
				if res, err = agent.Generate(ctx, back.Resume(core.ApproveToolCall(id))); err != nil {
					t.Fatal(err)
				}
			}
			if ran != 2 || len(res.ToolApprovals) != 0 {
				t.Errorf("pay ran %d times on two approvals, %d wait", ran, len(res.ToolApprovals))
			}
		})
	}
	b, err := json.Marshal(core.RunResult{ID: "r"})
	if err != nil {
		t.Fatal(err)
	}
	const before = `{"ID":"r","StopReason":"","Messages":null,"Steps":null,"Usage":{"input_tokens":0,"output_tokens":0},"ToolApprovals":null}`
	if string(b) != before {
		t.Errorf("a result with no rule encodes as\n%s, was\n%s", b, before)
	}
	var back core.RunResult
	if err := json.Unmarshal([]byte(before), &back); err != nil || back.ID != "r" {
		t.Errorf("a result written before the rule was: %+v, %v", back, err)
	}
}
