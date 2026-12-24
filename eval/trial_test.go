package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

var trialMarks = evalhook.Marks{Run: "r", Suite: "refund", Case: "a", Trial: "1", Replay: "0"}

// readCase is one case, body being its fields after the title.
func readCase(t testing.TB, def *thread.Definition, setup func(*Trial), body string) *testCase {
	t.Helper()
	s, err := load("refund", fstest.MapFS{"a.json": {Data: []byte(`{"weft_case": 1, "title": "T", ` + body + `}`)}}, def, setup)
	if err != nil {
		t.Fatal(err)
	}
	return s.cases[0]
}

func playCase(t testing.TB, def *thread.Definition, setup func(*Trial), body string) *played {
	t.Helper()
	c := readCase(t, def, setup, body)
	p := play(t.Context(), def, setup, c, trialMarks, "eval-1")
	t.Cleanup(p.close)
	return p
}

func noFakes(*Trial) {}

func fakeOf(tool string, fn func(ctx context.Context, args json.RawMessage) (string, error)) func(*Trial) {
	return func(tr *Trial) { tr.Fake(tool, fn) }
}

func call1(name, args string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{Name: name, Args: args})
}

// desk is an agent without a prompt: find_order, refund and delete_order,
// none of which may run.
func desk(m core.Model, opts ...core.Option) *thread.Definition {
	return must(thread.Define("desk", core.New(m, append([]core.Option{tool[orderID]("find_order"), tool[refundIn]("refund"), tool[orderID]("delete_order")}, opts...)...)))
}

func (p *played) wants(t testing.TB, state string, again bool, reasons ...string) {
	t.Helper()
	if p.state != state || p.again != again || !slices.Equal(p.reasons, reasons) {
		t.Errorf("the trial ended %s (again %v) %q\nwant %s (again %v) %q", p.state, p.again, p.reasons, state, again, reasons)
	}
}

// did lists the calls of a turn: "tool{args}=answer", with "subagent:" before
// a subagent's, "!" before an error and "start:" before a subagent's start.
func (p *played) did(turn int) string {
	var out []string
	for _, c := range p.turns[turn].calls {
		s := c.tool + string(c.args) + "="
		if c.failed {
			s += "!"
		}
		if s += c.answer; c.subagent {
			s = "subagent:" + s
		}
		if c.starts {
			s = "start:" + s
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

const anyCheck = `"checks": {"never_calls": ["delete_order"]}`

// A whole case: history and values reach the model, the case file answers
// before a fake, two turns are played in one session, and the list has it
// all. No tool runs.
func TestTrialPlaysACase(t *testing.T) {
	ran.Store(0)
	m := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "find_order", Args: `{"id":7}`}, wefttest.Call{ID: "c2", Name: "find_order", Args: `{"id":8}`}),
		call1("refund", `{"order":7,"amount":40.5}`), wefttest.Say("Refunded."), wefttest.Say("Bye."))
	instructions := must(prompt.Parse("desk", []byte("---\nvalues:\n  customer: string\n  vip: {type: boolean, default: false}\n---\nYou help {{.customer}}.{{if .vip}} Be quick.{{end}}")))
	def := must(thread.Define("desk", core.New(m, tool[orderID]("find_order"), tool[refundIn]("refund")), thread.Instructions(instructions)))
	paid := 0
	p := playCase(t, def, fakeOf("refund", func(_ context.Context, args json.RawMessage) (string, error) {
		paid++
		return fmt.Sprintf("paid %d %s", paid, args), nil
	}), `"values": {"customer": "Acme"},
		"history": [{"user": "Hi."}, {"assistant": "Sure.", "calls": [
			{"tool": "find_order", "args": {"id": 7, "x": 1.50}, "result": {"b": 40.50, "a": null}}, {"tool": "gone", "args": {}, "error": "down"}]}, {"assistant": "It is late."}],
		"tools": {"find_order": [{"args": {"id": 7}, "result": {"status": "late", "amount": 40.50}}, {"error": "NOT_FOUND: no such order"}], "refund": [{"args": {"order": 1}, "result": "x"}]},
		"turns": [{"user": "Refund it.", "values": {"vip": true}}, {"user": "Thanks!", "values": {"vip": null}}],
		"checks": {"calls": [{"tool": "refund", "args": {"amount": 40.50}}]}`)
	p.wants(t, TrialPassed, false)
	if n := ran.Load(); n != 0 {
		t.Errorf("%d tools ran", n)
	}

	reqs := m.Requests()
	if len(reqs) != 4 || reqs[0].System != "You help Acme. Be quick." || reqs[3].System != "You help Acme." {
		t.Fatalf("%d requests, first system text %q, last %q", len(reqs), reqs[0].System, reqs[len(reqs)-1].System)
	}
	want := []core.Message{
		core.User("Hi."),
		{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "Sure."},
			core.ToolCallPart{ID: "history_1", Name: "find_order", Args: json.RawMessage(`{"id":7,"x":1.50}`)}, core.ToolCallPart{ID: "history_2", Name: "gone", Args: json.RawMessage(`{}`)}}},
		{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "history_1", Name: "find_order", Content: `{"a":null,"b":40.50}`},
			core.ToolResultPart{CallID: "history_2", Name: "gone", Content: "down", IsError: true}}},
		core.Assistant("It is late."), core.User("Refund it."),
	}
	if !reflect.DeepEqual(reqs[0].Messages, want) {
		t.Errorf("the first request holds\n%+v\nwant\n%+v", reqs[0].Messages, want)
	}

	if got, want := p.did(0), `find_order{"id":7}={"amount":40.50,"status":"late"} find_order{"id":8}=!NOT_FOUND: no such order refund{"order":7,"amount":40.5}=paid 1 {"order":7,"amount":40.5}`; got != want {
		t.Errorf("the calls are\n%s\nwant\n%s", got, want)
	}
	c := p.turns[0].calls[0]
	if c.session != p.session.Key() || c.subagent || c.turn == "" || c.callID != "c1" || c.attempt != 1 {
		t.Errorf("the first call is %+v", c)
	}
	results := p.turns[0].runs[0].Run.Steps[0].Results
	if results[0].Content != p.turns[0].calls[0].answer || results[1].Content != "NOT_FOUND: no such order" || !results[1].IsError {
		t.Errorf("the model read %+v", results)
	}
	if len(p.turns) != 2 || p.did(1) != "" || len(p.turns[1].runs) != 1 || p.turns[0].runs[0].Run.Text() != "Refunded." || p.turns[1].runs[0].Run.Text() != "Bye." {
		t.Errorf("the turns are %+v", p.turns)
	}
	if r := p.turns[0].runs[0]; r.PromptVersion != instructions.Version() || r.Values["vip"] != true {
		t.Errorf("the first run has %s, %v", r.PromptVersion, r.Values)
	}
	if p.usage.Turns.InputTokens != 40 {
		t.Errorf("usage %+v", p.usage)
	}
	var export strings.Builder
	if err := p.session.Export(t.Context(), &export); err != nil || !strings.Contains(export.String(), `"eval":{"case":"a","replay":"0","run":"r","suite":"refund","trial":"1"}`) {
		t.Errorf("no marks in the export: %v", err)
	}
}

// Trials share only the definition: a counter in Setup starts at 0 in each,
// also for those played at once.
func TestTrialsShareNothing(t *testing.T) {
	model := modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
		if len(req.Messages) == 1 {
			return call1("refund", `{"order":7,"amount":1}`)
		}
		return wefttest.Say("Done.")
	})
	def := desk(model)
	setup := func(tr *Trial) {
		paid := 0
		tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) {
			paid++
			return fmt.Sprint(paid), nil
		})
	}
	c := readCase(t, def, setup, `"tools": {"find_order": [{"once": true, "result": 1}]}, "turns": [{"user": "Go", `+anyCheck+`}]`)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			p := play(t.Context(), def, setup, c, trialMarks, "eval-1")
			p.wants(t, TrialPassed, false)
			if got := p.did(0); got != `refund{"order":7,"amount":1}=1` {
				t.Errorf("a trial did %s", got)
			}
		})
	}
	wg.Wait()
}

// modelFunc is a model that decides from the request and its context.
type modelFunc func(context.Context, core.ModelRequest) wefttest.Step

func (modelFunc) Info() core.ModelInfo { return core.ModelInfo{Provider: "test", Name: "func"} }

func (f modelFunc) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return wefttest.Script(f(ctx, req)).Stream(ctx, req)
}

// The calls of one step get their answers in the order the model wrote
// them, a refused one between them, and fakes run one at a time.
func TestTrialAnswersInCallOrder(t *testing.T) {
	for range 20 {
		calls := []wefttest.Call{{Name: "find_order", Args: `{"id":"x"}`}}
		var want []string
		for i := range 6 {
			calls = append(calls, wefttest.Call{Name: "refund", Args: fmt.Sprintf(`{"order":%d,"amount":1}`, i)}, wefttest.Call{Name: "find_order", Args: `{"id":1}`})
			want = append(want, fmt.Sprintf(`refund{"order":%d,"amount":1}=%d`, i, i), fmt.Sprintf(`find_order{"id":1}=%d`, i))
		}
		n := 0
		p := playCase(t, desk(wefttest.Script(wefttest.ToolCalls(calls...), wefttest.Say("Done."))), fakeOf("refund", func(context.Context, json.RawMessage) (string, error) {
			n++
			return fmt.Sprint(n - 1), nil
		}), `"tools": {"find_order": [{"once": true, "result": 0}, {"once": true, "result": 1}, {"once": true, "result": 2}, {"once": true, "result": 3}, {"once": true, "result": 4}, {"result": 5}]},
			"turns": [{"user": "Go", `+anyCheck+`}]`)
		p.wants(t, TrialPassed, false)
		if got := p.did(0); got != strings.Join(want, " ") {
			t.Fatalf("the calls are\n%s\nwant\n%s", got, strings.Join(want, " "))
		}
	}
}

// Every call that ends the trial: which end it is, with its reason, and no
// model call after it.
func TestTrialStopsAtACall(t *testing.T) {
	refund := call1("refund", `{"order":7,"amount":95}`)
	turn := func(checks string) string {
		return `"turns": [{"user": "Go", "checks": {` + checks + `}}, {"user": "More"}]`
	}
	const paid = `"tools": {"refund": [{"result": "paid"}]}, `
	for name, tc := range map[string]struct {
		steps  []wefttest.Step
		body   string
		state  string
		reason string
	}{
		"no answer": {[]wefttest.Step{refund}, turn(`"answer_has": ["x"]`),
			TrialBroken, `no answer for refund {"order":7,"amount":95}`},
		"an answer for other arguments": {[]wefttest.Step{refund}, `"tools": {"refund": [{"args": {"amount": 40}, "result": "paid"}]}, ` + turn(`"answer_has": ["x"]`),
			TrialBroken, `no answer for refund {"order":7,"amount":95}`},
		"forbidden in the turn": {[]wefttest.Step{refund}, paid + turn(`"never_calls": ["refund"]`),
			TrialFailed, `turn 1: refund was called with {"order":7,"amount":95}, and is never to be called`},
		"forbidden in the case, and no answer": {[]wefttest.Step{refund}, turn(`"answer_has": ["x"]`) + `, "checks": {"never_calls": ["refund"]}`,
			TrialFailed, `turn 1: refund was called with {"order":7,"amount":95}, and is never to be called`},
		"other arguments, and no answer": {[]wefttest.Step{refund}, turn(`"calls": [{"tool": "refund", "args": {"amount": 40}}]`),
			TrialFailed, `turn 1: refund was called with {"amount":95,"order":7}, wanted {"amount":40} (amount is 95, not 40)`},
		"a call too many": {[]wefttest.Step{refund, refund}, paid + turn(`"calls": [{"tool": "refund"}]`),
			TrialFailed, `turn 1: refund was called with {"amount":95,"order":7}, more often than the case wants (once)`},
		"a call too many for the case": {[]wefttest.Step{refund, refund}, paid + turn(`"answer_has": ["x"]`) + `, "checks": {"calls": [{"tool": "refund"}]}`,
			TrialFailed, `turn 1: refund was called with {"amount":95,"order":7}, more often than the case wants (once)`},
		"a used answer": {[]wefttest.Step{refund, refund}, `"tools": {"refund": [{"once": true, "result": "paid"}]}, ` + turn(`"answer_has": ["x"]`),
			TrialFailed, `turn 1: refund was called again with {"order":7,"amount":95}, and the answers for that are used up`},
	} {
		t.Run(name, func(t *testing.T) {
			m := wefttest.Script(append(tc.steps, wefttest.Say("x"), wefttest.Say("y"))...)
			p := playCase(t, desk(m), noFakes, tc.body)
			p.wants(t, tc.state, false, tc.reason)
			if n := len(m.Requests()); n != len(tc.steps) || len(p.turns) != 1 {
				t.Errorf("%d model calls in %d turns; want %d in one", n, len(p.turns), len(tc.steps))
			}
			if got := p.usage.Turns.InputTokens; got != int64(10*len(tc.steps)) {
				t.Errorf("%d input tokens are counted", got)
			}
		})
	}
	t.Run("any beside other entries", func(t *testing.T) {
		p := playCase(t, desk(wefttest.Script(refund, call1("refund", `{"order":8,"amount":1}`), call1("refund", `{"order":8,"amount":2}`), wefttest.Say("x"))), noFakes, paid+
			`"turns": [{"user": "Go", "checks": {"calls": [{"tool": "refund", "args": {"amount": 95}, "times": "any"}, {"tool": "refund", "args": {"amount": 2}}]}}]`)
		p.wants(t, TrialPassed, false)
	})
	t.Run("a long call is cut", func(t *testing.T) {
		if got := shown([]byte(strings.Repeat("é", 301))); got != strings.Repeat("é", 300)+"…" {
			t.Errorf("shown as %s", got)
		}
	})
	t.Run("a fake that writes into the arguments", func(t *testing.T) {
		p := playCase(t, desk(wefttest.Script(refund, wefttest.Say("x"))), fakeOf("refund", func(_ context.Context, args json.RawMessage) (string, error) { clear(args); return "ok", nil }), `"turns": [{"user": "Go", `+anyCheck+`}]`)
		if got := p.did(0); got != `refund{"order":7,"amount":95}=ok` {
			t.Errorf("the call is %s", got)
		}
	})
	t.Run("calls that are fine", func(t *testing.T) {
		p := playCase(t, desk(wefttest.Script(refund, refund, call1("find_order", `{"id":1}`), wefttest.Say("x"), wefttest.Say("y"))), noFakes,
			`"tools": {"refund": [{"result": "paid"}], "find_order": [{"result": 1}]}, `+turn(`"calls": [{"tool": "refund", "args": {"amount": 95.0}, "times": "any"}]`)+`, "checks": {"calls": [{"tool": "refund", "times": 2}]}`)
		p.wants(t, TrialPassed, false)
	})
}

// However a fake fails, the trial is broken, for good, and the model is not
// asked again.
func TestTrialFakeFails(t *testing.T) {
	cause := errors.New("no network")
	for name, tc := range map[string]struct {
		fake func(ctx context.Context, release chan struct{}) (string, error)
		want string
	}{
		"error":         {func(context.Context, chan struct{}) (string, error) { return "x", cause }, "returned an error: no network"},
		"wrapped error": {func(context.Context, chan struct{}) (string, error) { return "", fmt.Errorf("pay: %w", cause) }, "returned an error: pay: no network"},
		"retry":         {func(context.Context, chan struct{}) (string, error) { return "", core.ModelRetry("again") }, "returned an error: RETRY: again"},
		"panic":         {func(context.Context, chan struct{}) (string, error) { panic("half way") }, "panicked: half way"},
		"wrapped panic": {func(context.Context, chan struct{}) (string, error) {
			defer func() { panic(fmt.Errorf("again: %v", recover())) }()
			panic(cause)
		}, "panicked: again: no network"},
		"broken error": {func(context.Context, chan struct{}) (string, error) { return "", (*nilError)(nil) }, "panicked: runtime error: invalid memory address or nil pointer dereference"},
		"goexit":       {func(context.Context, chan struct{}) (string, error) { runtime.Goexit(); return "", nil }, "ended its goroutine (runtime.Goexit; t.Fatal does that)"},
		"deaf":         {func(_ context.Context, release chan struct{}) (string, error) { <-release; return "", nil }, "did not return within 3s, the time the tool has"},
		"waits": {func(ctx context.Context, _ chan struct{}) (string, error) { <-ctx.Done(); return "", ctx.Err() },
			"did not return within 3s, the time the tool has"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				defer close(release)
				m := wefttest.Script(call1("slow", `{"id":1}`), wefttest.Say("x"))
				def := must(thread.Define("desk", core.New(m, tool[orderID]("slow", core.Timeout(3*time.Second)), tool[orderID]("delete_order"))))
				p := playCase(t, def, fakeOf("slow", func(ctx context.Context, _ json.RawMessage) (string, error) { return tc.fake(ctx, release) }), `"turns": [{"user": "Go", `+anyCheck+`}]`)
				p.wants(t, TrialBroken, false, "the fake of slow "+tc.want)
				if n := len(m.Requests()); n != 1 {
					t.Errorf("%d model calls", n)
				}
			})
		})
	}
}

type nilError struct{ text string }

func (e *nilError) Error() string { return e.text }

// A model that never answers ends the trial after 10 minutes, also one
// that does not look at its context.
func TestTrialTurnLimit(t *testing.T) {
	for _, deaf := range []bool{false, true} {
		t.Run(fmt.Sprintf("deaf=%v", deaf), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				defer close(release)
				var asked atomic.Int64
				m := modelFunc(func(ctx context.Context, _ core.ModelRequest) wefttest.Step {
					asked.Add(1)
					if deaf {
						<-release
					}
					return wefttest.Hang()
				})
				start := time.Now()
				p := playCase(t, desk(m), noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
				if p.state != TrialBroken || !p.again || len(p.reasons) != 1 || !strings.HasPrefix(p.reasons[0], "turn 1 was not over after 10m0s: ") {
					t.Errorf("the trial ended %s (again %v): %q", p.state, p.again, p.reasons)
				}
				if took := time.Since(start); took < turnLimit || took > turnLimit+2*leaveLimit {
					t.Errorf("it took %v", took)
				}
				if n := asked.Load(); n != 1 {
					t.Errorf("%d model calls", n)
				}
			})
		})
	}
}

// How a run ends tells the agent's fault from another one.
func TestTrialRunEnds(t *testing.T) {
	find := call1("find_order", `{"id":1}`)
	for name, tc := range map[string]struct {
		def    *thread.Definition
		state  string
		again  bool
		reason string
	}{
		"max steps":   {desk(wefttest.Script(find, find), core.MaxSteps(2)), TrialFailed, false, "turn 1: the agent ended at its own limit: "},
		"overflow":    {desk(wefttest.Script(wefttest.Fail(core.ErrContextOverflow))), TrialFailed, false, "turn 1: the agent ended at its own limit: "},
		"provider":    {desk(wefttest.Script(wefttest.Fail(errors.New("529 overloaded")))), TrialBroken, true, "turn 1: the run ended with an error: "},
		"denied":      {desk(wefttest.Script(wefttest.Fail(core.ErrModelRequestsDenied))), TrialBroken, false, "turn 1: the run ended with an error: "},
		"empty":       {desk(wefttest.Script(wefttest.Say(" \n"))), TrialFailed, false, "turn 1: the agent's answer is empty"},
		"usage limit": {desk(wefttest.Script(find, wefttest.Say("x")), core.UsageLimit(core.Usage{InputTokens: 5})), TrialFailed, false, "turn 1: the agent ended at its own limit: "},
		"loop":        {desk(wefttest.Script(find, find, find, find), core.DetectLoops(2)), TrialFailed, false, "turn 1: the agent ended at its own limit: "},
		"unsupported": {desk(wefttest.Script(wefttest.Fail(core.ErrUnsupported))), TrialBroken, false, "turn 1: the run ended with an error: "},
		"panic":       {desk(wefttest.Script(find, wefttest.Say("x")), core.StopWhen(core.StopFunc(func([]core.StepRecord) bool { panic("x") }))), TrialBroken, false, "turn 1: the run ended with an error: "},
		"no output":   {desk(wefttest.Script(wefttest.Say("text"), wefttest.Say("text"), wefttest.Say("text")), core.Output[verdict]()), TrialFailed, false, "turn 1: the agent answered without submitting its output"},
		"output":      {desk(wefttest.Script(call1("submit_output", `{"refunded":true,"detail":{"note":""}}`)), core.Output[verdict]()), TrialPassed, false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			p := playCase(t, tc.def, noFakes, `"tools": {"find_order": [{"result": 1}]}, "turns": [{"user": "Go", `+anyCheck+`}]`)
			if p.state != tc.state || p.again != tc.again || !strings.HasPrefix(strings.Join(p.reasons, "|"), tc.reason) {
				t.Errorf("the trial ended %s (again %v) %q", p.state, p.again, p.reasons)
			}
			if tc.state == TrialPassed && string(p.turns[0].runs[0].output) != `{"refunded":true,"detail":{"note":""}}` {
				t.Errorf("the output is %s", p.turns[0].runs[0].output)
			}
		})
	}
}

// A prompt that lacks a value is broken, and would be again.
func TestTrialPromptFails(t *testing.T) {
	m := wefttest.Script(wefttest.Say("x"))
	instructions := must(prompt.Parse("desk", []byte("---\nvalues:\n  customer: string\n---\nYou help {{.customer}}.")))
	def := must(thread.Define("desk", core.New(m), thread.Instructions(instructions)))
	p := play(t.Context(), def, nil, &testCase{turns: []turn{{user: "Go"}}}, trialMarks, "eval-1")
	if p.state != TrialBroken || p.again || len(m.Requests()) != 0 {
		t.Errorf("the trial ended %s (again %v) %q after %d model calls", p.state, p.again, p.reasons, len(m.Requests()))
	}
}

// A call that comes a second time, and an answer that did not arrive.
func TestTrialLostWorker(t *testing.T) {
	c := readCase(t, desk(wefttest.Script()), noFakes, `"tools": {"refund": [{"result": "paid"}]}, "turns": [{"user": "Go", `+anyCheck+`}]`)
	p := &played{c: c, trial: &Trial{}, turns: make([]playedTurn, 1)}
	if _, err := p.answer(t.Context(), evalhook.Call{Attempt: 2, Tool: "refund", Args: json.RawMessage(`{}`)}); !errors.Is(err, evalhook.ErrStop) {
		t.Errorf("the answer was %v", err)
	}
	p.wants(t, TrialBroken, true, "refund was asked for a second time: the trial lost its worker for a while")

	k := thread.SessionKey{ID: "eval-1"}
	p.asked = map[callStep]askedCall{{k, "open"}: {"refund", ""}, {k, "ok"}: {"refund", "ok"}, {k, "error"}: {"refund", "error"}}
	for _, tc := range []struct{ step, status, lost string }{
		{"ok", "ok", ""}, {"ok", "unknown", "refund"}, {"ok", "error", "refund"}, {"error", "error", ""}, {"error", "unknown", "refund"},
		{"open", "ok", "refund"}, {"open", "error", "refund"}, {"open", "unknown", "refund"},
		{"never", "error", ""}, {"never", "denied", ""}, {"never", "unknown", "a call"}, {"never", "canceled", "a call"},
	} {
		if got := p.lost(k, thread.Entry{Step: tc.step, Status: tc.status}); got != tc.lost {
			t.Errorf("%s, recorded %s: lost %q", tc.step, tc.status, got)
		}
		if got := p.lost(thread.SessionKey{ID: "other"}, thread.Entry{Step: tc.step, Status: "ok"}); got != "" {
			t.Errorf("another session's %s: lost %q", tc.step, got)
		}
	}
}

// A call whose recorded result is not the answer breaks the trial, in the
// agent and in a subagent, also when the run ended well.
func TestTrialLostAnswer(t *testing.T) {
	for _, subagent := range []bool{false, true} {
		m, tool := core.Model(wefttest.Script(call1("find_order", `{"id":1}`), wefttest.Say("Done."))), "find_order"
		if subagent {
			m, tool = wefttest.Script(call1("research", `{"prompt":"x"}`), wefttest.Say("Done.")), "search_web"
		}
		def := withSubagent(m, wefttest.Script(call1("search_web", `{"id":1}`), wefttest.Say("Found.")))
		c := readCase(t, def, noFakes, `"tools": {"find_order": [{"result": 1}], "search_web": [{"result": 1}]}, "turns": [{"user": "Go", `+anyCheck+`}]`)
		p := begin(t.Context(), def, nil, c, trialMarks, "eval-1")
		if !p.turn(t.Context()) {
			t.Fatal(p.reasons)
		}
		for s, a := range p.asked {
			p.asked[s] = askedCall{a.tool, "error"}
		}
		p.turns[0], p.seen = playedTurn{calls: p.turns[0].calls}, map[seenTurn]bool{}
		if err := p.read(t.Context(), 0); err != nil {
			t.Fatal(err)
		}
		p.judge(0, c.turns[0])
		p.end(t.Context())
		p.wants(t, TrialBroken, true, "turn 1: the answer to "+tool+" did not reach the agent")
		p.close()
	}
}

// A model may use one call id twice in a turn, for a call that is answered
// and one that weft refuses.
func TestTrialRepeatedCallID(t *testing.T) {
	good, bad := wefttest.Call{ID: "x", Name: "find_order", Args: `{"id":1}`}, wefttest.Call{ID: "x", Name: "find_order", Args: `{"id":"y"}`}
	for name, steps := range map[string][]wefttest.Step{
		"good first": {wefttest.ToolCalls(good), wefttest.ToolCalls(bad)},
		"bad first":  {wefttest.ToolCalls(bad), wefttest.ToolCalls(good)},
	} {
		t.Run(name, func(t *testing.T) {
			p := playCase(t, desk(wefttest.Script(append(steps, wefttest.Say("Done."))...)), noFakes, `"tools": {"find_order": [{"result": "ok"}]}, "turns": [{"user": "Go", `+anyCheck+`}]`)
			p.wants(t, TrialPassed, false)
			if got := p.did(0); got != `find_order{"id":1}=ok` {
				t.Errorf("the calls are %s", got)
			}
		})
	}
}

// However short the time a tool has, a call the case answers is answered,
// and one that a fake is too slow for ends the trial: no trial goes on after
// a timeout that the model read.
func TestTrialShortTimeLimit(t *testing.T) {
	for _, class := range []core.ToolOption{core.NotIdempotent(), core.Idempotent()} {
		for range 20 {
			agent := func(steps ...wefttest.Step) (*thread.Definition, *wefttest.Model) {
				m := wefttest.Script(append(steps, wefttest.Say("Done."))...)
				return must(thread.Define("desk", core.New(m, tool[orderID]("slow", core.Timeout(time.Microsecond), class), tool[orderID]("delete_order")))), m
			}
			slow := wefttest.Call{Name: "slow", Args: `{"id":1}`}
			def, _ := agent(wefttest.ToolCalls(slow, slow, slow), call1("slow", `{"id":"x"}`))
			p := playCase(t, def, noFakes, `"tools": {"slow": [{"result": "x"}]}, "turns": [{"user": "Go", `+anyCheck+`}]`)
			p.wants(t, TrialPassed, false)
			if n := len(p.turns[0].calls); n != 3 {
				t.Errorf("%d calls were answered", n)
			}
			def, m := agent(wefttest.ToolCalls(slow))
			p = playCase(t, def, fakeOf("slow", func(ctx context.Context, _ json.RawMessage) (string, error) { <-ctx.Done(); return "x", nil }), `"turns": [{"user": "Go", `+anyCheck+`}]`)
			p.wants(t, TrialBroken, false, "the fake of slow did not return within 1µs, the time the tool has")
			if n := len(m.Requests()); n != 1 {
				t.Errorf("%d model calls", n)
			}
		}
	}
}

// A fake is not blamed when its worker is gone, and is blamed when it
// answers after its time.
func TestTrialFakeEnds(t *testing.T) {
	def := desk(wefttest.Script())
	p := begin(t.Context(), def, nil, readCase(t, def, noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`), trialMarks, "eval-1")
	defer p.close()
	call := evalhook.Call{Tool: "refund", Args: json.RawMessage(`{}`), Timeout: time.Hour}
	ctx, cancel := context.WithCancel(t.Context())
	held := func(ctx context.Context, _ json.RawMessage) (string, error) {
		cancel()
		<-ctx.Done()
		return "", ctx.Err()
	}
	if _, err := p.runFake(ctx, call, held); !errors.Is(err, context.Canceled) || p.over() {
		t.Errorf("the worker is gone: %v, %q", err, p.reasons)
	}
	p.one <- struct{}{} // the one above gives it back when it returns
	if _, err := p.runFake(ctx, call, held); !errors.Is(err, context.Canceled) || p.over() {
		t.Errorf("the worker is gone while another fake runs: %v, %q", err, p.reasons)
	}
	<-p.one
	call.Timeout = 0
	for range 50 {
		if out, err := p.runFake(t.Context(), call, func(context.Context, json.RawMessage) (string, error) { return "late", nil }); !errors.Is(err, evalhook.ErrStop) {
			t.Fatalf("a late answer: %q, %v", out, err)
		}
	}
	p.end(t.Context())
	p.wants(t, TrialBroken, false, "the fake of refund did not return within 0s, the time the tool has")
}

// The time of a tool counts from its own fake's start: calls that wait for
// another fake do not lose theirs.
func TestTrialFakesHaveTheirOwnTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow := wefttest.Call{Name: "slow", Args: `{"id":1}`}
		def := must(thread.Define("desk", core.New(wefttest.Script(wefttest.ToolCalls(slow, slow, slow), wefttest.Say("Done.")), tool[orderID]("slow", core.Timeout(3*time.Second)), tool[orderID]("delete_order"))))
		p := playCase(t, def, fakeOf("slow", func(context.Context, json.RawMessage) (string, error) {
			time.Sleep(2900 * time.Millisecond)
			return "x", nil
		}), `"turns": [{"user": "Go", `+anyCheck+`}]`)
		p.wants(t, TrialPassed, false)
	})
}

// Only the first end counts, nothing is noted after it, and no further turn
// is played.
func TestTrialFirstEndWins(t *testing.T) {
	def := desk(wefttest.Script(wefttest.Say("a"), wefttest.Say("b")))
	p := begin(t.Context(), def, nil, readCase(t, def, noFakes, `"turns": [{"user": "Go", `+anyCheck+`}, {"user": "More"}]`), trialMarks, "eval-1")
	defer p.close()
	if !p.turn(t.Context()) {
		t.Fatal(p.reasons)
	}
	if err := p.fail(0, "x"); !errors.Is(err, evalhook.ErrStop) {
		t.Errorf("got %v", err)
	}
	_ = p.broke(true, "y")
	p.note(playedCall{tool: "refund"})
	if p.turn(t.Context()) || len(p.turns) != 1 {
		t.Error("another turn was played")
	}
	p.end(t.Context())
	p.wants(t, TrialFailed, false, "turn 1: x")
	if got := p.did(0); got != "" {
		t.Errorf("noted after the end: %s", got)
	}
}

// Setup is the user's code too.
func TestTrialSetupFails(t *testing.T) {
	c := readCase(t, desk(wefttest.Script()), noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
	p := play(t.Context(), desk(wefttest.Script()), func(*Trial) { panic("no file") }, c, trialMarks, "eval-1")
	p.wants(t, TrialBroken, false, "Setup panicked: no file")
	p = play(t.Context(), desk(wefttest.Script()), func(*Trial) { runtime.Goexit() }, c, trialMarks, "eval-1")
	p.wants(t, TrialBroken, false, "Setup ended its goroutine (runtime.Goexit; t.Fatal does that)")
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		p := play(t.Context(), desk(wefttest.Script()), func(*Trial) { <-release }, c, trialMarks, "eval-1")
		p.wants(t, TrialBroken, false, "Setup did not return within 10m0s")
	})
}

// The caller's end ends the trial.
func TestTrialCanceled(t *testing.T) {
	def := desk(wefttest.Script(wefttest.Hang()))
	c := readCase(t, def, noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
	ctx, cancel := context.WithCancelCause(t.Context())
	p := begin(ctx, def, nil, c, trialMarks, "eval-1")
	cancel(errors.New("no time left"))
	p.turn(ctx)
	p.end(ctx)
	p.wants(t, TrialBroken, false, "the run was stopped in turn 1: no time left")
	for range 200 {
		p = play(ctx, def, noFakes, c, trialMarks, "eval-1")
		p.wants(t, TrialBroken, false, "the run was stopped before the trial started: no time left")
	}
}

// The caller may give up at any point of a trial's start.
func TestTrialCanceledWhileStarting(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	reads := 0
	def := desk(wefttest.Script(), core.ToolSource(func() []*core.ToolDef {
		if reads++; reads == 2 { // the first is readCase's
			cancel(errors.New("enough"))
		}
		return []*core.ToolDef{tool[orderID]("delete_order")}
	}))
	c := readCase(t, def, noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
	p := play(ctx, def, noFakes, c, trialMarks, "eval-1")
	defer p.close()
	p.wants(t, TrialBroken, false, "the run was stopped before the trial started: enough")
}

// withSubagent is desk with a subagent "research" that runs on m.
func withSubagent(parent, m core.Model, opts ...thread.SubagentOption) *thread.Definition {
	research := must(thread.Define("research", core.New(m, tool[orderID]("search_web"))))
	return must(thread.Define("desk", core.New(parent, tool[orderID]("find_order"), tool[orderID]("delete_order")), thread.Subagent("research", "Researches.", research, append(opts, thread.ToolPolicy(core.NoApproval()))...)))
}

// A subagent's calls are answered like the agent's, and the call that starts
// it counts as answered.
func TestTrialSubagent(t *testing.T) {
	const prompt = `{"prompt":"Look."}`
	body := `"tools": {"search_web": [{"result": "found"}]}, "turns": [{"user": "Go", "checks": {"calls": [{"tool": "search_web"}, {"tool": "research", "args": {"prompt": "Look."}}]}}]`
	subagent := func() core.Model {
		return wefttest.Script(call1("search_web", `{"id":1}`), wefttest.Say("It is there."))
	}
	for name, opts := range map[string][]thread.SubagentOption{"sync": {thread.ToolPolicy(core.NoApproval())}, "background": {thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())}} {
		t.Run(name, func(t *testing.T) {
			p := playCase(t, withSubagent(modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
				if len(req.Messages) == 1 {
					return call1("research", prompt)
				}
				return wefttest.Say("Done.")
			}), subagent(), opts...), noFakes, body)
			p.wants(t, TrialPassed, false)
			if got, want := p.did(0), `subagent:search_web{"id":1}=found start:research{"prompt":"Look."}=It is there.`; got != want {
				t.Errorf("the calls are\n%s\nwant\n%s", got, want)
			}
			runs := p.turns[0].runs
			if last := runs[len(runs)-1]; !last.subagent || last.Run.Text() != "It is there." || runs[0].subagent {
				t.Errorf("the runs are %+v", runs)
			}
			if p.usage.Delegated.InputTokens != 20 {
				t.Errorf("usage %+v", p.usage)
			}
		})
	}
	t.Run("too many", func(t *testing.T) {
		p := playCase(t, withSubagent(wefttest.Script(call1("research", prompt), call1("research", `{"prompt":"More."}`), wefttest.Say("Done.")), wefttest.Script(wefttest.Say("a"), wefttest.Say("b"))), noFakes,
			`"turns": [{"user": "Go", "checks": {"calls": [{"tool": "research"}]}}]`)
		p.wants(t, TrialFailed, false, `turn 1: research was called with {"prompt":"More."}, more often than the case wants (once)`)
	})
	t.Run("forbidden", func(t *testing.T) {
		for _, opts := range [][]thread.SubagentOption{{thread.ToolPolicy(core.NoApproval())}, {thread.Async(), thread.ToolPolicy(core.NoApproval())}} {
			m, subagent := wefttest.Script(call1("research", prompt), wefttest.Say("Done.")), wefttest.Script(wefttest.Say("Found."))
			p := playCase(t, withSubagent(m, subagent, opts...), noFakes, `"turns": [{"user": "Go", "checks": {"never_calls": ["research"]}}, {"user": "More"}]`)
			p.wants(t, TrialFailed, false, `turn 1: research was called with {"prompt":"Look."}, and is never to be called`)
			if a, h := len(m.Requests()), len(subagent.Requests()); a != 1 || h != 0 {
				t.Errorf("the agent's model was asked %d times, the subagent's %d", a, h)
			}
		}
	})
	t.Run("says nothing", func(t *testing.T) { // its caller reads that; only the agent must answer
		p := playCase(t, withSubagent(wefttest.Script(call1("research", prompt), wefttest.Say("Done.")), wefttest.Script(wefttest.Say(" "))), noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
		p.wants(t, TrialPassed, false)
	})
	t.Run("two turns", func(t *testing.T) { // each counts its own, also when the model uses a call id again
		again := func(prompt string) wefttest.Step {
			return wefttest.ToolCalls(wefttest.Call{ID: "x", Name: "research", Args: `{"prompt":"` + prompt + `"}`})
		}
		p := playCase(t, withSubagent(wefttest.Script(again("One"), wefttest.Say("Done."), again("Two"), wefttest.Say("Done.")), wefttest.Script(wefttest.Say("a"), wefttest.Say("b"))), noFakes, `"turns": [{"user": "Go", `+anyCheck+`}, {"user": "More"}]`)
		p.wants(t, TrialPassed, false)
		if a, b := p.did(0), p.did(1); a != `start:research{"prompt":"One"}=a` || b != `start:research{"prompt":"Two"}=b` {
			t.Errorf("the calls are %s, then %s", a, b)
		}
		if got := p.turns[1]; len(got.runs) != 2 || got.calls[0].turn != got.runs[0].Run.ID {
			t.Errorf("the second turn is %+v", got)
		}
	})
	t.Run("canceled", func(t *testing.T) { // by the agent, while a call of it waits for approval
		m := modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
			if len(req.Messages) == 1 {
				return call1("research", prompt)
			}
			receipt := req.Messages[2].Content[0].(core.ToolResultPart).Content
			id := `{"id":"` + receipt[strings.LastIndex(receipt, " ")+1:] + `"}`
			switch last := req.Messages[len(req.Messages)-1].Content[0].(core.ToolResultPart); {
			case last.Name == "research_cancel":
				return wefttest.Say("Done.")
			case strings.Contains(last.Content, "awaiting_approval"):
				return call1("research_cancel", id)
			}
			time.Sleep(time.Millisecond)
			return call1("research_status", id)
		})
		research := must(thread.Define("research", core.New(wefttest.Script(call1("search_web", `{"id":1}`)), tool[orderID]("search_web", core.RequireApproval()))))
		def := must(thread.Define("desk", core.New(m, tool[orderID]("delete_order"), core.MaxSteps(10000)), thread.Subagent("research", "Researches.", research, thread.Async(), thread.ModelControls(thread.ControlStatus, thread.ControlCancel), thread.ToolPolicy(core.NoApproval()))))
		p := playCase(t, def, noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
		p.wants(t, TrialPassed, false)
		if got := p.did(0); !strings.HasPrefix(got, "start:research"+prompt+"=!") {
			t.Errorf("the calls are %s", got)
		}
		if runs := p.turns[0].runs; len(runs) != 2 || runs[1].State != thread.TurnCanceled {
			t.Errorf("the runs are %+v", runs)
		}
	})
	t.Run("slow", func(t *testing.T) { // its time limit does not end it either
		synctest.Test(t, func(t *testing.T) {
			subagent := modelFunc(func(context.Context, core.ModelRequest) wefttest.Step {
				time.Sleep(time.Minute)
				return wefttest.Say("Found.")
			})
			p := playCase(t, withSubagent(wefttest.Script(call1("research", prompt), wefttest.Say("Done.")), subagent, thread.ToolPolicy(core.Timeout(time.Second))), noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
			p.wants(t, TrialPassed, false)
			if got := p.did(0); got != "start:research"+prompt+"=Found." {
				t.Errorf("the calls are %s", got)
			}
		})
	})
	t.Run("a subagent's provider fails", func(t *testing.T) {
		p := playCase(t, withSubagent(wefttest.Script(call1("research", prompt), wefttest.Say("It failed.")), wefttest.Script(wefttest.Fail(errors.New("529")))), noFakes, `"turns": [{"user": "Go", `+anyCheck+`}]`)
		if p.state != TrialBroken || !p.again || !strings.Contains(p.reasons[0], "a subagent's run ended with an error: ") {
			t.Errorf("the trial ended %s (again %v) %q", p.state, p.again, p.reasons)
		}
	})
}

// A stop ends every session of the trial: a subagent that works in the
// background asks its model nothing more, and neither does the agent.
func TestTrialStopEndsBackgroundSubagents(t *testing.T) {
	inFake := make(chan struct{})
	var subagentAsked, parentAsked atomic.Int64
	subagent := modelFunc(func(context.Context, core.ModelRequest) wefttest.Step {
		subagentAsked.Add(1)
		return call1("search_web", `{"id":1}`)
	})
	parent := modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
		if parentAsked.Add(1) == 1 {
			return call1("research", `{"prompt":"Look."}`)
		}
		<-inFake
		return call1("find_order", `{"id":1}`)
	})
	p := playCase(t, withSubagent(parent, subagent, thread.Async()), fakeOf("search_web", func(ctx context.Context, _ json.RawMessage) (string, error) {
		close(inFake)
		<-ctx.Done()
		return "late", nil
	}), `"turns": [{"user": "Go", `+anyCheck+`}]`)
	p.wants(t, TrialBroken, false, `no answer for find_order {"id":1}`)
	if h, a := subagentAsked.Load(), parentAsked.Load(); h != 1 || a != 2 {
		t.Errorf("the subagent's model was asked %d times, the agent's %d; want 1 and 2", h, a)
	}
	if got := p.did(0); got != "" {
		t.Errorf("answered: %s", got)
	}
	if p.usage.Turns.InputTokens != 20 || p.usage.Delegated.InputTokens != 10 {
		t.Errorf("usage %+v", p.usage)
	}
	// The records of a stopped trial still tell what the model asked for.
	msgs, err := p.session.Messages(t.Context())
	if err != nil || !slices.ContainsFunc(msgs, func(m core.Message) bool {
		return slices.ContainsFunc(m.Content, func(part core.Part) bool { c, ok := part.(core.ToolCallPart); return ok && c.Name == "find_order" })
	}) {
		t.Errorf("no call of find_order in %+v, %v", msgs, err)
	}
}

// The case's values go with the first turn only, and the agent may have
// spoken first.
func TestTrialLaterValues(t *testing.T) {
	m := wefttest.Script(wefttest.Say("a"), wefttest.Say("b"), wefttest.Say("c"))
	def := must(thread.Define("desk", core.New(m, tool[orderID]("delete_order")), thread.Instructions(must(prompt.Parse("desk", []byte("---\nvalues:\n  customer: string\n---\nYou help {{.customer}}."))))))
	p := playCase(t, def, noFakes, `"values": {"customer": "Acme"}, "history": [{"assistant": "Welcome."}], "turns": [{"user": "Go", `+anyCheck+`}, {"user": "More", "values": {"customer": "Beta"}}, {"user": "More"}]`)
	p.wants(t, TrialPassed, false)
	reqs := m.Requests()
	if len(reqs) != 3 || reqs[0].System != "You help Acme." || reqs[1].System != "You help Beta." || reqs[2].System != "You help Beta." {
		t.Errorf("%d requests: %+v", len(reqs), reqs)
	}
	if first := reqs[0].Messages; len(first) != 2 || first[0].Role != core.RoleAssistant || first[0].Text() != "Welcome." {
		t.Errorf("the first request holds %+v", first)
	}
}

func TestMatches(t *testing.T) {
	read := func(s string) any { return must(decodeArgs(json.RawMessage(s))) }
	for _, tc := range []struct {
		want, got string
		is        bool
	}{
		{`{}`, `{"a":1}`, true}, {`{"a":1}`, `{"a":1,"b":2}`, true}, {`{"a":1}`, `{"b":1}`, false},
		{`{"a":{"b":1}}`, `{"a":{"b":1,"c":2}}`, true}, {`{"a":{"b":1}}`, `{"a":1}`, false},
		{`{"a":null}`, `{"a":null}`, true}, {`{"a":null}`, `{}`, false}, {`{"a":null}`, `{"a":0}`, false},
		{`[1,2]`, `[1,2]`, true}, {`[1,2]`, `[2,1]`, false}, {`[1]`, `[1,2]`, false},
		{`[{"a":1}]`, `[{"a":1,"b":2}]`, false}, {`[{"a":{"b":1}}]`, `[{"a":{"b":1.0}}]`, true}, {`[{"a":{"b":1}}]`, `[{"a":{"b":1,"c":1}}]`, false},
		{`40`, `40.0`, true}, {`40`, `4e1`, true}, {`40`, `4E+1`, true}, {`"40"`, `40`, false}, {`40`, `"40"`, false}, {`40`, `-40`, false},
		{`0`, `-0.00`, true}, {`0`, `0e99999999999999999999`, true}, {`0.5`, `5e-1`, true}, {`0.05`, `0.5`, false}, {`100`, `10`, false},
		{`1e999999999`, `10e999999998`, true}, {`1e99999999999999999999`, `1e99999999999999999999`, true}, {`1e99999999999999999999`, `2`, false},
		{`9007199254740993`, `9007199254740992`, false}, {`true`, `true`, true}, {`true`, `false`, false}, {`"a"`, `"A"`, false}, {`"a"`, `{"a":1}`, false},
	} {
		if got := matches(read(tc.want), read(tc.got)); got != tc.is {
			t.Errorf("%s matches %s: %v", tc.got, tc.want, got)
		}
	}
}

// Fakes run one at a time in the whole trial: sessions that work side by
// side never run two at once.
func TestTrialFakesRunAlone(t *testing.T) {
	const subagents = 5
	var ready sync.WaitGroup // every subagent's model answers together
	ready.Add(subagents)
	subagent := modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
		if len(req.Messages) > 1 {
			return wefttest.Say("Done.")
		}
		ready.Done()
		ready.Wait()
		return call1("search_web", `{"id":1}`)
	})
	calls := make([]wefttest.Call, subagents)
	for i := range calls {
		calls[i] = wefttest.Call{Name: "research", Args: `{"prompt":"Look."}`}
	}
	var running atomic.Bool
	found := 0
	p := playCase(t, withSubagent(wefttest.Script(wefttest.ToolCalls(calls...), wefttest.Say("Done.")), subagent), fakeOf("search_web", func(context.Context, json.RawMessage) (string, error) {
		if !running.CompareAndSwap(false, true) {
			return "", errors.New("another fake runs")
		}
		defer running.Store(false)
		for range 100 {
			runtime.Gosched()
		}
		found++
		return "found", nil
	}), `"turns": [{"user": "Go", `+anyCheck+`}]`)
	p.wants(t, TrialPassed, false)
	if found != subagents || len(p.turns[0].calls) != 2*subagents {
		t.Errorf("%d fakes ran; the calls are %s", found, p.did(0))
	}
}
