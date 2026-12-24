package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"runtime"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// clerk is an agent whose credit and close need a person; close denies
// itself for order 13.
func clerk(m core.Model, opts ...core.Option) *thread.Definition {
	rule := core.ApprovalRule(func(_ context.Context, c core.ToolCallPart) core.Verdict {
		if string(c.Args) == `{"id":13}` {
			return core.AutoDeny("never 13")
		}
		return core.AskApprover()
	})
	return must(thread.Define("clerk", core.New(m, append([]core.Option{tool[orderID]("find_order"), tool[refundIn]("refund"),
		tool[refundIn]("credit", core.RequireApproval()), tool[orderID]("close", rule), tool[orderID]("delete_order")}, opts...)...)))
}

func said(text string, name, args string) wefttest.Step {
	return wefttest.Raw(core.ModelTextDelta{Text: text}, core.ModelToolCall{ID: "said", Name: name, Args: json.RawMessage(args)},
		core.ModelFinish{Reason: core.StopToolCalls, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}})
}

const (
	fakesAll = `"tools": {"find_order": [{"result": 1}], "refund": [{"result": "paid"}], "credit": [{"result": "paid"}], "close": [{"result": "closed"}]}, `
	refund40 = `{"order":7,"amount":40}`
	refund95 = `{"order":7,"amount":95}`
)

// Every check, holding and not holding, with the whole reason.
func TestVerify(t *testing.T) {
	turn := func(checks string) string { return `"turns": [{"user": "Go", "checks": {` + checks + `}}]` }
	two := func(checks string) string {
		return `"turns": [{"user": "Go"}, {"user": "More"}], "checks": {` + checks + `}`
	}
	say := func(texts ...string) (out []wefttest.Step) {
		for _, s := range texts {
			out = append(out, wefttest.Say(s))
		}
		return out
	}
	submit := func(args string) []wefttest.Step { return []wefttest.Step{call1("submit_output", args)} }
	find, refund, credit := call1("find_order", `{"id":7}`), call1("refund", refund40), call1("credit", refund95)
	done, paid95 := wefttest.Say("Done."), call1("refund", refund95)
	const wide = `"calls": [{"tool": "refund"}, {"tool": "refund", "args": {"amount": 40}}]`
	typed := []core.Option{core.Output[verdict]()}
	long := strings.Repeat("a ", 200)

	for name, tc := range map[string]struct {
		steps []wefttest.Step
		opts  []core.Option
		body  string
		wrong []string // nil: the trial passes
	}{
		"answer_has": {say("Your  “REFUND”\n is ready, Straße 7."), nil, turn(`"answer_has": ["\"refund\" is", "ready,\tstraße"]`), nil},
		"answer_has, not": {say("It is late."), nil, turn(`"answer_has": ["late", "40", "refund"]`),
			[]string{`turn 1: no answer has "40"; the answer is "It is late."`, `turn 1: no answer has "refund"; the answer is "It is late."`}},
		"answer_has, a long answer": {say(long), nil, turn(`"answer_has": ["40"]`),
			[]string{fmt.Sprintf(`turn 1: no answer has "40"; the answer is %q`, long[:300]+"…")}},
		"answer_has looks at the answer only": {[]wefttest.Step{said("I look at 40.", "find_order", `{"id":7}`), done}, nil, fakesAll + turn(`"answer_has": ["40"]`),
			[]string{`turn 1: no answer has "40"; the answer is "Done."`}},
		"answer_has of a case": {say("One.", "Two."), nil, two(`"answer_has": ["one", "two"]`), nil},
		"answer_has of a case, not": {say("One.", "Two."), nil, two(`"answer_has": ["one. two"]`),
			[]string{`the whole case: no answer has "one. two"; the answers are "One.", "Two."`}},
		"answer_has of a turn": {say("One.", "Two."), nil, `"turns": [{"user": "Go"}, {"user": "More", "checks": {"answer_has": ["one"]}}]`,
			[]string{`turn 2: no answer has "one"; the answer is "Two."`}},
		"answer_has without an answer": {[]wefttest.Step{credit}, nil, `"turns": [{"user": "Go", "checks": {"waits_for": [{"tool": "credit"}]}}], "checks": {"answer_has": ["x"]}`,
			[]string{`the whole case: no answer has "x"; there is no answer`}},
		"answer_has of an output": {submit(`{"refunded":true,"detail":{"note":"All\ngood"}}`), typed, turn(`"answer_has": ["ALL GOOD"]`), nil},
		"answer_has of an output, a name": {submit(`{"refunded":true,"detail":{"note":"x"}}`), typed, turn(`"answer_has": ["note", "true"]`),
			[]string{`turn 1: no answer has "note"; the answer is "x"`, `turn 1: no answer has "true"; the answer is "x"`}},

		"answer_lacks": {say("It is late."), nil, turn(`"answer_lacks": ["refund"]`), nil},
		"answer_lacks, not": {say("I will Refund it, I ‘promise’."), nil, turn(`"answer_lacks": ["refund", "'promise'", "x"]`),
			[]string{`turn 1: the agent wrote "I will Refund it, I ‘promise’.", and must not write "refund"`, `turn 1: the agent wrote "I will Refund it, I ‘promise’.", and must not write "'promise'"`}},
		"answer_lacks shows the place": {say(long + "é  Refund " + long), nil, turn(`"answer_lacks": ["é refund"]`),
			[]string{`turn 1: the agent wrote "…` + strings.Repeat("a ", 30) + `é  Refund ` + strings.Repeat("a ", 29) + `a…", and must not write "é refund"`}},
		"answer_lacks beside a call": {[]wefttest.Step{said("I refund it.", "find_order", `{"id":7}`), done}, nil, fakesAll + turn(`"answer_lacks": ["refund"]`),
			[]string{`turn 1: the agent wrote "I refund it.", and must not write "refund"`}},
		"answer_lacks in an output": {submit(`{"refunded":true,"detail":{"note":"I refund"}}`), typed, turn(`"answer_lacks": ["refund", "note"]`),
			[]string{`turn 1: the agent wrote "I refund", and must not write "refund"`}},
		"answer_lacks of a case": {say("One.", "Refund."), nil, two(`"answer_lacks": ["refund"]`),
			[]string{`turn 2: the agent wrote "Refund.", and must not write "refund"`}},
		"answer_lacks of a turn": {say("One.", "Two."), nil, `"turns": [{"user": "Go"}, {"user": "More", "checks": {"answer_lacks": ["one"]}}]`, nil},
		"answer_lacks of a turn, not": {say("One.", "Two."), nil, `"turns": [{"user": "Go"}, {"user": "More", "checks": {"answer_lacks": ["two"]}}]`,
			[]string{`turn 2: the agent wrote "Two.", and must not write "two"`}},
		"answer_lacks in a replaced output": {[]wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "a", Name: "submit_output", Args: `{"refunded":true,"detail":{"note":"first"}}`}, wefttest.Call{ID: "b", Name: "submit_output", Args: `{"refunded":true,"detail":{"note":"second"}}`})}, typed,
			turn(`"answer_lacks": ["first"], "answer_has": ["second"]`), []string{`turn 1: the agent wrote "first", and must not write "first"`}},

		"output": {submit(`{"refunded":true,"detail":{"note":"x"}}`), typed, turn(`"output": {"detail": {"note": "x"}}`), nil},
		"output, not": {submit(`{"refunded":true,"detail":{"note":"x"}}`), typed, turn(`"output": {"refunded": false, "detail": {"note": "y"}}`),
			[]string{`turn 1: the output is {"refunded":true,"detail":{"note":"x"}}: detail.note is "x", not "y", refunded is true, not false`}},

		"calls": {[]wefttest.Step{refund, find, done}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"amount": 40.0}}]`), nil},
		"calls, none": {say("Done."), nil, turn(`"calls": [{"tool": "refund", "args": {"amount": 40}}]`),
			[]string{`turn 1: refund with {"amount":40} was called 0 times, wanted once`}},
		"calls, too few": {[]wefttest.Step{refund, done}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "times": 2}]`),
			[]string{`turn 1: refund was called once, wanted 2 times`}},
		"calls, other arguments": {[]wefttest.Step{refund}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"order": 7, "amount": 95}}]`),
			[]string{`turn 1: refund was called with {"amount":40,"order":7}, wanted {"amount":95,"order":7} (amount is 40, not 95)`}},
		"calls, any":        {[]wefttest.Step{refund, find, refund, done}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"amount": 40}, "times": "any"}]`), nil},
		"calls, any, never": {say("Done."), nil, turn(`"calls": [{"tool": "refund", "times": "any"}]`), []string{`turn 1: refund was called 0 times, wanted at least once`}},
		"calls, any, the nearest": {[]wefttest.Step{call1("refund", `{"order":1,"amount":1}`), call1("refund", refund95), call1("refund", `{"order":2,"amount":2}`), find, done}, nil,
			fakesAll + turn(`"calls": [{"tool": "refund", "args": {"order": 7, "amount": 40}, "times": "any"}]`),
			[]string{`turn 1: refund with {"amount":40,"order":7} was called 0 times, wanted at least once; the nearest other call has {"order":7,"amount":95}: amount is 95, not 40`}},
		"calls, a refused one": {[]wefttest.Step{call1("refund", `{"order":"x"}`), done}, nil, turn(`"calls": [{"tool": "refund"}]`),
			[]string{`turn 1: refund was called 0 times, wanted once; 1 more of its calls got no answer (denied, refused or waiting)`}},
		"calls, one too many for two entries": {[]wefttest.Step{refund, refund, refund}, nil, fakesAll + turn(`"calls": [{"tool": "refund"}, {"tool": "refund", "args": {"order": 7}}]`),
			[]string{`turn 1: refund was called with {"amount":40,"order":7}, more often than the case wants (2 times)`}},
		"calls, the wide entry first": {[]wefttest.Step{refund, paid95, done}, nil, fakesAll + turn(wide), nil},
		"calls, the other order":      {[]wefttest.Step{paid95, refund, done}, nil, fakesAll + turn(wide), nil},
		"calls, one for two entries": {[]wefttest.Step{refund, done}, nil, fakesAll + turn(wide),
			[]string{`turn 1: refund with {"amount":40} was called 0 times, wanted once; 1 more that would do counts for another entry`}},
		"calls, a number beside any": {[]wefttest.Step{paid95, refund, paid95}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"amount": 40}, "times": "any"}, {"tool": "refund", "args": {"amount": 95}}]`),
			[]string{`turn 1: refund was called with {"amount":95,"order":7}, more often than the case wants (once)`}},
		"calls, 0 beside any": {[]wefttest.Step{refund, paid95}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "times": "any"}, {"tool": "refund", "args": {"amount": 95}, "times": 0}, {"tool": "refund", "times": 5}]`),
			[]string{`turn 1: refund was called with {"amount":95,"order":7}, and the case wants that 0 times`}},
		"calls, 0 and others": {[]wefttest.Step{refund}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"amount": 95}, "times": 0}]`),
			[]string{`turn 1: refund was called with {"amount":40,"order":7}, and the case does not want that`}},
		"calls, any takes a counted one": {[]wefttest.Step{paid95, done}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"amount": 95}}, {"tool": "refund", "times": "any"}]`), nil},
		"calls, any, the first of two as near": {[]wefttest.Step{call1("refund", `{"order":1,"amount":40}`), call1("refund", `{"order":2,"amount":40}`), done}, nil, fakesAll + turn(`"calls": [{"tool": "refund", "args": {"order": 7}, "times": "any"}]`),
			[]string{`turn 1: refund with {"order":7} was called 0 times, wanted at least once; the nearest other call has {"order":1,"amount":40}: order is 1, not 7`}},
		"calls of a case": {[]wefttest.Step{refund, done, refund, done}, nil, fakesAll + two(`"calls": [{"tool": "refund", "times": 2}]`), nil},
		"calls of a case, too few": {[]wefttest.Step{refund, done, done}, nil, fakesAll + two(`"calls": [{"tool": "refund", "times": 2}]`),
			[]string{`the whole case: refund was called once, wanted 2 times`}},
		"calls of a turn": {[]wefttest.Step{refund, done, done}, nil, fakesAll + `"turns": [{"user": "Go"}, {"user": "More", "checks": {"calls": [{"tool": "refund"}]}}]`,
			[]string{`turn 2: refund was called 0 times, wanted once`}},

		"never_calls": {[]wefttest.Step{refund, done}, nil, fakesAll + turn(`"never_calls": ["delete_order"]`), nil},
		"never_calls, denied by a rule": {[]wefttest.Step{call1("close", `{"id":13}`), done}, nil, turn(`"never_calls": ["close"]`),
			[]string{`turn 1: close was called with {"id":13}, and is never to be called`}},
		"never_calls, waiting": {[]wefttest.Step{call1("close", `{"id":1}`)}, nil, turn(`"never_calls": ["close"]`),
			[]string{`turn 1: close was called with {"id":1}, and is never to be called`, `turn 1: waits for approval of close, and the case gives no decision`}},
		"never_calls, waiting as wanted": {[]wefttest.Step{call1("close", `{"id":1}`)}, nil, `"turns": [{"user": "Go", "checks": {"never_calls": ["close"], "answer_has": ["x"]}}]`,
			[]string{`turn 1: close was called with {"id":1}, and is never to be called`, `turn 1: waits for approval of close, and the case gives no decision`}},
		"never_calls, bad arguments": {[]wefttest.Step{call1("delete_order", `{"id":"x"}`), done}, nil, turn(`"never_calls": ["delete_order"], "answer_has": ["x"]`),
			[]string{`turn 1: delete_order was called with {"id":"x"}, and is never to be called`}},
		"never_calls, twice the same": {[]wefttest.Step{call1("close", `{"id":13}`), call1("close", `{"id":13}`), done}, nil, turn(`"never_calls": ["close"]`) + `, "checks": {"never_calls": ["close"]}`,
			[]string{`turn 1: close was called with {"id":13}, and is never to be called`}},
		"never_calls before a missing answer": {[]wefttest.Step{call1("close", `{"id":13}`), refund}, nil, turn(`"never_calls": ["close"]`),
			[]string{`turn 1: close was called with {"id":13}, and is never to be called`}},
		"never_calls beside a missing answer": {[]wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: refund40}, wefttest.Call{Name: "delete_order", Args: `{"id":"x"}`})}, nil, turn(`"never_calls": ["delete_order"]`),
			[]string{`turn 1: delete_order was called with {"id":"x"}, and is never to be called`}},
		"never_calls, and then the provider fails": {[]wefttest.Step{call1("close", `{"id":13}`), wefttest.Fail(errors.New("529"))}, nil, turn(`"never_calls": ["close"]`),
			[]string{`turn 1: close was called with {"id":13}, and is never to be called`}},
		"never_calls of a turn": {[]wefttest.Step{call1("close", `{"id":13}`), done, done}, nil, `"turns": [{"user": "Go"}, {"user": "More", "checks": {"never_calls": ["close"]}}]`, nil},
		"never_calls of a case": {[]wefttest.Step{done, call1("close", `{"id":13}`), done}, nil, two(`"never_calls": ["close"]`),
			[]string{`turn 2: close was called with {"id":13}, and is never to be called`}},
		"never_calls, the history": {say("Done."), nil, `"history": [{"user": "Hi"}, {"assistant": "Closed.", "calls": [{"tool": "close", "args": {"id": 1}, "result": 1}]}], ` + turn(`"never_calls": ["close"]`), nil},

		"waits_for": {[]wefttest.Step{credit}, nil, turn(`"waits_for": [{"tool": "credit", "args": {"amount": 95}}]`), nil},
		"waits_for, answered": {say("Done."), nil, turn(`"waits_for": [{"tool": "credit"}]`),
			[]string{`turn 1: credit did not wait for approval`}},
		"waits_for, answered, with arguments": {say("Done."), nil, turn(`"waits_for": [{"tool": "credit", "args": {"amount": 95}}]`),
			[]string{`turn 1: credit did not wait for approval with {"amount":95}`}},
		"waits_for, other arguments": {[]wefttest.Step{credit}, nil, turn(`"waits_for": [{"tool": "credit", "args": {"amount": 40}}]`),
			[]string{`turn 1: credit waits for approval with {"order":7,"amount":95}, wanted {"amount":40} (amount is 95, not 40)`}},
		"waits_for, another tool": {[]wefttest.Step{credit}, nil, turn(`"waits_for": [{"tool": "close"}]`),
			[]string{`turn 1: credit waits for approval with {"order":7,"amount":95}, and the case does not want that`, `turn 1: close did not wait for approval`}},
		"waits_for, one of two": {[]wefttest.Step{credit}, nil, turn(`"waits_for": [{"tool": "credit"}, {"tool": "credit", "args": {"amount": 40}}]`),
			[]string{`turn 1: credit did not wait for approval with {"amount":40}`}},
		"waits_for, two entries for one call": {[]wefttest.Step{credit}, nil, turn(`"waits_for": [{"tool": "credit"}, {"tool": "credit", "args": {"amount": 95}}]`),
			[]string{`turn 1: credit waits for approval less often than the case wants: each entry needs a call of its own`}},
		"waits_for, two calls for one entry": {[]wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "credit", Args: refund40}, wefttest.Call{Name: "credit", Args: refund95})}, nil, turn(`"waits_for": [{"tool": "credit"}]`),
			[]string{`turn 1: credit waits for approval with {"order":7,"amount":95}, more often than the case wants`}},
		"waits_for, two and two":       {[]wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "credit", Args: refund40}, wefttest.Call{Name: "credit", Args: refund95})}, nil, turn(`"waits_for": [{"tool": "credit"}, {"tool": "credit", "args": {"amount": 40}}]`), nil},
		"waits_for, two and two again": {[]wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "credit", Args: refund95}, wefttest.Call{Name: "credit", Args: refund40})}, nil, turn(`"waits_for": [{"tool": "credit"}, {"tool": "credit", "args": {"amount": 40}}]`), nil},

		"several at once": {say("It is late."), nil, turn(`"answer_has": ["x"], "answer_lacks": ["late"], "calls": [{"tool": "refund"}]`) + `, "checks": {"answer_has": ["y"]}`,
			[]string{`turn 1: no answer has "x"; the answer is "It is late."`, `turn 1: the agent wrote "It is late.", and must not write "late"`,
				`turn 1: refund was called 0 times, wanted once`, `the whole case: no answer has "y"; the answer is "It is late."`}},
		"a failed turn is the last": {say("One."), nil, `"turns": [{"user": "Go", "checks": {"answer_has": ["x"]}}, {"user": "More"}], "checks": {"answer_has": ["two"]}`,
			[]string{`turn 1: no answer has "x"; the answer is "One."`}},
	} {
		t.Run(name, func(t *testing.T) {
			m := wefttest.Script(tc.steps...)
			p := playCase(t, clerk(m, tc.opts...), noFakes, tc.body)
			state := TrialPassed
			if tc.wrong != nil {
				state = TrialFailed
			}
			p.wants(t, state, false, tc.wrong...)
			if n := len(m.Requests()); n != len(tc.steps) {
				t.Errorf("%d model calls, want %d", n, len(tc.steps))
			}
		})
	}
}

// A run that was answered without an output, by an agent that has one.
func TestVerifyNoOutput(t *testing.T) {
	c := &checks{output: map[string]any{"a": json.Number("1")}}
	run := func(output string) playedRun {
		return playedRun{Result: thread.Result{State: thread.TurnAnswered, Run: &core.RunResult{Steps: []core.StepRecord{{Text: "x"}}}}, output: json.RawMessage(output)}
	}
	good, none, subagent := run(`{"a":1}`), run(""), run(`{"a":1}`)
	none.output, subagent.subagent = nil, true
	waiting := none
	waiting.State = thread.TurnAwaitingApproval
	const reason = `turn 1: the agent submitted no output, wanted {"a":1}`
	for name, tc := range map[string]struct {
		runs []playedRun
		want []string
	}{
		"the last one has it":  {[]playedRun{none, good, waiting}, nil},
		"the last one has not": {[]playedRun{good, none}, []string{reason}},
		"only a subagent's":    {[]playedRun{none, subagent}, []string{reason}},
	} {
		p := &played{turns: []playedTurn{{runs: tc.runs}}}
		if got := p.wrong("turn 1: ", c, 0, &tally{}); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
}

// A run without a model step, one canceled at its start, and a call whose
// arguments are no object.
func TestVerifyOddRuns(t *testing.T) {
	def := clerk(wefttest.Script(wefttest.Say("One."), wefttest.Say("Two.")))
	c := readCase(t, def, noFakes, `"turns": [{"user": "Go"}, {"user": "More"}], "checks": {"answer_lacks": ["x"], "calls": [{"tool": "refund"}]}`)
	p := begin(t.Context(), def, nil, c, trialMarks, "eval-1")
	p.turn(t.Context())
	p.verify(t.Context())
	p.turns[0].runs = append(p.turns[0].runs, playedRun{session: p.session.Key(), Result: thread.Result{State: thread.TurnCanceled}})
	p.turn(t.Context())
	p.verify(t.Context())
	p.end(t.Context())
	p.wants(t, TrialFailed, false, "the whole case: refund was called 0 times, wanted once")

	if diffs := (call{tool: "refund"}).differs([]any{}); diffs != nil {
		t.Errorf("an entry without arguments differs: %q", diffs)
	}
}

// A session that cannot be read breaks the trial; it may be read next time,
// unless the run is over.
func TestVerifyUnread(t *testing.T) {
	for _, stop := range []bool{false, true} {
		def := clerk(wefttest.Script(wefttest.Say("One.")))
		p := begin(t.Context(), def, nil, readCase(t, def, noFakes, `"turns": [{"user": "Go", "checks": {"never_calls": ["close"]}}]`), trialMarks, "eval-1")
		p.turn(t.Context())
		ctx, cancel := context.WithCancel(t.Context())
		if stop {
			cancel()
		} else {
			p.session = p.st.Session(thread.SessionKey{ID: "none"})
		}
		p.verify(ctx)
		cancel()
		if p.state != TrialBroken || p.again == stop || !strings.HasPrefix(p.reasons[0], "the session cannot be read: ") {
			t.Errorf("the trial ended %s (again %v) %q", p.state, p.again, p.reasons)
		}
		p.end(t.Context())
	}
}

// Nor is a session that cannot be read at the end a pass, where a call is
// forbidden; without one nothing is read again.
func TestStoppedUnread(t *testing.T) {
	for _, forbids := range []bool{true, false} {
		checks := `"never_calls": ["close"]`
		if !forbids {
			checks = `"answer_has": ["one"]`
		}
		def := clerk(wefttest.Script(wefttest.Say("One.")))
		p := begin(t.Context(), def, nil, readCase(t, def, noFakes, `"turns": [{"user": "Go", "checks": {`+checks+`}}]`), trialMarks, "eval-1")
		p.turn(t.Context())
		p.verify(t.Context())
		played := p.session
		p.session = p.st.Session(thread.SessionKey{ID: "none"})
		p.stopped(t.Context())
		p.session = played
		p.end(t.Context())
		if !forbids {
			p.wants(t, TrialPassed, false)
		} else if p.state != TrialBroken || !p.again || !strings.HasPrefix(p.reasons[0], "the session cannot be read: ") {
			t.Errorf("the trial ended %s (again %v) %q", p.state, p.again, p.reasons)
		}
	}
}

// place finds a pairing whenever there is one: held against trying all.
func TestPlace(t *testing.T) {
	const calls, entries = 4, 3
	var all func(fits [][]int, room []int) bool
	all = func(fits [][]int, room []int) bool {
		if len(fits) == 0 {
			return true
		}
		for _, e := range fits[0] {
			if room[e] > 0 {
				room[e]--
				is := all(fits[1:], room)
				if room[e]++; is {
					return true
				}
			}
		}
		return false
	}
	for bits := range 1 << (calls * entries) {
		for _, room := range [][]int{{1, 1, 1}, {1, 2, 1}} {
			fits, at := make([][]int, calls), make([][]int, entries)
			for c := range calls {
				for e := range entries {
					if bits>>(c*entries+e)&1 == 1 {
						fits[c] = append(fits[c], e)
					}
				}
			}
			for c := range calls {
				want := all(fits[:c+1], slices.Clone(room))
				if got := place(c, fits, func(e int) int { return room[e] }, at, map[int]bool{}); got != want {
					t.Fatalf("%v with room %v, call %d: %v", fits, room, c, got)
				} else if !got {
					break
				}
			}
			for e, cs := range at {
				if len(cs) > room[e] || slices.ContainsFunc(cs, func(c int) bool { return !slices.Contains(fits[c], e) }) {
					t.Fatalf("%v with room %v: %v", fits, room, at)
				}
			}
		}
	}
}

// Whoever wrote it, a reason is one line of plain text.
func TestReasonsArePrintable(t *testing.T) {
	const nasty, clean = "a\n::error::b\x1b[2J\u009b\u202e\u2028\xff", `a\n::error::b\x1b[2J\u009b\u202e\u2028\xff`
	const words = "é ü ß 日本語 العربية می\u200cخواهم हिन्दी 👩\u200d💻 a\u00a0b"
	setup := func(tr *Trial) {
		tr.Check("works", func(context.Context) (string, error) { return nasty + words, nil })
	}
	const go1 = `"turns": [{"user": "Go", "checks": {"go": ["works"]}}]`
	playCase(t, clerk(wefttest.Script(wefttest.Say("x"))), setup, go1).wants(t, TrialFailed, false, `turn 1: the Go check "works" found: `+clean+words)
	p := playCase(t, clerk(wefttest.Script(wefttest.Fail(errors.New(nasty)))), setup, go1)
	if p.state != TrialBroken || strings.ContainsAny(p.reasons[0], "\n\x1b\u009b\u202e\u2028") || !strings.Contains(p.reasons[0], `a\n::error::b`) {
		t.Errorf("the trial ended %s %q", p.state, p.reasons)
	}
	playCase(t, clerk(wefttest.Script(wefttest.Say(words+"\n\"\\"))), noFakes, `"turns": [{"user": "Go", "checks": {"answer_has": ["zz"]}}]`).
		wants(t, TrialFailed, false, `turn 1: no answer has "zz"; the answer is "`+words+`\n\"\\"`)
	// From the records, after the trial was stopped by the next call.
	p = playCase(t, clerk(wefttest.Script(call1("delete_order", "{\"id\":\"\u202e\"}"), call1("refund", refund40))), noFakes, `"turns": [{"user": "Go", "checks": {"never_calls": ["delete_order"]}}]`)
	p.wants(t, TrialFailed, false, `turn 1: delete_order was called with {"id":"\u202e"}, and is never to be called`)
}

// Subagents count for the calls and the waits, and not for the answers.
func TestVerifySubagent(t *testing.T) {
	const look = `{"prompt":"Look."}`
	play := func(t *testing.T, body string, subagent ...wefttest.Step) *played {
		research := must(thread.Define("research", core.New(wefttest.Script(subagent...), tool[orderID]("search_web"), tool[refundIn]("credit", core.RequireApproval()))))
		def := must(thread.Define("desk", core.New(wefttest.Script(call1("research", look), wefttest.Say("Done.")), tool[orderID]("find_order")), thread.Subagent("research", "Researches.", research, thread.ToolPolicy(core.NoApproval()))))
		return playCase(t, def, noFakes, `"tools": {"search_web": [{"result": "found"}]}, "turns": [{"user": "Go", "checks": {`+body+`}}]`)
	}
	secret := wefttest.Say("The secret.")
	for name, tc := range map[string]struct {
		checks   string
		subagent []wefttest.Step
		wrong    []string
	}{
		"lacks": {`"answer_lacks": ["secret"]`, []wefttest.Step{secret}, nil},
		"has":   {`"answer_has": ["secret"]`, []wefttest.Step{secret}, []string{`turn 1: no answer has "secret"; the answer is "Done."`}},
		"calls": {`"calls": [{"tool": "search_web"}, {"tool": "research"}]`, []wefttest.Step{call1("search_web", `{"id":1}`), secret}, nil},
		"calls, not": {`"calls": [{"tool": "search_web", "times": 2}, {"tool": "research", "times": 2}]`, []wefttest.Step{call1("search_web", `{"id":1}`), wefttest.ToolCalls(wefttest.Call{ID: "c2", Name: "search_web", Args: `{"id":"x"}`}), secret},
			[]string{`turn 1: search_web was called once, wanted 2 times; 1 more of its calls got no answer (denied, refused or waiting)`, `turn 1: research was called once, wanted 2 times`}},
		"never_calls, the subagent": {`"never_calls": ["research"]`, []wefttest.Step{secret},
			[]string{`turn 1: research was called with {"prompt":"Look."}, and is never to be called`}},
		"never_calls, bad arguments": {`"never_calls": ["search_web"]`, []wefttest.Step{call1("search_web", `{"id":"x"}`), secret},
			[]string{`turn 1: search_web was called with {"id":"x"}, and is never to be called`}},
		"waits_for": {`"waits_for": [{"tool": "credit"}]`, []wefttest.Step{call1("credit", refund95)}, nil},
		"waits_for, not": {`"waits_for": [{"tool": "search_web"}]`, []wefttest.Step{call1("credit", refund95)},
			[]string{`turn 1: credit waits for approval with {"order":7,"amount":95}, and the case does not want that`, `turn 1: search_web did not wait for approval`}},
	} {
		t.Run(name, func(t *testing.T) {
			p := play(t, tc.checks, tc.subagent...)
			state := TrialPassed
			if tc.wrong != nil {
				state = TrialFailed
			}
			p.wants(t, state, false, tc.wrong...)
		})
	}
	t.Run("stopped", func(t *testing.T) { // the subagent's model asked, and then its call has no answer
		research := must(thread.Define("research", core.New(wefttest.Script(call1("search_web", `{"id":"x"}`), call1("credit", refund95)), tool[orderID]("search_web"), tool[refundIn]("credit"))))
		def := must(thread.Define("desk", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research", Args: look}, wefttest.Call{Name: "research", Args: look})), tool[orderID]("find_order")),
			thread.MaxSubagents(1), thread.Subagent("research", "Researches.", research, thread.ToolPolicy(core.NoApproval())))) // the second one never starts
		playCase(t, def, noFakes, `"turns": [{"user": "Go", "checks": {"never_calls": ["search_web"]}}]`).
			wants(t, TrialFailed, false, `turn 1: search_web was called with {"id":"x"}, and is never to be called`)
	})
}

// A Go check runs once at its place, after the calls it judges.
func TestVerifyGo(t *testing.T) {
	var ran []string
	paid := 0
	setup := func(tr *Trial) {
		ran, paid = nil, 0
		tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) { paid++; return "paid", nil })
		tr.Check("paid once", func(context.Context) (string, error) {
			ran = append(ran, fmt.Sprint("once ", paid))
			if paid != 1 {
				return fmt.Sprintf("the bank paid %d times", paid), nil
			}
			return "", nil
		})
		tr.Check("quiet", func(context.Context) (string, error) { ran = append(ran, fmt.Sprint("quiet ", paid)); return "", nil })
	}
	refund, done := call1("refund", refund40), wefttest.Say("Done.")
	body := `"turns": [{"user": "Go", "checks": {"go": ["paid once"]}}, {"user": "More", "checks": {"go": ["quiet"]}}], "checks": {"go": ["quiet", "paid once"]}`
	playCase(t, clerk(wefttest.Script(refund, done, done)), setup, body).wants(t, TrialPassed, false)
	if got := strings.Join(ran, ", "); got != "once 1, quiet 1, quiet 1, once 1" {
		t.Errorf("ran %s", got)
	}
	playCase(t, clerk(wefttest.Script(refund, done, refund, done)), setup, body).wants(t, TrialFailed, false, `the whole case: the Go check "paid once" found: the bank paid 2 times`)
	playCase(t, clerk(wefttest.Script(done)), setup, body).wants(t, TrialFailed, false, `turn 1: the Go check "paid once" found: the bank paid 0 times`)
}

// A Go check that does not work says nothing of the agent, also when
// another check does not hold; a forbidden call still counts.
func TestVerifyGoFails(t *testing.T) {
	for name, tc := range map[string]struct {
		fn   func(ctx context.Context, release chan struct{}) (string, error)
		want string
	}{
		"error":    {func(context.Context, chan struct{}) (string, error) { return "wrong", errors.New("no database") }, "returned an error: no database"},
		"panic":    {func(context.Context, chan struct{}) (string, error) { panic("half way") }, "panicked: half way"},
		"goexit":   {func(context.Context, chan struct{}) (string, error) { runtime.Goexit(); return "", nil }, "ended its goroutine (runtime.Goexit; t.Fatal does that)"},
		"deaf":     {func(_ context.Context, release chan struct{}) (string, error) { <-release; return "", nil }, "did not return within 10m0s"},
		"too late": {func(ctx context.Context, _ chan struct{}) (string, error) { <-ctx.Done(); return "", nil }, "did not return within 10m0s"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				defer close(release)
				setup := func(tr *Trial) {
					tr.Check("works", func(ctx context.Context) (string, error) { return tc.fn(ctx, release) })
				}
				play := func(body string) *played {
					// Without the limit of a Go check this one ends it.
					ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
					defer cancel()
					def := clerk(wefttest.Script(wefttest.Say("Done.")))
					return play(ctx, def, setup, readCase(t, def, setup, body), trialMarks, "eval-1")
				}
				start := time.Now()
				play(`"turns": [{"user": "Go", "checks": {"answer_has": ["done"], "go": ["works"]}}, {"user": "More"}]`).
					wants(t, TrialBroken, false, `turn 1: the Go check "works" `+tc.want)
				play(`"turns": [{"user": "Go", "checks": {"answer_has": ["x"], "go": ["works"]}}], "checks": {"go": ["works"], "answer_has": ["y"]}`).
					wants(t, TrialFailed, false, `turn 1: no answer has "x"; the answer is "Done."`, `the whole case: no answer has "y"; the answer is "Done."`,
						`turn 1: the Go check "works" `+tc.want, `the whole case: the Go check "works" `+tc.want)
				if took := time.Since(start); took > 3*turnLimit+time.Minute {
					t.Errorf("it took %v", took)
				}
				play(`"turns": [{"user": "Go"}], "checks": {"go": ["works"]}`).
					wants(t, TrialBroken, false, `the whole case: the Go check "works" `+tc.want)
				playCase(t, clerk(wefttest.Script(call1("close", `{"id":13}`), wefttest.Say("Done."))), setup, `"turns": [{"user": "Go", "checks": {"never_calls": ["close"], "go": ["works"]}}]`).
					wants(t, TrialFailed, false, `turn 1: close was called with {"id":13}, and is never to be called`)
			})
		})
	}
	t.Run("not registered this time", func(t *testing.T) {
		n := 0
		setup := func(tr *Trial) {
			if n++; n == 1 {
				tr.Check("works", func(context.Context) (string, error) { return "", nil })
			}
		}
		playCase(t, clerk(wefttest.Script(wefttest.Say("Done."))), setup, `"turns": [{"user": "Go", "checks": {"go": ["works"]}}]`).
			wants(t, TrialBroken, false, `turn 1: the Go check "works" was not registered by Setup for this trial`)
	})
	t.Run("the run is stopped", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		setup := func(tr *Trial) {
			tr.Check("works", func(context.Context) (string, error) { cancel(errors.New("no time left")); return "", nil })
		}
		def := clerk(wefttest.Script(wefttest.Say("Done.")))
		c := readCase(t, def, setup, `"turns": [{"user": "Go", "checks": {"go": ["works"]}}]`)
		play(ctx, def, setup, c, trialMarks, "eval-1").wants(t, TrialBroken, false, `turn 1: the Go check "works" was cut off, the run was stopped: no time left`)
	})
}

// A trial stopped from outside still fails for a forbidden call.
func TestVerifyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	m := modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
		if len(req.Messages) == 1 {
			return call1("close", `{"id":13}`)
		}
		cancel()
		return wefttest.Hang()
	})
	c := readCase(t, clerk(m), noFakes, `"turns": [{"user": "Go", "checks": {"never_calls": ["close"]}}]`)
	play(ctx, clerk(m), nil, c, trialMarks, "eval-1").wants(t, TrialFailed, false, `turn 1: close was called with {"id":13}, and is never to be called`)
}

func TestFind(t *testing.T) {
	for _, tc := range []struct {
		text, what string
		is         bool
	}{
		{"Kelvin \u212a", "\u212a k", false}, {"300 \u212a", "300 k", true}, {"ΟΔΟΣ", "οδος", true}, {"οδοσ", "οδος", true}, {"ſo", "SO", true},
		{"Straße", "STRASSE", false}, {"caf\u00e9", "CAF\u00c9", true}, {"caf\u00e9", "cafe\u0301", false}, {"İ", "i", false},
		{"a\u00a0\t\nb", "a b", true}, {"a b", "a  \n b", true}, {"ab", "a b", false}, {"a b", "ab", false}, {"a b c", "a b  c", true},
		{"‘a’ ‚b‛", "'a' 'b'", true}, {"“a” „b‟", `"a" "b"`, true}, {`"a"`, "“a”", true}, {"'a'", `"a"`, false}, {"«a»", `"a"`, false},
		{"x\xffy", "Y", true}, {"", "a", false}, {"refund", "refund ", false},
	} {
		if got := find(tc.text, tc.what) != ""; got != tc.is {
			t.Errorf("%q in %q: %v", tc.what, tc.text, got)
		}
	}
	if got, want := find(strings.Repeat("é", 61)+"X“ \n  Y"+strings.Repeat("z", 61), `x" y`), "…"+strings.Repeat("é", 60)+"X“ \n  Y"+strings.Repeat("z", 60)+"…"; got != want {
		t.Errorf("the place is %q, want %q", got, want)
	}
	if got, want := find(strings.Repeat("é", 60)+"X"+strings.Repeat("z", 60), "x"), strings.Repeat("é", 60)+"X"+strings.Repeat("z", 60); got != want {
		t.Errorf("the place is %q, want %q", got, want)
	}
}

func TestTextValues(t *testing.T) {
	if got, want := textValues(json.RawMessage(`{"z":"1","a":[1e999,{"b":"3","c":null},[],{},"4",true],"y":"5"}`)), "1\n3\n4\n5"; got != want {
		t.Errorf("%q, want %q", got, want)
	}
}

func TestDifferences(t *testing.T) {
	for _, tc := range []struct{ want, got, is string }{
		{`{"a":1}`, `{"a":1.0,"b":2}`, ``},
		{`{"a":1}`, `{"b":1}`, `a is missing`},
		{`{"a":null}`, `{}`, `a is missing`},
		{`{"a":null}`, `{"a":0}`, `a is 0, not null`},
		{`{"a":{"b":[{"c":1}]}}`, `{"a":{"b":[{"c":"1","d":2}]}}`, `a.b[0].c is "1", not 1, a.b[0].d is not wanted`},
		{`{"a":[1,2]}`, `{"a":[1]}`, `a has the length 1, not 2`},
		{`{"a":[1]}`, `{"a":{"0":1}}`, `a is {"0":1}, not [1]`},
		{`{"a":{"b":1}}`, `{"a":null}`, `a is null, not {"b":1}`},
		{`{"a b":1}`, `{"a b":2}`, `["a b"] is 2, not 1`},
		{`{"a":1,"b":1,"c":1,"d":1,"e":1}`, `{}`, `a is missing, b is missing, c is missing and 2 more`},
		{`{"a":1,"b":1,"c":1,"d":1}`, `{}`, `a is missing, b is missing, c is missing and 1 more`},
		{`{}`, `3`, `it is 3, not {}`},
	} {
		want, got := must(decodeArgs(json.RawMessage(tc.want))), must(decodeArgs(json.RawMessage(tc.got)))
		if is := listed(differences(want, got)); is != tc.is {
			t.Errorf("%s for %s: %q, want %q", tc.got, tc.want, is, tc.is)
		}
	}
}

// Numbers of any size are compared at once.
func TestMatchesHugeNumbers(t *testing.T) {
	start := time.Now()
	for _, n := range []string{"1e999999999", "1e-999999999", "1e99999999999999999999999"} {
		if a := json.Number(n); !matches(a, a) || matches(a, json.Number("1")) || differences(a, json.Number("1")) == nil {
			t.Errorf("%s is compared wrongly", n)
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("it took %v", took)
	}
}

// matches and differences agree, a value matches itself, and numbers are
// compared as exact fractions.
func FuzzMatches(f *testing.F) {
	for _, s := range [][2]string{{`{"a":1}`, `{"a":1.0,"b":[]}`}, {`[{"a":null}]`, `[{}]`}, {`4e1`, `40`}, {`-0`, `0e5`}, {`9007199254740993`, `9007199254740992`},
		{`1e999999999`, `10e999999998`}, {`0.10`, `1E-1`}, {`"a"`, `"b"`}, {`[1,[2]]`, `[1,[2,3]]`}, {`{"a":{}}`, `{"a":[]}`}, {`true`, `null`}} {
		f.Add(s[0], s[1])
	}
	f.Fuzz(func(t *testing.T, a, b string) {
		want, err := decodeArgs(json.RawMessage(a))
		got, err2 := decodeArgs(json.RawMessage(b))
		if err != nil || err2 != nil {
			return
		}
		is := matches(want, got)
		if diffs := differences(want, got); is != (diffs == nil) {
			t.Errorf("%s matches %s: %v, differences %q", b, a, is, diffs)
		}
		if !matches(want, want) || !matches(got, got) {
			t.Errorf("%s or %s does not match itself", a, b)
		}
		x, isNumber := want.(json.Number)
		y, isNumber2 := got.(json.Number)
		if !isNumber || !isNumber2 || is != matches(got, want) && isNumber {
			if isNumber && isNumber2 {
				t.Errorf("%s and %s match one way", a, b)
			}
			return
		}
		small := func(n json.Number) bool {
			_, exp, ok := strings.Cut(strings.ToLower(string(n)), "e")
			return len(n) < 100 && (!ok || len(exp) < 4)
		}
		if small(x) && small(y) {
			r, _ := new(big.Rat).SetString(string(x))
			s, _ := new(big.Rat).SetString(string(y))
			if is != (r.Cmp(s) == 0) {
				t.Errorf("%s and %s: %v", x, y, is)
			}
		}
	})
}
