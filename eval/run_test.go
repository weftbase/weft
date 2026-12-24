package eval

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

const callTokens = 15 // of each model call of wefttest

func startRun(t *testing.T, m core.Model, rules Rules, body string) (*suiteRun, *testCase) {
	t.Helper()
	def := desk(m)
	r, err := newRun("run", "refund", def, nil, rules)
	if err != nil {
		t.Fatal(err)
	}
	return r, readCase(t, def, noFakes, body)
}

func TestRunRules(t *testing.T) {
	for name, rules := range map[string]Rules{
		"MaxTokens": {}, "Repeats": {MaxTokens: 1, Repeats: -1}, "MinCases": {MaxTokens: 1, MinCases: -1},
		"PassRate is 90": {MaxTokens: 1, PassRate: 90}, "PassRate is -": {MaxTokens: 1, PassRate: -0.1}, "PassRate is NaN": {MaxTokens: 1, PassRate: math.NaN()},
	} {
		if _, err := newRun("run", "refund", nil, nil, rules); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%+v: %v", rules, err)
		}
	}
	r, err := newRun("run", "refund", nil, nil, Rules{MaxTokens: 1, PassRate: 1})
	if err != nil || r.rules.Repeats != 3 {
		t.Errorf("%+v, %v", r, err)
	}
}

// At the cap a trial does not go on to its next turn, and none starts. One
// whose last turn is over ended by itself, and a failure stays one.
func TestRunTokenCap(t *testing.T) {
	const two = `"turns": [{"user": "Go", ` + anyCheck + `}, {"user": "More"}]`
	for name, tc := range map[string]struct {
		max    int64
		body   string
		state  string
		reason string
		asked  int64
	}{
		"in the middle": {callTokens, two, TrialBroken, "the token cap was reached after turn 1", 1},
		"one below":     {callTokens + 1, two, TrialPassed, "", 2},
		"at the end":    {2 * callTokens, two, TrialPassed, "", 2},
		"failed too":    {callTokens, `"turns": [{"user": "Go", "checks": {"answer_has": ["no"]}}, {"user": "More"}]`, TrialFailed, `turn 1: `, 1},
	} {
		t.Run(name, func(t *testing.T) {
			var asked atomic.Int64
			r, c := startRun(t, modelFunc(func(context.Context, core.ModelRequest) wefttest.Step { asked.Add(1); return wefttest.Say("x") }), Rules{MaxTokens: tc.max}, tc.body)
			first := r.play(t.Context(), c, 1, 1, nil)
			if first.State != tc.state || !strings.HasPrefix(strings.Join(first.Reasons, "|"), tc.reason) || first.Tokens != tc.asked*callTokens || first.Session != "eval-1" || first.Replays != 0 {
				t.Errorf("the first trial is %+v", first)
			}
			second := r.play(t.Context(), c, 2, 2, nil)
			if second.State != TrialNotPlayed || second.Reasons == nil || second.Session != "" || second.Tokens != 0 || second.Repeat != 2 || asked.Load() != tc.asked || r.stopped != "the token cap was reached" {
				t.Errorf("the second trial is %+v after %d model calls, stopped: %q", second, asked.Load(), r.stopped)
			}
		})
	}
}

// Trials that run together share the cap, and every token is counted once.
func TestRunTokensTogether(t *testing.T) {
	r, c := startRun(t, modelFunc(func(context.Context, core.ModelRequest) wefttest.Step { return wefttest.Say("x") }), Rules{MaxTokens: 10 * callTokens},
		`"turns": [{"user": "Go", `+anyCheck+`}, {"user": "More"}, {"user": "More"}]`)
	var wg sync.WaitGroup
	out := make([]TrialResult, 20)
	for i := range out {
		wg.Go(func() { out[i] = r.play(t.Context(), c, i+1, i+1, nil) })
	}
	wg.Wait()
	sum := int64(0)
	for _, x := range out {
		sum += x.Tokens
	}
	if sum != r.tokens || sum < 10*callTokens || sum > 29*callTokens {
		t.Errorf("%d tokens, %d in the run", sum, r.tokens)
	}
}

// A broken trial is played again, twice at most, when that may help; a
// failed one never, and none at the cap.
func TestRunReplays(t *testing.T) {
	down, fine := wefttest.Fail(errors.New("529")), wefttest.Say("x")
	const one = `"turns": [{"user": "Go", ` + anyCheck + `}]`
	for name, tc := range map[string]struct {
		steps   []wefttest.Step
		max     int64
		state   string
		replays int
		tokens  int64
		session string
	}{
		"fine":             {[]wefttest.Step{fine, fine}, 1000, TrialPassed, 0, callTokens, "eval-7"},
		"once":             {[]wefttest.Step{down, fine, fine}, 1000, TrialPassed, 1, callTokens, "eval-7r1"},
		"twice":            {[]wefttest.Step{down, down, fine, fine}, 1000, TrialPassed, 2, callTokens, "eval-7r2"},
		"always":           {[]wefttest.Step{down, down, down, fine}, 1000, TrialBroken, 2, 0, "eval-7r2"},
		"then failed":      {[]wefttest.Step{down, wefttest.Say(" "), fine}, 1000, TrialFailed, 1, callTokens, "eval-7r1"},
		"denied":           {[]wefttest.Step{wefttest.Fail(core.ErrModelRequestsDenied), fine}, 1000, TrialBroken, 0, 0, "eval-7"},
		"no answer":        {[]wefttest.Step{call1("refund", `{"order":7,"amount":1}`), fine}, 1000, TrialBroken, 0, callTokens, "eval-7"},
		"after some calls": {[]wefttest.Step{call1("find_order", `{"id":1}`), down, fine, fine}, 1000, TrialPassed, 1, 2 * callTokens, "eval-7r1"},
		"at the cap":       {[]wefttest.Step{call1("find_order", `{"id":1}`), down, fine}, callTokens, TrialBroken, 0, callTokens, "eval-7"},
	} {
		t.Run(name, func(t *testing.T) {
			m := wefttest.Script(tc.steps...)
			r, c := startRun(t, m, Rules{MaxTokens: tc.max}, `"tools": {"find_order": [{"result": 1}]}, `+one)
			var ended []string
			res := r.play(t.Context(), c, 3, 7, func(p *played) {
				if _, err := p.session.Messages(t.Context()); err != nil {
					t.Error(err)
				}
				ended = append(ended, p.session.Key().ID)
			})
			if res.State != tc.state || res.Replays != tc.replays || res.Tokens != tc.tokens || res.Session != tc.session || res.Repeat != 3 || (res.State == TrialPassed) != (len(res.Reasons) == 0) {
				t.Errorf("the trial is %+v", res)
			}
			if want := []string{"eval-7", "eval-7r1", "eval-7r2"}[:tc.replays+1]; !slices.Equal(ended, want) {
				t.Errorf("the sessions are %q", ended)
			}
			if r.tokens != tc.tokens {
				t.Errorf("%d tokens in the run", r.tokens)
			}
		})
	}
}

// A caller that gives up leaves the rest unplayed.
func TestRunCanceled(t *testing.T) {
	r, c := startRun(t, wefttest.Script(wefttest.Say("x")), Rules{MaxTokens: 1000}, `"turns": [{"user": "Go", `+anyCheck+`}]`)
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errors.New("no time\nleft"))
	if res := r.play(ctx, c, 1, 1, nil); res.State != TrialNotPlayed || r.stopped != "the run was stopped (no time\\nleft)" {
		t.Errorf("the trial is %+v, stopped: %q", res, r.stopped)
	}
}

func TestTokensOf(t *testing.T) {
	u := thread.Usage{Turns: core.Usage{InputTokens: 1, OutputTokens: 10}, Summaries: core.Usage{InputTokens: 100}, Delegated: core.Usage{OutputTokens: 1000}}
	if got := tokensOf(u); got != 1111 {
		t.Errorf("%d tokens", got)
	}
}
