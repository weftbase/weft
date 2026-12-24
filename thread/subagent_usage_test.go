package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// spender is an agent whose one run answers "found" and uses u.
func spender(u core.Usage) *core.Agent {
	return core.New(wefttest.Script(wefttest.Say("found").WithUsage(u)), core.Name("child"))
}

// resultHeads are the heads of the session's tool and child results, by
// call id.
func resultHeads(t *testing.T, s *thread.Session) map[string]string {
	t.Helper()
	calls, out := callIDs(t, s), map[string]string{}
	for _, r := range records(t, s) {
		if r.Phase == journal.PhaseResult && r.Kind != journal.KindModel {
			out[calls[r.Step]] = string(r.Head)
		}
	}
	return out
}

func turnsUsage(t *testing.T, s *thread.Session) core.Usage {
	t.Helper()
	u, err := s.Usage(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if u.Delegated != (core.Usage{}) || u.Summaries != (core.Usage{}) {
		t.Fatalf("usage %+v, want Turns alone", u)
	}
	return u.Turns
}

// What a Subagent call spends is on the call's result record, and the
// turn's result, its steps, its RunFinish and the session's Usage all
// count it once. A call that spent nothing has the head it always had, a
// fork does not count what it copied, and Erase leaves the numbers.
func TestASubagentsUsageIsOnTheCallsResult(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := t.Context()
		sub := core.Usage{InputTokens: 1200, OutputTokens: 80, CachedInputTokens: 1000, CacheWriteTokens: 7, ReasoningTokens: 30}
		def := mustDefine(t, core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "research", Args: `{"prompt":"x"}`}, wefttest.Call{ID: "c2", Name: "work"}),
			wefttest.Say("ok")), core.Name("lead"), core.Subagent("research", "Research.", spender(sub), core.NoApproval()), one("work", func(string) {})))
		w := mustWorker(t, st, def)
		s := st.Session(thread.SessionKey{ID: "s1"})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		res, err := turn.Wait(ctx)
		if err != nil {
			t.Fatal(err)
		}
		heads := map[string]string{
			"c1": `{"status":"ok","usage":{"cache_read":1000,"cache_write":7,"input":1200,"output":80,"reasoning":30}}`,
			"c2": `{"status":"ok"}`,
		}
		if got := resultHeads(t, s); !maps.Equal(got, heads) {
			t.Fatalf("result heads %v, want %v", got, heads)
		}
		want := sub.Add(core.Usage{InputTokens: 20, OutputTokens: 10})
		if got := turnsUsage(t, s); got != want || res.Run.Usage != want {
			t.Fatalf("Usage.Turns %+v, the result's %+v, want %+v", got, res.Run.Usage, want)
		}
		if got := res.Run.Steps[0].SubagentUsage; len(got) != 1 || got["c1"] != sub || res.Run.Steps[1].SubagentUsage != nil {
			t.Fatalf("steps %+v", res.Run.Steps)
		}
		var finish core.RunFinish
		for ev, err := range turn.Events(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			if f, ok := ev.Event.(core.RunFinish); ok {
				finish = f
			}
		}
		if finish.Usage != want {
			t.Fatalf("RunFinish %+v, want usage %+v", finish, want)
		}
		stat, err := thread.JournalOf(st).Stat(ctx, s.Key())
		if err != nil || stat.MinReader != 1 {
			t.Fatalf("min_reader %d (%v), want 1: an older worker may go on with the session", stat.MinReader, err)
		}
		f, err := s.Fork(ctx, mustLeaf(t, s))
		if err != nil {
			t.Fatal(err)
		}
		if got := turnsUsage(t, f); got != (core.Usage{}) {
			t.Fatalf("the fork counts %+v of what it copied", got)
		}
		if err := s.Erase(ctx, "ops"); !erasedAsBackendSays(t, err) {
			t.Fatal(err)
		}
		if got := headsUsage(t, s); got != sub.InputTokens {
			t.Fatalf("after Erase the heads hold %d input tokens, want %d", got, sub.InputTokens)
		}
	})
}

// headsUsage sums the input tokens on the session's tool result heads.
func headsUsage(t *testing.T, s *thread.Session) int64 {
	t.Helper()
	var n int64
	for _, r := range records(t, s) {
		var h journal.ToolResultHead
		if r.Kind != journal.KindTool || r.Phase != journal.PhaseResult {
			continue
		}
		if err := json.Unmarshal(r.Head, &h); err != nil {
			t.Fatal(err)
		}
		if h.Usage != nil {
			n += h.Usage.InputTokens
		}
	}
	return n
}

// A canceled turn counts what its running call's subagents spent: the
// call's result is recorded before the turn ends.
func TestACanceledTurnCountsItsSubagents(t *testing.T) {
	ctx := t.Context()
	st := thread.Memory()
	quick := core.Subagent("quick", "Quick.", spender(core.Usage{InputTokens: 100, OutputTokens: 100}), core.NoApproval())
	entered, release := make(chan struct{}), make(chan struct{})
	def := mustDefine(t, core.New(wefttest.Script(asks("c1", "both", `{}`)), core.Name("lead"),
		toolThat("both", func(ctx context.Context) (string, error) {
			out, err := quick.Invoke(ctx, json.RawMessage(`{"prompt":"x"}`))
			close(entered)
			<-release
			return out, err
		})))
	w := mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	woke := make(chan error, 1)
	go func() { _, err := w.Wake(ctx, s.Key()); woke <- err }()
	<-entered
	if err := turn.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-woke; err != nil {
		t.Fatal(err)
	}
	res, _ := turn.Wait(ctx)
	want := stepUsage.Add(core.Usage{InputTokens: 100, OutputTokens: 100})
	if got := turnsUsage(t, s); res.State != thread.TurnCanceled || got != want || res.Run.Usage != want {
		t.Fatalf("%s: Usage.Turns %+v, the result's %+v, want %+v", res.State, got, res.Run.Usage, want)
	}
}

// A thread.Subagent's child session is counted in Delegated alone. What a
// weft.Subagent run by the call's middleware spent is the parent turn's: on
// the result the middleware gives, and on an Async call's receipt.
func TestASubagentsUsageIsNotTheTurns(t *testing.T) {
	for _, c := range []struct {
		name   string
		opts   []thread.SubagentOption
		answer bool // the middleware answers the call itself
		head   string
		kid    core.Usage
	}{
		{"answered by a layer", nil, true, `{"status":"ok","usage":{"input":100,"output":100}}`, core.Usage{}},
		{"async", []thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())}, false, `{"status":"ok","usage":{"input":100,"output":100}}`, core.Usage{InputTokens: 9, OutputTokens: 9}},
	} {
		t.Run(c.name, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				clock := newFakeClock()
				quick := core.Subagent("quick", "Quick.", spender(core.Usage{InputTokens: 100, OutputTokens: 100}), core.NoApproval())
				layer := func(next core.ToolCaller) core.ToolCaller {
					return func(ctx context.Context, call core.ToolCallPart) (string, error) {
						if out, err := quick.Invoke(ctx, json.RawMessage(`{"prompt":"x"}`)); c.answer || err != nil {
							return out, err
						}
						return next(ctx, call)
					}
				}
				parent := core.New(wefttest.Script(researchCall("survey"), wefttest.Say("ok")), core.WrapTools(layer))
				r := newSubagentRig(t, open(t, clock.Now), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("surveyed").WithUsage(core.Usage{InputTokens: 9, OutputTokens: 9})}), c.opts, nil)
				if res, err := r.send(t, "go").Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
					t.Fatalf("turn = %+v, %v", res, err)
				}
				if got := resultHeads(t, r.s)["h1"]; got != c.head {
					t.Fatalf("the subagent call's result head %s, want %s", got, c.head)
				}
				u, err := r.s.Usage(r.ctx)
				if err != nil {
					t.Fatal(err)
				}
				if want := (core.Usage{InputTokens: 120, OutputTokens: 110}); u.Turns != want || u.Delegated != c.kid {
					t.Fatalf("usage %+v, want Turns %+v and Delegated %+v", u, want, c.kid)
				}
			})
		})
	}
}

// A subagent's spend ends the run that called it at the parent's UsageLimit,
// is not the run's own usage, and stays in Delegated once the subagent is
// erased.
func TestASubagentsSpendCountsForTheLimit(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		kid := core.Usage{InputTokens: 90, OutputTokens: 9}
		parent := core.New(wefttest.Script(researchCall("survey"), wefttest.Say("ok")), core.UsageLimit(core.Usage{InputTokens: 99}))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("surveyed").WithUsage(kid)}), nil, nil)
		res, err := r.send(t, "go").Wait(r.ctx)
		if !errors.Is(err, core.ErrUsageLimit) || res.State != thread.TurnFailed || res.Run.Usage != stepUsage {
			t.Fatalf("turn = %+v, %v; want ErrUsageLimit over its own step and the subagent's", res, err)
		}
		want := thread.Usage{Turns: stepUsage, Delegated: kid}
		for _, when := range []string{"before", "after"} {
			if u, err := r.s.Usage(r.ctx); err != nil || u != want {
				t.Fatalf("usage %s the erasure %+v %v, want %+v", when, u, err, want)
			}
			if when == "before" {
				if err := r.st.Session(mustChildren(t, r.ctx, r.s)[0].Key).Erase(r.ctx, "ops"); !erasedAsBackendSays(t, err) {
					t.Fatal(err)
				}
			}
		}
	})
}

// With nothing left of the parent's limit a subagent does not start: its
// call reads so, and no session is created for it.
func TestASubagentWithNothingLeftDoesNotStart(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parent := core.New(wefttest.Script(researchCall("survey"), wefttest.Say("ok")), core.UsageLimit(core.Usage{InputTokens: stepUsage.InputTokens}))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("surveyed")}), nil, nil)
		res, err := r.send(t, "go").Wait(r.ctx)
		if err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		const want = `USAGE_LIMIT: subagent "research" was not started: nothing is left of the token limit of this run (input 10/10)`
		if got := res.Run.Steps[0].Results; len(got) != 1 || !got[0].IsError || got[0].Content != want {
			t.Fatalf("results %+v, want %q", got, want)
		}
		kid := mustChildren(t, r.ctx, r.s)[0]
		if _, err := r.st.Session(kid.Key).Usage(r.ctx); kid.State != thread.TurnFailed || kid.Result != want || !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("child %+v, %v; want failed with no session", kid, err)
		}
	})
}
