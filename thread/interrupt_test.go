package thread_test

import (
	"context"
	"errors"
	"iter"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// Ported from the format-7 interrupt_test.go, approval_interrupt_test.go,
// gate_race_test.go, between_items_test.go and runopts_carry_test.go.
// Format 8: Interrupt and Rollback are busy policies of a Send;
// a cancel lets the running tool finish and records its real
// result, so no interrupted call is "unknown".

// lastTurnEnd is the reason of the session's n-th turn end ("" answered).
func turnEndReasons(t *testing.T, s *thread.Session) []string {
	t.Helper()
	var out []string
	for _, h := range turnHeads[struct {
		Reason string `json:"reason"`
	}](t, s, "end") {
		out = append(out, h.Reason)
	}
	return out
}

// Interrupt cancels the running turn and runs the message as the next
// turn. The running tool finishes and its result is recorded; the
// interrupted turn stays on the records and in the context.
func TestInterruptCancelsAndRuns(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s, first, r := busy(t, ctx, st, []wefttest.Step{
			wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("switched")})
		next, err := s.Send(ctx, core.User("stop, do this instead"), thread.BusyInterrupt)
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return inboxRows(t, s) > 0 })
		r.open()
		if _, err := wait(t, first); !errors.Is(err, thread.ErrCanceled) || stateNow(first) != thread.TurnCanceled {
			t.Fatalf("interrupted turn = %v, %v", err, stateNow(first))
		}
		if res, err := wait(t, next); err != nil || res.Text() != "switched" {
			t.Fatalf("interrupting turn = %v, %v", res, err)
		}
		got := contextTexts(s)
		if !equalStrings(got, []string{"start", "stop, do this instead", "switched"}) || !equalStrings(toolResults(s), []string{"released"}) {
			t.Errorf("Context = %v, results %v; want the interrupted turn kept with its tool's real result", got, toolResults(s))
		}
		if r := turnEndReasons(t, s); len(r) != 2 || r[0] != "canceled" || r[1] != "" {
			t.Errorf("turn ends = %v", r)
		}
	})
}

// Rollback is an Interrupt that also moves the leaf back to before the
// interrupted turn: the follow-up runs as though it never happened,
// while its records stay on their own branch.
func TestRollbackBranchesBack(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		tool, r := blockingTool()
		model := wefttest.Script(wefttest.Say("hello"), wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("fresh"))
		s := mustCreate(t, ctx, st, core.New(model, tool, core.Name("test-agent")))
		t1, _ := s.Send(ctx, core.User("hi"))
		if _, err := wait(t, t1); err != nil {
			t.Fatal(err)
		}
		t2, _ := s.Send(ctx, core.User("long job"))
		<-r.entered
		t3, err := s.Send(ctx, core.User("never mind"), thread.BusyRollback)
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return inboxRows(t, s) > 0 })
		r.open()
		if _, err := wait(t, t2); !errors.Is(err, thread.ErrCanceled) {
			t.Fatalf("rolled-back turn = %v", err)
		}
		if res, err := wait(t, t3); err != nil || res.Text() != "fresh" {
			t.Fatalf("follow-up = %v, %v", res, err)
		}
		if got := contextTexts(s); !equalStrings(got, []string{"hi", "hello", "never mind", "fresh"}) {
			t.Errorf("Context = %v; want the rolled-back turn off the path", got)
		}
		last := model.Requests()[2].Messages
		for _, m := range last {
			if m.Text() == "long job" {
				t.Error("the follow-up's model call was shown the rolled-back turn")
			}
		}
		if !hasText(s, "long job") {
			t.Error("the rolled-back turn's records were deleted")
		}
	})
}

// toolResults lists the tool result contents of the session's context.
func toolResults(s *thread.Session) []string {
	var out []string
	for _, m := range messagesOf(s) {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				out = append(out, r.Content)
			}
		}
	}
	return out
}

// hasText reports a record whose payload holds text.
func hasText(s *thread.Session, text string) bool {
	for _, e := range storedOf(s) {
		if strings.Contains(string(e.Payload.Inline), text) {
			return true
		}
	}
	return false
}

// A Rollback over the session's first turn returns the leaf to the
// root: the follow-up runs as though nothing had been said.
func TestRollbackOfTheFirstTurnReturnsToTheRoot(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("fresh")})
	next, err := s.Send(ctx, core.User("restart"), thread.BusyRollback)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	r.open()
	_, _ = wait(t, first)
	if _, err := wait(t, next); err != nil {
		t.Fatal(err)
	}
	if got := contextTexts(s); !equalStrings(got, []string{"restart", "fresh"}) {
		t.Errorf("Context = %v", got)
	}
}

// A Rollback over a turn that started a call that is not Safe runs as an
// Interrupt: no effect is ever hidden from the next context. Format 8
// replaces the format-7 dispatch-gate race (gate_race_test.go): the
// intent is recorded before the handler starts, so the rollback always
// sees it.
func TestRollbackOverAnEffectIsAnInterrupt(t *testing.T) {
	ctx := context.Background()
	r := &release{ch: make(chan struct{}), entered: make(chan struct{}, 4)}
	charge := core.Tool("charge", "charges", func(ctx context.Context, in struct{}) (string, error) {
		r.entered <- struct{}{}
		<-r.ch
		return "charged", nil
	}, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge"}), wefttest.Say("next"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, charge, core.Name("test-agent")))
	first, _ := s.Send(ctx, core.User("charge it"))
	<-r.entered
	next, err := s.Send(ctx, core.User("undo"), thread.BusyRollback)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	r.open()
	_, _ = wait(t, first)
	if _, err := wait(t, next); err != nil {
		t.Fatal(err)
	}
	got := contextTexts(s)
	if !equalStrings(got, []string{"charge it", "undo", "next"}) || !equalStrings(toolResults(s), []string{"charged"}) {
		t.Errorf("Context = %v, results %v; want the charge kept on the path", got, toolResults(s))
	}
}

// An Interrupt over a parked approval boundary ends the open waits
// canceled (the parked call never runs) and the message runs next.
// Under RequireSignedDecisions too: the session's own interrupt needs no
// signature. Format 8: the waits end canceled by the cancel, not by a
// recorded deny with Via "interrupt".
func TestInterruptDeniesPendingApprovals(t *testing.T) {
	for _, signed := range []bool{false, true} {
		name := "unsigned"
		var opts []any
		if signed {
			name, opts = "require-signed", []any{thread.RequireSignedDecisions()}
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			ran := false
			refund := core.Tool("refund", "refunds", func(context.Context, struct{}) (string, error) { ran = true; return "refunded", nil },
				core.RequireApproval())
			model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("ok, something else"))
			s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), core.New(model, refund, core.Name("test-agent")), opts...)
			t1, _ := s.Send(ctx, core.User("refund"))
			if _, err := wait(t, t1); err != nil || stateNow(t1) != thread.TurnAwaitingApproval {
				t.Fatalf("parked = %v, %v", err, stateNow(t1))
			}
			t2, err := s.Send(ctx, core.User("forget it"), thread.BusyInterrupt)
			if err != nil {
				t.Fatal(err)
			}
			if res, err := wait(t, t2); err != nil || res.Text() != "ok, something else" {
				t.Fatalf("follow-up = %v, %v", res, err)
			}
			if p := mustPending(t, s); len(p) != 0 || ran {
				t.Errorf("pending %v, ran %v", p, ran)
			}
			if r := turnEndReasons(t, s); len(r) != 2 || r[0] != "canceled" {
				t.Errorf("turn ends = %v", r)
			}
		})
	}
}

// An Interrupt felling a turn while a call with an effect runs: the
// handler finishes and its real result is recorded, so the outcome is
// known and nothing parks for a person. Format 8 changes the format-7
// expectation (the call was "unknown" and parked as a recovery request
// holding the interrupt): a cancel lets the running tool finish.
func TestInterruptDuringARiskyCall(t *testing.T) {
	ctx := context.Background()
	r := &release{ch: make(chan struct{}), entered: make(chan struct{}, 4)}
	var mu sync.Mutex
	runs := 0
	charge := core.Tool("charge", "charges", func(ctx context.Context, in struct{}) (string, error) {
		mu.Lock()
		runs++
		mu.Unlock()
		r.entered <- struct{}{}
		<-r.ch
		return "charged", nil
	}, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge"}), wefttest.Say("interrupting"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, charge, core.Name("test-agent")))
	first, _ := s.Send(ctx, core.User("charge"))
	<-r.entered
	next, _ := s.Send(ctx, core.User("stop"), thread.BusyInterrupt)
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	r.open()
	_, _ = wait(t, first)
	if res, err := wait(t, next); err != nil || res.Text() != "interrupting" {
		t.Fatalf("interrupting turn = %v, %v", res, err)
	}
	if len(mustPending(t, s)) != 0 || runs != 1 {
		t.Errorf("pending %v, runs %d", mustPending(t, s), runs)
	}
	if !inContext(s, "stop") || !equalStrings(toolResults(s), []string{"charged"}) {
		t.Errorf("Context = %v", contextTexts(s))
	}
}

// A Send accepted right after a turn's Wait returns (before the host
// loop's between-turn work) is accepted and runs next; after WaitIdle
// the session is idle with both turns answered.
func TestSendBetweenItems(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
		t1, _ := s.Send(ctx, core.User("a"))
		if _, err := wait(t, t1); err != nil {
			t.Fatal(err)
		}
		t2, err := s.Send(ctx, core.User("b"))
		if err != nil {
			t.Fatal(err)
		}
		if res, err := wait(t, t2); err != nil || res.Text() != "two" {
			t.Fatalf("second = %v, %v", res, err)
		}
		idle(t, ctx, s)
		if got := contextTexts(s); !equalStrings(got, []string{"a", "one", "b", "two"}) || len(queueOf(t, s)) != 0 {
			t.Errorf("Context = %v, queue %v", got, queueOf(t, s))
		}
	})
}

// overflowModel fails its call number at with core.ErrContextOverflow
// (every call from at on when sticky), else plays the script.
type overflowModel struct {
	mu     sync.Mutex
	inner  *wefttest.Model
	at     int
	sticky bool
	n      int
	reqs   []core.ModelRequest
}

func (m *overflowModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.mu.Lock()
	i := m.n
	m.n++
	m.reqs = append(m.reqs, req)
	m.mu.Unlock()
	if i == m.at || (m.sticky && i > m.at) {
		return func(yield func(core.ModelEvent, error) bool) { yield(nil, core.ErrContextOverflow) }
	}
	return m.inner.Stream(ctx, req)
}

func (m *overflowModel) Info() core.ModelInfo { return m.inner.Info() }

// A turn failing with core.ErrContextOverflow compacts (reason overflow)
// and is asked again once over the shrunken path; the re-run answers.
func TestOverflowCompactsAndReRuns(t *testing.T) {
	ctx := context.Background()
	m := &overflowModel{at: 3, inner: wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2"), wefttest.Say("a3"),
		wefttest.Say("after overflow"))}
	s := mustCreate(t, ctx, thread.Memory(), core.New(m, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: wefttest.Script(wefttest.Say("summary of it all"))}))
	for _, q := range []string{"q1", "q2", "q3"} {
		turn, _ := s.Send(ctx, core.User(q))
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
	}
	turn, _ := s.Send(ctx, core.User("q4"))
	res, err := wait(t, turn)
	if err != nil || res.Text() != "after overflow" {
		t.Fatalf("overflowed turn = %v, %v", res, err)
	}
	if !hasCompaction(s, thread.ReasonOverflow) {
		t.Errorf("no overflow compaction on the records")
	}
}

// hasCompaction reports a compaction record with reason.
func hasCompaction(s *thread.Session, reason thread.Reason) bool {
	for _, e := range storedOf(s) {
		if e.Kind == journal.KindCompaction && strings.Contains(string(e.Head), `"reason":"`+string(reason)+`"`) {
			return true
		}
	}
	return false
}

// A second overflow fails the turn: the re-run happens once. Under
// NoReRunOnOverflow the first overflow ends the turn and nothing
// compacts.
func TestOverflowSecondFailureFails(t *testing.T) {
	for _, rerun := range []bool{true, false} {
		ctx := context.Background()
		m := &overflowModel{at: 2, sticky: true, inner: wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2"))}
		s := mustCreate(t, ctx, thread.Memory(), core.New(m, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, NoReRunOnOverflow: !rerun, SummaryModel: wefttest.Script(wefttest.Say("summary"))}))
		for _, q := range []string{"q1", "q2"} {
			turn, _ := s.Send(ctx, core.User(q))
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
		}
		turn, _ := s.Send(ctx, core.User("q3"))
		if _, err := wait(t, turn); err == nil || stateNow(turn) != thread.TurnFailed {
			t.Fatalf("rerun %v: overflowed turn = %v, %v", rerun, err, stateNow(turn))
		}
		if hasCompaction(s, thread.ReasonOverflow) != rerun {
			t.Errorf("rerun %v: overflow compaction recorded = %v", rerun, !rerun)
		}
	}
}
