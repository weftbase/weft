package thread_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

func TestSendMultiTurn(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent := core.New(wefttest.Script(wefttest.Say("first reply"), wefttest.Say("second reply")), core.Name("test-agent"))
		s := mustCreate(t, ctx, st, agent)

		t1, err := s.Send(ctx, core.User("question one"))
		if err != nil {
			t.Fatalf("Send 1: %v", err)
		}
		res1, err := wait(t, t1)
		if err != nil {
			t.Fatalf("Wait 1: %v", err)
		}
		if res1.Text() != "first reply" || stateNow(t1) != thread.TurnAnswered {
			t.Errorf("reply 1 = %q, outcome %v", res1.Text(), stateNow(t1))
		}
		t2, err := s.Send(ctx, core.User("question two"))
		if err != nil {
			t.Fatalf("Send 2: %v", err)
		}
		if _, err := wait(t, t2); err != nil {
			t.Fatalf("Wait 2: %v", err)
		}
		if t1.ID() == t2.ID() {
			t.Errorf("turn ids %q, %q", t1.ID(), t2.ID())
		}
		open := reopen(t, ctx, st, s)
		got := contextTexts(open)
		want := []string{"question one", "first reply", "question two", "second reply"}
		if !equalStrings(got, want) {
			t.Errorf("Context = %v, want %v", got, want)
		}
		// Two turns, each started and ended on the records.
		ends := 0
		for _, e := range mustEntries(t, open) {
			if e.Kind == journal.KindTurn && e.Phase == journal.PhaseEnd {
				ends++
			}
		}
		if ends != 2 {
			t.Errorf("turn ends = %d, want 2", ends)
		}
		if u := mustUsage(t, open); u.Turns.InputTokens != 20 || u.Turns.OutputTokens != 10 {
			t.Errorf("Usage.Turns = %+v", u.Turns)
		}
	})
}

// A model failure keeps the partial transcript (the call and its result)
// and fails the turn with a *core.RunError naming the recorded cause.
// Format 8: the cause is recorded text, so the error is a *core.RunError
// whose Err carries the message, not the model's error value; it reads
// as a bare core run's does (the step once, the turn's).
func TestSendFailureKeepsPartial(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		newAgent := func() *core.Agent {
			return core.New(
				wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup"}), wefttest.Fail(errors.New("boom"))),
				core.Tool("lookup", "finds an order", func(ctx context.Context, in struct{}) (string, error) {
					return "order 1234 shipped", nil
				}, core.NoApproval()), core.Name("test-agent"),
			)
		}
		_, bare := newAgent().Generate(ctx, core.Prompt("where is order 1234?"))
		if bare == nil {
			t.Fatal("the bare run did not fail")
		}
		agent := newAgent()
		s := mustCreate(t, ctx, st, agent)
		t1, err := s.Send(ctx, core.User("where is order 1234?"))
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
		res, err := wait(t, t1)
		var runErr *core.RunError
		if !errors.As(err, &runErr) || err.Error() != bare.Error() {
			t.Fatalf("Wait err = %v, want a *core.RunError reading as the bare run's %q", err, bare)
		}
		if res == nil || len(res.Steps) == 0 || stateNow(t1) != thread.TurnFailed {
			t.Errorf("result %v, outcome %v; want the failed turn's model steps", res, stateNow(t1))
		}
		msgs := mustMessages(t, reopen(t, ctx, st, s))
		if len(msgs) != 3 || msgs[1].Role != core.RoleAssistant || msgs[2].Role != core.RoleTool {
			t.Fatalf("Context = %+v, want prompt, call, result", msgs)
		}
	})
}

// busy starts a turn whose tool blocks until the returned release opens,
// and waits until the tool has started.
func busy(t *testing.T, ctx context.Context, st *thread.Storage, script []wefttest.Step, opts ...any) (*thread.Session, *thread.Turn, *release) {
	t.Helper()
	tool, r := blockingTool()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(script...), tool, core.Name("test-agent")), opts...)
	turn, err := s.Send(ctx, core.User("start"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	return s, turn, r
}

// Turn.Cancel cancels the turn durably: the running tool finishes and is
// recorded (the engine waits for it), then the turn ends canceled. A
// cancel never cuts a running handler short.
func TestTurnCancel(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("never")), tool, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	if err := turn.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	if !inboxHolds(t, s) {
		t.Fatal("Cancel returned before its cancel row was offered")
	}
	r.open()
	_, err = wait(t, turn)
	if !errors.Is(err, thread.ErrCanceled) || stateNow(turn) != thread.TurnCanceled {
		t.Fatalf("Wait = %v, outcome %v; want ErrCanceled", err, stateNow(turn))
	}
	if !hasKind(s, "cancel") {
		t.Error("no cancel record")
	}
}

// hasKind reports a record of kind in the session.
func hasKind(s *thread.Session, kind string) bool {
	for _, e := range entriesOf(s) {
		if e.Kind == kind {
			return true
		}
	}
	return false
}

// inboxHolds reports that the cancel row is in the session's storage.
func inboxHolds(t *testing.T, s *thread.Session) bool {
	t.Helper()
	rows, err := thread.JournalOf(thread.StorageOf(s)).Inbox(context.Background(), thread.SessionKey{ID: s.Key().ID}, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range rows {
		if r.Kind == journal.KindCancel {
			return true
		}
	}
	return false
}

// Sends accepted while a turn runs queue and run in acceptance order.
func TestSendQueueOrdering(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{
		wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("one"), wefttest.Say("two"), wefttest.Say("three")})
	t2, err := s.Send(ctx, core.User("second"))
	if err != nil {
		t.Fatal(err)
	}
	t3, err := s.Send(ctx, core.User("third"))
	if err != nil {
		t.Fatal(err)
	}
	r.open()
	for i, turn := range []*thread.Turn{first, t2, t3} {
		res, err := wait(t, turn)
		if err != nil || res.Text() != []string{"one", "two", "three"}[i] {
			t.Errorf("turn %d = %v, %v", i, res, err)
		}
	}
}

// Reject fails a Send on a busy session with ErrBusy and offers nothing.
func TestSendReject(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")})
	if _, err := s.Send(ctx, core.User("again"), thread.BusyReject); !errors.Is(err, thread.ErrBusy) {
		t.Fatalf("Send on a busy session = %v, want ErrBusy", err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	if q := queueOf(t, s); len(q) != 0 {
		t.Errorf("a rejected Send queued %v", q)
	}
}

// Turn.Events yields the turn's events in order, ending when the turn
// ends.
func TestSendEventsInOrder(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hello there")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for ev, err := range turn.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		switch ev.Event.(type) {
		case core.RunStart:
			kinds = append(kinds, "start")
		case core.TextDelta:
			kinds = append(kinds, "text")
		case core.RunFinish:
			kinds = append(kinds, "finish")
		}
	}
	if len(kinds) < 3 || kinds[0] != "start" || kinds[len(kinds)-1] != "finish" {
		t.Errorf("events = %v", kinds)
	}
	if res, err := wait(t, turn); err != nil || res.Text() != "hello there" {
		t.Errorf("Wait = %v, %v", res, err)
	}
}

// A Send no Worker has woken is durable and runs only when a Worker
// wakes the session: another process's Worker finds and runs it.
func TestSendIsDurableUntilAWorkerWakes(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("kept"))
		if err != nil {
			t.Fatal(err)
		}
		if stateNow(turn) != thread.TurnQueued || len(mustEntries(t, s)) != 0 {
			t.Fatalf("a send nobody woke ran: %v", stateNow(turn))
		}
		open := mustOpenManual(t, ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("ran")), core.Name("test-agent")))
		if q := queueOf(t, open); len(q) != 1 || q[0].Message.Text() != "kept" || q[0].Turn != turn.ID() {
			t.Fatalf("Queue = %+v", q)
		}
		if _, err := continueTurn(ctx, open); err != nil {
			t.Fatal(err)
		}
		if got := contextTexts(open); !equalStrings(got, []string{"kept", "ran"}) {
			t.Errorf("Context = %v", got)
		}
	})
}

// A queued turn canceled before it starts is dropped: it never runs
// (ErrDropped), and the turn ahead of it runs on.
func TestCancelQueuedTurnDrops(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"), wefttest.Say("never")})
	queued, err := s.Send(ctx, core.User("later"))
	if err != nil {
		t.Fatal(err)
	}
	if err := queued.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, queued); !errors.Is(err, thread.ErrDropped) || stateNow(queued) != thread.TurnDropped {
		t.Fatalf("queued = %v, %v; want ErrDropped", err, stateNow(queued))
	}
}

// Two sessions on one storage run side by side (under -race).
func TestSendConcurrentSessionsAndReads(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	a := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("a")), core.Name("agent-a")))
	b := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("b")), core.Name("agent-b")))
	ta, err := a.Send(ctx, core.User("qa"))
	if err != nil {
		t.Fatal(err)
	}
	tb, err := b.Send(ctx, core.User("qb"))
	if err != nil {
		t.Fatal(err)
	}
	ra, erra := wait(t, ta)
	rb, errb := wait(t, tb)
	if erra != nil || errb != nil || ra.Text() != "a" || rb.Text() != "b" {
		t.Errorf("a %v %v, b %v %v", ra, erra, rb, errb)
	}
}

// A call that needs approval parks the turn; Decide continues it, and
// Decide's handle is the parked handle's Next.
func TestSendPendingApprovalResume(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		refund := core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) { return "refunded", nil },
			core.RequireApproval())
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done")), refund, core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("refund it"))
		if err != nil {
			t.Fatal(err)
		}
		res, err := wait(t, turn)
		if err != nil || stateNow(turn) != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.ID != "c1" {
			t.Fatalf("parked = %+v, %v, %v", res, err, stateNow(turn))
		}
		ps := mustPending(t, s)
		if len(ps) != 1 || ps[0].Call.ID != "c1" || ps[0].Turn != turn.ID() {
			t.Fatalf("Pending = %+v", ps)
		}
		next, err := decideAll(ctx, s, approveCall("c1").Bind(ps[0]))
		if err != nil {
			t.Fatal(err)
		}
		if next == nil || next.ID() != turn.ID() {
			t.Fatalf("Decide's turn %v, want %s", next, turn.ID())
		}
		if res, err := wait(t, next); err != nil || res.Text() != "done" {
			t.Fatalf("resumed = %v, %v", res, err)
		}
		if len(mustPending(t, s)) != 0 {
			t.Error("still pending")
		}
	})
}

// Turn ids are minted at ingress, unique across reopens.
func TestSendRunIDUniqueAcrossReopen(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("a")), core.Name("test-agent")))
	t1, _ := s.Send(ctx, core.User("one"))
	if _, err := wait(t, t1); err != nil {
		t.Fatal(err)
	}
	_ = closeSession(ctx, s)
	again := mustOpen(t, ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("b")), core.Name("test-agent")))
	t2, _ := again.Send(ctx, core.User("two"))
	if _, err := wait(t, t2); err != nil {
		t.Fatal(err)
	}
	if t1.ID() == t2.ID() {
		t.Errorf("turn id repeated: %q", t1.ID())
	}
}

// A failed turn leaves the session usable.
func TestSendAfterFailedTurn(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Fail(errors.New("down")), wefttest.Say("back")), core.Name("test-agent")))
	t1, _ := s.Send(ctx, core.User("one"))
	if _, err := wait(t, t1); err == nil {
		t.Fatal("failed turn: no error")
	}
	t2, _ := s.Send(ctx, core.User("two"))
	if res, err := wait(t, t2); err != nil || res.Text() != "back" {
		t.Fatalf("after a failure = %v, %v", res, err)
	}
}

// A tool that panics is contained by core: its result is an error the
// model sees, and the turn goes on.
func TestSendToolPanicRecordsTurn(t *testing.T) {
	ctx := context.Background()
	bad := core.Tool("bad", "panics", func(ctx context.Context, in struct{}) (string, error) { panic("boom") }, core.NoApproval())
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "bad"}), wefttest.Say("recovered")), bad, core.Name("test-agent")))
	turn, _ := s.Send(ctx, core.User("go"))
	if res, err := wait(t, turn); err != nil || res.Text() != "recovered" {
		t.Fatalf("Wait = %v, %v", res, err)
	}
}

// A turn's RunResult.Steps holds its model steps as core's own
// run records them — index, stop reason, text, calls and their results,
// per-step usage, and the model that answered — read from the turn's
// records, so the same script gives the same Steps under Generate and
// under a session.
func TestTurnResultSteps(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		script := func() []wefttest.Step {
			return []wefttest.Step{
				wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "call_1", Args: `{}`}),
				wefttest.Say("found it"),
			}
		}
		lookup := core.Tool("lookup", "", func(context.Context, struct{}) (string, error) { return "the answer", nil }, core.NoApproval())
		want, err := core.New(wefttest.Script(script()...), lookup, core.Name("test-agent")).Generate(ctx, core.Prompt("look it up"))
		if err != nil {
			t.Fatal(err)
		}
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(script()...), lookup, core.Name("test-agent")))
		tu, err := s.Send(ctx, core.User("look it up"))
		if err != nil {
			t.Fatal(err)
		}
		got, err := wait(t, tu)
		if err != nil {
			t.Fatalf("Wait: %v", err)
		}
		if len(got.Steps) != 2 || len(want.Steps) != 2 {
			t.Fatalf("steps: session %d, Generate %d; want 2", len(got.Steps), len(want.Steps))
		}
		var sum core.Usage
		for i := range got.Steps {
			g, w := got.Steps[i], want.Steps[i]
			sum = sum.Add(g.Usage)
			if g.Index != w.Index || g.StopReason != w.StopReason || g.Text != w.Text || g.Usage != w.Usage ||
				g.Answered != w.Answered || !reflect.DeepEqual(g.ToolCalls, w.ToolCalls) || !reflect.DeepEqual(g.Results, w.Results) {
				t.Errorf("step %d:\n session  %+v\n Generate %+v", i, g, w)
			}
		}
		if sum != got.Usage {
			t.Errorf("the steps' usage %+v does not add up to the turn's %+v", sum, got.Usage)
		}
		if got.Steps[0].Answered.Provider != "wefttest" || len(got.Steps[0].Results) != 1 || got.Steps[0].Results[0].Content != "the answer" {
			t.Errorf("step 0 = %+v", got.Steps[0])
		}
	})
}
