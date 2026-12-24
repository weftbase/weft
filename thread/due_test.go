package thread_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The worker side: every wake is a Worker's, Worker.Due lists the sessions whose wake time has
// come on the store's clock (J11), and Worker.Wake runs one (ADR 0034:
// AutoResume(false) and Session.Resume are removed; a host holds back
// Wake). TestWorkerDueWake covers the plain queued message.

// due lists the world's sessions due now on the store's clock.
func (w *world) due(t *testing.T, h *thread.Worker) []thread.SessionKey {
	t.Helper()
	ks, err := h.Due(context.Background())
	if err != nil {
		t.Fatalf("Due: %v", err)
	}
	return ks
}

// With no Worker waking it, the session starts nothing: the decision
// that settles an approval and the Send queued behind it are durable and
// make the session due, and the worker's one wake runs both — the resumed
// turn, then the queued one.
//
// Format 8: format 7 announced the resume and, after it, the queued send
// as two Ready items; one wake runs until the session has nothing left
// to do (§6 engine shape), so the host sees one due session.
func TestNothingRunsUntilAWorkerWakes(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var refunds runs
		agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("refunded"), wefttest.Say("next done")),
			effect("refund", &refunds, nil, core.RequireApproval()), core.Name("test-agent"))
		s := w.create(w.proc(), agent)
		h := mustWorker(t, w.st, mustDefine(t, agent))
		if _, err := s.Send(ctx, core.User("refund")); err != nil {
			t.Fatal(err)
		}
		if _, err := h.Wake(ctx, thread.SessionKey{ID: s.Key().ID}); err != nil {
			t.Fatal(err)
		}
		if len(mustPending(t, s)) != 1 || len(w.due(t, h)) != 0 {
			t.Fatalf("parked: Pending %+v, due %v", mustPending(t, s), w.due(t, h))
		}
		queued, err := s.Send(ctx, core.User("next"))
		if err != nil {
			t.Fatal(err)
		}
		decide(t, ctx, s, approveCall("c1"))
		if refunds.n() != 0 || turnEnds(s) != 0 {
			t.Fatalf("work nobody woke ran: refund ran %d times", refunds.n())
		}
		due := w.due(t, h)
		if len(due) != 1 || due[0].ID != s.Key().ID {
			t.Fatalf("Due = %v", due)
		}
		if _, err := h.Wake(ctx, due[0]); err != nil {
			t.Fatal(err)
		}
		if refunds.n() != 1 || turnEnds(s) != 2 || len(w.due(t, h)) != 0 {
			t.Fatalf("refund ran %d times; %d turn ends; due %v", refunds.n(), turnEnds(s), w.due(t, h))
		}
		if got := contextTexts(s); !equalStrings(got, []string{"refund", "refunded", "next", "next done"}) {
			t.Errorf("Context = %v", got)
		}
		if res, err := wait(t, queued); err != nil || res.Text() != "next done" {
			t.Errorf("the queued turn = %v, %v", res, err)
		}
	})
}

// After a restart the worker's boot asks Due: a session whose approval was
// decided before the crash, with a Send queued behind it, is listed from
// a fresh handle on the same file, and one wake runs the approved call
// once and then the queued turn.
func TestDueAfterRestart(t *testing.T) {
	ctx := context.Background()
	c := newFakeClock()
	path := filepath.Join(t.TempDir(), "s.db")
	w := &world{t: t, clock: c}
	w.st = sqliteAt(t, path, w.settings()...)
	var refunds runs
	agent := func(turns ...wefttest.Step) *core.Agent {
		return core.New(wefttest.Script(turns...), effect("refund", &refunds, nil, core.RequireApproval()), core.Name("test-agent"))
	}
	s := w.create(w.proc(), agent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})))
	if _, err := s.Send(ctx, core.User("refund")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if _, err := s.Send(ctx, core.User("next")); err != nil {
		t.Fatal(err)
	}
	decide(t, ctx, s, approveCall("c1"))
	// The process stops here: nothing woke the session.

	h := mustWorker(t, sqliteAt(t, path, w.settings()...), mustDefine(t, agent(wefttest.Say("refunded"), wefttest.Say("next done"))))
	due, err := h.Due(ctx)
	if err != nil || len(due) != 1 || due[0].ID != s.Key().ID {
		t.Fatalf("Due after the restart = %v, %v", due, err)
	}
	if _, err := h.Wake(ctx, due[0]); err != nil {
		t.Fatal(err)
	}
	if refunds.n() != 1 || turnEnds(s) != 2 {
		t.Fatalf("refund ran %d times; %d turn ends", refunds.n(), turnEnds(s))
	}
}

// Stopping a process does not wait for work it never woke: the queued
// turn stays queued in the storage for the next process, which runs it, and the handle Send returned reads its answer.
func TestStopLeavesQueuedWork(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s, err := startNew(ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	if err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("held"))
	if err != nil {
		t.Fatal(err)
	}
	if err := closeSession(ctx, s); err != nil {
		t.Fatal(err)
	}
	if st := stateNow(turn); st != thread.TurnQueued {
		t.Fatalf("the queued turn after Close = %v, want queued", st)
	}
	again := reopenManual(t, ctx, st, s)
	t.Cleanup(func() { _ = closeSession(ctx, again) })
	if q := queueOf(t, again); len(q) != 1 || q[0].Message.Text() != "held" {
		t.Fatalf("Queue after the reopen = %+v", q)
	}
	ran, err := attach(ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("ran")), core.Name("test-agent")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = closeSession(ctx, ran) })
	next, err := continueTurn(ctx, ran)
	if err != nil || next == nil {
		t.Fatalf("Continue = %v, %v", next, err)
	}
	if res, err := wait(t, next); err != nil || res.Text() != "ran" {
		t.Fatalf("the queued turn = %v, %v", res, err)
	}
	if res, err := wait(t, turn); err != nil || res.Text() != "ran" {
		t.Fatalf("the closed Session's handle = %v, %v", res, err)
	}
}

// A session whose only undecided request has lapsed is due at its
// deadline — asking changes nothing — and the wake settles the request
// as expired, never running the call, and carries the turn on. On both
// stores, across a restart.
func TestDueAtALapsedRequest(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var refunds runs
		agent := func(turns ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(turns...), effect("refund", &refunds, nil, core.RequireApproval()), core.Name("test-agent"))
		}
		s := w.create(w.proc(), agent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})), thread.ApprovalExpiry(10*time.Minute))
		if _, err := s.Send(ctx, core.User("refund")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		h := mustWorker(t, w.st, mustDefine(t, agent(wefttest.Say("expired, then")), thread.ApprovalExpiry(10*time.Minute)))
		if due := w.due(t, h); len(due) != 0 {
			t.Fatalf("due before the deadline: %v", due)
		}
		w.clock.Advance(10*time.Minute + time.Second)
		due := w.due(t, h)
		if len(due) != 1 || len(mustPending(t, s)) != 1 {
			t.Fatalf("at the deadline: due %v, Pending %+v", due, mustPending(t, s))
		}
		if _, err := h.Wake(ctx, due[0]); err != nil {
			t.Fatal(err)
		}
		r, ok := resultOf(s, "c1")
		if !ok || !r.IsError || refunds.n() != 0 || len(mustPending(t, s)) != 0 || turnEnds(s) != 1 {
			t.Fatalf("refund reads %+v; ran %d times; Pending %+v", r, refunds.n(), mustPending(t, s))
		}
	})
}

// A turn a crash cut off is due only once the dead writer's lease has
// lapsed (Due skips a live lease, J11); until then the turn is running,
// not cut off. Then a wake takes that open turn — never a new one
// — and its wake recovers it.
//
// Format 8: format 7's cut-off check (and its per-turn cache) is gone:
// the open turn is on the fold, and an open turn is never read as ended.
func TestDueListsACrashedTurnOnceItsLeaseLapses(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var lookups runs
		p := w.proc()
		agent := func(p *proc, turns ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(turns...), effect("lookup", &lookups, p, core.Idempotent()), core.Name("test-agent"))
		}
		a := w.create(p, agent(p, wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"})))
		sent, err := a.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		h := mustWorker(t, w.st, mustDefine(t, agent(nil, wefttest.Say("done"))))
		if due := w.due(t, h); len(due) != 0 {
			t.Fatalf("due under the dead writer's live lease: %v", due)
		}
		w.lapse()
		if due := w.due(t, h); len(due) != 1 || due[0].ID != w.id {
			t.Fatalf("due after the lease lapsed = %v", due)
		}
		b := w.open(agent(nil, wefttest.Say("done")))
		turn, err := continueTurn(ctx, b)
		if err != nil || turn == nil || turn.ID() != sent.ID() {
			t.Fatalf("Continue = %v, %v; want the open turn %s", turn, err, sent.ID())
		}
		if res, err := wait(t, turn); err != nil || res.Text() != "done" {
			t.Fatalf("the recovered turn = %v, %v", res, err)
		}
		if lookups.n() != 2 || countKind(b, journal.KindTurn) != 2 {
			t.Errorf("lookup ran %d times (a Safe call runs again); %d turn records", lookups.n(), countKind(b, journal.KindTurn))
		}
	})
}
