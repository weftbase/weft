package thread_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// A decision written by a process with no Worker (a front end on
// ExternalWorkers) wakes nothing in the Worker's process: the session
// is listed by Worker.Due at once, and Run, which is not told, picks it
// up at its next sweep, at most a second on: there is no OnDue.
func TestStoreOnlyDecisionIsDueAndRunPicksItUp(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		clock := newFakeClock()
		js := open(t, clock.Now)
		b := over(t, js, thread.WithClock(clock))
		front := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		ran := &argLog{}
		def := mustDefine(t, oneCallAgent("store-only", typedOrderTool(ran)))
		worker := mustWorker(t, b, def)
		s := b.Session(thread.SessionKey{ID: thread.NewSessionID()})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		threadtest.RunWorker(t, worker)
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, worker)
		pend, err := front.Session(s.Key()).ToolApprovals(ctx)
		if err != nil || len(pend) != 1 {
			t.Fatalf("ToolApprovals = %v, %v; want the parked call", pend, err)
		}

		if err := front.ToolApproval(pend[0].ID).Approve(ctx); err != nil {
			t.Fatal(err)
		}
		due, err := worker.Due(ctx)
		if err != nil || !slices.Contains(due, s.Key()) {
			t.Fatalf("Due after a store-only decision = %v, %v; want the session", due, err)
		}
		if st := stateNow(turn); st != thread.TurnAwaitingApproval || len(ran.snapshot()) != 0 {
			t.Fatalf("before a sweep the turn is %v and the tool ran %d times; want it waiting, unrun", st, len(ran.snapshot()))
		}

		// Run's next sweep is armed at most a second on; reaching it
		// applies the decision, with no other signal.
		timers := clock.Pending()
		if len(timers) == 0 {
			t.Fatal("Run armed no sweep")
		}
		next := slices.MinFunc(timers, func(a, b time.Time) int { return a.Compare(b) })
		if wait := next.Sub(clock.Now()); wait > time.Second {
			t.Fatalf("Run's next sweep is %v on, want at most a second", wait)
		}
		clock.Advance(next.Sub(clock.Now()))
		finish(t, turn)
		if got := ran.snapshot(); len(got) != 1 {
			t.Fatalf("the tool ran %v, want once after the sweep", got)
		}
	})
}
