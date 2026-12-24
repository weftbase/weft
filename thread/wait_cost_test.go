package thread_test

import (
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// waitArmed blocks until a timer of c fires at at (Clock.WaitArmed),
// failing the test past the guard.
func waitArmed(t *testing.T, c *threadtest.Clock, at time.Time, what string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), guard)
	defer cancel()
	if err := c.WaitArmed(ctx, at); err != nil {
		t.Fatalf("%s: no timer armed at %v: %v", what, at, err)
	}
}

// statSignal is a journal.Store that sends on stats at each Stat.
type statSignal struct {
	journal.Store
	stats chan struct{}
}

func (s statSignal) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	s.stats <- struct{}{}
	return st, err
}

// A read parked at rest (Turn.Events here; Turn.Wait and Session.Watch
// share the same follow) costs one Stat of its session per poll, the
// poll 100 ms after the wait parks or after a change, doubling to one
// second while nothing changes: about one Stat per second per followed
// session, whether or not a Worker runs on the reader's Storage (the
// poll is the Storage's, not the Worker's). A change found by the poll
// starts it again at 100 ms.
func TestParkedWaitCost(t *testing.T) {
	for _, withWorker := range []bool{false, true} {
		name := "no worker on the waiter's Storage"
		if withWorker {
			name = "on the running Worker's Storage"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			clock := newFakeClock()
			cs := statSignal{Store: memstore.New(clock.Now), stats: make(chan struct{}, 1024)}
			back := over(t, cs, thread.WithClock(clock))
			agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
			def, err := thread.Define("support", agent)
			if err != nil {
				t.Fatal(err)
			}
			worker := mustWorker(t, back, def)
			s := back.Session(thread.SessionKey{ID: "parked"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			turn, err := s.Send(ctx, core.User("refund it"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := worker.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
			waiterSt := over(t, cs, thread.WithClock(clock), thread.ExternalWorkers())
			if withWorker {
				waiterSt = back
				stop := thread.RunWorker(ctx, worker)
				defer func() { cancel(); _ = stop() }()
			}
			waiter := waiterSt.Session(s.Key())
			parked := make(chan struct{}, 16)
			thread.SetTestHookWaiting(waiter, func() { parked <- struct{}{} })
			go func() {
				for range waiter.Turn(turn.ID()).Events(ctx) { // follows the turn through its approval
				}
			}()
			recv(t, parked, "the read parks")

			first := true
			poll := func(d time.Duration) {
				t.Helper()
				waitArmed(t, clock, clock.Now().Add(d), "the poll "+d.String()+" ahead")
				if n := len(cs.stats); n > 0 && !first {
					t.Fatalf("%d Stats past the last poll's one", n)
				}
				for len(cs.stats) > 0 { // the setup's
					<-cs.stats
				}
				first = false
				clock.Advance(d)
				recv(t, cs.stats, "the poll's one Stat")
			}
			for _, d := range []time.Duration{100, 200, 400, 800, 1000, 1000, 1000, 1000} {
				poll(d * time.Millisecond)
			}
			// Another process changes the session: the poll finds it and
			// starts again at 100 ms.
			if err := over(t, cs, thread.WithClock(clock), thread.ExternalWorkers()).Session(s.Key()).SetInfo(ctx, thread.Title("renamed")); err != nil {
				t.Fatal(err)
			}
			waitArmed(t, clock, clock.Now().Add(time.Second), "the poll 1s ahead")
			clock.Advance(time.Second)
			waitArmed(t, clock, clock.Now().Add(100*time.Millisecond), "the poll restarted at 100ms")
		})
	}
}
