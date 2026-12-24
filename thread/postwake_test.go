package thread_test

import (
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A log provider stuck in Emit holds a wake's flush of its session
// records (a label's, here), after the wake released the session's
// lease: it does not keep the session from its next wake, so a turn of
// the same session runs at once in another slot. The flush is bounded by
// the lease TTL on the Storage's clock: once that passes, the slots the
// stuck flushes held are free and another session's turn runs. With a
// flush stuck again, Run still returns once its ShutdownGrace has passed.
func TestStuckEmitterStallsNoSession(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	st := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = st.Close() })
	lp := &stuckLogs{release: make(chan struct{}), entered: make(chan struct{}, 1)}
	defer close(lp.release) // after Run returned: the stuck emitters let go
	refunds := mustDefine(t, core.New(wefttest.Script(says(2)...), core.LoggerProvider(lp), core.Name("refunds")))
	billing := mustDefine(t, core.New(wefttest.Script(says(2)...), core.LoggerProvider(lp), core.Name("billing")))
	a, b := st.Session(thread.SessionKey{ID: "a"}), st.Session(thread.SessionKey{ID: "b"})
	for s, d := range map[*thread.Session]*thread.Definition{a: refunds, b: billing} {
		if _, err := s.Start(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	w := mustWorker(t, st, refunds, billing)
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	const grace = 10 * time.Second
	done := thread.RunWorker(runCtx, w, thread.Concurrency(2), thread.ShutdownGrace(grace))
	ttl := thread.DefaultLeaseTTL
	send := func(s *thread.Session, text string) *thread.Turn {
		t.Helper()
		turn, err := s.Send(ctx, core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		return turn
	}
	label := func(s *thread.Session) {
		t.Helper()
		if err := s.Label(ctx, mustLeaf(t, s), "checkpoint"); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := wait(t, send(a, "one")); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, send(b, "one")); err != nil {
		t.Fatal(err)
	}
	label(a)
	<-lp.entered                              // the wake that applied the label is stuck in its flush
	waitTimer(t, clock, clock.Now().Add(ttl)) // and its flush is bounded
	if _, err := wait(t, send(a, "two")); err != nil {
		t.Fatalf("a turn of a session whose last wake is stuck in its flush: %v", err)
	}

	clock.Advance(time.Millisecond) // b's flush is bounded after a's, at a time of its own
	label(b)
	waitTimer(t, clock, clock.Now().Add(ttl)) // both slots hold a stuck flush
	other := send(b, "two")
	clock.Advance(ttl)
	if _, err := wait(t, other); err != nil {
		t.Fatalf("another session's turn once the stuck flushes passed their bound: %v", err)
	}

	label(a)
	waitTimer(t, clock, clock.Now().Add(ttl)) // a flush is stuck again
	stop()
	waitTimer(t, clock, clock.Now().Add(grace))
	clock.Advance(grace)
	if err := done(); err != nil {
		t.Fatalf("Run after its grace = %v, want nil", err)
	}
}
