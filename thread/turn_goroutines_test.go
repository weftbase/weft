package thread_test

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// settleGoroutines waits until at most n goroutines run, yielding the
// processor while it looks; past the guard it fails the test with the
// count it saw.
func settleGoroutines(t *testing.T, n int) {
	t.Helper()
	start := time.Now()
	for runtime.NumGoroutine() > n {
		if time.Since(start) > guard {
			t.Fatalf("%d goroutines, want at most %d", runtime.NumGoroutine(), n)
		}
		runtime.Gosched()
	}
}

// Sessions with live turn handles and callers waiting on them cost no
// goroutine of their own: each Wait runs on its caller's goroutine, and
// an idle Worker's Run holds the same few goroutines whatever the number
// of sessions. Once every turn has settled the
// count is back to where it was.
func TestWaitersCostNoGoroutinePerSession(t *testing.T) {
	const n = 200
	const slack = 16 // the Storage's timer goroutine, the runtime's own
	ctx := context.Background()
	st := thread.Memory()
	t.Cleanup(func() { _ = st.Close() })
	runtime.GC()
	base := runtime.NumGoroutine()

	type live struct {
		s              *thread.Session
		parked, queued *thread.Turn
	}
	sessions := make([]live, n)
	for i := range sessions {
		// A definition per session: each plays its own script.
		agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("done")),
			core.Name(fmt.Sprintf("refunds-%d", i)), quorumRefundTool(&ranLog{}, 1))
		s, err := startNewAuto(t, ctx, st, agent)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = closeSession(context.Background(), s) })
		first, err := s.Send(ctx, core.User("refund"))
		if err != nil {
			t.Fatal(err)
		}
		if res, err := first.Wait(ctx); err != nil || res.State != thread.TurnAwaitingApproval {
			t.Fatalf("session %d: %+v, %v; want awaiting approval", i, res, err)
		}
		second, err := s.Send(ctx, core.User("and then"))
		if err != nil {
			t.Fatal(err)
		}
		sessions[i] = live{s: s, parked: first, queued: second}
	}
	for _, l := range sessions {
		if err := waitIdle(ctx, l.s); err != nil {
			t.Fatal(err)
		}
	}
	waits := make(chan waitResult, n)
	parked := make(chan struct{}, n)
	for _, l := range sessions {
		var once sync.Once
		thread.SetTestHookWaiting(l.s, func() { once.Do(func() { parked <- struct{}{} }) })
		go func() {
			res, err := l.queued.Wait(ctx)
			waits <- waitResult{res, err}
		}()
	}
	for range n {
		recv(t, parked, "a waiter parks")
	}
	t.Logf("%d sessions, %d waiters: %d goroutines beyond the waiters' own", n, n, runtime.NumGoroutine()-base-n)
	// Settled, not at once: on a slow machine the waiters' timers are still
	// ending. One goroutine a session would stay.
	settleGoroutines(t, base+n+slack)
	for _, l := range sessions {
		if err := l.parked.Cancel(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for range n {
		if w := recv(t, waits, "a waiter returns"); w.err != nil || w.res.State != thread.TurnAnswered {
			t.Fatalf("queued turn = %+v, %v; want answered", w.res, w.err)
		}
	}
	mustClose(t, ctx, sessions[0].s) // the process's Run returns
	settleGoroutines(t, base)
}
