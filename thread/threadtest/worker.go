package threadtest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/internal/runhook"
)

// The hooks thread registers for the kit (runhook): a test binary whose
// thread registered another type stops here at start-up.
var (
	runHook    = runhook.Hooks.Run.(func(*thread.Worker, context.Context, func(), ...thread.WorkerOption) error)
	idleHook   = runhook.Hooks.Idle.(func(*thread.Worker, context.Context) error)
	busyHook   = runhook.Hooks.Busy.(func(*thread.Worker) string)
	clockHook  = runhook.Hooks.Clock.(func(*thread.Worker) thread.Clock)
	listenHook = runhook.Hooks.Listening.(func(*thread.Turn, context.Context) error)
)

// maxBound bounds WaitIdle and RunWorker's cleanup: a minute of wall
// time at most, less in a test whose deadline comes sooner.
const maxBound = time.Minute

// boundMargin is how long before the test's own deadline the kit gives
// up, so its failure, which names what the Worker is busy with, is
// reported instead of go test's timeout panic.
const boundMargin = 5 * time.Second

// bound returns the context the kit waits under: it ends after
// maxBound, or sooner, boundMargin before t's deadline (half the time
// left when that is shorter). It is the kit's only use of the wall
// clock, and it only ever fails a test: a wait that ends in time never
// reads it.
func bound(t testing.TB) (context.Context, context.CancelFunc) {
	d := maxBound
	if dl, ok := t.(interface{ Deadline() (time.Time, bool) }); ok {
		if at, ok := dl.Deadline(); ok {
			left := time.Until(at)
			d = min(d, max(left-min(boundMargin, left/2), 0))
		}
	}
	return context.WithTimeout(context.Background(), d)
}

// inBubble reports whether t runs inside a testing/synctest bubble,
// where its Deadline panics: the kit's wall-clock bound and its Clock
// have no meaning there.
func inBubble(t testing.TB) (bubbled bool) {
	dl, ok := t.(interface{ Deadline() (time.Time, bool) })
	if !ok {
		return false
	}
	defer func() {
		if r := recover(); r != nil {
			bubbled = strings.Contains(fmt.Sprint(r), "synctest")
			if !bubbled {
				panic(r)
			}
		}
	}()
	dl.Deadline()
	return false
}

// noBubble fails t when it runs inside a synctest bubble.
func noBubble(t testing.TB) {
	t.Helper()
	if inBubble(t) {
		t.Fatalf("threadtest cannot be used inside a synctest bubble: inside a bubble use time.Sleep and synctest.Wait")
	}
}

// pending describes the timers pending on w's Storage clock relative to
// its time ("+15s, +27s"), when the clock is a Clock of this package.
func pending(w *thread.Worker) string {
	c, ok := clockHook(w).(*Clock)
	if !ok {
		return ""
	}
	now, at := c.Now(), c.Pending()
	if len(at) == 0 {
		return "pending timers: none"
	}
	out := make([]string, len(at))
	for i, a := range at {
		out[i] = "+" + a.Sub(now).String()
	}
	return "pending timers: " + strings.Join(out, ", ")
}

// RunWorker runs w's Run (thread.Worker.Run) under opts until the test
// ends. It returns once the Run listens for the rows offered through
// w's Storage and has swept the sessions already due, so a Send right
// after is run at once. The kit applies thread.ShutdownGrace(0) after
// opts: at the test's cleanup the Run ends and cancels at once the wakes
// still running (a grace on a Clock nobody advances would never pass),
// and the cleanup waits for Run to return; Run returns only once every
// wake it started, and its post-wake work, has returned, so nothing of
// the Worker runs after the test.
//
// RunWorker fails the test when Run refuses to start (a closed Storage,
// a Worker already running, an option out of range), and reports an
// error Run returns at the end, but one matching thread.ErrClosed: a
// test that closes its Storage ends the Run that way. The test's
// cleanups run in reverse order of registration, so a Storage whose
// Close was registered before RunWorker is closed after the Run ended.
// A tool handler or an OnApproval hook that ignores its context holds
// the Run: the cleanup then fails the test once the bound passes (a
// minute of wall time, or sooner, shortly before the test's deadline),
// naming what the Worker is busy with and the timers pending on a Clock
// of this package, and leaves the Run behind. That bound only fails a test.
//
// Call RunWorker from the test's goroutine, never inside a
// testing/synctest bubble: there it fails the test at once (a bubble
// needs no kit: time.Sleep moves its clock, synctest.Wait waits for its
// goroutines). Any number of Workers may run on one Storage, each
// serving its own definitions; WaitIdle speaks for one of them.
func RunWorker(t testing.TB, w *thread.Worker, opts ...thread.WorkerOption) {
	t.Helper()
	noBubble(t)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- runHook(w, ctx, func() { close(ready) }, opts...) }()
	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("threadtest: RunWorker: the Worker's Run returned before it ran: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		bctx, stop := bound(t)
		defer stop()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, thread.ErrClosed) {
				t.Errorf("threadtest: the Worker's Run returned: %v", err)
			}
		case <-bctx.Done():
			t.Errorf("threadtest: the Worker's Run did not return after the test (a handler that ignores its context?); still busy: %s; %s", busyHook(w), pending(w))
		}
	})
}

// WaitIdle waits until w's running Run has nothing to do at the
// Storage clock's current time, without sleeping and without polling.
// When it returns:
//
//   - every session due now (a row sent to it, a wake time the clock
//     reached: an approval's expiry, a child's deadline, the end of a
//     failed wake's back-off) has been woken, and no wake of w is queued
//     or running;
//   - every wake's post-wake work (OnApproval, the flush of its records)
//     has returned;
//   - the work those wakes left due now (a child session a wake started,
//     a parent its child's answer reached) has run too;
//   - w's Run has taken its own sweep of due sessions that the clock
//     reached (an Advance fires its timer): until the clock moves or a
//     row is offered through w's Storage, w starts no wake by itself,
//     so a row another Storage offers now waits for the next WaitIdle
//     or Advance.
//
// It speaks only for w: a session another Worker serves, on this
// Storage or in another process, or one whose lease another wake holds,
// is that Worker's. A session due later than the clock's time is not
// waited for: move the clock (Clock.Advance) and call WaitIdle again. A
// wake waiting on the clock while it runs (a model timeout, an
// approval rule's bound) is still running: wait for its timer with
// Clock.WaitArmed, then Advance, then WaitIdle.
//
// A wake that runs holds its session's lease on the same clock: an
// Advance of 0.9 × the Storage's LeaseTTL or more fences it (it ends with
// ErrLeaseLost, its turn still running), and one of the full TTL or more
// lets w claim the session again, at once or after it rested for a lease
// TTL, and run the step again, with new timers (see Clock.WaitArmed).
//
// WaitIdle fails the test when w runs no Run, when its sweep of due
// sessions fails (a closed Storage), and when w is still busy once the
// bound passes (a minute of wall time, or sooner, shortly before the
// test's deadline): a tool blocked on the test, a timer the test did not
// advance to. The failure names each session still queued or running
// and what its wake is doing, and, on a Clock of this package, the
// timers pending relative to its time ("pending timers: +15s, +27s,
// +1m0s"). The bound is wall-clock time and only ever fails a test: a
// WaitIdle that returns never read it. Call WaitIdle from the test's
// goroutine, never inside a testing/synctest bubble: there it fails the
// test at once.
func WaitIdle(t testing.TB, w *thread.Worker) {
	t.Helper()
	noBubble(t)
	ctx, cancel := bound(t)
	defer cancel()
	if err := idleHook(w, ctx); err != nil {
		if p := pending(w); p != "" && ctx.Err() != nil {
			t.Fatalf("threadtest: WaitIdle: %v; %s (a wake waits for a timer the clock has not reached: Advance to it; an Advance of 0.9 × the Storage's LeaseTTL or more fences a running wake and, past the TTL, runs it again: give the Storage a longer thread.LeaseTTL)", err, p)
		}
		t.Fatalf("threadtest: WaitIdle: %v", err)
	}
}

// WaitListening returns once a reader of turn's live events
// (turn.Events) is attached on the Storage turn was reached through:
// from then on that reader gets every live event the turn's model calls
// and tool calls send in this process (the deltas, ToolProgress), from
// the start of the next one. Start the read on its own goroutine, call
// WaitListening, then let the Worker run the turn. A reader on another
// Storage, or in another process, is attached on that Storage: pass the
// turn's handle from there (st2.Session(key).Turn(id)).
//
// It fails the test when no reader attaches within a minute at most
// (sooner before the test's deadline). Call it from the test's
// goroutine, never inside a testing/synctest bubble: there it fails the
// test at once (in a bubble, synctest.Wait after starting the read is
// the same wait).
func WaitListening(t testing.TB, turn *thread.Turn) {
	t.Helper()
	noBubble(t)
	ctx, cancel := bound(t)
	defer cancel()
	if err := listenHook(turn, ctx); err != nil {
		t.Fatalf("threadtest: WaitListening: no reader of turn %q attached: %v (start the read, turn.Events, on its own goroutine first)", turn.ID(), err)
	}
}
