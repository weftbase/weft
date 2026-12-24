package threadtest

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/weftbase/weft/thread"
)

// Clock is a thread.Clock that moves only when the test moves it. Give
// it to a Storage (thread.WithClock): the store's time, every lease and
// deadline, approval expiries, the back-off of a failed wake and a
// Worker's sweeps of due sessions then all read it and wait on its
// timers, so a test moves time with Advance instead of waiting for it.
//
// A Clock is safe for concurrent use.
type Clock struct {
	mu      sync.Mutex
	now     time.Time
	pending []*clockTimer // armed, not fired nor stopped
	waiters []armWaiter   // WaitArmed calls waiting for a timer
}

// armWaiter is a WaitArmed call: armed is closed once a timer for at is
// armed.
type armWaiter struct {
	at    time.Time
	armed chan struct{}
}

// NewClock returns a Clock that reads start until it is advanced.
func NewClock(start time.Time) *Clock { return &Clock{now: start} }

// Now returns the clock's time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// TimerAt returns a timer that fires once the clock reads at or later:
// at once when it already does, else in the Advance that reaches at.
// The timer fires once; its channel has room for that one value, the
// clock's time when it fired.
func (c *Clock) TimerAt(at time.Time) thread.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &clockTimer{c: c, at: at, ch: make(chan time.Time, 1)}
	c.waiters = slices.DeleteFunc(c.waiters, func(w armWaiter) bool {
		if !w.at.Equal(at) {
			return false
		}
		close(w.armed)
		return true
	})
	if !at.After(c.now) {
		t.ch <- c.now
		return t
	}
	c.pending = append(c.pending, t)
	return t
}

// Advance moves the clock forward by d and fires every timer the new
// time reaches, earliest first (timers due at one time in the order
// they were armed). When Advance returns, each of those timers' channels
// holds its value, so a goroutine waiting on one of them can go on; the
// goroutine itself may not have run yet. For a Worker's share of that
// work (its sweep finding the sessions now due, the wakes it starts,
// a wake waiting on a deadline), call WaitIdle after Advance. Advance
// panics when d is negative: the clock never goes back.
func (c *Clock) Advance(d time.Duration) {
	if d < 0 {
		panic("threadtest: Clock.Advance by a negative duration")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	var due []*clockTimer
	c.pending = slices.DeleteFunc(c.pending, func(t *clockTimer) bool {
		if t.at.After(c.now) {
			return false
		}
		due = append(due, t)
		return true
	})
	slices.SortStableFunc(due, func(a, b *clockTimer) int { return a.at.Compare(b.at) })
	for _, t := range due {
		t.ch <- c.now
	}
}

// WaitArmed blocks until a timer for exactly at is armed on the clock
// (TimerAt(at)), or ctx ends: at once when such a timer is pending, else
// when the next TimerAt(at) call arms it. It neither polls nor sleeps:
// TimerAt wakes it. A test calls it before Advance when a goroutine arms a
// timer while it runs, a wake's model timeout or an approval rule's bound, so
// the Advance cannot pass the timer before it is armed. It returns
// ctx's error when ctx ends first. For a definition's ModelTimeout d, at is
// the model call's start plus d: clock.Now().Add(d) while nobody moves
// the clock between the Send and the wait.
//
// A wake that runs holds its session's lease on the same clock: it
// renews the lease once half the Storage's LeaseTTL is gone and loses it
// at 0.9 of it (15s and 27s of the default 30s). An Advance fires every
// timer it passes at once: one shorter than 0.9 × LeaseTTL renews the
// lease late, in time. An Advance of 0.9 × LeaseTTL or more fences the
// running wake: it ends with ErrLeaseLost and writes nothing more; its
// turn stays running. Under the full TTL the session's lease still holds
// in the store and the Worker goes idle; at the TTL or more the Worker
// claims the session again, at once or after it rested for a lease TTL,
// and the new wake runs the step again, arming new timers. To advance a
// running wake's timer that far, give the Storage a longer LeaseTTL
// (thread.LeaseTTL).
func (c *Clock) WaitArmed(ctx context.Context, at time.Time) error {
	c.mu.Lock()
	if slices.ContainsFunc(c.pending, func(t *clockTimer) bool { return t.at.Equal(at) }) {
		c.mu.Unlock()
		return nil
	}
	w := armWaiter{at: at, armed: make(chan struct{})}
	c.waiters = append(c.waiters, w)
	c.mu.Unlock()
	select {
	case <-w.armed:
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		c.waiters = slices.DeleteFunc(c.waiters, func(o armWaiter) bool { return o.armed == w.armed })
		c.mu.Unlock()
		select {
		case <-w.armed: // armed as ctx ended
			return nil
		default:
			return ctx.Err()
		}
	}
}

// Pending returns a snapshot of the times of the timers armed on the
// clock that have neither fired nor been stopped, earliest first: for a
// leak check at a test's end. It includes weft's own timers on a
// Storage's clock (a Worker's sweep, the cache's idle sweep, a wake's
// lease, a reader's poll), so a count or a time other than the one a
// test expects exactly says little. A test waits for a timer with
// WaitArmed, never by polling Pending.
func (c *Clock) Pending() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Time, len(c.pending))
	for i, t := range c.pending {
		out[i] = t.at
	}
	slices.SortFunc(out, time.Time.Compare)
	return out
}

// clockTimer is a Clock's timer.
type clockTimer struct {
	c  *Clock
	at time.Time
	ch chan time.Time
}

func (t *clockTimer) C() <-chan time.Time { return t.ch }

// Stop disarms the timer and reports whether it was armed: false once
// it fired or was stopped.
func (t *clockTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	n := len(t.c.pending)
	t.c.pending = slices.DeleteFunc(t.c.pending, func(p *clockTimer) bool { return p == t })
	return len(t.c.pending) < n
}
