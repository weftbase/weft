package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Clock is a worker's local monotonic clock.
// The engine only subtracts its readings and waits on its timers: it never
// reads a time of day from it, so every time rule stays on the store's
// clock (J6). Worker.Clock nil is the system's monotonic clock.
type Clock interface {
	Now() time.Time
	// TimerAt returns a timer that fires once the clock reads at or
	// later. An absolute time, so a reading taken before the timer is
	// made cannot stretch it.
	TimerAt(at time.Time) Timer
}

// Timer is a one-shot timer of a Clock.
type Timer interface {
	C() <-chan time.Time
	Stop() bool // reports whether the call stopped a pending timer
}

// LeaseEpsilon is the lease margin ε: a wake treats its lease as lost once
// ttl·(1−ε) has passed on its local clock since it sent the Claim or
// Renew that set it. The store counts the TTL from later (when it got the
// call), so the margin covers rate drift between the two clocks and a
// write already in flight when the local timer runs out.
const LeaseEpsilon = 0.1

// ErrLeaseLost is returned when a wake's local timer ran out before a
// renew: the wake canceled its handlers and its model
// call and wrote nothing more. It is an ErrFenced.
var ErrLeaseLost = sentinel.Wrap("lease lost on the local timer: "+journal.ErrFenced.Error(), journal.ErrFenced)

// boundCtx is a context that tells its deadline: the moment the engine
// cancels it, counted on the worker's Clock.
type boundCtx struct {
	context.Context
	deadline time.Time
}

func (c boundCtx) Deadline() (time.Time, bool) { return c.deadline, true }

// withBound is ctx telling the bound the engine enforces on the function
// it is given to: at, on clock, or ctx's own deadline when that is
// earlier. It cancels nothing: the timer that watches at does. A handler
// reads a deadline against the time of day, which clock need not tell (a
// test's clock), so the deadline is the system's time plus what is left
// until at.
func withBound(ctx context.Context, clock Clock, at time.Time) context.Context {
	deadline := time.Now().Add(at.Sub(clock.Now()))
	if own, ok := ctx.Deadline(); ok && own.Before(deadline) {
		return ctx
	}
	return boundCtx{ctx, deadline}
}

type systemClock struct{}

// clockOr is c, or the system's clock when c is nil.
func clockOr(c Clock) Clock {
	if c == nil {
		return systemClock{}
	}
	return c
}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) TimerAt(at time.Time) Timer { return systemTimer{time.NewTimer(time.Until(at))} }

type systemTimer struct{ t *time.Timer }

func (t systemTimer) C() <-chan time.Time { return t.t.C }
func (t systemTimer) Stop() bool          { return t.t.Stop() }

// lease is a wake's hold on its session: the opaque token Claim returned,
// the store's last known now (J6), and the local time the call that set
// the lease was sent. Every fenced store call of the wake goes through it,
// and lease loss is judged here alone, from the local timer, the token and
// the store's fencing errors. The session header's Gen is never used: a
// delete-and-recreate may keep it, and the epoch and holder name with it,
// while the token, which carries the session's nonce, is fenced.
//
// Lease discipline: the lease counts from the send of the
// Claim or Renew that set it, on the worker's monotonic clock. It is lost
// at ttl·(1−LeaseEpsilon) and renewed once half the TTL is gone: before a
// store call, a dispatch or a model call that comes later than that, and
// in the background while the wake waits on a model call or tools. There
// is no Renew per call.
//
// The lost point is enforced by a watchdog, not only checked: ctx, the
// context of every store call, model call and handler of the wake, is
// canceled with ErrLeaseLost once the local clock reaches it, re-armed
// at each Claim or Renew that succeeds. A store call that hangs (SQLite
// busy, a Postgres lock) cannot keep handlers running past the point a
// new worker may claim the session and re-run its Safe or Keyed calls.
type lease struct {
	w     *Worker
	k     journal.SessionKey
	token string
	now   time.Time
	clock Clock
	sent  time.Time // local time the Claim or last Renew was sent
	// nowSent is the local time the store call that gave now was sent:
	// the push budget adds the local time since.
	nowSent time.Time
	ctx     context.Context
	cancel  context.CancelCauseFunc
	rearm   chan time.Time // the watchdog's next lost point
	done    chan struct{}  // closed by stop

	mu      sync.Mutex
	rcancel context.CancelCauseFunc // the renew in flight, if any
	expired bool                    // the lost point came while it was in flight
}

// newLease starts the lease a Claim sent at sent returned, and its
// watchdog, under ctx. The caller stops it when the wake returns.
func newLease(ctx context.Context, w *Worker, k journal.SessionKey, l journal.Lease, sent time.Time) *lease {
	lctx, cancel := context.WithCancelCause(ctx)
	ls := &lease{w: w, k: k, token: l.Token, now: l.Now, clock: w.Clock, sent: sent, nowSent: sent, ctx: lctx, cancel: cancel,
		rearm: make(chan time.Time, 1), done: make(chan struct{})}
	go ls.watch(ls.lostAt())
	return ls
}

// watch cancels the lease's context with ErrLeaseLost once the local
// clock reaches the lost point, moved by every rearm. A renew in flight
// then is cut off instead, and its outcome decides: sent before the lost
// point, it sets a new one if the store answers it.
func (l *lease) watch(at time.Time) {
	for {
		t := l.clock.TimerAt(at)
		select {
		case <-t.C():
			if !l.expire() {
				return
			}
			select {
			case at = <-l.rearm:
			case <-l.done:
				return
			}
		case at = <-l.rearm:
			t.Stop()
		case <-l.done:
			t.Stop()
			return
		}
	}
}

// expire acts at the lost point: with no renew in flight it cancels the
// lease's context and reports false; with one, it cuts that renew off
// and reports true (renew cancels the context if the renew fails).
func (l *lease) expire() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.clock.Now().Before(l.lostAt()) {
		return true // re-armed meanwhile: the new lost point is on its way
	}
	if l.rcancel == nil {
		l.cancel(ErrLeaseLost)
		return false
	}
	l.expired = true
	l.rcancel(ErrLeaseLost)
	return true
}

// stop ends the watchdog and cancels the lease's context.
func (l *lease) stop() {
	close(l.done)
	l.cancel(context.Canceled)
}

// set records a Renew sent at sent that the store answered with now, and
// re-arms the watchdog at the new lost point. The caller holds mu.
func (l *lease) set(sent, now time.Time) {
	l.sent, l.now, l.nowSent = sent, now, sent
	select {
	case <-l.rearm: // a lost point the watchdog has not taken yet
	default:
	}
	l.rearm <- l.lostAt()
}

// fenced is a store call's err, marked ErrLeaseLost when the watchdog
// cut the call off: ErrLeaseLost alone for the context's own error, else
// both, so the store's answer still matches.
func (l *lease) fenced(err error) error {
	switch {
	case err == nil, !errors.Is(context.Cause(l.ctx), ErrLeaseLost), errors.Is(err, ErrLeaseLost):
		return err
	case errors.Is(err, context.Canceled):
		return ErrLeaseLost
	}
	return fmt.Errorf("%w: %w", ErrLeaseLost, err)
}

func (l *lease) renewAt() time.Time { return l.sent.Add(l.w.TTL / 2) }

func (l *lease) lostAt() time.Time {
	return l.sent.Add(time.Duration(float64(l.w.TTL) * (1 - LeaseEpsilon)))
}

// elapsed is the time the wake has taken since the claim, on the store's
// clock up to its last known now, plus the local time since the call that
// gave it was sent: the wake spends time between store calls too.
func (l *lease) elapsed(start time.Time) time.Duration {
	return l.now.Sub(start) + l.clock.Now().Sub(l.nowSent)
}

// keep checks the lease on the local timer before the wake acts on the
// session: ErrLeaseLost once it ran out, a renew once half the TTL is
// gone, nothing otherwise. A failed renew returns the store's error. The
// renew runs under the lease's context, which the watchdog cancels at the
// lost point: a renew still unanswered then returns ErrLeaseLost. Once
// the lease's context ended, keep returns its cause: ErrLeaseLost from
// the watchdog, the host's own cause (context.Canceled) when the host
// canceled, which is not a fenced lease.
func (l *lease) keep() error {
	now := l.clock.Now()
	switch {
	case l.ctx.Err() != nil:
		return context.Cause(l.ctx)
	case !now.Before(l.lostAt()):
		return ErrLeaseLost
	case now.Before(l.renewAt()):
		return nil
	}
	if l.w.hit(Boundary{Kind: BRenewBefore}) {
		return ErrKilled
	}
	if err := l.renew(); err != nil {
		return err
	}
	if l.w.hit(Boundary{Kind: BRenewAfter}) {
		return ErrKilled
	}
	return nil
}

// renew sends Renew under a context the watchdog cuts off at the lost
// point; answered, the lease counts from its send. Cut off and failed, it
// returns ErrLeaseLost and the lease's context is canceled.
func (l *lease) renew() error {
	rctx, rcancel := context.WithCancelCause(l.ctx)
	defer rcancel(nil)
	sent := l.clock.Now()
	l.mu.Lock()
	l.rcancel, l.expired = rcancel, false
	l.mu.Unlock()
	at, _, err := l.w.Store.Renew(rctx, l.k, l.token, l.w.TTL)
	l.mu.Lock()
	l.rcancel = nil
	switch {
	case err == nil:
		l.set(sent, at)
	case l.expired:
		l.cancel(ErrLeaseLost)
	}
	l.mu.Unlock()
	if err != nil && errors.Is(context.Cause(rctx), ErrLeaseLost) {
		return ErrLeaseLost
	}
	return err
}

// await blocks until c delivers, renewing the lease in the background
// meanwhile (also while a model call or tool runs). It returns the
// lease's error when a renew fails or the local timer runs out, and the
// context's cause when it ends.
func await[T any](l *lease, c <-chan T) (T, error) {
	var zero T
	for {
		t := l.clock.TimerAt(l.renewAt())
		select {
		case v := <-c:
			t.Stop()
			return v, nil
		case <-l.ctx.Done():
			t.Stop()
			return zero, context.Cause(l.ctx)
		case <-t.C():
			if err := l.keep(); err != nil {
				return zero, err
			}
		}
	}
}

// awaitOrRows is await that also returns, poked, when rows delivers (a
// row was offered) and after each renewal of the lease (a row offered
// through another process): the caller then reads the inbox and awaits
// again.
func awaitOrRows[T any](l *lease, c <-chan T, rows <-chan struct{}) (v T, poked bool, err error) {
	t := l.clock.TimerAt(l.renewAt())
	defer t.Stop()
	select {
	case v := <-c:
		return v, false, nil
	case <-rows:
		return v, true, nil
	case <-l.ctx.Done():
		return v, false, context.Cause(l.ctx)
	case <-t.C():
		if err := l.keep(); err != nil {
			return v, false, err
		}
		return v, true, nil
	}
}

// lost reports, after an ErrConflict, whether this wake's lease is gone.
// Append checks for a repeat before the token, so a zombie whose record ids
// another writer used meanwhile gets ErrConflict, not ErrFenced; a Renew
// with the token tells the two apart. A renew that succeeds means the lease
// is live and the conflict is the batch's own (a writer bug). A renew that
// fails for any reason, or is cut off at the lost point, counts as lost:
// hand-off is the safe side.
func (l *lease) lost() bool { return l.renew() != nil }

// append is the fenced Append after the head seq `after`, once the lease
// is kept. The batch's stored At, later than any now the wake knew,
// becomes the wake's now.
func (l *lease) append(after uint64, b journal.Batch) ([]uint64, time.Time, error) {
	if err := l.keep(); err != nil {
		return nil, time.Time{}, err
	}
	sent := l.clock.Now()
	seqs, at, err := l.w.Store.Append(l.ctx, l.k, journal.AppendCond{Token: l.token, After: after}, b)
	if err != nil {
		return nil, time.Time{}, l.fenced(err)
	}
	if at.After(l.now) {
		l.now, l.nowSent = at, sent
	}
	return seqs, at, nil
}

// release ends the lease, once it is kept, and sets the session's next
// wake (zero: none). A lease lost on the local timer is not released: the
// wake writes nothing more.
func (l *lease) release(wake time.Time) error {
	if err := l.keep(); err != nil {
		return err
	}
	return l.fenced(l.w.Store.Release(l.ctx, l.k, l.token, wake))
}

// releaseCut ends the lease of a wake its host cut off (host, its
// context, ended), so the session is due again at once, on the store's
// last known now, instead of once its TTL lapses: under host's context
// without its cancellation, for handOffTimeout, the bound of the
// hand-off's offers. It writes no record, so whatever append the cut
// left in doubt, the next claim reads the journal as it stands. A
// release the store refuses because rows are unread renews the lease for
// a millisecond, the shortest lease a store grants, instead: the rows'
// offers have made the session due, and it is woken once that lapses. A
// lease already lost on the local timer is left alone; one whose release
// fails otherwise lapses at its TTL.
func (l *lease) releaseCut(host context.Context) { l.end(host) }

// releaseRefused ends the lease of a wake that refused the session for what
// its records hold (Unreadable), as releaseCut does: the next wake meets the same refusal at once, not a held lease that
// reads as nothing to do. With rows unread it returns once the millisecond
// they leave the lease has passed.
func (l *lease) releaseRefused(host context.Context) {
	if l.end(host) {
		time.Sleep(2 * time.Millisecond) // the store's time, not l.clock's
	}
}

// end is releaseCut; brief reports that it renewed the lease for a millisecond instead.
func (l *lease) end(host context.Context) (brief bool) {
	if errors.Is(context.Cause(l.ctx), ErrLeaseLost) || !l.clock.Now().Before(l.lostAt()) {
		return false
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(host), handOffTimeout)
	defer cancel()
	if err := l.w.Store.Release(ctx, l.k, l.token, l.now); !errors.Is(err, journal.ErrInboxNotEmpty) {
		return false
	}
	_, _, err := l.w.Store.Renew(ctx, l.k, l.token, time.Millisecond) // failed: the lease lapses at its TTL
	return err == nil
}
