package journaltest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// renews counts successful Renews and lets a model call wait for one.
type renews struct {
	mu      sync.Mutex
	n       int
	changed chan struct{} // closed and replaced on every renew
}

func newRenews() *renews { return &renews{changed: make(chan struct{})} }

func (r *renews) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

// renewWait bounds a wait for a renew, so a broken lease timer fails the
// run instead of hanging it; it is never part of an assertion's timing.
const renewWait = 30 * time.Second

// await blocks until at least n renews have succeeded.
func (r *renews) await(ctx context.Context, n int) error {
	limit := time.After(renewWait)
	for {
		r.mu.Lock()
		got, ch := r.n, r.changed
		r.mu.Unlock()
		if got >= n {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-limit:
			return errors.New("the wake did not renew during a model call")
		}
	}
}

// renewStore counts successful Renews in r.
type renewStore struct {
	journal.Store
	r *renews
}

func (s renewStore) Renew(c context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	now, until, err := s.Store.Renew(c, k, token, ttl)
	if err == nil {
		s.r.mu.Lock()
		s.r.n++
		close(s.r.changed)
		s.r.changed = make(chan struct{})
		s.r.mu.Unlock()
	}
	return now, until, err
}

// slowRenews is how many half-TTL steps a slow model call takes: four,
// two TTLs.
const slowRenews = 4

// slowModel takes slowRenews·(ttl/2 + 1 ms) per call on the store clock
// and the worker's local clock together. Each step passes the renew point
// the last renew set, so the wake's background renew fires; the model
// waits for that renew before its next step (two steps without one would
// pass the lost point) and before answering. The renew timer is set at an
// absolute time (Clock.TimerAt), so a step taken before the wake sets it
// still fires it.
type slowModel struct {
	m      engine.Model
	store  *clock
	local  *enginetest.ManualClock
	renews *renews
}

func (m slowModel) Respond(c context.Context, req engine.Request) (engine.Response, error) {
	step := ttl/2 + time.Millisecond
	n0 := m.renews.count()
	for i := range slowRenews {
		if err := m.renews.await(c, n0+i); err != nil {
			return engine.Response{}, err
		}
		m.store.Add(step)
		m.local.Add(step)
	}
	if err := m.renews.await(c, n0+slowRenews); err != nil {
		return engine.Response{}, err
	}
	return m.m.Respond(c, req)
}

// modelLatencyPastTTL, row ModelLatencyPastTTL (C-11 under the B3 lease
// discipline): on the store
// backend, every model call takes two TTLs on both the store clock and
// the worker's local monotonic clock. The background renew keeps the
// lease, so each path ends in as many wakes and model calls as its clean
// run (no livelock, no re-ask), no wake loses its lease, the renews are
// exactly slowRenews per model call, and I1–I9 hold.
func modelLatencyPastTTL(t *testing.T, b backend) {
	for _, p := range []path{pathA, pathBApprove, pathTwoTurns, pathBExpire} {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			cr := newRun(t, b, p)
			_, want := cleanRun(t, cr)
			cleanCalls := sumCalls(cr.world.Snapshot().ModelCalls)

			r := newRun(t, b, p)
			rn := newRenews()
			r.tune = func(w *engine.Worker) {
				local := enginetest.NewManualClock(t0)
				w.Store, w.Clock = renewStore{Store: w.Store, r: rn}, local
				w.Model = slowModel{m: w.Model, store: r.clk, local: local, renews: rn}
			}
			r.drive(r.ws)
			calls := sumCalls(r.world.Snapshot().ModelCalls)
			n := rn.count()
			t.Logf("%s path %s: %d wakes, %d model calls of %v each, %d renews", b.name, p.name, r.wakes, calls, slowRenews*(ttl/2+time.Millisecond), n)
			if r.wakes != cr.wakes || calls != cleanCalls {
				t.Errorf("%d wakes and %d model calls, clean run %d and %d: model latency past the TTL repeats work", r.wakes, calls, cr.wakes, cleanCalls)
			}
			if n != slowRenews*calls {
				t.Errorf("%d renews, want %d (%d per model call)", n, slowRenews*calls, slowRenews)
			}
			r.expect("model latency 2·TTL", &want)
		})
	}
}

func sumCalls(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}
