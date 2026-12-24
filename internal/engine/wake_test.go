package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// Wake handling: the batch's wake, the release's
// next wake, the lost wakeup and the duplicate wake, on every store. The
// kill harness runs the same two races at every boundary of its paths
// (journaltest TestLostWakeup, TestDuplicateWake); the store-level races
// on two connections are sqlitestore TestTwoConnectionsReleaseVsOffer and
// TestTwoConnectionsClaimers, and memstore TestConcurrentSessions.

// wakeLog records what a wake tells the store about time: the claim's now,
// each append's batch wake and stored At, each release's wake and error.
// tick, when set, moves the store's clock before each append.
type wakeLog struct {
	journal.Store
	tick     func()
	claimNow time.Time
	wakes    []time.Time // Batch.Wake, by append
	ats      []time.Time // stored At, by append
	released []time.Time
	relErrs  []error
}

func (l *wakeLog) Claim(cx context.Context, k journal.SessionKey, holder string, ttl time.Duration, rr journal.ReaderRange) (journal.Lease, error) {
	le, err := l.Store.Claim(cx, k, holder, ttl, rr)
	l.claimNow = le.Now
	return le, err
}

func (l *wakeLog) Append(cx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if l.tick != nil {
		l.tick()
	}
	seqs, at, err := l.Store.Append(cx, k, c, b)
	if err == nil {
		l.wakes, l.ats = append(l.wakes, b.Wake), append(l.ats, at)
	}
	return seqs, at, err
}

func (l *wakeLog) Release(cx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := l.Store.Release(cx, k, token, wake)
	l.released, l.relErrs = append(l.released, wake), append(l.relErrs, err)
	return err
}

// Every append that leaves work carries Wake = the store's now, from
// the last stored time the wake learned (the claim's now, then each
// append's returned At), never the worker's clock. The store clock runs an
// hour ahead of the worker's and moves a second before each append, so the
// batch's wake is the previous append's At: early by the drift since the
// last store call (accepted). The turn's last append leaves nothing
// to do and carries none; the release states none (idle).
func TestAppendWakeIsStoreNow(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.skew.Store(int64(time.Hour))
			e.offer("msg1", "refund order 7")
			log := &wakeLog{Store: e.store, tick: func() { e.skew.Add(int64(time.Second)) }}
			w := e.worker(ScenarioATools(e.world), nil)
			w.Store = log
			e.wake(w)
			if !e.turn().Ended || len(log.wakes) != 10 {
				t.Fatalf("turn %+v, %d appends", e.turn(), len(log.wakes))
			}
			prev := log.claimNow
			for i, wk := range log.wakes {
				last := i == len(log.wakes)-1
				switch {
				case last && !wk.IsZero():
					t.Errorf("append %d (turn end) wake %v, want none", i+1, wk)
				case !last && !wk.Equal(prev):
					t.Errorf("append %d wake %v, want the store's last now %v (worker clock %v)", i+1, wk, prev, e.clk.Now())
				case !last && !wk.Before(log.ats[i]):
					t.Errorf("append %d wake %v not before its stored At %v", i+1, wk, log.ats[i])
				}
				prev = log.ats[i]
			}
			if len(log.released) != 1 || !log.released[0].IsZero() || log.relErrs[0] != nil {
				t.Fatalf("releases %v %v, want one with no wake", log.released, log.relErrs)
			}
			if st := e.stat(); !st.WakeAt.IsZero() || e.due() {
				t.Fatalf("idle session keeps a wake: %+v", st)
			}
		})
	}
}

// Conformance row 7 at the engine: a message offered after the
// wake's last inbox read, before its release, is not lost. The release is
// refused (ErrInboxNotEmpty), the wake re-reads the inbox and runs the
// second turn too. A message offered after the release keeps its own wake:
// the session is due at once and the next Wake runs it.
func TestLostWakeup(t *testing.T) {
	for _, b := range backends {
		t.Run(b+"/before_release", func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			log := &wakeLog{Store: e.store}
			offered := false
			w := e.worker(ScenarioATools(e.world), func(bd Boundary) bool {
				if bd.Kind == BReleaseBefore && !offered {
					offered = true
					e.offer("msg2", "and order 8")
				}
				return false
			})
			w.Store = log
			e.wake(w)
			if len(log.relErrs) != 2 || !errors.Is(log.relErrs[0], journal.ErrInboxNotEmpty) || log.relErrs[1] != nil {
				t.Fatalf("releases %v, want one refused with ErrInboxNotEmpty, then one", log.relErrs)
			}
			s := e.fold()
			if len(s.Turns) != 2 || !s.Turn().Ended {
				t.Fatalf("the late message did not become an ended turn: %d turns", len(s.Turns))
			}
			if st := e.stat(); st.Holder != "" || !st.WakeAt.IsZero() || len(e.inbox()) != 0 || e.due() {
				t.Fatalf("stat %+v, inbox %d", st, len(e.inbox()))
			}
			e.wellFormed()
		})
		t.Run(b+"/after_release", func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			offered := false
			e.wake(e.worker(ScenarioATools(e.world), func(bd Boundary) bool {
				if bd.Kind == BReleaseAfter && !offered {
					offered = true
					e.offer("msg2", "and order 8")
				}
				return false
			}))
			if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(e.clk.Now()) || !e.due() {
				t.Fatalf("the offer's wake was lost: stat %+v", st)
			}
			e.wake(e.worker(ScenarioATools(e.world), nil))
			if s := e.fold(); len(s.Turns) != 2 || !s.Turn().Ended || e.due() {
				t.Fatalf("second wake: %d turns, due %v", len(s.Turns), e.due())
			}
			e.wellFormed()
		})
	}
}

// snapshot is what a wake can change in the store.
type snapshot struct {
	stat    journal.Stat
	records int
	inbox   int
}

func (e *env) snap() snapshot {
	e.t.Helper()
	return snapshot{e.stat(), len(e.read()), len(e.inbox())}
}

// A duplicate wake while another host's lease is live claims nothing
// and writes nothing. Host A runs scenario A; at each of its boundaries
// below, host B, on its own store handle, calls Wake for the same session:
// B returns nil and the store is unchanged. A finishes alone: one claim,
// one turn, every tool once.
func TestDuplicateWake(t *testing.T) {
	for _, b := range backends {
		for _, at := range []string{BClaimAfter, BInboxRead, BModelAfter, BAppendAfter, BToolBefore, BToolAfter, BReleaseBefore} {
			t.Run(b+"/"+at, func(t *testing.T) {
				e := newEnvOn(t, b)
				e.offer("msg1", "refund order 7")
				hostB := e.handle()
				hit := false
				e.wake(e.worker(ScenarioATools(e.world), func(bd Boundary) bool {
					if bd.Kind != at || hit {
						return false
					}
					hit = true
					before := e.snap()
					wb := e.worker(ScenarioATools(e.world), nil)
					wb.Store = hostB
					if err := wb.Wake(ctx, e.k); !errors.Is(err, ErrClaimLost) {
						t.Errorf("host B: %v, want ErrClaimLost", err)
					}
					if after := e.snap(); after != before {
						t.Errorf("host B wrote under A's lease: %+v -> %+v", before, after)
					}
					return false
				}))
				if !hit {
					t.Fatalf("boundary %s never reached", at)
				}
				e.assertOnce()
			})
		}
	}
}

// Two hosts call Wake for the same session at the same moment. Both
// claims are sent before either returns; one wins, the other sees the
// lease held and returns ErrClaimLost having written nothing (the winner waits at
// its claim.after until the loser has returned, so the loser cannot meet a
// released session instead). Exactly one claim.
func TestDuplicateWakeRace(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			var sent sync.WaitGroup
			sent.Add(2)
			type host struct {
				claimed, done chan struct{}
				err           error
			}
			hosts := [2]*host{{make(chan struct{}), make(chan struct{}), nil}, {make(chan struct{}), make(chan struct{}), nil}}
			var both sync.WaitGroup
			for i, h := range hosts {
				other := hosts[1-i]
				w := e.worker(ScenarioATools(e.world), func(bd Boundary) bool {
					switch bd.Kind {
					case BClaimBefore:
						sent.Done()
						sent.Wait()
					case BClaimAfter:
						close(h.claimed)
						select {
						case <-other.done:
						case <-other.claimed:
						}
					}
					return false
				})
				w.Store = e.handle()
				both.Add(1)
				go func() {
					defer both.Done()
					defer close(h.done)
					h.err = w.Wake(ctx, e.k)
				}()
			}
			both.Wait()
			won := 0
			for i, h := range hosts {
				select {
				case <-h.claimed:
					won++
					if h.err != nil {
						t.Errorf("host %d (winner): %v", i, h.err)
					}
				default:
					if !errors.Is(h.err, ErrClaimLost) {
						t.Errorf("host %d (loser): %v, want ErrClaimLost", i, h.err)
					}
				}
			}
			if won != 1 {
				t.Fatalf("%d hosts claimed, want 1", won)
			}
			e.assertOnce()
		})
	}
}

// assertOnce checks scenario A ran once under one claim: epoch 1, one
// ended turn, every tool and the two model calls once, released idle.
func (e *env) assertOnce() {
	e.t.Helper()
	s := e.fold()
	if len(s.Turns) != 1 || !s.Turn().Ended {
		e.t.Fatalf("%d turns, want one ended", len(s.Turns))
	}
	if st := e.stat(); st.Epoch != 1 || st.Holder != "" || !st.WakeAt.IsZero() {
		e.t.Fatalf("stat %+v, want one claim, released idle", st)
	}
	if l := e.world.Snapshot(); sum(l.Safe) != 1 || len(l.KeyedCalls) != 1 || sum(l.Never) != 1 || sum(l.ModelCalls) != 2 {
		e.t.Fatalf("world %+v", l)
	}
	e.wellFormed()
}
