package threadtest_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	weft "github.com/weftbase/weft"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
	"github.com/weftbase/weft/wefttest"
)

// leaseLog is a journal.Store that records the leases it granted and
// every append written under a lease older than the newest one.
type leaseLog struct {
	journal.Store
	mu     sync.Mutex
	tokens []string // the leases granted, in order
	stale  []string // appends that succeeded under a superseded lease
}

func (l *leaseLog) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	lease, err := l.Store.Claim(ctx, k, holder, ttl, r)
	if err == nil {
		l.mu.Lock()
		l.tokens = append(l.tokens, lease.Token)
		l.mu.Unlock()
	}
	return lease, err
}

func (l *leaseLog) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := l.Store.Append(ctx, k, c, b)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err == nil && len(l.tokens) > 0 && c.Token != l.tokens[len(l.tokens)-1] {
		l.stale = append(l.stale, c.Token)
	}
	return seqs, at, err
}

func (l *leaseLog) claims() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.tokens)
}

// logLines is the text of an agent's log, safe for concurrent writes.
type logLines struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logLines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logLines) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), s)
}

// What an Advance of d does to a wake that runs (its model never
// answers, its ModelTimeout is d) under the default LeaseTTL of 30s,
// whose lease is renewed at 15s and lost at 27s (0.9 × TTL):
//
//   - d under 0.9 × TTL: the renewal fires late but in time, the lease
//     holds, the model timeout ends the call: the turn fails.
//   - d from 0.9 × TTL to TTL: the lease is lost on the local timer, the
//     wake ends with ErrLeaseLost, writing nothing more; the session's
//     lease still holds in the store, so nothing claims it: the Worker is
//     idle and the turn stays running until the clock passes the lease.
//   - d of TTL or more: the wake is fenced the same way, and the store's
//     lease has run out too: the Worker claims the session again, at once
//     when its sweep saw the session due while the fenced wake still ran,
//     else once the session rested for a lease TTL. The new wake asks the
//     model again, with new timers (renewal +15s, lost +27s, model
//     timeout +d), and WaitIdle waits for them.
//
// In no case does a wake write after another claimed the session.
func TestAdvanceDuringAWake(t *testing.T) {
	const ttl = thread.DefaultLeaseTTL
	for _, c := range []struct {
		d      time.Duration
		lost   int // wakes that lost their lease
		claims int
		state  thread.TurnState
	}{
		{d: 20 * time.Second, lost: 0, claims: 1, state: thread.TurnFailed},
		{d: 28 * time.Second, lost: 1, claims: 1, state: thread.TurnRunning},
		{d: 45 * time.Second, lost: 1, claims: 2, state: thread.TurnRunning},
	} {
		t.Run(c.d.String(), func(t *testing.T) {
			clock := threadtest.NewClock(start2026)
			js := &leaseLog{Store: memstore.New(clock.Now)}
			store, err := thread.NewStorage(js, thread.WithClock(clock), thread.InsecureDerivedKeys())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			var log logLines
			agent := weft.New(wefttest.Script(wefttest.Hang(), wefttest.Hang()), weft.Name("hangs"),
				weft.Logger(slog.New(slog.NewTextHandler(&log, nil))))
			def := define(t, "hangs", agent, thread.ModelTimeout(c.d))
			w, err := thread.NewWorker(store, def)
			if err != nil {
				t.Fatal(err)
			}
			threadtest.RunWorker(t, w)
			turn := send(t, start(t, store, def, "s"), "hello")
			if err := clock.WaitArmed(t.Context(), start2026.Add(c.d)); err != nil {
				t.Fatal(err)
			}
			clock.Advance(c.d)
			if c.d >= ttl {
				// The fenced wake's session is due again at once. When a
				// sweep sees it due while the fenced wake still runs, the
				// Worker claims it again as that wake ends; when the wake
				// settles first, the session rests for a lease TTL.
				var got string
				for rest := 0; rest < 2 && got == ""; rest++ {
					if rest == 1 {
						if n := js.claims(); n != 1 {
							t.Fatalf("claims while the session rests = %d, want 1", n)
						}
						clock.Advance(ttl)
					}
					tb := &recordTB{TB: t, deadline: time.Now().Add(2 * time.Second)}
					tb.on(func(tb testing.TB) { threadtest.WaitIdle(tb, w) })
					got = tb.report()
				}
				for _, want := range []string{"still busy: session s: its wake runs", "pending timers: ", "+15s, +27s, +" + c.d.String()} {
					if !strings.Contains(got, want) {
						t.Fatalf("WaitIdle reported %q, want it to contain %q", got, want)
					}
				}
			} else {
				threadtest.WaitIdle(t, w)
			}
			if got := log.count("lease lost"); got != c.lost {
				t.Errorf("wakes that lost their lease = %d, want %d\n%s", got, c.lost, log.b.String())
			}
			if got := js.claims(); got != c.claims {
				t.Errorf("claims = %d, want %d", got, c.claims)
			}
			if st, err := turn.State(t.Context()); err != nil || st != c.state {
				t.Errorf("turn = %v, %v; want %v", st, err, c.state)
			}
			js.mu.Lock()
			defer js.mu.Unlock()
			if len(js.stale) > 0 {
				t.Errorf("appends under a superseded lease: %v", js.stale)
			}
		})
	}
}
