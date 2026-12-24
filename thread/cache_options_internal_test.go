package thread

import (
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// set moves the clock to at; it fires no timer.
func (c *timerClock) set(at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = at
}

// replied creates a session on st holding one answered turn, so its
// fold holds records.
func replied(t *testing.T, st *Storage) *Session {
	t.Helper()
	ctx := context.Background()
	s, def := startTest(t, st, core.New(wefttest.Script(wefttest.Say("an answer with some bytes in it")), core.Name("test-agent")))
	if _, err := s.Send(ctx, core.User("hello")); err != nil {
		t.Fatal(err)
	}
	wakeTest(t, s, def)
	return s
}

// CacheIdleTTL is judged on the Storage's clock: a session no reader has
// used for the TTL is dropped from the cache, one read within it stays.
func TestCacheIdleTTLOnTheStoragesClock(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := &timerClock{now: start}
	st, rc := countedStorage(t, WithClock(clk), CacheIdleTTL(time.Minute))
	a, b := replied(t, st), replied(t, st)
	_, _ = a.Usage(context.Background())
	_, _ = b.Usage(context.Background())
	if !cached(a, rc) || !cached(b, rc) {
		t.Fatal("the cache does not hold both folds")
	}
	clk.set(start.Add(59 * time.Second))
	_, _ = b.Usage(context.Background())
	if !cached(a, rc) {
		t.Fatal("within the idle TTL the cache dropped a's fold")
	}
	clk.set(start.Add(100 * time.Second))
	_, _ = b.Usage(context.Background())
	clk.set(start.Add(120 * time.Second)) // a idle for 61s, b read 20s ago
	_, _ = b.Usage(context.Background())
	if cached(a, rc) {
		t.Fatal("past a's idle TTL the cache still holds its fold")
	}
	if !cached(b, rc) {
		t.Fatal("the cache dropped b's fold, read within the TTL")
	}
}

// CacheBytes bounds what stays cached: a budget smaller than any
// session's fold serves every read and caches none.
func TestCacheBytesBoundsTheCache(t *testing.T) {
	for _, c := range []struct {
		name   string
		opts   []StorageOption
		cached bool
	}{
		{"default", nil, true},
		{"one byte", []StorageOption{CacheBytes(1)}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			clk := &timerClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			st, rc := countedStorage(t, append(c.opts, WithClock(clk))...)
			a, b := replied(t, st), replied(t, st)
			for _, s := range []*Session{a, b} {
				n := 0
				for _, err := range s.Entries(context.Background()) {
					if err != nil {
						t.Fatal(err)
					}
					n++
				}
				if n == 0 {
					t.Fatal("a read served no records")
				}
			}
			for _, s := range []*Session{a, b} {
				if got := cached(s, rc); got != c.cached {
					t.Fatalf("the cache holds the fold: %v, want %v", got, c.cached)
				}
			}
		})
	}
}
