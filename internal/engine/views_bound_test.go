package engine_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// statHook is a store that runs hook once, right after it answers the
// at-th Stat, with that Stat's answer still to return.
type statHook struct {
	journal.Store
	mu   sync.Mutex
	n    int
	at   int
	hook func()
}

func (s *statHook) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	s.mu.Lock()
	s.n++
	run := s.n == s.at
	s.mu.Unlock()
	if run {
		s.hook()
	}
	return st, err
}

// A cold load that read the session before an Erase or a Close through
// the Views, and checked its life before it too, is served once but not
// cached: the cache never keeps content erased, or held past Close.
func TestViewsColdLoadRacingEraseOrClose(t *testing.T) {
	for _, race := range []string{"erase", "close"} {
		t.Run(race, func(t *testing.T) {
			st, k := storeFixed(t, "memory", race, "r1", endedB())
			h := &statHook{Store: st, at: 2} // the load's second Stat: its life check after the read
			v := NewViews(h)
			h.hook = func() {
				if race == "close" {
					v.Close()
					return
				}
				if _, _, err := v.Erase(ctx, k, erasureRec("x1")); err != nil {
					t.Errorf("Erase: %v", err)
				}
			}
			got, err := serve(v, k)
			if err != nil {
				t.Fatal(err)
			}
			if got.head == 0 {
				t.Fatal("the load served no records")
			}
			if v.Cached(k) {
				t.Fatalf("a load begun before the %s cached the session", race)
			}
		})
	}
}

// The byte budget bounds the number of entries too: sessions with no
// record each count a fixed overhead, so a small budget caches at most
// budget / EntryOverhead of them.
func TestViewsBudgetBoundsEmptySessions(t *testing.T) {
	st := memstore.New(time.Now)
	const n, budget = 200, 16 * EntryOverhead
	keys := make([]journal.SessionKey, n)
	for i := range keys {
		h, err := st.Create(ctx, journal.Header{Format: journal.Format, ID: fmt.Sprintf("e%03d", i), Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
		if err != nil {
			t.Fatal(err)
		}
		keys[i] = journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	}
	v := NewViews(st, CacheBytes(budget))
	for _, k := range keys {
		if _, err := serve(v, k); err != nil {
			t.Fatal(err)
		}
	}
	held := 0
	for _, k := range keys {
		if v.Cached(k) {
			held++
		}
	}
	if held == 0 || held > budget/EntryOverhead {
		t.Fatalf("%d empty sessions cached under a budget of %d bytes, want 1 to %d", held, budget, budget/EntryOverhead)
	}
}
