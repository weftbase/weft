package engine_test

import (
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// A Delete and an Import of another journal under the same key that
// land between a read's Stat and its records Read are a life change, not
// damage: the read starts again and serves the new life, on a load from
// seq 0 and on a tail.
func TestViewsReplacedMidRead(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			st, k := storeFixed(t, backend, "replaced", "r1", endedB())
			spy := &spyStore{Store: st}
			replace := func() {
				if err := st.Delete(ctx, k); err != nil {
					t.Fatal(err)
				}
				importFixed(t, st, k.ID, threeIntents())
			}
			spy.readErr = func(after uint64) error {
				spy.readErr = nil
				replace()
				return nil
			}
			v := NewViews(spy)
			checkView(t.Errorf, "replaced before the load's records read", v, st, k)

			v = NewViews(spy)
			if _, err := serve(v, k); err != nil {
				t.Fatal(err)
			}
			if err := st.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
			importFixed(t, st, k.ID, endedB()) // a longer journal in a new life
			if _, err := serve(v, k); err != nil {
				t.Fatal(err)
			}
			spy.readErr = func(after uint64) error {
				if after > 0 {
					spy.readErr = nil
					replace()
				}
				return nil
			}
			checkView(t.Errorf, "replaced before the tail read", v, st, k)
		})
	}
}

// A panic in the store during a tail read leaves no lock held: the next
// read of the session returns, and is correct.
func TestViewsPanicUnlocks(t *testing.T) {
	t.Parallel()
	b := endedB()
	n := uint64(len(b.recs))
	st, k := storeFixed(t, "memory", "panic", "p1", b)
	p := &prefixStore{Store: st, n: n / 2}
	spy := &spyStore{Store: p}
	v := NewViews(spy)
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	p.n = n
	spy.readErr = func(after uint64) error {
		if after > 0 {
			spy.readErr = nil
			panic("store read panicked")
		}
		return nil
	}
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Fatal("no panic")
			}
		}()
		_, _ = serve(v, k)
	}()
	if v.Cached(k) && !v.ReadLockable(k) {
		t.Fatal("the entry stayed locked after the panic")
	}
	checkView(t.Errorf, "after the panic", v, p, k)
}

// An Append made from inside a View's fn for the same session, against
// the documented rule, does not deadlock: the entry, read-locked by fn,
// is left for the next View to advance, which serves the new head.
func TestViewsAppendInsideFn(t *testing.T) {
	t.Parallel()
	b := endedB()
	st, k := storeFixed(t, "memory", "inside", "i1", b)
	v := NewViews(st)
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	l, err := v.Claim(ctx, k, "w1", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
	if err != nil {
		t.Fatal(err)
	}
	more := endedB().startTurn("t2", "9", "more", LoopProto)
	r := more.recs[len(more.recs)-1].Record
	r.Seq, r.At, r.Prev, r.End = 0, time.Time{}, "", true
	r.Head = storable(t, r)
	if err := v.View(ctx, k, func(*View) error {
		_, _, err := v.Append(ctx, k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{Records: []journal.Record{r}})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	got, err := serve(v, k)
	if err != nil {
		t.Fatal(err)
	}
	if got.head != l.HeadSeq+1 {
		t.Fatalf("served head %d, want %d", got.head, l.HeadSeq+1)
	}
	checkView(t.Errorf, "after the append inside fn", v, st, k)
}

// The store calls of a View: an unchanged head is one Stat; after the
// holder's own Append through the Views, one Stat; a head another handle
// moved, two Stats and one tail Read.
func TestViewsStoreCalls(t *testing.T) {
	t.Parallel()
	b := endedB()
	n := uint64(len(b.recs))
	st, k := storeFixed(t, "memory", "calls", "c1", b)
	p := &prefixStore{Store: st, n: n / 2}
	spy := &spyStore{Store: p}
	v := NewViews(spy)
	if v.Verifies() {
		t.Skip("WEFT_VIEWS_VERIFY reads the store on every read")
	}
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	spy.reset()
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	if stats, reads := spy.counts(); stats != 1 || reads != 0 {
		t.Fatalf("unchanged head: %d Stats, %d Reads; want 1, 0", stats, reads)
	}
	p.n = n
	spy.reset()
	checkView(t.Errorf, "moved head", v, p, k)
	if stats, reads := spy.counts(); stats != 2 || reads != 1 {
		t.Fatalf("head moved by another handle: %d Stats, %d Reads; want 2, 1", stats, reads)
	}
}
