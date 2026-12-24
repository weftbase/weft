package engine_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// viewsStore is a test env's store behind a Views, with the wake index
// of the store it wraps.
type viewsStore struct {
	*Views
	inner wakeStore
}

func (s viewsStore) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	return s.inner.Due(ctx, before)
}

// After the lease holder appends through the Views, the entry is at the
// new head: the next View is one Stat and no record read, and serves
// the fold at the store's head.
func TestViewsAppendAdvances(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, backend)
			inner := e.raw
			spy := &spyStore{Store: inner}
			v := NewViews(spy)
			e.store = viewsStore{Views: v, inner: inner}
			if _, err := serve(v, e.k); err != nil {
				t.Fatal(err)
			}
			d := newRandomSession(t, e, rand.New(rand.NewPCG(3, 23)), 3)
			e.offer("m1", "hello")
			d.wake(false)
			st := e.stat()
			if st.HeadSeq == 0 {
				t.Fatal("the wake appended nothing")
			}
			spy.reset()
			got, err := serve(v, e.k)
			if err != nil {
				t.Fatal(err)
			}
			if stats, reads := spy.counts(); !v.Verifies() && (stats != 1 || reads != 0) {
				t.Fatalf("after the holder's append: %d Stats, %d Reads; want 1, 0", stats, reads)
			}
			if got.head != st.HeadSeq {
				t.Fatalf("served head %d, store head %d", got.head, st.HeadSeq)
			}
			checkView(t.Errorf, "after the append", v, inner, e.k)
		})
	}
}

// An Erase by another handle while a lease is held is ErrErased at the
// next read, and nothing stays cached.
func TestViewsErasedUnderLease(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			st, k := storeFixed(t, backend, "lease", "l1", endedB())
			v := NewViews(st)
			if _, err := serve(v, k); err != nil {
				t.Fatal(err)
			}
			if _, err := v.Claim(ctx, k, "w1", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := st.Erase(ctx, k, erasureRec("x1")); err != nil {
				t.Fatal(err)
			}
			if _, err := serve(v, k); !errors.Is(err, journal.ErrErased) {
				t.Fatalf("read after an Erase under the lease: %v, want ErrErased", err)
			}
			if v.Cached(k) {
				t.Fatal("cached after a read found the session erased")
			}
		})
	}
}

// fn never runs under the entry's write lock, also when the read
// applied a tail another writer appended.
func TestViewsFnUnderReadLock(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			b := endedB()
			st, k := storeFixed(t, backend, "lock", "k1", b)
			p := &prefixStore{Store: st, n: uint64(len(b.recs)) / 2}
			v := NewViews(p)
			if _, err := serve(v, k); err != nil {
				t.Fatal(err)
			}
			p.n = uint64(len(b.recs)) // another writer appended
			var lockable bool
			if err := v.View(ctx, k, func(*View) error { lockable = v.ReadLockable(k); return nil }); err != nil {
				t.Fatal(err)
			}
			if !lockable {
				t.Fatal("fn ran under the entry's write lock")
			}
			checkView(t.Errorf, "after the tail", v, p, k)
		})
	}
}

// The head record is checked against Stat.HeadHash: a head envelope
// that is not the one the store's head names is ErrDamaged, on a load
// and on a tail; so are fewer records than the store's head.
func TestViewsHeadHash(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			b := endedB()
			n := uint64(len(b.recs))
			st, k := storeFixed(t, backend, "head", "h1", b)
			p := &prefixStore{Store: st, n: n / 2}
			spy := &spyStore{Store: p}
			alter := func(_ uint64, rs []journal.StoredRecord) {
				for i := range rs {
					if rs[i].Seq == p.n {
						rs[i].Envelope = append([]byte(" "), rs[i].Envelope...)
					}
				}
			}
			spy.tamper = alter
			if _, err := serve(NewViews(spy), k); !errors.Is(err, ErrDamaged) {
				t.Fatalf("a load whose head envelope is altered: %v, want ErrDamaged", err)
			}
			spy.tamper = nil
			v := NewViews(spy)
			if _, err := serve(v, k); err != nil {
				t.Fatal(err)
			}
			p.n = n
			spy.tamper = alter
			if _, err := serve(v, k); !errors.Is(err, ErrDamaged) {
				t.Fatalf("a tail whose head envelope is altered: %v, want ErrDamaged", err)
			}
			spy.tamper = nil
			spy.stat = func(_ int, s *journal.Stat) error { s.HeadSeq++; return nil }
			if _, err := serve(NewViews(spy), k); !errors.Is(err, ErrDamaged) {
				t.Fatalf("fewer records than the store's head: %v, want ErrDamaged", err)
			}
		})
	}
}

// A session whose life changes on every try while it is read is
// ErrSessionReplaced, which is not ErrNotFound: the session exists and
// the caller may retry.
func TestViewsSessionReplaced(t *testing.T) {
	t.Parallel()
	st, k := storeFixed(t, "memory", "replaced", "r1", endedB())
	spy := &spyStore{Store: st}
	spy.stat = func(n int, s *journal.Stat) error {
		s.Incarnation = s.Incarnation + string(rune('a'+n%26))
		return nil
	}
	_, err := serve(NewViews(spy), k)
	if !errors.Is(err, ErrSessionReplaced) || errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("a session replaced on every try: %v, want ErrSessionReplaced and not ErrNotFound", err)
	}
}

// The error paths of a read: a tail read that fails returns its error
// and keeps the entry; a life change between the tail read and the
// Stat after it loads the session again; each failing step of a load
// from seq 0 returns its error and caches nothing.
func TestViewsReadErrors(t *testing.T) {
	t.Parallel()
	failed := errors.New("store failed")
	b := endedB()
	n := uint64(len(b.recs))
	st, k := storeFixed(t, "memory", "errors", "e1", b)
	p := &prefixStore{Store: st, n: n / 2}
	spy := &spyStore{Store: p}
	v := NewViews(spy)
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	p.n = n
	spy.readErr = func(after uint64) error {
		if after > 0 {
			return failed
		}
		return nil
	}
	if _, err := serve(v, k); !errors.Is(err, failed) {
		t.Fatalf("a failing tail read: %v", err)
	}
	if !v.Cached(k) {
		t.Fatal("a failing tail read dropped the entry")
	}
	spy.readErr = nil

	p.n = n / 2
	v = NewViews(spy)
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	p.n = n
	spy.reset()
	spy.stat = func(i int, s *journal.Stat) error {
		if i == 2 {
			s.Incarnation = "another life"
		}
		return nil
	}
	checkView(t.Errorf, "a life change after the tail read", v, p, k)
	if _, colds := spy.reset(); !v.Verifies() && colds != 1 {
		t.Fatalf("a life change after the tail read: %d loads from seq 0, want 1", colds)
	}
	spy.stat = nil

	loads := map[string]func(){
		"header": func() { spy.listErr = failed },
		"records": func() {
			spy.readErr = func(uint64) error { return failed }
		},
		"stat after": func() {
			spy.stat = func(i int, _ *journal.Stat) error {
				if i == 2 {
					return failed
				}
				return nil
			}
		},
	}
	for name, fail := range loads {
		spy.listErr, spy.readErr, spy.stat = nil, nil, nil
		spy.reset()
		fail()
		w := NewViews(spy)
		if _, err := serve(w, k); !errors.Is(err, failed) {
			t.Fatalf("a load whose %s read fails: %v", name, err)
		}
		if w.Cached(k) {
			t.Fatalf("a load whose %s read fails was cached", name)
		}
	}
}

// An entry dropped from the cache while a read advances it is served
// and not cached again; an entry a tail grows past the whole budget is
// served and dropped.
func TestViewsResize(t *testing.T) {
	t.Parallel()
	b := endedB()
	n := uint64(len(b.recs))
	st, k1 := storeFixed(t, "memory", "resize", "z1", b)
	k2 := importFixed(t, st, "z2", b)
	p := &prefixStore{Store: st, n: n / 2}
	sizes := NewViews(st)
	half := NewViews(p)
	if _, err := serve(half, k1); err != nil {
		t.Fatal(err)
	}
	sHalf, _ := half.CachedBytes(k1)
	if _, err := serve(sizes, k1); err != nil {
		t.Fatal(err)
	}
	sFull, _ := sizes.CachedBytes(k1)

	spy := &spyStore{Store: p}
	v := NewViews(spy, CacheBytes(sFull+sHalf-1))
	if _, err := serve(v, k1); err != nil {
		t.Fatal(err)
	}
	p.n = n
	var nested error
	spy.readErr = func(after uint64) error {
		if after > 0 {
			spy.readErr = nil
			_, nested = serve(v, k2)
		}
		return nil
	}
	checkView(t.Errorf, "advanced while dropped", v, p, k1)
	if nested != nil {
		t.Fatal(nested)
	}
	if v.Cached(k1) || !v.Cached(k2) {
		t.Fatalf("cached %v %v, want false true", v.Cached(k1), v.Cached(k2))
	}
	if _, all := v.CachedBytes(k2); all != sFull {
		t.Fatalf("total %d, want %d", all, sFull)
	}

	p.n = n / 2
	v = NewViews(p, CacheBytes(sHalf+1))
	if _, err := serve(v, k1); err != nil {
		t.Fatal(err)
	}
	if !v.Cached(k1) {
		t.Fatal("the half session is not cached")
	}
	p.n = n
	checkView(t.Errorf, "grown past the budget", v, p, k1)
	if v.Cached(k1) {
		t.Fatal("an entry grown past the whole budget stayed cached")
	}
	if _, all := v.CachedBytes(k1); all != 0 {
		t.Fatalf("total %d, want 0", all)
	}
}
