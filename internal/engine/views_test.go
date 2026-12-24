package engine_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// served is what a reader copied out of a View.
type served struct {
	head    uint64
	hash    string
	inc     string
	state   State
	records []journal.StoredRecord
}

// serve reads k through v and copies the View out.
func serve(v *Views, k journal.SessionKey) (served, error) {
	var out served
	err := v.View(ctx, k, func(w *View) error {
		out = served{head: w.Head, hash: w.HeadHash, inc: w.Incarnation, state: w.State.Clone(), records: slices.Clone(w.Records)}
		return nil
	})
	return out, err
}

// freshFold is FoldSession of k's header and of its records up to seq
// head as st holds them, read straight from st.
func freshFold(st journal.Store, k journal.SessionKey, head uint64) (State, []journal.StoredRecord, error) {
	h, err := journal.ReadHeader(ctx, st, k)
	if err != nil {
		return State{}, nil, err
	}
	recs, err := st.Read(ctx, k, 0, 0)
	if err != nil {
		return State{}, nil, err
	}
	if uint64(len(recs)) < head {
		return State{}, nil, fmt.Errorf("the store holds %d records, the view reports head %d", len(recs), head)
	}
	recs = recs[:head]
	s, err := FoldSession(h, recs)
	return s, recs, err
}

// sameOutcome reports whether two fold errors are the same outcome:
// both nil, or both damaged, or both unsupported.
func sameOutcome(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return errors.Is(a, ErrDamaged) == errors.Is(b, ErrDamaged) && errors.Is(a, ErrUnsupported) == errors.Is(b, ErrUnsupported)
}

// checkView reports, through errorf, any difference between what v
// serves for k and a fresh fold of what st holds at the head v reports.
// When v refuses the read, a fresh fold of every record must fail the
// same way.
func checkView(errorf func(string, ...any), name string, v *Views, st journal.Store, k journal.SessionKey) {
	got, err := serve(v, k)
	if err != nil {
		stat, serr := st.Stat(ctx, k)
		if serr != nil {
			errorf("%s: view error %v, stat error %v", name, err, serr)
			return
		}
		if _, _, ferr := freshFold(st, k, stat.HeadSeq); !sameOutcome(err, ferr) {
			errorf("%s: view error %v, fresh fold error %v", name, err, ferr)
		}
		return
	}
	want, recs, err := freshFold(st, k, got.head)
	if err != nil {
		errorf("%s: fresh fold at head %d: %v", name, got.head, err)
		return
	}
	if !reflect.DeepEqual(got.state, want) {
		errorf("%s: at head %d the view differs from a fresh fold at %s", name, got.head,
			firstDiff(reflect.ValueOf(got.state), reflect.ValueOf(want), "State"))
	}
	if (len(got.records) > 0 || len(recs) > 0) && !reflect.DeepEqual(got.records, recs) {
		errorf("%s: at head %d the view's records differ from the store's", name, got.head)
	}
	if got.head > 0 && got.hash != journal.ChainHash(recs[got.head-1].Envelope) {
		errorf("%s: head hash %s is not the head record's", name, got.hash)
	}
}

// checkedStore is a test env's store behind a Views: after every
// accepted Append and Erase it checks what the Views serves against a
// fresh fold (checkView).
type checkedStore struct {
	*Views
	inner wakeStore
	t     *testing.T
	name  string
	n     int
	// others are more Views over the same backing store, checked too.
	others []*Views
}

func (c *checkedStore) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	return c.inner.Due(ctx, before)
}

func (c *checkedStore) Append(ctx context.Context, k journal.SessionKey, cond journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := c.Views.Append(ctx, k, cond, b)
	if err == nil {
		c.n++
		checkView(c.t.Errorf, fmt.Sprintf("%s append %d", c.name, c.n), c.Views, c.inner, k)
		for i, o := range c.others {
			checkView(c.t.Errorf, fmt.Sprintf("%s append %d, views %d", c.name, c.n, i+1), o, c.inner, k)
		}
	}
	return seqs, at, err
}

func (c *checkedStore) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	seq, at, err := c.Views.Erase(ctx, k, r)
	if err == nil {
		checkView(c.t.Errorf, c.name+" erase", c.Views, c.inner, k)
	}
	return seq, at, err
}

// prefixStore shows the first n records of the store it wraps, as the
// store held them when its head was n: a fixed journal that grows one
// record at a time in one life of the session.
type prefixStore struct {
	journal.Store
	n uint64
}

func (p *prefixStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := p.Store.Stat(ctx, k)
	if err != nil || st.HeadSeq <= p.n {
		return st, err
	}
	st.HeadSeq = p.n
	if p.n == 0 {
		h, err := journal.ReadHeader(ctx, p.Store, k)
		if err != nil {
			return journal.Stat{}, err
		}
		hb, err := journal.CanonicalHeader(h)
		if err != nil {
			return journal.Stat{}, err
		}
		st.HeadHash = journal.ChainHash(hb)
		return st, nil
	}
	rs, err := p.Store.Read(ctx, k, p.n-1, 1)
	if err != nil {
		return journal.Stat{}, err
	}
	st.HeadHash = journal.ChainHash(rs[0].Envelope)
	return st, nil
}

func (p *prefixStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	rs, err := p.Store.Read(ctx, k, after, limit)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(rs, func(r journal.StoredRecord) bool { return r.Seq > p.n }), nil
}

// What a Views serves equals a fresh fold at the head it reports, on
// every store: after every append of the random sessions (forks
// included), and at every head of every fixed journal of the reserve
// goldens grown one record at a time; a head after an edit with no new
// wait is refused as the fresh fold refuses it.
func TestViewsEqualFreshFold(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend+"/random", func(t *testing.T) {
			t.Parallel()
			for seed := range 3 {
				e := newEnvOn(t, backend)
				inner := e.raw
				c := &checkedStore{Views: NewViews(inner), inner: inner, t: t, name: fmt.Sprintf("seed %d", seed)}
				e.store = c
				r := rand.New(rand.NewPCG(uint64(seed), 23))
				d := newRandomSession(t, e, r, seed)
				d.outcomes = append(d.outcomes, OutcomeEdit)
				for range 30 {
					d.step()
				}
				d.drain()
				if c.n == 0 {
					t.Fatalf("seed %d: no append was checked", seed)
				}
				recs := e.read()
				fk := e.fork(recs[len(recs)-1].Seq, fmt.Sprintf("f%d", seed))
				checkView(t.Errorf, fmt.Sprintf("seed %d fork", seed), c.Views, inner, fk)
			}
		})
		t.Run(backend+"/goldens", func(t *testing.T) {
			t.Parallel()
			gs := append(reserveGoldens(), reserveGolden{name: "edit at head", b: editedB()})
			for i, g := range gs {
				st, k := storeFixed(t, backend, g.name, fmt.Sprintf("g%d", i), g.b)
				p := &prefixStore{Store: st}
				spy := &spyStore{Store: p}
				v := NewViews(spy)
				for n := range len(g.b.recs) + 1 {
					p.n = uint64(n)
					checkView(t.Errorf, fmt.Sprintf("%s at %d", g.name, n), v, p, k)
				}
				if !v.Verifies() && spy.colds > 2 {
					t.Errorf("%s: %d loads from seq 0 for %d heads: the tail path was not taken", g.name, spy.colds, len(g.b.recs)+1)
				}
			}
		})
	}
}

// exportOf is session k of st as Import takes it.
func exportOf(t *testing.T, st journal.Store, k journal.SessionKey) journal.Exported {
	t.Helper()
	var buf bytes.Buffer
	if err := journal.Export(ctx, st, k, &buf); err != nil {
		t.Fatal(err)
	}
	x, err := journal.ReadExport(&buf)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

// A session deleted and imported again from its export with other
// payload bytes, by another process, keeps Status, HeadSeq, HeadHash and
// Gen: a Views that cached the first life serves the second's fold,
// never the cached one.
func TestViewsReimportOtherPayload(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			st, k := storeFixed(t, backend, "reimport", "r1", endedB())
			v := NewViews(st)
			old, err := serve(v, k)
			if err != nil {
				t.Fatal(err)
			}
			before, err := st.Stat(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			x := exportOf(t, st, k)
			changed := false
			for i, r := range x.Records {
				if bytes.Equal(r.Payload.Inline, []byte(`"found it"`)) {
					p := r.Payload
					p.Inline = bytes.ToUpper(p.Inline)
					x.Records[i].Payload = p
					changed = true
				}
			}
			if !changed {
				t.Fatal("no payload to change")
			}
			if err := st.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
			if _, err := st.Import(ctx, x); err != nil {
				t.Fatal(err)
			}
			after, err := st.Stat(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			if after.Status != before.Status || after.HeadSeq != before.HeadSeq || after.HeadHash != before.HeadHash || after.Gen != before.Gen {
				t.Fatalf("the import changed the stat: %+v -> %+v", before, after)
			}
			got, err := serve(v, k)
			if err != nil {
				t.Fatal(err)
			}
			if reflect.DeepEqual(got.state, old.state) {
				t.Fatal("served the first life's fold after the import")
			}
			if got.inc != after.Incarnation {
				t.Fatalf("view incarnation %q, store %q", got.inc, after.Incarnation)
			}
			checkView(t.Errorf, "after the import", v, st, k)
		})
	}
}

// spyStore counts the reads a Views makes of the store it wraps, and
// may change what they return.
type spyStore struct {
	journal.Store
	mu    sync.Mutex
	calls int // Stat, Read and List calls
	colds int // Reads from seq 0
	stats int // Stat calls
	reads int // Read calls
	// tamper, when set, may change the records a Read after seq after
	// returns (a copy).
	tamper func(after uint64, rs []journal.StoredRecord)
	// readErr, when set, may fail a Read after seq after.
	readErr func(after uint64) error
	// stat, when set, may change or fail the n-th Stat since the last
	// reset (from 1).
	stat func(n int, st *journal.Stat) error
	// listErr, when set, fails every List.
	listErr error
}

func (s *spyStore) count(cold bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if cold {
		s.colds++
	}
}

func (s *spyStore) reset() (calls, colds int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	calls, colds = s.calls, s.colds
	s.calls, s.colds, s.stats, s.reads = 0, 0, 0, 0
	return calls, colds
}

// counts returns the Stat and Read calls since the last reset.
func (s *spyStore) counts() (stats, reads int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats, s.reads
}

func (s *spyStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	s.count(false)
	s.mu.Lock()
	s.stats++
	n, hook := s.stats, s.stat
	s.mu.Unlock()
	st, err := s.Store.Stat(ctx, k)
	if err == nil && hook != nil {
		err = hook(n, &st)
	}
	return st, err
}

func (s *spyStore) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	s.count(false)
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.Store.List(ctx, q)
}

func (s *spyStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	s.count(after == 0)
	s.mu.Lock()
	s.reads++
	s.mu.Unlock()
	if s.readErr != nil {
		if err := s.readErr(after); err != nil {
			return nil, err
		}
	}
	rs, err := s.Store.Read(ctx, k, after, limit)
	if err != nil || s.tamper == nil {
		return rs, err
	}
	rs = slices.Clone(rs)
	s.tamper(after, rs)
	return rs, nil
}

// badHash is a well-formed hash no record has.
const badHash = "h1:0000000000000000000000000000000000000000000000000000000000000000"

// endedB is a fixed journal of one ended turn with three tool calls.
func endedB() *jb {
	return threeIntents().resultP("m1.c1", 1, "ok", false, `"found it"`).result("m1.c2", 1, "ok").result("m1.c3", 1, "ok").
		model("m2", Say("done")).end("")
}

// The chain rule on every store, in one life of the session: a tail
// whose first record does not link to the cached head, a tail broken
// inside, and a load from seq 0 whose records do not link to the header
// or to each other, are ErrDamaged, and the entry is dropped; the next
// read with the chain whole serves the fresh fold. Nothing wrong is ever
// served. (A life change in the middle of a read is no damage:
// TestViewsReplacedMidRead.)
func TestViewsChain(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			b := endedB()
			n := uint64(len(b.recs))
			if n < 9 {
				t.Fatalf("%d records, want at least 9", n)
			}
			st, k := storeFixed(t, backend, "chain", "c1", b)
			p := &prefixStore{Store: st, n: n / 3}
			spy := &spyStore{Store: p}
			v := NewViews(spy)
			checkView(t.Errorf, "first load", v, p, k)
			at := p.n

			p.n = 2 * n / 3
			spy.tamper = func(after uint64, rs []journal.StoredRecord) {
				if after == at && len(rs) > 0 {
					rs[0].Prev = badHash
				}
			}
			if _, err := serve(v, k); !errors.Is(err, ErrDamaged) {
				t.Fatalf("a tail that does not link to the head: %v, want ErrDamaged", err)
			}
			if v.Cached(k) {
				t.Fatal("the entry outlived a tail that does not link")
			}
			spy.tamper = nil
			checkView(t.Errorf, "after the unlinked tail", v, p, k)
			at = p.n

			p.n = n
			spy.tamper = func(_ uint64, rs []journal.StoredRecord) {
				for i := range rs {
					if rs[i].Seq == at+2 {
						rs[i].Prev = badHash
					}
				}
			}
			if _, err := serve(v, k); !errors.Is(err, ErrDamaged) {
				t.Fatalf("a tail broken inside: %v, want ErrDamaged", err)
			}
			if v.Cached(k) {
				t.Fatal("the entry outlived a broken tail")
			}
			spy.tamper = nil
			checkView(t.Errorf, "after the broken tail", v, p, k)

			for _, seq := range []uint64{1, 3} {
				spy.tamper = func(after uint64, rs []journal.StoredRecord) {
					if after == 0 {
						rs[seq-1].Prev = badHash
					}
				}
				w := NewViews(spy)
				if _, err := serve(w, k); !errors.Is(err, ErrDamaged) {
					t.Fatalf("a load from seq 0 broken at seq %d: %v, want ErrDamaged", seq, err)
				}
				if w.Cached(k) {
					t.Fatalf("a load broken at seq %d was cached", seq)
				}
			}
		})
	}
}

// erasureRec is an erasure record as an operator writes it.
func erasureRec(id string) journal.Record {
	return journal.Record{ID: id, Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
}

// An erased session is never served, on every store: an Erase or Delete
// through the Views drops the entry at once; an Erase by another process
// is found at the next read, which refuses the session and drops it.
func TestViewsErased(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			load := func(id string) (*Views, journal.Store, journal.SessionKey) {
				t.Helper()
				st, k := storeFixed(t, backend, id, id, endedB())
				v := NewViews(st)
				if _, err := serve(v, k); err != nil {
					t.Fatal(err)
				}
				if !v.Cached(k) {
					t.Fatalf("%s: not cached after a read", id)
				}
				return v, st, k
			}

			v, _, k := load("e1")
			if _, _, err := v.Erase(ctx, k, erasureRec("x1")); err != nil {
				t.Fatal(err)
			}
			if v.Cached(k) {
				t.Fatal("cached after Erase through the views")
			}
			if _, err := serve(v, k); !errors.Is(err, journal.ErrErased) {
				t.Fatalf("read after Erase: %v, want ErrErased", err)
			}

			v, _, k = load("d1")
			if err := v.Delete(ctx, k); err != nil {
				t.Fatal(err)
			}
			if v.Cached(k) {
				t.Fatal("cached after Delete through the views")
			}
			if _, err := serve(v, k); !errors.Is(err, journal.ErrNotFound) {
				t.Fatalf("read after Delete: %v, want ErrNotFound", err)
			}

			v, st, k := load("o1")
			if _, _, err := st.Erase(ctx, k, erasureRec("x1")); err != nil {
				t.Fatal(err)
			}
			if _, err := serve(v, k); !errors.Is(err, journal.ErrErased) {
				t.Fatalf("read after another process's Erase: %v, want ErrErased", err)
			}
			if v.Cached(k) {
				t.Fatal("cached after a read found the session erased")
			}
		})
	}
}

// importFixed imports the fixed journal b as session id of st, every
// record its own append, and returns its key.
func importFixed(t *testing.T, st journal.Store, id string, b *jb) journal.SessionKey {
	t.Helper()
	rs := make([]journal.Record, len(b.recs))
	for j, r := range b.recs {
		rs[j] = r.Record
		rs[j].End, rs[j].Epoch = true, 1
		rs[j].Head = storable(t, rs[j])
	}
	x, err := journal.Copy(journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1}, 0, rs)
	if err != nil {
		t.Fatal(err)
	}
	h, err := st.Import(ctx, x)
	if err != nil {
		t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

// fakeTimers is the idle sweep's timer on a ManualClock: run fires
// every timer due, as time.AfterFunc would once the clock read its
// deadline.
type fakeTimers struct {
	clk     *ManualClock
	mu      sync.Mutex
	pending []*fakeTimer
	cond    *sync.Cond // broadcast at each arm; nil until first used
}

type fakeTimer struct {
	ts      *fakeTimers
	at      time.Time
	f       func()
	stopped bool
}

func (ts *fakeTimers) after(d time.Duration, f func()) interface{ Stop() bool } {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	t := &fakeTimer{ts: ts, at: ts.clk.Now().Add(d), f: f}
	ts.pending = append(ts.pending, t)
	if ts.cond != nil {
		ts.cond.Broadcast()
	}
	return t
}

// armedAtLeast is closed once n timers are armed (neither fired nor
// stopped).
func (ts *fakeTimers) armedAtLeast(n int) <-chan struct{} {
	c := make(chan struct{})
	go func() {
		ts.mu.Lock()
		if ts.cond == nil {
			ts.cond = sync.NewCond(&ts.mu)
		}
		for ts.armedLocked() < n {
			ts.cond.Wait()
		}
		ts.mu.Unlock()
		close(c)
	}()
	return c
}

func (t *fakeTimer) Stop() bool {
	t.ts.mu.Lock()
	defer t.ts.mu.Unlock()
	was := !t.stopped
	t.stopped = true
	return was
}

// armed is the number of timers neither fired nor stopped.
func (ts *fakeTimers) armed() int {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return ts.armedLocked()
}

// armedLocked is armed with ts.mu held.
func (ts *fakeTimers) armedLocked() int {
	n := 0
	for _, t := range ts.pending {
		if !t.stopped {
			n++
		}
	}
	return n
}

// run fires every timer due on the clock, those the fired ones arm
// included.
func (ts *fakeTimers) run() {
	for {
		ts.mu.Lock()
		var due *fakeTimer
		for _, t := range ts.pending {
			if !t.stopped && !t.at.After(ts.clk.Now()) {
				due = t
				break
			}
		}
		if due != nil {
			due.stopped = true
		}
		ts.mu.Unlock()
		if due == nil {
			return
		}
		due.f()
	}
}

// An entry no reader used for the TTL is dropped by the idle sweep, with
// no read through the Views, on the injected clock; the sweep is armed
// only while an entry exists. A read that fails at Stat sweeps too.
func TestViewsIdleSweep(t *testing.T) {
	t.Parallel()
	st, k1 := storeFixed(t, "memory", "a", "a1", endedB())
	k2 := importFixed(t, st, "a2", threeIntents())

	clk := NewManualClock(pt0)
	ts := &fakeTimers{clk: clk}
	v := NewViews(st, IdleTTL(time.Minute))
	v.SetClock(clk.Now, ts.after)
	read := func(k journal.SessionKey) {
		t.Helper()
		if _, err := serve(v, k); err != nil {
			t.Fatal(err)
		}
	}
	if ts.armed() != 0 {
		t.Fatal("a sweep is armed with no entry")
	}
	read(k1)
	if ts.armed() != 1 {
		t.Fatalf("%d sweeps armed for one entry, want 1", ts.armed())
	}
	clk.Add(30 * time.Second)
	read(k2)
	clk.Add(30*time.Second - time.Millisecond)
	ts.run()
	if !v.Cached(k1) {
		t.Fatal("dropped before the TTL")
	}
	clk.Add(time.Millisecond)
	ts.run()
	if v.Cached(k1) || !v.Cached(k2) {
		t.Fatalf("at the TTL: cached %v %v, want false true", v.Cached(k1), v.Cached(k2))
	}
	clk.Add(30 * time.Second)
	ts.run()
	if v.Cached(k2) || ts.armed() != 0 {
		t.Fatalf("every entry idle: cached %v, %d sweeps armed; want false, 0", v.Cached(k2), ts.armed())
	}

	read(k1)
	clk.Add(time.Minute)
	if _, err := serve(v, journal.SessionKey{Namespace: "ns", ID: "missing"}); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("read of a missing session: %v", err)
	}
	if v.Cached(k1) {
		t.Fatal("a read that failed at Stat did not sweep")
	}
}

// The byte budget drops the least recently read entry first, and a
// session over the whole budget is served and not cached, on a load or
// once a tail grows it past the budget; an entry dropped while a read
// advances it is served and not cached again.
func TestViewsEviction(t *testing.T) {
	t.Parallel()
	read := func(v *Views, k journal.SessionKey) {
		t.Helper()
		if _, err := serve(v, k); err != nil {
			t.Fatal(err)
		}
	}
	st, k1 := storeFixed(t, "memory", "b", "b1", endedB())
	k2 := importFixed(t, st, "b2", threeIntents())
	sizes := NewViews(st)
	read(sizes, k1)
	read(sizes, k2)
	s1, _ := sizes.CachedBytes(k1)
	s2, all := sizes.CachedBytes(k2)
	if s1 == 0 || s2 == 0 || all != s1+s2 {
		t.Fatalf("sizes %d + %d, total %d", s1, s2, all)
	}
	v := NewViews(st, CacheBytes(s1+s2-1))
	read(v, k1)
	read(v, k2)
	if v.Cached(k1) || !v.Cached(k2) {
		t.Fatalf("over the budget: cached %v %v, want false true", v.Cached(k1), v.Cached(k2))
	}
	read(v, k1)
	if !v.Cached(k1) || v.Cached(k2) {
		t.Fatalf("the least recently read is dropped: cached %v %v, want true false", v.Cached(k1), v.Cached(k2))
	}
	if _, all := v.CachedBytes(k1); all != s1 {
		t.Fatalf("total %d, want %d", all, s1)
	}
	v = NewViews(st, CacheBytes(s1-1))
	checkView(t.Errorf, "over the whole budget", v, st, k1)
	if v.Cached(k1) {
		t.Fatal("a session over the whole budget was cached")
	}
}

// Two Views over one SQLite file, through two handles: what one writes
// the other serves at its next read, equal to a fresh fold.
func TestViewsTwoHandles(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, "sqlite")
	inner := e.raw
	other := NewViews(e.rawHandle())
	c := &checkedStore{Views: NewViews(inner), inner: inner, t: t, name: "two handles", others: []*Views{other}}
	e.store = c
	if _, err := serve(other, e.k); err != nil {
		t.Fatal(err)
	}
	d := newRandomSession(t, e, rand.New(rand.NewPCG(5, 23)), 5)
	for range 20 {
		d.step()
	}
	d.drain()
	if c.n == 0 {
		t.Fatal("no append was checked")
	}
	if !other.Cached(e.k) {
		t.Fatal("the second views holds no entry")
	}
}

// Readers of one Views and a writer through it at once, on every store
// (run under -race): every read equals a fresh fold at its head.
func TestViewsConcurrent(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, backend)
			inner := e.raw
			v := NewViews(inner)
			e.store = &checkedStore{Views: v, inner: inner, t: t, name: "writer"}
			done := make(chan struct{})
			var wg sync.WaitGroup
			for i := range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for n := 0; ; n++ {
						select {
						case <-done:
							return
						default:
						}
						checkView(t.Errorf, fmt.Sprintf("reader %d read %d", i, n), v, inner, e.k)
					}
				}()
			}
			d := newRandomSession(t, e, rand.New(rand.NewPCG(7, 23)), 7)
			for range 25 {
				d.step()
			}
			d.drain()
			close(done)
			wg.Wait()
		})
	}
}

// With WEFT_VIEWS_VERIFY=1 a read whose cached entry differs from what
// the store holds from seq 0 panics: its State, its header or its head
// hash. The check skips a session it cannot read or that changed life.
func TestViewsVerify(t *testing.T) {
	t.Setenv("WEFT_VIEWS_VERIFY", "1")
	corruptions := map[string]func(*State, *journal.Header, *string){
		"state":     func(s *State, _ *journal.Header, _ *string) { s.Title = "not in the journal" },
		"header":    func(_ *State, h *journal.Header, _ *string) { h.KeyRef = "key2" },
		"head hash": func(_ *State, _ *journal.Header, hash *string) { *hash = badHash },
	}
	for name, corrupt := range corruptions {
		st, k := storeFixed(t, "memory", "verify", "v1", endedB())
		spy := &spyStore{Store: st}
		v := NewViews(spy)
		if _, err := serve(v, k); err != nil {
			t.Fatal(err)
		}
		v.Corrupt(k, corrupt)
		if name == "head hash" {
			// the served entry must still look valid at the store's head
			spy.stat = func(n int, s *journal.Stat) error {
				if n == 1 {
					s.HeadHash = badHash
				}
				return nil
			}
		}
		func() {
			defer func() {
				r := recover()
				if msg, _ := r.(string); !strings.Contains(msg, "WEFT_VIEWS_VERIFY") {
					t.Fatalf("%s: recovered %v, want the verify panic", name, r)
				}
			}()
			spy.reset()
			_, _ = serve(v, k)
			t.Fatalf("%s: a corrupted entry was served", name)
		}()
	}

	st, k := storeFixed(t, "memory", "verify", "v1", endedB())
	spy := &spyStore{Store: st}
	v := NewViews(spy)
	if _, err := serve(v, k); err != nil {
		t.Fatal(err)
	}
	v.Corrupt(k, corruptions["state"])
	spy.readErr = func(after uint64) error { return errors.New("read failed") }
	if _, err := serve(v, k); err != nil {
		t.Fatalf("verify with a failing read: %v", err)
	}
	spy.readErr = nil
	spy.reset()
	spy.stat = func(n int, s *journal.Stat) error {
		if n == 2 {
			s.Incarnation = "another life"
		}
		return nil
	}
	if _, err := serve(v, k); err != nil {
		t.Fatalf("verify of a session in another life: %v", err)
	}
	spy.stat = nil
	spy.listErr = errors.New("list failed")
	if _, err := serve(v, k); err != nil {
		t.Fatalf("verify with a failing header read: %v", err)
	}
}
