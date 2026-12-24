package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// statCounter is a store that counts its Stat calls and reports each on
// stats, so a test knows a waiter has read the Stat it parks on.
type statCounter struct {
	journal.Store
	n     atomic.Int64
	stats chan struct{}
}

func newStatCounter(s journal.Store) *statCounter {
	return &statCounter{Store: s, stats: make(chan struct{}, 1<<16)}
}

func (c *statCounter) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := c.Store.Stat(ctx, k)
	c.n.Add(1)
	select {
	case c.stats <- struct{}{}:
	default:
	}
	return st, err
}

// drain forgets the Stat reports so far.
func (c *statCounter) drain() {
	for {
		select {
		case <-c.stats:
		default:
			return
		}
	}
}

// awaitFx is a Views over a counting memstore on a ManualClock, with the
// poll timers on fakeTimers: nothing but a test's clock moves them.
type awaitFx struct {
	t   *testing.T
	clk *ManualClock
	ts  *fakeTimers
	raw *memstore.Store
	cnt *statCounter
	v   *Views
}

func newAwaitFx(t *testing.T) *awaitFx {
	clk := NewManualClock(pt0)
	raw := memstore.New(clk.Now)
	f := &awaitFx{t: t, clk: clk, ts: &fakeTimers{clk: clk}, raw: raw, cnt: newStatCounter(raw)}
	f.v = f.views(f.cnt)
	return f
}

// views is another Views over s on f's clock: another process.
func (f *awaitFx) views(s journal.Store) *Views {
	v := NewViews(s)
	v.SetClock(f.clk.Now, f.ts.after)
	return v
}

func awaitHeader(id string) journal.Header {
	return journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1}
}

func (f *awaitFx) create(s journal.Store, id string) journal.SessionKey {
	f.t.Helper()
	h, err := s.Create(ctx, awaitHeader(id))
	if err != nil {
		f.t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

func (f *awaitFx) stat(k journal.SessionKey) journal.Stat {
	f.t.Helper()
	st, err := f.raw.Stat(ctx, k)
	if errors.Is(err, journal.ErrNotFound) {
		return journal.Stat{}
	}
	if err != nil {
		f.t.Fatal(err)
	}
	return st
}

// awaitRec is a record a test appends: a tool result whose payload is
// committed under the test salt.
func awaitRec(t *testing.T, id string) journal.Record {
	t.Helper()
	payload := []byte(`{"text":"hi"}`)
	cm, err := journal.Commit(salt, payload)
	if err != nil {
		t.Fatal(err)
	}
	return journal.Record{ID: id, Kind: journal.KindTool, V: 1, Step: "m1.c1", Phase: journal.PhaseResult,
		Commit: cm, Head: json.RawMessage(`{"status":"ok"}`),
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}}
}

type awaited struct {
	st  journal.Stat
	err error
}

// leaseFree is st without its lease (Holder, LeaseUntil, Epoch, WakeAt):
// what a change must touch to wake a Follow.
func leaseFree(st journal.Stat) journal.Stat {
	st.Holder, st.LeaseUntil, st.Epoch, st.WakeAt = "", time.Time{}, 0, time.Time{}
	return st
}

// follow runs v.Follow on k until a Stat differs from last other than in
// its lease alone, and returns that Stat: one follower waiting for one
// change.
func follow(c context.Context, v *Views, k journal.SessionKey, last journal.Stat) (journal.Stat, error) {
	var got journal.Stat
	err := v.Follow(c, []journal.SessionKey{k}, false, func(sts []journal.Stat) (bool, error) {
		got = sts[0]
		return !SameStat(leaseFree(got), leaseFree(last)), nil
	})
	return got, err
}

// park starts follow(k, last) on f.v and returns once it has read the
// Stat it parks on (its first Stat) and, the first wait of k, armed k's
// poll, with the channel its answer comes on. A wait arms its key's poll
// when it parks, after that Stat: a test that moved the clock between
// the two would pass the poll's time before the poll existed, and the
// poll, armed later from the moved clock, would not fall due.
func (f *awaitFx) park(c context.Context, k journal.SessionKey, last journal.Stat) <-chan awaited {
	f.t.Helper()
	f.cnt.drain()
	keys, armed := f.v.Waiting(), f.ts.armed()
	out := make(chan awaited, 1)
	go func() {
		st, err := follow(c, f.v, k, last)
		out <- awaited{st, err}
	}()
	within(f.t, f.cnt.stats, "the waiter's first Stat")
	if f.v.Waiting() > keys {
		within(f.t, f.ts.armedAtLeast(armed+1), "the poll the first wait of the key arms when it parks")
	}
	return out
}

// wakeGuard bounds every wait of these tests for a wake: a wake that
// never comes fails the test with what was missed instead of hanging.
const wakeGuard = 5 * time.Second

// within receives from c, failing the test, naming what, when nothing
// comes within wakeGuard.
func within[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	timer := time.NewTimer(wakeGuard)
	defer timer.Stop()
	select {
	case v := <-c:
		return v
	case <-timer.C:
		t.Fatalf("missed wake: %s did not come within %v", what, wakeGuard)
		var zero T
		return zero
	}
}

// viewsGoroutines returns the stacks of the live goroutines code of the
// Views started: a poll or idle-sweep timer's on a Clock (clockAfter),
// or one a Views method started. These are all a follower can leave
// behind. Goroutines other engine code starts are not counted: a wake of
// another test (a parallel one, or one whose goroutine outlives it) may
// run at any time in the process, and its lease watcher (newLease) would
// be counted at the instant of the census, whoever owns it.
func viewsGoroutines() []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "\ncreated by github.com/weftbase/weft/internal/engine.clockAfter ") ||
			strings.Contains(g, "\ncreated by github.com/weftbase/weft/internal/engine.(*Views)") {
			out = append(out, g)
		}
	}
	return out
}

// holdFirstStat is a store whose first Stat once armed waits for
// release, having closed held.
type holdFirstStat struct {
	journal.Store
	armed   atomic.Bool
	held    chan struct{}
	release chan struct{}
}

func (h *holdFirstStat) Stat(c context.Context, k journal.SessionKey) (journal.Stat, error) {
	if h.armed.CompareAndSwap(true, false) {
		close(h.held)
		<-h.release
	}
	return h.Store.Stat(c, k)
}

// A Follow canceled while its first read is in flight returns
// context.Canceled once the read does, and leaves nothing: its key out
// of the waiter table and no poll ever armed (a wait arms its poll when
// it parks, which it never did).
func TestFollowCanceledInItsFirstRead(t *testing.T) {
	f := newAwaitFx(t)
	k := f.create(f.raw, "c1")
	hs := &holdFirstStat{Store: f.raw, held: make(chan struct{}), release: make(chan struct{})}
	v := f.views(hs)
	hs.armed.Store(true)
	c, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := follow(c, v, k, journal.Stat{})
		done <- err
	}()
	within(t, hs.held, "the follower's first read")
	if got := v.Waiting(); got != 1 {
		close(hs.release)
		t.Fatalf("%d keys waited on during the first read, want 1", got)
	}
	cancel()
	close(hs.release)
	if err := within(t, done, "the canceled follower's return"); !errors.Is(err, context.Canceled) {
		t.Fatalf("the follower canceled in its first read returned %v, want context.Canceled", err)
	}
	f.ts.mu.Lock()
	ever := len(f.ts.pending)
	f.ts.mu.Unlock()
	if got := v.Waiting(); got != 0 || ever != 0 {
		t.Fatalf("after cancel: %d keys waited on, %d polls ever armed; want none", got, ever)
	}
	if left := viewsGoroutines(); len(left) != 0 {
		t.Fatalf("%d goroutines the Views started are alive:\n%s", len(left), strings.Join(left, "\n\n"))
	}
}

// waitAll is closed once wg is done.
func waitAll(wg *sync.WaitGroup) <-chan struct{} {
	c := make(chan struct{})
	go func() {
		wg.Wait()
		close(c)
	}()
	return c
}

// quiet fails when the waiter has answered.
func quiet(t *testing.T, what string, c <-chan awaited) {
	t.Helper()
	select {
	case a := <-c:
		t.Fatalf("%s: the follower returned %+v, %v before any signal", what, a.st, a.err)
	default:
	}
}

// Every call through the Views that changes a session's records, inbox
// or life wakes a follower of its key at once: the clock does not move,
// so no poll can be what woke it. A call that changes the lease alone
// (Claim, Release) wakes none: the next change of content does, and the
// Stat it returns shows both.
func TestFollowBroadcast(t *testing.T) {
	t.Parallel()
	ttlLease := ttl
	cases := []struct {
		name string
		// prep readies the session and returns its key; act is the call.
		prep func(f *awaitFx) journal.SessionKey
		act  func(f *awaitFx, k journal.SessionKey) error
	}{
		{"Create", func(*awaitFx) journal.SessionKey { return journal.SessionKey{Namespace: "ns", ID: "c1"} },
			func(f *awaitFx, k journal.SessionKey) error { _, err := f.v.Create(ctx, awaitHeader(k.ID)); return err }},
		{"Import", func(f *awaitFx) journal.SessionKey {
			k := importFixed(f.t, f.raw, "i1", endedB())
			x := exportOf(f.t, f.raw, k)
			if err := f.raw.Delete(ctx, k); err != nil {
				f.t.Fatal(err)
			}
			imports.Store(k, x)
			return k
		}, func(f *awaitFx, k journal.SessionKey) error {
			x, _ := imports.Load(k)
			_, err := f.v.Import(ctx, x.(journal.Exported))
			return err
		}},
		{"Append", func(f *awaitFx) journal.SessionKey {
			k := f.create(f.raw, "a1")
			l, err := f.raw.Claim(ctx, k, "w1", ttlLease, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
			if err != nil {
				f.t.Fatal(err)
			}
			tokens.Store(k, l.Token)
			return k
		}, func(f *awaitFx, k journal.SessionKey) error {
			tok, _ := tokens.Load(k)
			_, _, err := f.v.Append(ctx, k, journal.AppendCond{Token: tok.(string)}, journal.Batch{Records: []journal.Record{awaitRec(f.t, "r1")}})
			return err
		}},
		{"Offer", func(f *awaitFx) journal.SessionKey { return f.create(f.raw, "o1") },
			func(f *awaitFx, k journal.SessionKey) error {
				_, err := f.v.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", From: "api", Payload: []byte(`{}`)})
				return err
			}},
		{"Release", func(f *awaitFx) journal.SessionKey {
			k := f.create(f.raw, "r1")
			l, err := f.raw.Claim(ctx, k, "w1", ttlLease, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
			if err != nil {
				f.t.Fatal(err)
			}
			tokens.Store(k, l.Token)
			return k
		}, func(f *awaitFx, k journal.SessionKey) error {
			tok, _ := tokens.Load(k)
			return f.v.Release(ctx, k, tok.(string), time.Time{})
		}},
		{"Claim", func(f *awaitFx) journal.SessionKey { return f.create(f.raw, "l1") },
			func(f *awaitFx, k journal.SessionKey) error {
				_, err := f.v.Claim(ctx, k, "w1", ttlLease, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
				return err
			}},
		{"Erase", func(f *awaitFx) journal.SessionKey { return importFixed(f.t, f.raw, "e1", endedB()) },
			func(f *awaitFx, k journal.SessionKey) error {
				_, _, err := f.v.Erase(ctx, k, erasureRec("x1"))
				return err
			}},
		{"Delete", func(f *awaitFx) journal.SessionKey { return f.create(f.raw, "d1") },
			func(f *awaitFx, k journal.SessionKey) error { return f.v.Delete(ctx, k) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := newAwaitFx(t)
			k := c.prep(f)
			last := f.stat(k)
			w := f.park(ctx, k, last)
			quiet(t, "parked", w)
			if err := c.act(f, k); err != nil {
				t.Fatal(err)
			}
			if leaseOnly[c.name] {
				quiet(t, "after "+c.name+", which changes the lease alone", w)
				if _, err := f.v.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", From: "api", Payload: []byte(`{}`)}); err != nil {
					t.Fatal(err)
				}
			}
			a := within(t, w, "the wake after "+c.name+" through the Views")
			if a.err != nil {
				t.Fatal(a.err)
			}
			if SameStat(a.st, last) || !SameStat(a.st, f.stat(k)) {
				t.Fatalf("the follower returned %+v; last %+v, the store now %+v", a.st, last, f.stat(k))
			}
		})
	}
}

// leaseOnly names the broadcast table's calls that change the lease
// alone.
var leaseOnly = map[string]bool{"Claim": true, "Release": true}

// Fixtures the broadcast table's prep hands its act.
var imports, tokens sync.Map

// An Offer by another process in the store millisecond of last still
// wakes the waiter: the Stat's InboxSeq differs.
func TestFollowSameMillisecondOffer(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	k := f.create(f.raw, "s1")
	if _, err := f.raw.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", From: "api", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	last := f.stat(k)
	w := f.park(ctx, k, last)
	if _, err := f.raw.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m2", From: "api", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	quiet(t, "before the poll", w)
	f.clk.Add(PollMin)
	f.ts.run()
	a := within(t, w, "the poll's wake for an offer in the same millisecond")
	if a.err != nil || a.st.InboxSeq != last.InboxSeq+1 {
		t.Fatalf("follow: %+v, %v; want InboxSeq %d", a.st, a.err, last.InboxSeq+1)
	}
}

// A write by another process (another Views on the same store) reaches
// a waiter only through the poll, on the clock; the poll backs off from
// PollMin, doubling to PollMax, and starts again at PollMin on a change.
func TestFollowAcrossProcesses(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	a := f.views(f.raw)
	k := f.create(f.raw, "p1")
	offer := func(key string) {
		t.Helper()
		if _, err := a.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: key, From: "api", Payload: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
	}

	w := f.park(ctx, k, f.stat(k))
	offer("m1")
	quiet(t, "after a write by another process", w)
	f.clk.Add(PollMin - time.Millisecond)
	f.ts.run()
	quiet(t, "before the poll", w)
	f.clk.Add(time.Millisecond)
	f.ts.run()
	if got := within(t, w, "the poll's wake for another process's write"); got.err != nil || !SameStat(got.st, f.stat(k)) {
		t.Fatalf("follow after the poll: %+v, %v", got.st, got.err)
	}
	if n := f.v.Waiting(); n != 0 {
		t.Fatalf("%d keys waited on after the waiter returned", n)
	}

	// Backoff: with nothing changing, one Stat at 100, 300, 700, 1500,
	// 2500, 3500 ms after the waiter parked.
	c, cancel := context.WithCancel(ctx)
	defer cancel()
	w1 := f.park(c, k, f.stat(k))
	base := f.cnt.n.Load()
	var at []time.Duration
	for ms := time.Duration(0); ms < 3600*time.Millisecond; ms += 100 * time.Millisecond {
		f.clk.Add(100 * time.Millisecond)
		before := f.cnt.n.Load()
		f.ts.run()
		if f.cnt.n.Load() != before {
			at = append(at, ms+100*time.Millisecond)
		}
	}
	ms := time.Millisecond
	want := []time.Duration{100 * ms, 300 * ms, 700 * ms, 1500 * ms, 2500 * ms, 3500 * ms}
	if !slices.Equal(at, want) || f.cnt.n.Load()-base != int64(len(want)) {
		t.Fatalf("polls at %v (%d Stats), want at %v", at, f.cnt.n.Load()-base, want)
	}
	quiet(t, "while nothing changed", w1)

	// A change starts the backoff again: another process writes, a
	// second waiter parks on the new Stat (its read is the change), the
	// first one returns, and the next poll comes PollMin later.
	offer("m2")
	w2 := f.park(c, k, f.stat(k))
	if got := within(t, w1, "the first waiter's wake by the second waiter's read"); got.err != nil || !SameStat(got.st, f.stat(k)) {
		t.Fatalf("first waiter: %+v, %v", got.st, got.err)
	}
	before := f.cnt.n.Load()
	f.clk.Add(PollMin)
	f.ts.run()
	if n := f.cnt.n.Load() - before; n != 1 {
		t.Fatalf("%d Stats PollMin after a change, want 1", n)
	}
	cancel()
	if got := within(t, w2, "the canceled waiter's return"); !errors.Is(got.err, context.Canceled) {
		t.Fatalf("canceled waiter: %v", got.err)
	}
}

// A change of the lease alone, through another Views and found by the
// poll, wakes no follower, nor does the lease lapsing on the clock: the
// next change of the session's content does.
func TestFollowIgnoresLeases(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	a := f.views(f.raw)
	k := f.create(f.raw, "l1")
	last := f.stat(k)
	w := f.park(ctx, k, last)
	if _, err := a.Claim(ctx, k, "w1", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto}); err != nil {
		t.Fatal(err)
	}
	before := f.cnt.n.Load()
	f.clk.Add(PollMin)
	f.ts.run()
	if f.cnt.n.Load() == before {
		t.Fatal("no poll read the claimed Stat: the test proves nothing")
	}
	quiet(t, "after another process's Claim", w)
	f.clk.Add(ttl)
	f.ts.run()
	quiet(t, "after the lease lapsed", w)
	if _, err := f.v.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", From: "api", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	if got := within(t, w, "the wake after an Offer"); got.err != nil || got.st.InboxSeq != last.InboxSeq+1 {
		t.Fatalf("follow after an Offer: %+v, %v", got.st, got.err)
	}
}

// A session that does not exist is followed until it is created, and a
// deleted one wakes its followers with the zero Stat.
func TestFollowExistence(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	k := f.create(f.raw, "x1")
	w := f.park(ctx, k, f.stat(k))
	if err := f.v.Delete(ctx, k); err != nil {
		t.Fatal(err)
	}
	if a := within(t, w, "the wake for a Delete through the Views"); a.err != nil || a.st != (journal.Stat{}) {
		t.Fatalf("follow over a Delete: %+v, %v; want the zero Stat", a.st, a.err)
	}
	// Last is a life the session no longer has: the first step sees it.
	if st, err := follow(ctx, f.v, k, journal.Stat{Incarnation: "old"}); err != nil || st != (journal.Stat{}) {
		t.Fatalf("follow of a gone life: %+v, %v", st, err)
	}
}

// Cancelled Follows leave nothing behind: no key in the waiter table, no
// timer armed, no goroutine of the Views'; and a write with no waiter
// allocates nothing for Follow. The test's own goroutines (each waiter,
// waitAll's) have signalled their end but may not have exited when it
// looks, and other tests' wakes may run beside it, so it counts the
// goroutines the Views started, by their creator (viewsGoroutines),
// never all of the process's at an instant.
func TestFollowNoLeak(t *testing.T) {
	f := newAwaitFx(t)
	k := f.create(f.raw, "n1")
	l, err := f.raw.Claim(ctx, k, "w1", time.Hour, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
	if err != nil {
		t.Fatal(err)
	}
	seq := 0
	appendOne := func() {
		seq++
		if _, _, err := f.v.Append(ctx, k, journal.AppendCond{Token: l.Token, After: uint64(seq - 1)}, journal.Batch{Records: []journal.Record{awaitRec(t, fmt.Sprintf("r%d", seq))}}); err != nil {
			t.Fatal(err)
		}
	}
	other := journal.SessionKey{Namespace: "ns", ID: "nobody"}
	notifyBefore := testing.AllocsPerRun(100, func() { f.v.Notify(other) })
	appendBefore := testing.AllocsPerRun(100, appendOne)

	c, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	const n = 1000
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := follow(c, f.v, journal.SessionKey{Namespace: "ns", ID: fmt.Sprintf("w%d", i)}, journal.Stat{})
			if !errors.Is(err, context.Canceled) {
				t.Errorf("waiter %d: %v", i, err)
			}
		}()
	}
	for range n {
		within(t, f.cnt.stats, "a waiter's first Stat")
	}
	// Each key's poll is armed when its waiter parks, after that Stat.
	within(t, f.ts.armedAtLeast(n), "every waiter's poll")
	if got := f.v.Waiting(); got != n {
		t.Fatalf("%d keys waited on, want %d", got, n)
	}
	if got := f.ts.armed(); got != n {
		t.Fatalf("%d poll timers for %d keys", got, n)
	}
	cancel()
	within(t, waitAll(&wg), "the return of every canceled waiter")
	if got, armed := f.v.Waiting(), f.ts.armed(); got != 0 || armed != 0 {
		t.Fatalf("after cancel: %d keys waited on, %d timers armed", got, armed)
	}
	if left := viewsGoroutines(); len(left) != 0 {
		t.Fatalf("after cancel, %d goroutines the Views started are alive:\n%s", len(left), strings.Join(left, "\n\n"))
	}
	if got := testing.AllocsPerRun(100, func() { f.v.Notify(other) }); got != 0 || notifyBefore != 0 {
		t.Fatalf("a signal with no waiter allocates %v (before the waiters %v)", got, notifyBefore)
	}
	if got := testing.AllocsPerRun(100, appendOne); got != appendBefore {
		t.Fatalf("Append through the Views allocates %v, %v before the waiters", got, appendBefore)
	}
}

// Many waiters on one key share one poll: one Stat per interval.
func TestFollowSharedPoll(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	k := f.create(f.raw, "f1")
	last := f.stat(k)
	c, cancel := context.WithCancel(ctx)
	defer cancel()
	const n = 20
	ws := make([]<-chan awaited, n)
	for i := range ws {
		ws[i] = f.park(c, k, last)
	}
	if got := f.ts.armed(); got != 1 {
		t.Fatalf("%d poll timers for %d waiters of one key", got, n)
	}
	before := f.cnt.n.Load()
	f.clk.Add(PollMin)
	f.ts.run()
	if got := f.cnt.n.Load() - before; got != 1 {
		t.Fatalf("%d Stats in one interval for %d waiters, want 1", got, n)
	}
	cancel()
	for _, w := range ws {
		if a := within(t, w, "the canceled waiter's return"); !errors.Is(a.err, context.Canceled) {
			t.Fatalf("canceled: %v", a.err)
		}
	}
}

// Close wakes every follower with ErrClosed, and a later Follow fails so
// at once; a canceled context ends a wait with its error.
func TestFollowClose(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	k := f.create(f.raw, "g1")
	last := f.stat(k)
	c, cancel := context.WithCancel(ctx)
	w := f.park(c, k, last)
	cancel()
	if a := within(t, w, "the canceled waiter's return"); !errors.Is(a.err, context.Canceled) {
		t.Fatalf("canceled: %v", a.err)
	}
	ws := make([]<-chan awaited, 5)
	for i := range ws {
		ws[i] = f.park(ctx, k, last)
	}
	f.v.Close()
	for _, w := range ws {
		if a := within(t, w, "the wake by Close"); !errors.Is(a.err, ErrClosed) {
			t.Fatalf("after Close: %v, want ErrClosed", a.err)
		}
	}
	if _, err := follow(ctx, f.v, k, last); !errors.Is(err, ErrClosed) {
		t.Fatalf("follow after Close: %v, want ErrClosed", err)
	}
	if got, armed := f.v.Waiting(), f.ts.armed(); got != 0 || armed != 0 {
		t.Fatalf("after Close: %d keys waited on, %d timers armed", got, armed)
	}
}

// 50 writers and 50 waiters on 10 keys, with the clock still: every
// waiter follows its key to the last write through the signal alone, so
// a lost wake-up hangs the test.
func TestFollowStress(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	const keys, writers, waiters, offers = 10, 50, 50, 5
	ks := make([]journal.SessionKey, keys)
	for i := range ks {
		ks[i] = f.create(f.raw, fmt.Sprintf("k%d", i))
	}
	final := uint64(writers / keys * offers)
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	for i := range waiters {
		k := ks[i%keys]
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			last := f.stat(k)
			ready.Done()
			for last.InboxSeq < final {
				st, err := follow(ctx, f.v, k, last)
				if err != nil {
					t.Error(err)
					return
				}
				last = st
			}
		}()
	}
	for i := range writers {
		k := ks[i%keys]
		done.Add(1)
		go func() {
			defer done.Done()
			<-start
			for j := range offers {
				if _, err := f.v.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprintf("w%d-%d", i, j), From: "api", Payload: []byte(`{}`)}); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	within(t, waitAll(&ready), "every waiter's first read")
	close(start)
	within(t, waitAll(&done), "the return of every waiter at its key's last write (a lost wake-up)")
	if n := f.v.Waiting(); n != 0 {
		t.Fatalf("%d keys waited on after every waiter returned", n)
	}
}

// Many waiters on one key share the reads a change calls for: a change
// through the Views costs O(1) Stats whatever the number of waiters.
func TestFollowCoalesces(t *testing.T) {
	t.Parallel()
	f := newAwaitFx(t)
	k := f.create(f.raw, "w1")
	last := f.stat(k)
	const n = 100
	ws := make([]<-chan awaited, n)
	for i := range ws {
		ws[i] = f.park(ctx, k, last)
	}
	before := f.cnt.n.Load()
	if _, err := f.v.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", From: "api", Payload: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	for _, w := range ws {
		if a := within(t, w, "the wake after an Offer"); a.err != nil || a.st.InboxSeq != last.InboxSeq+1 {
			t.Fatalf("follow = %+v, %v", a.st, a.err)
		}
	}
	if got := f.cnt.n.Load() - before; got > 2 {
		t.Fatalf("%d waiters made %d Stats for one change, want at most 2", n, got)
	}
}
