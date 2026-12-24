package journaltest

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// Opener opens a handle on one backing store. Every handle it returns sees
// the same data, as a second connection or a second process would; a store
// that has no such notion returns the same value every time. The opener
// closes what it opens through t.Cleanup.
type Opener func(t *testing.T) journal.Store

// Suite is the Store conformance suite for one store implementation.
type Suite struct {
	// New prepares a fresh, empty backing store and returns the Opener for
	// it. The store must read now for every time rule (J6) and never the
	// wall clock: the suite moves that clock to test leases, expiry and
	// wake times. New is called once per subtest, possibly in parallel.
	New func(t *testing.T, now func() time.Time) Opener
}

// Run runs every conformance row (rows 1–20 but 16, which
// Kill runs, and but the two
// session caps of row 15, which CheckSessionCaps checks), an unlimited
// Read and Inbox over more than a page, the erasure
// rows and the typed-error checks as parallel subtests of t. Each subtest gets a fresh backing
// store from New and its own store clock.
func (s Suite) Run(t *testing.T) {
	t.Helper()
	if s.New == nil {
		t.Fatal("journaltest: Suite.New is nil")
	}
	for _, row := range rows {
		s.run(t, row.name, row.fn)
	}
}

// run runs fn as a parallel subtest on a fresh backing store.
func (s Suite) run(t *testing.T, name string, fn func(*fx)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		t.Parallel()
		clk := &storeClock{t: epoch0}
		open := s.New(t, clk.Now)
		fn(&fx{T: t, suite: s, open: open, s: open(t), clk: clk})
	})
}

// storeClock is the injected store clock: the only time in the suite.
type storeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *storeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

func (c *storeClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

var (
	epoch0     = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	leaseTTL   = 30 * time.Second
	commitSalt = []byte("conformance-salt")
	anyReader  = journal.ReaderRange{Lo: 0, Hi: 100}
	hello      = []byte(`{"text":"hello"}`)
)

// fx is one subtest's fixture: a backing store, a handle on it, and its
// clock.
type fx struct {
	*testing.T
	suite Suite
	open  Opener
	s     journal.Store
	clk   *storeClock
}

// check runs fn as a subtest with a fresh backing store.
func (f *fx) check(name string, fn func(*fx)) {
	f.Helper()
	f.suite.run(f.T, name, fn)
}

// handle returns the fixture on a second handle of the same backing store.
func (f *fx) handle() *fx {
	g := *f
	g.s = f.open(f.T)
	return &g
}

// fresh returns a handle on another, empty backing store on the same clock.
func (f *fx) fresh() *fx {
	g := *f
	g.open = f.suite.New(f.T, f.clk.Now)
	g.s = g.open(f.T)
	return &g
}

func (f *fx) header(id string) journal.Header {
	return journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1}
}

func (f *fx) create(id string) (journal.SessionKey, journal.Header) {
	f.Helper()
	h, err := f.s.Create(f.Context(), f.header(id))
	if err != nil {
		f.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}, h
}

func (f *fx) claim(k journal.SessionKey, holder string) journal.Lease {
	f.Helper()
	l, err := f.s.Claim(f.Context(), k, holder, leaseTTL, anyReader)
	if err != nil {
		f.Fatal(err)
	}
	return l
}

// rec builds a writer-side record: id, a tool result head, and a commit
// over payload, which travels inline.
func (f *fx) rec(id string, payload []byte) journal.Record {
	f.Helper()
	cm, err := journal.Commit(commitSalt, payload)
	if err != nil {
		f.Fatal(err)
	}
	return journal.Record{
		ID: id, Kind: journal.KindTool, V: 1, Step: "m1.c1", Phase: journal.PhaseResult,
		Commit: cm, Head: json.RawMessage(`{"status":"ok"}`),
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload},
	}
}

func batch(rs ...journal.Record) journal.Batch { return journal.Batch{Records: rs} }

func (f *fx) appendOK(k journal.SessionKey, c journal.AppendCond, b journal.Batch) []uint64 {
	f.Helper()
	seqs, _, err := f.s.Append(f.Context(), k, c, b)
	if err != nil {
		f.Fatal(err)
	}
	return seqs
}

func (f *fx) appendErr(k journal.SessionKey, c journal.AppendCond, b journal.Batch) error {
	_, _, err := f.s.Append(f.Context(), k, c, b)
	return err
}

func (f *fx) renewErr(k journal.SessionKey, tok string) error {
	_, _, err := f.s.Renew(f.Context(), k, tok, leaseTTL)
	return err
}

func (f *fx) wantErr(err, sentinel error) {
	f.Helper()
	if !errors.Is(err, sentinel) {
		f.Fatalf("err = %v, want %v", err, sentinel)
	}
}

// wantCap checks err is a *CapError for c that also matches ErrCap, and
// that every store words it the same way: the journal's message first,
// "journal:" once, any detail inside it, no outer context.
func (f *fx) wantCap(err error, c journal.Cap) {
	f.Helper()
	var ce *journal.CapError
	if !errors.As(err, &ce) || ce.Cap != c || !errors.Is(err, journal.ErrCap) {
		f.Fatalf("err = %v, want *CapError for %s", err, c)
	}
	if msg := err.Error(); !strings.HasPrefix(msg, ce.Error()) || strings.Count(msg, "journal:") != 1 {
		f.Fatalf("err = %q, want it to start with %q and say \"journal:\" once", msg, ce.Error())
	}
}

func (f *fx) stat(k journal.SessionKey) journal.Stat {
	f.Helper()
	st, err := f.s.Stat(f.Context(), k)
	if err != nil {
		f.Fatal(err)
	}
	return st
}

func (f *fx) read(k journal.SessionKey, after uint64, limit int) []journal.StoredRecord {
	f.Helper()
	rs, err := f.s.Read(f.Context(), k, after, limit)
	if err != nil {
		f.Fatal(err)
	}
	return rs
}

func (f *fx) offer(k journal.SessionKey, key string, body []byte) journal.InboxRow {
	f.Helper()
	r, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: key, From: "api", Payload: body})
	if err != nil {
		f.Fatal(err)
	}
	return r
}

// sameRow checks that got is want field for field: the row as stored.
func (f *fx) sameRow(what string, got, want journal.InboxRow) {
	f.Helper()
	if got.Seq != want.Seq || got.Kind != want.Kind || got.DedupeKey != want.DedupeKey || got.From != want.From ||
		got.Target != want.Target || got.Attempt != want.Attempt || string(got.Head) != string(want.Head) ||
		string(got.Payload) != string(want.Payload) || !got.At.Equal(want.At) || got.ConsumedBy != want.ConsumedBy {
		f.Fatalf("%s returned %+v, want the first row as stored %+v", what, got, want)
	}
}

func (f *fx) inbox(k journal.SessionKey) []journal.InboxRow {
	f.Helper()
	rs, err := f.s.Inbox(f.Context(), k, 0)
	if err != nil {
		f.Fatal(err)
	}
	return rs
}

// noWrite checks that a refused call left the session as before: head,
// lease, wake and inbox.
func (f *fx) noWrite(k journal.SessionKey, before journal.Stat, inboxLen int) {
	f.Helper()
	if after := f.stat(k); !sameStat(before, after) {
		f.Fatalf("a refused call changed the session: %+v -> %+v", before, after)
	}
	if n := len(f.inbox(k)); n != inboxLen {
		f.Fatalf("a refused call changed the inbox: %d rows, want %d", n, inboxLen)
	}
}

// sameStat reports whether a and b agree in every field.
func sameStat(a, b journal.Stat) bool {
	return a.HeadSeq == b.HeadSeq && a.HeadHash == b.HeadHash && a.Epoch == b.Epoch && a.Gen == b.Gen &&
		a.MinReader == b.MinReader && a.Status == b.Status && a.Holder == b.Holder &&
		a.LeaseUntil.Equal(b.LeaseUntil) && a.WakeAt.Equal(b.WakeAt) && a.Reserve == b.Reserve && a.OpenTurn == b.OpenTurn &&
		a.Incarnation == b.Incarnation && a.InboxSeq == b.InboxSeq
}
