package journal_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

var (
	xctx   = context.Background()
	xsalt  = []byte("export-salt")
	xhello = []byte(`{"text":"hello"}`)
)

// xclock is the injected store clock of the export tests.
type xclock struct {
	mu sync.Mutex
	t  time.Time
}

func newXClock() *xclock { return &xclock{t: time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)} }

func (c *xclock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

func (c *xclock) Add(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

func openSQLite(t *testing.T, now func() time.Time) journal.Store {
	t.Helper()
	s, err := sqlitestore.Open(filepath.Join(t.TempDir(), "j.db"), now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func xcreate(t *testing.T, s journal.Store, id string) journal.SessionKey {
	t.Helper()
	h, err := s.Create(xctx, journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

func xclaim(t *testing.T, s journal.Store, k journal.SessionKey) journal.Lease {
	t.Helper()
	l, err := s.Claim(xctx, k, "w1", 30*time.Second, journal.ReaderRange{Hi: 100})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// xrec is a writer-side tool result record with payload inline.
func xrec(t *testing.T, id string, payload []byte) journal.Record {
	t.Helper()
	cm, err := journal.Commit(xsalt, payload)
	if err != nil {
		t.Fatal(err)
	}
	return journal.Record{
		ID: id, Kind: journal.KindTool, V: 1, Step: "m1.c1", Phase: journal.PhaseResult,
		Commit: cm, Head: json.RawMessage(`{"status":"ok"}`),
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload},
	}
}

func xappend(t *testing.T, s journal.Store, k journal.SessionKey, c journal.AppendCond, b journal.Batch) {
	t.Helper()
	if _, _, err := s.Append(xctx, k, c, b); err != nil {
		t.Fatal(err)
	}
}

// exportSource writes a session with a keyed intent, a blob address,
// binary payload, an erased payload with an unknown codec, an ext field
// and two appends at different store times. The first append raises
// min_reader to 3.
func exportSource(t *testing.T, s journal.Store, clk *xclock) journal.SessionKey {
	t.Helper()
	k := xcreate(t, s, "s1")
	l := xclaim(t, s, k)
	key, err := journal.MintKey(xsalt, "m1.c1", 0)
	if err != nil {
		t.Fatal(err)
	}
	intent := xrec(t, "m1.c1/intent/0/1", []byte(`{"amount":7}`))
	intent.Phase, intent.Attempt = journal.PhaseIntent, 1
	intent.Head = json.RawMessage(`{"class":"keyed","key":"` + key + `","key_scheme":"` + journal.KeySchemeK1 + `","ttl_ms":5000}`)
	intent.Payload.Blob = "blob-1"
	xappend(t, s, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{intent}, MinReader: 3})
	clk.Add(time.Second)
	erased := xrec(t, "r4", xhello)
	erased.Payload = journal.PayloadRef{State: journal.PayloadErased, Codec: "unknown-codec", Size: 16}
	erased.Ext = map[string]json.RawMessage{"later": json.RawMessage(`{"q":2}`)}
	xappend(t, s, k, journal.AppendCond{Token: l.Token, After: 1}, journal.Batch{Records: []journal.Record{
		xrec(t, "m1.c1/result/0/1", xhello), xrec(t, "r3", []byte{0, 1, 2, 255, '\n'}), erased}})
	return k
}

// importInto imports the export b into s through Store.Import.
func importInto(t *testing.T, s journal.Store, b []byte) journal.Header {
	t.Helper()
	x, err := journal.ReadExport(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	h, err := s.Import(xctx, x)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func export(t *testing.T, s journal.Store, k journal.SessionKey) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := journal.Export(xctx, s, k, &b); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

// TestExportForm: an export is a create line with the stored header and
// min_reader, then one record line per record with its stored envelope
// and its payload beside it; ReadExport reads back exactly that.
func TestExportForm(t *testing.T) {
	t.Parallel()
	clk := newXClock()
	s := memstore.New(clk.Now)
	k := exportSource(t, s, clk)
	out := export(t, s, k)
	if n := bytes.Count(out, []byte("\n")); n != 5 {
		t.Fatalf("export has %d lines, want a header and 4 records:\n%s", n, out)
	}
	x, err := journal.ReadExport(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	if x.MinReader != 3 || len(x.Records) != 4 {
		t.Fatalf("read back min_reader %d and %d records", x.MinReader, len(x.Records))
	}
	rs, err := s.Read(xctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range rs {
		xr := x.Records[i]
		if !bytes.Equal(xr.Envelope, r.Envelope) || !bytes.Equal(xr.Payload.Inline, r.Payload.Inline) ||
			xr.Payload.State != r.Payload.State || xr.Payload.Codec != r.Payload.Codec ||
			xr.Payload.Size != r.Payload.Size || xr.Payload.Blob != r.Payload.Blob {
			t.Fatalf("record %d: read back %+v, stored %+v", i+1, xr, r)
		}
	}
	first, _, _ := bytes.Cut(out, []byte("\n"))
	if !bytes.HasPrefix(first, []byte(`{"header":{`)) || !bytes.HasSuffix(first, []byte(`,"min_reader":3,"op":"create"}`)) {
		t.Fatalf("create line %s", first)
	}
}

// TestExportImportRoundTrip: memory -> SQLite -> memory gives the same
// export bytes and keeps min_reader (contract §5.2 row 14, V-23).
func TestExportImportRoundTrip(t *testing.T) {
	t.Parallel()
	clk := newXClock()
	src := memstore.New(clk.Now)
	k := exportSource(t, src, clk)
	first := export(t, src, k)

	dst := openSQLite(t, clk.Now)
	clk.Add(time.Hour)
	h := importInto(t, dst, first)
	if h.ID != "s1" || h.Namespace != "ns" {
		t.Fatalf("imported header %+v", h)
	}
	if st, err := dst.Stat(xctx, k); err != nil || st.HeadSeq != 4 || st.Holder != "" || st.MinReader != 3 {
		t.Fatalf("imported stat %+v (%v)", st, err)
	}
	second := export(t, dst, k)
	back := memstore.New(clk.Now)
	importInto(t, back, second)
	for _, out := range [][]byte{second, export(t, back, k)} {
		if !bytes.Equal(out, first) {
			t.Fatalf("the export changed through an import:\n%s\n%s", first, out)
		}
	}
	// min_reader (J8) survives: a worker too old for the source cannot
	// claim the copy.
	if _, err := back.Claim(xctx, k, "old", time.Minute, journal.ReaderRange{Hi: 2}); !errors.Is(err, journal.ErrSessionTooNew) {
		t.Fatalf("claim by an older reader: %v, want ErrSessionTooNew", err)
	}
}

// TestReadExportRefuses: an export that is empty, cut short, starts
// with no create line, holds a second create line or a line of another
// op is ErrCorrupt.
func TestReadExportRefuses(t *testing.T) {
	t.Parallel()
	clk := newXClock()
	src := memstore.New(clk.Now)
	good := export(t, src, exportSource(t, src, clk))
	lines := bytes.SplitAfter(good, []byte("\n"))
	for name, in := range map[string][]byte{
		"empty":               nil,
		"no_trailing_newline": good[:len(good)-1],
		"torn_last_line":      good[:len(good)-10],
		"no_header":           bytes.Join(lines[1:], nil),
		"two_headers":         bytes.Join([][]byte{lines[0], lines[0], lines[1]}, nil),
		"other_op":            append(bytes.Clone(good), []byte(`{"op":"renew"}`+"\n")...),
		"spaced":              append([]byte(" "), good...),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := journal.ReadExport(bytes.NewReader(in)); !errors.Is(err, journal.ErrCorrupt) {
				t.Fatalf("ReadExport: %v, want ErrCorrupt", err)
			}
		})
	}
	t.Run("export_missing", func(t *testing.T) {
		t.Parallel()
		var b bytes.Buffer
		if err := journal.Export(xctx, src, journal.SessionKey{Namespace: "ns", ID: "s0"}, &b); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("Export of a missing session: %v", err)
		}
	})
}

// lines is an io.Reader that yields head, then line n times, then
// tail, counting the bytes it hands out: an export of any size without
// holding it.
type lines struct {
	head, line, tail []byte
	n                int
	cur              []byte
	read             int64
}

func (l *lines) Read(p []byte) (int, error) {
	for len(l.cur) == 0 {
		switch {
		case l.head != nil:
			l.cur, l.head = l.head, nil
		case l.n > 0:
			l.cur = l.line
			l.n--
		case l.tail != nil:
			l.cur, l.tail = l.tail, nil
		default:
			return 0, io.EOF
		}
	}
	n := copy(p, l.cur)
	l.cur = l.cur[n:]
	l.read += int64(n)
	return n, nil
}

// TestReadExportBounded: ReadExport holds at most one legal line and
// MaxSegmentRecords records. The largest legal record line (an envelope
// at MaxEnvelopeBytes, an inline payload at MaxInlineBytes) reads; a
// line no record can make is ErrCorrupt before the reader is drained,
// and a record line past MaxSegmentRecords is a *CapError for
// CapSegmentRecords, read no further.
func TestReadExportBounded(t *testing.T) {
	t.Parallel()
	create := []byte(`{"header":{"format":8},"op":"create"}` + "\n")
	t.Run("largest_line", func(t *testing.T) {
		t.Parallel()
		env := []byte(`{"pad":"` + strings.Repeat("x", journal.MaxEnvelopeBytes-10) + `"}`)
		p, err := json.Marshal(journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, KeyRef: "k1",
			Size: journal.MaxInlineBytes, Inline: bytes.Repeat([]byte{0xff}, journal.MaxInlineBytes), Blob: "blob-1"})
		if err == nil {
			p, err = journal.Canonicalize(p)
		}
		if err != nil {
			t.Fatal(err)
		}
		line := append(append(append([]byte(`{"envelope":`), env...), `,"op":"record","payload":`...), p...)
		line = append(line, "}\n"...)
		x, err := journal.ReadExport(&lines{head: create, line: line, n: 1})
		if err != nil || len(x.Records) != 1 {
			t.Fatalf("ReadExport of the largest legal line: %d records, %v", len(x.Records), err)
		}
	})
	t.Run("long_line", func(t *testing.T) {
		t.Parallel()
		r := &lines{head: create, line: bytes.Repeat([]byte("x"), 1<<20), n: 64}
		_, err := journal.ReadExport(r)
		if !errors.Is(err, journal.ErrCorrupt) || r.read > 8<<20 {
			t.Fatalf("ReadExport of a 64 MiB line: %v after %d bytes, want ErrCorrupt within 8 MiB", err, r.read)
		}
	})
	t.Run("too_many_records", func(t *testing.T) {
		t.Parallel()
		line := []byte(`{"envelope":{},"op":"record","payload":{}}` + "\n")
		r := &lines{head: create, line: line, n: journal.MaxSegmentRecords + 1000}
		_, err := journal.ReadExport(r)
		var ce *journal.CapError
		if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords {
			t.Fatalf("ReadExport of %d records: %v, want *CapError for segment_records", journal.MaxSegmentRecords+1000, err)
		}
		if r.n > 1000 {
			t.Fatalf("ReadExport read on past the cap: %d lines left, want at most 1000", r.n)
		}
	})
}

// TestExportDeepHead: a head at the deepest nesting the canonical
// envelope accepts exports, imports into SQLite and exports again
// unchanged (J16).
func TestExportDeepHead(t *testing.T) {
	t.Parallel()
	clk := newXClock()
	mem := memstore.New(clk.Now)
	k := xcreate(t, mem, "s1")
	l := xclaim(t, mem, k)
	r := xrec(t, "r1", xhello)
	r.Head = json.RawMessage(`{"a":` + strings.Repeat("[", 63) + strings.Repeat("]", 63) + `}`)
	if _, err := journal.CanonicalEnvelope(r); err != nil {
		t.Fatalf("the head is not at the accepted depth: %v", err)
	}
	xappend(t, mem, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{r}})
	first := export(t, mem, k)
	dst := openSQLite(t, clk.Now)
	importInto(t, dst, first)
	rs, err := dst.Read(xctx, k, 0, 0)
	if err != nil || len(rs) != 1 || !bytes.Equal(rs[0].Head, r.Head) {
		t.Fatalf("read back: %d records (%v)", len(rs), err)
	}
	if again := export(t, dst, k); !bytes.Equal(again, first) {
		t.Fatalf("the export changed through an import:\n%s\n%s", first, again)
	}
}

// appendBeforeRead is a store whose first Read runs hook first: an
// Append that lands between Export's Stat and its reads.
type appendBeforeRead struct {
	journal.Store
	hook func()
}

func (a *appendBeforeRead) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if h := a.hook; h != nil {
		a.hook = nil
		h()
	}
	return a.Store.Read(ctx, k, after, limit)
}

// TestExportStopsAtStat: a record appended after Export read the
// session's min_reader is not exported, so the export never carries a
// record under a min_reader lower than the one it was appended with (J8).
func TestExportStopsAtStat(t *testing.T) {
	t.Parallel()
	clk := newXClock()
	mem := memstore.New(clk.Now)
	k := xcreate(t, mem, "s1")
	l := xclaim(t, mem, k)
	xappend(t, mem, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{xrec(t, "r1", xhello)}})
	s := &appendBeforeRead{Store: mem, hook: func() {
		xappend(t, mem, k, journal.AppendCond{Token: l.Token, After: 1},
			journal.Batch{Records: []journal.Record{xrec(t, "r2", xhello)}, MinReader: 5})
	}}
	x, err := journal.ReadExport(bytes.NewReader(export(t, s, k)))
	if err != nil {
		t.Fatal(err)
	}
	if len(x.Records) != 1 || x.MinReader != 0 {
		t.Fatalf("export of %d records under min_reader %d, want the 1 record Stat saw under min_reader 0", len(x.Records), x.MinReader)
	}
}

// lossy is a store that lost the record at seq lost.
type lossy struct {
	journal.Store
	lost uint64
}

func (s lossy) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	rs, err := s.Store.Read(ctx, k, after, limit)
	return slices.DeleteFunc(rs, func(r journal.StoredRecord) bool { return r.Seq == s.lost }), err
}

// A session that misses a record up to its head has no export: neither
// its last one nor one between.
func TestExportRefusesAMissingRecord(t *testing.T) {
	t.Parallel()
	mem := memstore.New(newXClock().Now)
	k := xcreate(t, mem, "s1")
	l := xclaim(t, mem, k)
	xappend(t, mem, k, journal.AppendCond{Token: l.Token},
		journal.Batch{Records: []journal.Record{xrec(t, "r1", xhello), xrec(t, "r2", xhello), xrec(t, "r3", xhello)}})
	for lost := range uint64(5) {
		err := journal.Export(t.Context(), lossy{mem, lost}, k, io.Discard)
		if missing := lost >= 1 && lost <= 3; missing != errors.Is(err, journal.ErrCorrupt) || !missing && err != nil {
			t.Errorf("without record %d: %v", lost, err)
		}
	}
}

// olderRow is a store whose session row was put back as it was at head.
type olderRow struct {
	journal.Store
	head uint64
}

func (s olderRow) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	st.HeadSeq = s.head
	return st, err
}

// A session whose store holds records after the head it names has no
// export, and nothing is written: the records up to that head would import
// as a whole session.
func TestExportRefusesRecordsAfterTheHead(t *testing.T) {
	t.Parallel()
	mem := memstore.New(newXClock().Now)
	k := xcreate(t, mem, "s1")
	l := xclaim(t, mem, k)
	xappend(t, mem, k, journal.AppendCond{Token: l.Token},
		journal.Batch{Records: []journal.Record{xrec(t, "r1", xhello), xrec(t, "r2", xhello), xrec(t, "r3", xhello)}})
	for head := range uint64(4) {
		var w bytes.Buffer
		err := journal.Export(t.Context(), olderRow{mem, head}, k, &w)
		if old := head < 3; old != errors.Is(err, journal.ErrCorrupt) || old != (w.Len() == 0) || !old && err != nil {
			t.Errorf("head %d of 3: %v, %d bytes written", head, err, w.Len())
		}
	}
}

// anew is a store that holds another life of the session once its records
// were read.
type anew struct {
	journal.Store
	read bool
}

func (s *anew) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	s.read = true
	return s.Store.Read(ctx, k, after, limit)
}

func (s *anew) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	if s.read {
		st.Gen = "another"
	}
	st.HeadSeq = 1
	return st, err
}

// A session deleted and created again while it is exported is gone, not
// corrupt.
func TestExportOfASessionCreatedAgain(t *testing.T) {
	t.Parallel()
	mem := memstore.New(newXClock().Now)
	k := xcreate(t, mem, "s1")
	l := xclaim(t, mem, k)
	xappend(t, mem, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{xrec(t, "r1", xhello), xrec(t, "r2", xhello)}})
	if err := journal.Export(t.Context(), &anew{Store: mem}, k, io.Discard); !errors.Is(err, journal.ErrNotFound) || errors.Is(err, journal.ErrCorrupt) {
		t.Errorf("the export gives %v, want ErrNotFound", err)
	}
}

// erasesAfterRead is a store whose session is erased once one Read gave
// records.
type erasesAfterRead struct {
	journal.Store
	erase sync.Once
}

func (s *erasesAfterRead) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	rs, err := s.Store.Read(ctx, k, after, limit)
	if err == nil && len(rs) > 0 {
		s.erase.Do(func() {
			_, _, err = s.Erase(ctx, k, journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical})
		})
	}
	return rs, err
}

// TestExportIsOneReadUpTo1000Records: an Erase while a session of at most
// 1000 records is exported leaves the export whole, with every payload.
func TestExportIsOneReadUpTo1000Records(t *testing.T) {
	t.Parallel()
	for _, n := range []int{101, 1000} {
		clk := newXClock()
		mem := memstore.New(clk.Now)
		k := xcreate(t, mem, "s1")
		l := xclaim(t, mem, k)
		var rs []journal.Record
		for i := range n {
			rs = append(rs, xrec(t, fmt.Sprint("r", i), xhello))
		}
		xappend(t, mem, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: rs})
		x, err := journal.ReadExport(bytes.NewReader(export(t, &erasesAfterRead{Store: mem}, k)))
		if err != nil {
			t.Fatal(err)
		}
		present := 0
		for _, r := range x.Records {
			if r.Payload.State == journal.PayloadPresent {
				present++
			}
		}
		if len(x.Records) != n || present != n {
			t.Errorf("export of %d records erased meanwhile: %d records, %d payloads", n, len(x.Records), present)
		}
	}
}

// TestExportManySizes: records of very different sizes, over two pages,
// are exported and read back each with its own bytes.
func TestExportManySizes(t *testing.T) {
	t.Parallel()
	clk := newXClock()
	s := memstore.New(clk.Now)
	k := xcreate(t, s, "s1")
	l := xclaim(t, s, k)
	const n, large = 1200, 60_000
	var rs []journal.Record
	for i := range n {
		size := i % 7
		if i%3 == 0 && i > 200 {
			size = large + i
		}
		rs = append(rs, xrec(t, fmt.Sprint("r", i), bytes.Repeat([]byte{byte(i)}, size)))
	}
	xappend(t, s, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: rs})
	out := export(t, s, k)
	x, err := journal.ReadExport(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	stored, err := s.Read(xctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(x.Records) != n || len(stored) != n {
		t.Fatalf("%d records exported of %d", len(x.Records), len(stored))
	}
	for i, r := range stored {
		if !bytes.Equal(x.Records[i].Envelope, r.Envelope) || !bytes.Equal(x.Records[i].Payload.Inline, rs[i].Payload.Inline) {
			t.Fatalf("record %d read back with other bytes", i+1)
		}
	}
	back := memstore.New(clk.Now)
	if _, err := back.Import(xctx, x); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(export(t, back, k), out) {
		t.Error("the export changed through an import")
	}
}
