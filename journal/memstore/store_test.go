package memstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

var (
	ctx   = context.Background()
	salt  = []byte("memstore-salt")
	t0    = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	all   = journal.ReaderRange{Lo: 0, Hi: 100}
	ttl   = 30 * time.Second
	hello = []byte(`{"text":"hello"}`)
)

func newStore() *Store { return New(func() time.Time { return t0 }) }

func create(t *testing.T, s *Store, id string) journal.SessionKey {
	t.Helper()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

func claim(t *testing.T, s *Store, k journal.SessionKey) journal.Lease {
	t.Helper()
	l, err := s.Claim(ctx, k, "w1", ttl, all)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func rec(t *testing.T, id string, payload []byte) journal.Record {
	t.Helper()
	cm, err := journal.Commit(salt, payload)
	if err != nil {
		t.Fatal(err)
	}
	return journal.Record{
		ID: id, Kind: journal.KindTool, Step: "m1.c1", Phase: journal.PhaseResult,
		Commit: cm, Head: json.RawMessage(`{"status":"ok"}`),
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload},
	}
}

// TestReadReturnsCopies: mutating what Read, Inbox, Claim and List return,
// or what was handed to Append and Offer, never changes the store.
func TestReadReturnsCopies(t *testing.T) {
	s := newStore()
	k := create(t, s, "s1")
	l := claim(t, s, k)
	in := bytes.Clone(hello)
	r := rec(t, "r1", in)
	if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{r}}); err != nil {
		t.Fatal(err)
	}
	in[0] = 'X'
	body := []byte("body")
	head := json.RawMessage(`{"a":1}`)
	if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", Head: head, Payload: body}); err != nil {
		t.Fatal(err)
	}
	body[0], head[1] = 'X', 'X'

	rs, err := s.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	env := bytes.Clone(rs[0].Envelope)
	if !bytes.Equal(rs[0].Payload.Inline, hello) {
		t.Fatalf("inline %q: the store kept the caller's slice", rs[0].Payload.Inline)
	}
	rs[0].Envelope[0], rs[0].Payload.Inline[0], rs[0].Head[0] = 'X', 'X', 'X'
	rows, err := s.Inbox(ctx, k, 0)
	if err != nil {
		t.Fatal(err)
	}
	if string(rows[0].Payload) != "body" || string(rows[0].Head) != `{"a":1}` {
		t.Fatalf("inbox row %q %q: the store kept the caller's slices", rows[0].Payload, rows[0].Head)
	}
	rows[0].Payload[0], rows[0].Head[0] = 'X', 'X'
	hs, err := s.List(ctx, journal.ListQuery{Namespace: "ns"})
	if err != nil {
		t.Fatal(err)
	}
	hs[0].Header.Gen = "mutated"
	l.Header.Gen = "mutated"

	again, err := s.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(again[0].Envelope, env) || !bytes.Equal(again[0].Payload.Inline, hello) || string(again[0].Head) != `{"status":"ok"}` {
		t.Fatal("mutating a read changed the store")
	}
	rows, err = s.Inbox(ctx, k, 0)
	if err != nil {
		t.Fatal(err)
	}
	if string(rows[0].Payload) != "body" || string(rows[0].Head) != `{"a":1}` {
		t.Fatal("mutating an inbox row changed the store")
	}
	if hs, err := s.List(ctx, journal.ListQuery{Namespace: "ns"}); err != nil || hs[0].Header.Gen == "mutated" {
		t.Fatalf("mutating a listed header changed the store (%v)", err)
	}
}

// TestAppendAllOrNothing: a batch that fails at its last record, its
// envelope over the cap or its consume list naming a consumed row, leaves
// no record, no consumed row and no head change.
func TestAppendAllOrNothing(t *testing.T) {
	s := newStore()
	k := create(t, s, "s1")
	row, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", Payload: hello})
	if err != nil {
		t.Fatal(err)
	}
	l := claim(t, s, k)
	big := rec(t, "r3", hello)
	big.Ext = map[string]json.RawMessage{"pad": json.RawMessage(`"` + strings.Repeat("x", journal.MaxEnvelopeBytes) + `"`)}
	b := journal.Batch{Records: []journal.Record{rec(t, "r1", hello), rec(t, "r2", hello), big}, Consume: []uint64{row.Seq}, MinReader: 5, Wake: t0}
	_, _, err = s.Append(ctx, k, journal.AppendCond{Token: l.Token}, b)
	if !errors.Is(err, journal.ErrCap) {
		t.Fatalf("err = %v, want ErrCap", err)
	}
	b = journal.Batch{Records: []journal.Record{rec(t, "r1", hello), rec(t, "r2", hello)}, Consume: []uint64{row.Seq, row.Seq}, MinReader: 5}
	_, _, err = s.Append(ctx, k, journal.AppendCond{Token: l.Token}, b)
	if !errors.Is(err, journal.ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict for a row consumed twice in one batch", err)
	}
	st, err := s.Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if st.HeadSeq != 0 || st.MinReader != 0 {
		t.Fatalf("stat after refused appends %+v", st)
	}
	if rs, err := s.Read(ctx, k, 0, 0); err != nil || len(rs) != 0 {
		t.Fatalf("records after refused appends: %d (%v)", len(rs), err)
	}
	if rows, err := s.Inbox(ctx, k, 0); err != nil || len(rows) != 1 {
		t.Fatalf("inbox after refused appends: %d (%v)", len(rows), err)
	}
}

// TestConcurrentSessions: many sessions written, offered to, released,
// deleted and recreated at once never interfere (run under -race). A
// call racing a Delete is ErrNotFound, lands on the recreated session, or
// reads as having run before the Delete.
func TestConcurrentSessions(t *testing.T) {
	s := newStore()
	const n = 16
	var wg sync.WaitGroup
	errs := make(chan error, 4*n)
	for i := range n {
		k := create(t, s, fmt.Sprint("s", i))
		wg.Go(func() {
			for j := range 20 {
				if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("m", j)}); err != nil {
					errs <- err
					return
				}
			}
		})
		wg.Go(func() {
			l, err := s.Claim(ctx, k, "w", time.Hour, all)
			if err != nil {
				errs <- err
				return
			}
			head := l.HeadSeq
			for j := 0; ; j++ {
				rows, err := s.Inbox(ctx, k, 0)
				if err != nil {
					errs <- err
					return
				}
				b := journal.Batch{Records: []journal.Record{rec(t, fmt.Sprint("r", j), hello)}}
				for _, r := range rows {
					b.Consume = append(b.Consume, r.Seq)
				}
				seqs, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, b)
				if err != nil {
					errs <- err
					return
				}
				head = seqs[0]
				if err := s.Release(ctx, k, l.Token, time.Time{}); err == nil {
					st, err := s.Stat(ctx, k)
					if err != nil {
						errs <- err
						return
					}
					if st.Holder != "" {
						errs <- fmt.Errorf("%v: holder %q after release", k, st.Holder)
					}
					return
				} else if !errors.Is(err, journal.ErrInboxNotEmpty) {
					errs <- err
					return
				}
			}
		})
		dk := journal.SessionKey{Namespace: "del", ID: fmt.Sprint("d", i)}
		wg.Go(func() {
			for range 20 {
				if _, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: dk.ID, Namespace: dk.Namespace, KeyRef: "salt1", IDScheme: journal.IDSchemeI1}); err != nil {
					errs <- err
					return
				}
				if err := s.Delete(ctx, dk); err != nil {
					errs <- err
					return
				}
			}
		})
		wg.Go(func() {
			for range 20 {
				_, err := s.Offer(ctx, dk, journal.InboxMsg{Kind: "message", DedupeKey: "x"})
				if err != nil && !errors.Is(err, journal.ErrNotFound) {
					errs <- err
					return
				}
				if _, err := s.Wakes().Due(ctx, t0); err != nil {
					errs <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestReadPathsRefuseOtherFormat: a session whose stored header is not
// format 8 is refused with *FormatError by Stat, Read, Claim and Offer,
// and List reports it with its key and format and no header (contract
// §5.1, decision 5). Create refuses such a header, so the test plants the
// bytes behind the interface.
func TestReadPathsRefuseOtherFormat(t *testing.T) {
	for _, f := range []int{7, 9} {
		t.Run(fmt.Sprint("format_", f), func(t *testing.T) {
			s := newStore()
			k := create(t, s, "s1")
			h, err := s.Claim(ctx, k, "w1", ttl, all)
			if err != nil {
				t.Fatal(err)
			}
			h.Header.Format = f
			hb, err := journal.CanonicalHeader(h.Header)
			if err != nil {
				t.Fatal(err)
			}
			// The store has accepted the header it is about to lose.
			if _, err := s.Stat(ctx, k); err != nil {
				t.Fatal(err)
			}
			s.sessions[k].header = hb
			wantFormat := func(what string, err error) {
				t.Helper()
				var fe *journal.FormatError
				if !errors.As(err, &fe) || fe.Got != f {
					t.Fatalf("%s: err = %v, want *FormatError for %d", what, err, f)
				}
			}
			_, err = s.Stat(ctx, k)
			wantFormat("Stat", err)
			_, err = s.Read(ctx, k, 0, 0)
			wantFormat("Read", err)
			_, err = s.Claim(ctx, k, "w2", ttl, all)
			wantFormat("Claim", err)
			_, err = s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1"})
			wantFormat("Offer", err)
			// The other methods do not read the header (journal.Store):
			// Renew, Release and Append find no lease, Inbox no rows.
			tok := journal.LeaseToken("nonce", 1)
			if _, _, err := s.Renew(ctx, k, tok, ttl); !errors.Is(err, journal.ErrFenced) {
				t.Errorf("Renew: %v, want ErrFenced", err)
			}
			if err := s.Release(ctx, k, tok, time.Time{}); !errors.Is(err, journal.ErrFenced) {
				t.Errorf("Release: %v, want ErrFenced", err)
			}
			if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: tok}, journal.Batch{Records: []journal.Record{rec(t, "r1", hello)}}); !errors.Is(err, journal.ErrFenced) {
				t.Errorf("Append: %v, want ErrFenced", err)
			}
			if rows, err := s.Inbox(ctx, k, 0); err != nil || len(rows) != 0 {
				t.Errorf("Inbox: %v, %v; want no rows", rows, err)
			}
			es, err := s.List(ctx, journal.ListQuery{Namespace: "ns"})
			if err != nil || len(es) != 1 || es[0].Key != k || es[0].Format != f || es[0].Header != nil {
				t.Fatalf("List = %+v (%v)", es, err)
			}
		})
	}
}

// TestEraseDropsConsumedInboxRows: the inbox rows a session keeps after
// consuming them, for dedupe, lose their head and payload to Erase as
// the unconsumed ones do. The suite sees only unconsumed rows.
func TestEraseDropsConsumedInboxRows(t *testing.T) {
	s := newStore()
	k := create(t, s, "s1")
	if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", Head: json.RawMessage(`{"a":1}`), Payload: hello}); err != nil {
		t.Fatal(err)
	}
	l := claim(t, s, k)
	b := journal.Batch{Records: []journal.Record{rec(t, "r1", hello)}, Consume: []uint64{1}}
	if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token}, b); err != nil {
		t.Fatal(err)
	}
	e := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}
	if _, _, err := s.Erase(ctx, k, e); err != nil {
		t.Fatal(err)
	}
	row := s.sessions[k].inbox[0]
	if row.ConsumedBy != 1 || row.DedupeKey != "m1" || row.Head != nil || row.Payload != nil {
		t.Fatalf("consumed row after Erase %+v", row)
	}
}

// TestDamagedHeaderIsRefusedAfterReads: a header that changes behind the
// store is judged again, also when the store accepted the one before, and
// also when it is changed in place.
func TestDamagedHeaderIsRefusedAfterReads(t *testing.T) {
	s := newStore()
	k := create(t, s, "s1")
	for range 2 {
		if _, err := s.Stat(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	hb := s.sessions[k].header
	hb[len(hb)-1] = ' '
	refused := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, journal.ErrNotCanonical) {
			t.Errorf("%s of a damaged header: %v, want ErrNotCanonical", what, err)
		}
	}
	_, err := s.Stat(ctx, k)
	refused("Stat", err)
	_, err = s.Read(ctx, k, 0, 0)
	refused("Read", err)
	_, err = s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1"})
	refused("Offer", err)
	_, err = s.Claim(ctx, k, "w1", ttl, all)
	refused("Claim", err)
	_, _, err = s.Erase(ctx, k, journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical})
	refused("Erase", err)
	hb[len(hb)-1] = '}'
	if _, err := s.Stat(ctx, k); err != nil {
		t.Errorf("Stat of the header put back: %v", err)
	}
}

// TestListPages: a page holds the first ids after the boundary, in order,
// whatever its limit.
func TestListPages(t *testing.T) {
	s := newStore()
	var want []string
	for i := range 40 {
		id := fmt.Sprintf("s%02d", i*7%40)
		create(t, s, id)
		want = append(want, id)
	}
	slices.Sort(want)
	for _, limit := range []int{0, 1, 2, 7, 39, 40, 41} {
		for _, after := range []string{"", "s00", "s17", "s39"} {
			es, err := s.List(ctx, journal.ListQuery{Namespace: "ns", After: after, Limit: limit})
			if err != nil {
				t.Fatal(err)
			}
			var got, page []string
			for _, e := range es {
				got = append(got, e.Key.ID)
			}
			for _, id := range want {
				if id > after && (limit == 0 || len(page) < limit) {
					page = append(page, id)
				}
			}
			if !slices.Equal(got, page) {
				t.Errorf("List after %q limit %d = %v, want %v", after, limit, got, page)
			}
		}
	}
}

// TestListCostGrowsWithTheSessions: the comparisons a List makes grow with
// n log n at every limit, in every order of the sessions, never with the
// square: ten times the sessions, at most 20 times the work.
func TestListCostGrowsWithTheSessions(t *testing.T) {
	orders := map[string]func(i, n int) int{
		"up":        func(i, _ int) int { return i },
		"down":      func(i, n int) int { return n - 1 - i },
		"scattered": func(i, n int) int { return i * 7919 % n },
	}
	for name, order := range orders {
		for _, part := range []int{0, 1, 2, 3, 50} { // the limit: all, n/1, n/2, ...
			work := func(n int) int {
				compared := 0
				p := page{compare: func(a, b string) int { compared++; return strings.Compare(a, b) }}
				if part > 0 {
					p.limit = n / part
				}
				for i := range n {
					p.add(entry{k: journal.SessionKey{ID: fmt.Sprintf("s%06d", order(i, n))}})
				}
				es := p.sorted()
				if want := min(n, max(p.limit, n*(1-min(part, 1)))); len(es) != want || es[want-1].k.ID != fmt.Sprintf("s%06d", want-1) {
					t.Fatalf("%s, n %d, limit %d: %d entries", name, n, p.limit, len(es))
				}
				return compared
			}
			small, large := work(1000), work(10_000)
			if large > 20*small {
				t.Errorf("%s, limit n/%d: %d comparisons at 1000 sessions, %d at 10000", name, part, small, large)
			}
		}
	}
}

// TestInboxAfterConsumeOutOfOrder: Inbox returns every unconsumed row in
// arrival order when later rows are consumed before earlier ones.
func TestInboxAfterConsumeOutOfOrder(t *testing.T) {
	s := newStore()
	k := create(t, s, "s1")
	l := claim(t, s, k)
	for i := range 6 {
		if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("m", i), Payload: hello}); err != nil {
			t.Fatal(err)
		}
	}
	left := []uint64{1, 2, 3, 4, 5, 6}
	for i, consume := range [][]uint64{{3}, {1, 5}, {2}, {6, 4}} {
		b := journal.Batch{Records: []journal.Record{rec(t, fmt.Sprint("r", i), hello)}, Consume: consume}
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: uint64(i)}, b); err != nil {
			t.Fatal(err)
		}
		left = slices.DeleteFunc(left, func(n uint64) bool { return slices.Contains(consume, n) })
		rows, err := s.Inbox(ctx, k, 0)
		if err != nil {
			t.Fatal(err)
		}
		var got []uint64
		for _, r := range rows {
			got = append(got, r.Seq)
		}
		if !slices.Equal(got, left) {
			t.Fatalf("after consuming %v: rows %v, want %v", consume, got, left)
		}
	}
	if r, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m9"}); err != nil || r.Seq != 7 {
		t.Fatalf("Offer = %+v, %v", r, err)
	}
	if rows, err := s.Inbox(ctx, k, 0); err != nil || len(rows) != 1 || rows[0].Seq != 7 {
		t.Fatalf("Inbox = %+v, %v; want row 7", rows, err)
	}
}
