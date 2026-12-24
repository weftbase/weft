package thread

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// watchRec is a writer-side record with a model result head reporting u.
func watchRec(t *testing.T, id string, u *journal.Usage) journal.Record {
	t.Helper()
	head, err := journal.CanonicalHead(journal.ModelResultHead{Model: "m", Usage: u})
	if err != nil {
		t.Fatal(err)
	}
	return journal.Record{ID: id, Kind: journal.KindModel, V: 1, Phase: journal.PhaseResult, Head: head}
}

// TestTail: tail reads at once, then at each change; fn gets every
// record after `after`, in seq order, each once, in non-empty batches.
// It returns ctx's error when ctx ends, fn's when fn fails, ErrNotFound
// for a missing session, and ErrNotFound for a session that changes life
// under it (deleted and created again), whose new records fn never sees.
func TestTail(t *testing.T) {
	st, err := NewStorage(memstore.New(time.Now), InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	s := st.views
	header := journal.Header{Format: journal.Format, ID: "s1", KeyRef: "k", IDScheme: journal.IDSchemeI1}
	h, err := s.Create(context.Background(), header)
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{ID: h.ID}
	l, err := s.Claim(context.Background(), k, "w1", time.Minute, journal.ReaderRange{Hi: 1})
	if err != nil {
		t.Fatal(err)
	}
	add := func(after uint64, ids ...string) {
		var b journal.Batch
		for _, id := range ids {
			b.Records = append(b.Records, watchRec(t, id, nil))
		}
		if _, _, err := s.Append(context.Background(), k, journal.AppendCond{Token: l.Token, After: after}, b); err != nil {
			t.Fatal(err)
		}
	}
	add(0, "r1")

	ctx, cancel := context.WithCancel(context.Background())
	got := make(chan []uint64, 16)
	done := make(chan error, 1)
	go func() {
		done <- st.tail(ctx, k, 0, nil, func(rs []journal.StoredRecord) error {
			if len(rs) == 0 {
				t.Error("empty batch")
			}
			seqs := make([]uint64, len(rs))
			for i, r := range rs {
				seqs[i] = r.Seq
			}
			got <- seqs
			return nil
		})
	}()
	var seen []uint64
	next := func(n int) {
		t.Helper()
		for len(seen) < n {
			select {
			case b := <-got:
				seen = append(seen, b...)
			case <-time.After(5 * time.Second):
				t.Fatalf("saw %v, want %d records", seen, n)
			}
		}
	}
	next(1)
	add(1, "r2", "r3")
	next(3)
	add(3, "r4")
	next(4)
	for i, seq := range seen {
		if seq != uint64(i)+1 {
			t.Fatalf("seqs %v", seen)
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("tail after cancel: %v", err)
	}

	stop := errors.New("stop")
	if err := st.tail(context.Background(), k, 2, nil, func(rs []journal.StoredRecord) error {
		if rs[0].Seq != 3 {
			t.Errorf("after 2: first seq %d", rs[0].Seq)
		}
		return stop
	}); !errors.Is(err, stop) {
		t.Fatalf("tail with a failing fn: %v", err)
	}
	if err := st.tail(context.Background(), journal.SessionKey{ID: "missing"}, 0, nil,
		func([]journal.StoredRecord) error { return nil }); !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("tail of a missing session: %v", err)
	}

	parked := make(chan struct{}, 1)
	again := make(chan error, 1)
	go func() {
		again <- st.tail(context.Background(), k, 4, func() { parked <- struct{}{} },
			func([]journal.StoredRecord) error { t.Error("fn called with a record of another life"); return nil })
	}()
	<-parked
	if err := s.Delete(context.Background(), k); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(context.Background(), header); err != nil {
		t.Fatal(err)
	}
	l, err = s.Claim(context.Background(), k, "w1", time.Minute, journal.ReaderRange{Hi: 1})
	if err != nil {
		t.Fatal(err)
	}
	add(0, "n1")
	if err := <-again; !errors.Is(err, journal.ErrNotFound) {
		t.Fatalf("tail of another life: %v", err)
	}
}

// brokenChain is a store whose Reads after a seq past 0 return a copy
// whose first record does not link to the record before it.
type brokenChain struct{ journal.Store }

func (b brokenChain) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	rs, err := b.Store.Read(ctx, k, after, limit)
	if err != nil || after == 0 || len(rs) == 0 {
		return rs, err
	}
	rs = append([]journal.StoredRecord(nil), rs...)
	rs[0].Prev = "h1:0000000000000000000000000000000000000000000000000000000000000000"
	return rs, nil
}

// Watch checks that each batch continues the chain of what it yielded:
// a batch whose first record does not link to the last one yielded ends
// the stream with ErrDamaged, after the records that chained.
func TestWatchBrokenChain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	js := memstore.New(time.Now)
	st, err := NewStorage(brokenChain{js}, InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	h, err := st.views.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", KeyRef: "k", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{ID: h.ID}
	l, err := st.views.Claim(ctx, k, "w1", time.Minute, journal.ReaderRange{Hi: 1})
	if err != nil {
		t.Fatal(err)
	}
	add := func(after uint64, id string) {
		t.Helper()
		if _, _, err := st.views.Append(ctx, k, journal.AppendCond{Token: l.Token, After: after}, journal.Batch{Records: []journal.Record{watchRec(t, id, nil)}}); err != nil {
			t.Fatal(err)
		}
	}
	add(0, "r1")
	n := 0
	for e, err := range (&Session{st: st, key: k}).Watch(ctx) {
		if err != nil {
			if !errors.Is(err, ErrDamaged) || n != 1 {
				t.Fatalf("watch ended with %v after %d entries, want ErrDamaged after 1", err, n)
			}
			return
		}
		if n++; e.Seq != 1 {
			t.Fatalf("yielded seq %d of a batch that does not chain", e.Seq)
		}
		add(1, "r2")
	}
	t.Fatal("watch ended with no error")
}
