package journal_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// TestCopyImports: Copy builds the export of a new session from records
// written elsewhere: each keeps its id, epoch and at; seq is dense from
// 1 and prev chains from the new header; a Gen is minted. Import takes
// it as it is.
func TestCopyImports(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	rs := []journal.Record{
		{ID: "r1", Kind: journal.KindInbox, Phase: journal.PhaseNote, Epoch: 3, At: at, Seq: 7, Prev: "h1:stale"},
		{ID: "r2", Kind: journal.KindInbox, Phase: journal.PhaseNote, Epoch: 5, At: at.Add(time.Second), Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: 7, Inline: []byte(`"hello"`)}},
	}
	h := journal.Header{Format: journal.Format, ID: "f1", Namespace: "ns", KeyRef: "k2", IDScheme: journal.IDSchemeI1,
		ForkOf: &journal.ForkRef{Session: "s1", Seq: 9}}
	x, err := journal.Copy(h, 4, rs)
	if err != nil {
		t.Fatal(err)
	}
	s := memstore.New(func() time.Time { return at.Add(time.Hour) })
	got, err := s.Import(xctx, x)
	if err != nil {
		t.Fatal(err)
	}
	if got.Gen == "" || got.ForkOf == nil || *got.ForkOf != *h.ForkOf {
		t.Fatalf("imported header %+v", got)
	}
	k := journal.SessionKey{Namespace: "ns", ID: "f1"}
	st, err := s.Stat(xctx, k)
	if err != nil || st.HeadSeq != 2 || st.MinReader != 4 || st.Epoch != 5 {
		t.Fatalf("stat %+v %v", st, err)
	}
	stored, err := s.Read(xctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	prev := journal.ChainHash(x.Header)
	for i, r := range stored {
		w := rs[i]
		if r.Seq != uint64(i)+1 || r.Prev != prev || r.ID != w.ID || r.Epoch != w.Epoch || !r.At.Equal(w.At) || !bytes.Equal(r.Payload.Inline, w.Payload.Inline) {
			t.Fatalf("stored %d = %+v, want %+v at seq %d chained to %s", i+1, r.Record, w, i+1, prev)
		}
		prev = journal.ChainHash(r.Envelope)
	}
	if st.HeadHash != prev {
		t.Fatalf("head hash %s, want %s", st.HeadHash, prev)
	}
}
