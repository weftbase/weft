package engine_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/weftbase/weft/journal"
)

// importedLow is a scenario B turn parked on an approval wait at
// leastPark (parked), its export imported into a new memory store with
// the reserve and open turn an export Export did not write would carry:
// 0 and none. It returns the env on that store and the reserve and open
// turn the session really holds.
func importedLow(t *testing.T) (*env, int64, string) {
	t.Helper()
	p := parked(t, "memory", leastPark)
	x := p.x
	if x.Reserve == 0 || x.OpenTurn == "" {
		t.Fatalf("export reserve %d, open turn %q: want a reserve and an open turn", x.Reserve, x.OpenTurn)
	}
	held, open := x.Reserve, x.OpenTurn
	x.Reserve, x.OpenTurn = 0, ""
	e := storeEnv(t, "memory", p.at, nil)
	e.k, e.n = p.k, p.n
	if _, err := e.store.Import(ctx, x); err != nil {
		t.Fatal(err)
	}
	return e, held, open
}

// A session whose stored reserve and open turn do not match its records
// (an import of an export Export did not write) is corrected before
// anything else in its next wake: a `reserve` record, alone, carrying
// the fold's values, so the store judges every later offer by them.
func TestWakeCorrectsAStoredReserve(t *testing.T) {
	smallSegment(t)
	e, reserve, open := importedLow(t)
	head := e.stat().HeadSeq
	if err := e.workerB(nil).Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	st := e.stat()
	if st.Reserve != reserve || st.OpenTurn != open || st.HeadSeq != head+1 {
		t.Fatalf("stat %+v, want reserve %d, open turn %s, one record more than %d", st, reserve, open, head)
	}
	rs, err := e.store.Read(ctx, e.k, head, 0)
	if err != nil {
		t.Fatal(err)
	}
	if r := rs[0]; r.Kind != journal.KindReserve || r.Flags&journal.FlagCritical != 0 || !r.End {
		t.Fatalf("record %+v, want a non-critical reserve record alone in its append", r.Record)
	}
}

// When rows the store took under the wrong reserve leave no room for the
// correction, the wake fails with the segment_records cap, saying so,
// and writes nothing: no later append could close the turn either.
func TestWakeCannotCorrectAFullSegment(t *testing.T) {
	smallSegment(t)
	e, _, _ := importedLow(t)
	head := e.stat().HeadSeq
	for i := 0; ; i++ {
		_, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "fill" + strconv.Itoa(i), From: "api"})
		if isSegmentCap(err) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	err := e.workerB(nil).Wake(ctx, e.k)
	if !isSegmentCap(err) || !strings.Contains(err.Error(), "no room to correct") {
		t.Fatalf("wake = %v, want the segment_records cap naming the correction", err)
	}
	if st := e.stat(); st.HeadSeq != head {
		t.Fatalf("stat %+v; want nothing written", st)
	}
}
