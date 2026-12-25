package engine_test

import (
	"math/rand/v2"
	"reflect"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// Every approval of a session, read in one pass over its records
// (ApprovalsOf), is the approval as its own call's records alone tell it,
// at every record of random sessions with approvals, denials, edits and
// quorums.
func TestApprovalsOfReadsEachCallAlone(t *testing.T) {
	waits, closed := 0, 0
	for seed := range 3 {
		e := newEnvOn(t, "memory")
		d := newRandomSession(t, e, rand.New(rand.NewPCG(uint64(seed), 291)), seed)
		d.outcomes = append(d.outcomes, OutcomeEdit)
		for range 40 {
			d.step()
		}
		h, err := journal.ReadHeader(ctx, e.store, e.k)
		if err != nil {
			t.Fatal(err)
		}
		all := e.read()
		alone := map[string][]journal.StoredRecord{} // the records with every other step's made unknown
		for _, r := range all {
			if r.Kind != journal.KindWait || alone[r.Step] != nil {
				continue
			}
			rs := append([]journal.StoredRecord(nil), all...)
			for i := range rs {
				if rs[i].Step != r.Step {
					rs[i].Kind, rs[i].Step = "other", ""
				}
			}
			alone[r.Step] = rs
		}
		for n := range len(all) + 1 {
			got := ApprovalsOf(h, all[:n])
			for seq, a := range got {
				want := ApprovalsOf(h, alone[a.Ref.Step][:n])[seq]
				if !reflect.DeepEqual(a, want) {
					t.Fatalf("seed %d, %d records, wait %d: %+v, want %+v", seed, n, seq, a, want)
				}
				waits++
				if a.ClosedAt != 0 {
					closed++
				}
			}
		}
	}
	if waits < 100 || closed < 50 || closed == waits {
		t.Fatalf("%d approvals read, %d closed: the sessions test nothing", waits, closed)
	}
}
