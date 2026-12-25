package thread

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/weftbase/weft/journal"
)

// The tracker that starts in the middle of a session (entriesPast) stands
// where one that saw every record before stands: on random records, turn
// starts that name no turn and heads that do not decode among them.
func TestEntriesPast(t *testing.T) {
	rnd := rand.New(rand.NewPCG(291, 1))
	kinds := []struct{ kind, phase, head string }{
		{journal.KindTurn, journal.PhaseStart, `{"turn_id":"t%d"}`},
		{journal.KindTurn, journal.PhaseStart, `{}`},
		{journal.KindTurn, journal.PhaseStart, `[%d`},
		{journal.KindTurn, journal.PhaseQueued, `{"turn_id":"q%d"}`},
		{journal.KindTurn, journal.PhaseAdopt, `{"turn_id":"t%d"}`},
		{journal.KindTurn, journal.PhaseEnd, `{"turn_id":"t%d"}`},
		{journal.KindTurn, journal.PhaseEnd, `{}`},
		{journal.KindModel, journal.PhaseResult, `{}`},
		{journal.KindTool, journal.PhaseIntent, `{}`},
		{journal.KindTool, journal.PhaseResult, `{"status":"ok"}`},
		{journal.KindSteer, "", `{"turn_id":"t%d"}`},
		{journal.KindLeaf, "", `{"target":"r%d"}`},
		{journal.KindLeaf, "", `{}`},
		{journal.KindLeaf, "", `[%d`},
		{journal.KindLabel, "", `{"target":"r%d"}`},
	}
	for range 200 {
		var recs []journal.StoredRecord
		var all entries
		for i := range 40 {
			if got := entriesPast(recs); got != all {
				t.Fatalf("after %d records: %+v, want %+v", len(recs), got, all)
			}
			k := kinds[rnd.IntN(len(kinds))]
			head := k.head
			if n := rnd.IntN(9); len(head) > 2 && head[len(head)-1] == 'd' || head[len(head)-1] == '}' && head != "{}" && k.kind != journal.KindTool {
				head = fmt.Sprintf(head, n)
			}
			r := journal.StoredRecord{Record: journal.Record{Seq: uint64(i + 1), ID: fmt.Sprintf("r%d", i+1), Kind: k.kind, Phase: k.phase, Head: []byte(head)}}
			all.entry(r)
			recs = append(recs, r)
		}
	}
}
