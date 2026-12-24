package engine_test

import (
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// reserveGolden is a fixed journal with the reserve and the open turn
// its fold gives.
type reserveGolden struct {
	name string
	b    *jb
	want int64
	open string
}

// reserveGoldens are the fixed folds TestReserveGolden pins; the fold
// split tests fold them too.
func reserveGoldens() []reserveGolden {
	ended := threeIntents().result("m1.c1", 1, "ok").result("m1.c2", 1, "ok").result("m1.c3", 1, "ok").
		model("m2", Say("done")).end("")
	return []reserveGolden{
		{"no turn", &jb{}, 0, ""},
		{"a turn with no model step", (&jb{}).turn(), 2, "t1"},
		{"a model intent with no result", (&jb{}).turn().add(journal.KindModel, journal.PhaseIntent, "m1", 1, 0, struct{}{}, `{}`), 3, "t1"},
		{"three calls with no record", (&jb{}).turn().model("m1", threeCalls), 23, "t1"},
		{"three started intents", threeIntents(), 5, "t1"},
		{"an intent with no mark", (&jb{}).turn().model("m1", threeCalls).intentM("m1", "c1", "lookup", journal.ClassSafe, 1, 0).
			intent("m1", "c2", "charge", journal.ClassKeyed, 1).intent("m1", "c3", "email", journal.ClassNever, 1), 6, "t1"},
		{"an open wait", parkedB(), 4, "t1"},
		{"an approval with no intent", approvedB(), 5, "t1"},
		{"a queued input", (&jb{}).turn().queue("t2", "2", "later"), 5, "t1"},
		{"an ended turn", ended, 0, ""},
	}
}

// The reserve a writer declares (journal.Batch.Reserve) is part of
// format 8: a store judges offers by the stored value, and an imported
// or forked session carries it. These are its values on fixed folds;
// changing reserveOf changes what a store holds, which needs a
// min_reader or format bump (docs/journal-format.md §10, ADR 0034).
func TestReserveGolden(t *testing.T) {
	for _, c := range reserveGoldens() {
		s := c.b.fold(t)
		if got, open := ReserveOf(&s), OpenTurnOf(&s); got != c.want || open != c.open {
			t.Errorf("%s: reserve %d, open turn %q; want %d, %q", c.name, got, open, c.want, c.open)
		}
	}
}
