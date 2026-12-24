package engine_test

import (
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	. "github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// A turn's end names its cause by codes: one this build does not know is
// passed over beside one it does, alone it reads as an end with none.
func TestUnknownCauseCodeIsPassedOver(t *testing.T) {
	for _, c := range []struct {
		codes []string
		idle  bool
	}{
		{nil, false},
		{[]string{"a_later_code"}, false},
		{[]string{"a_later_code", "stream_idle"}, true},
	} {
		b := (&jb{}).turn().add(journal.KindTurn, journal.PhaseEnd, "", 0, journal.FlagCritical,
			journal.TurnEndHead{TurnID: "t1", Reason: EndModelError, Causes: c.codes}, `{"error":"x"}`)
		st, foldErr := Fold("s1", b.recs)
		if foldErr != nil {
			t.Fatal(foldErr)
		}
		err := st.Turns[0].Cause()
		if got := errors.Is(err, core.ErrStreamIdle); got != c.idle || (err != nil) != c.idle {
			t.Errorf("codes %q: cause %v, want stream idle %v", c.codes, err, c.idle)
		}
	}
}
