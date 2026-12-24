package thread_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// automaticGaps is the number of turns started before each automatic
// compaction on s's records since the one before it (or the session's
// start); a manual one is passed over.
func automaticGaps(t *testing.T, s *thread.Session) []int {
	t.Helper()
	var gaps []int
	turns := 0
	for _, r := range records(t, s) {
		switch {
		case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart:
			turns++
		case r.Kind == journal.KindCompaction && !hasReason(r, thread.ReasonManual):
			gaps = append(gaps, turns)
			turns = 0
		}
	}
	return gaps
}

func hasReason(r journal.StoredRecord, reason thread.Reason) bool {
	return strings.Contains(string(r.Head), `"reason":"`+string(reason)+`"`)
}

// MinTurnsBetween spaces automatic compactions: under a trigger that
// fires before every step, one compacts only once n turns started since
// the latest automatic one. A manual compaction counts for nothing:
// without one they fall every third turn after the first; with one
// after the fourth turn, the fifth has nothing left to compact and the
// sixth compacts (had the manual one counted, the seventh would).
func TestCompactionMinTurnsBetween(t *testing.T) {
	ctx := context.Background()
	gapsOf := func(manual bool) []int {
		s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(8)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{
			Window: 100_000, KeepRecent: 1, Summarizer: &sumRec{}, MinTurnsBetween: 3,
			Trigger: func(in thread.TriggerInput) bool { return in.LastInput > 0 }}))
		talk(t, s, "q1", "q2", "q3", "q4")
		if manual {
			compactNow(t, s)
		}
		talk(t, s, "q5", "q6", "q7", "q8")
		return automaticGaps(t, s)
	}
	if gaps := gapsOf(false); !slices.Equal(gaps, []int{2, 3, 3}) {
		t.Errorf("automatic compactions after %v turns, want [2 3 3]", gaps)
	}
	if gaps := gapsOf(true); !slices.Equal(gaps, []int{2, 4}) {
		t.Errorf("with a manual compaction after the fourth turn, automatic ones after %v turns, want [2 4]", gaps)
	}
}

// ModelReserves gives the agent's model its own headroom: a reserve
// that brings the line under the step's input fires the trigger; one
// set for another model leaves the agent's model on Reserve.
func TestCompactionModelReserves(t *testing.T) {
	ctx := context.Background()
	for _, own := range []bool{true, false} {
		model := wefttest.Script(heavy(4)...)
		info := core.InfoOf(model)
		if !own {
			info = core.ModelInfo{Provider: "other", Name: "m"}
		}
		s := mustCreate(t, ctx, thread.Memory(), core.New(model, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{
			Window: 100_000, KeepRecent: 500, ModelReserves: map[core.ModelInfo]int64{info: 99_000}, Summarizer: &sumRec{}}))
		talk(t, s, long("a"), long("b"), long("c"), "d")
		cs := compactions(t, s)
		if fired := len(cs) > 0 && cs[0].Reason == thread.ReasonThreshold; fired != own {
			t.Errorf("own reserve %v: compactions %+v", own, cs)
		}
	}
}
