package engine_test

import (
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// conflictsAfterFork is a session whose call c1 a person called not done at
// record at; later came another person's refused click and the tool's own
// "paid". It returns the notes about c1 in a fork at that record, and the
// record there.
func conflictsAfterFork(t *testing.T) (e *payEnv, notes []journal.StoredRecord, point journal.StoredRecord) {
	t.Helper()
	e = newPayEnv(t, "memory")
	e.lands()
	e.click("lea", notDone, "nothing there")
	e.run()
	at := e.stat().HeadSeq
	e.clk.Add(time.Hour)
	e.click("tom", done, "I saw it")
	e.run()
	e.clk.Add(time.Hour)
	e.answers("", `"re_123"`)
	e.run()
	e.want(journal.ToolError, notDone, 1, NoteResolveRefused, NoteResolvedConflict)
	recs := e.readOf(e.fork(at, "f1"))
	return e, recsOf(recs, journal.KindInbox), recs[at-1]
}

// A fork takes the notes of a conflict from the records after its fork
// point, not those with another reason.
func TestForkLeavesOtherNotes(t *testing.T) {
	_, notes, _ := conflictsAfterFork(t)
	if len(notes) != 1 {
		t.Fatalf("the fork holds %d notes, want the conflict alone", len(notes))
	}
	var h journal.NoteHead
	if err := DecodeHead(notes[0].Head, &h); err != nil || h.Reason != NoteResolvedConflict {
		t.Fatalf("the fork's note %+v, %v; want the conflict", h, err)
	}
}

// A copied note has the epoch and the time of the fork point: neither runs
// ahead of the record it stands behind.
func TestForkedConflictIsAsOldAsItsForkPoint(t *testing.T) {
	e, notes, point := conflictsAfterFork(t)
	own := recsOf(e.read(), journal.KindInbox)
	origin := own[len(own)-1]
	if origin.Epoch == point.Epoch || origin.At.Equal(point.At) {
		t.Fatalf("the origin's note has the point's epoch %d or time %v: the test shows nothing", origin.Epoch, origin.At)
	}
	if n := notes[len(notes)-1]; n.Epoch != point.Epoch || !n.At.Equal(point.At) {
		t.Errorf("the copied note has epoch %d at %v, want %d at %v", n.Epoch, n.At, point.Epoch, point.At)
	}
}
