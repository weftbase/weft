package engine_test

import (
	"errors"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// The segment's last record is kept for a cancel of the open turn only
// (journal.CancelRoom, Batch.OpenTurn). A cancel naming another turn (a
// durable cancel of a turn not started yet) is consumed into a note the
// reserve does not hold, so with one record left it is refused like any
// row, and a cancel of the open turn is still taken and closes it.
func TestStrayCancelLeavesCancelRoom(t *testing.T) {
	smallSegment(t)
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Parallel()
			e := parkAt(t, b, 5)     // one record left beyond reserve and rows
			e.wakeOK(e.workerB(nil)) // pads consumed as evidence
			if st := e.stat(); st.OpenTurn != turnOf("msg1") {
				t.Fatalf("stored open turn %q, want %q", st.OpenTurn, turnOf("msg1"))
			}
			for _, target := range []string{turnOf("someday"), ""} {
				_, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "stray:" + target, From: "api", Target: target})
				var ce *journal.CapError
				if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords {
					t.Fatalf("cancel of %q with the last record left: %v, want segment_records", target, err)
				}
			}
			if !idleOn(e) {
				t.Fatal("turn not parked")
			}
			if _, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "real", turnOf("msg1")); err != nil {
				t.Fatalf("cancel of the open turn refused: %v", err)
			}
			e.wakeOK(e.workerB(nil))
			s := e.foldTail()
			if tr := s.Turn(); tr == nil || !tr.Ended || tr.Reason != EndCanceled {
				t.Fatalf("turn %+v, want ended canceled", tr)
			}
		})
	}
}
