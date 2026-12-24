package engine_test

import (
	"errors"
	"testing"

	"github.com/weftbase/weft/internal/caphook"

	"github.com/weftbase/weft/journal"
)

// segmentRecords is the segment's record cap in a test that calls
// smallSegment. The rules at the cap (what is refused, what is held for
// a close, what a cancel may still take) do not depend on its value, and
// a segment of journal.MaxSegmentRecords records costs gigabytes under
// -race; tests at the cap fill this many.
const segmentRecords = 1000

// smallSegment lowers the segment_records cap to segmentRecords for the
// rest of t (caphook.Lower): the stores' checks and the engine's room
// arithmetic read it through journal.CapSegmentRecords.Limit. t is a
// top-level test that is not parallel; its subtests may be.
func smallSegment(t *testing.T) {
	t.Helper()
	caphook.Lower(t, journal.CapSegmentRecords, segmentRecords)
}

// atSmallSegment fails t unless the segment_records cap is lowered
// (smallSegment): a test that fills a segment to its cap does it at
// segmentRecords records.
func atSmallSegment(t *testing.T) {
	t.Helper()
	if n := journal.CapSegmentRecords.Limit(); n != segmentRecords {
		t.Fatalf("segment_records cap %d: a test near the cap calls smallSegment", n)
	}
}

// Under smallSegment the stores refuse a batch past segmentRecords
// records with the segment_records cap error, and take one that reaches
// it.
func TestSmallSegmentIsTheStoresCap(t *testing.T) {
	smallSegment(t)
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, b)
			e.fill(segmentRecords)
			if st := e.stat(); st.HeadSeq != segmentRecords {
				t.Fatalf("head %d, want %d", st.HeadSeq, segmentRecords)
			}
			_, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "over", From: "api"})
			var ce *journal.CapError
			if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords || ce.Limit != segmentRecords {
				t.Fatalf("offer into a full segment = %v, want the segment_records cap error at %d", err, segmentRecords)
			}
		})
	}
}
