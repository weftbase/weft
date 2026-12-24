package memstore

import (
	"testing"
	"time"

	"github.com/weftbase/weft/internal/caphook"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
)

// TestConformance runs the journal Store conformance suite on the memory
// store. Every handle of one backing store is
// the same *Store, as a second goroutine of one process would see it.
// The segment_records cap is lowered (suiteSegmentRecords), so the test
// is not parallel; its rows are.
func TestConformance(t *testing.T) {
	caphook.Lower(t, journal.CapSegmentRecords, suiteSegmentRecords)
	journaltest.Suite{New: newBacking}.Run(t)
}

// suiteSegmentRecords is the segment_records cap the conformance suite
// runs at here (caphook.Lower): its rows at the cap (offer_room, reserve)
// fill a segment to it, not to journal.MaxSegmentRecords, which costs
// gigabytes under -race; the rules they check do not depend on its
// value. It leaves room for row 15's inbox_depth: journal.MaxInboxDepth
// messages, each holding journal.OfferRoom(journal.OfferMessage).
const suiteSegmentRecords = 6000

// TestKill runs the engine's kill suite (conformance row 16) on the
// memory store. It has no process rows: a second process cannot open a
// memory store.
func TestKill(t *testing.T) {
	t.Parallel()
	journaltest.Kill{New: newBacking}.Run(t)
}

// newBacking is a fresh memory store on clock now; every handle is the
// same *Store.
func newBacking(_ *testing.T, now func() time.Time) journaltest.Opener {
	s := New(now)
	return func(*testing.T) journal.Store { return s }
}

// TestSessionCaps runs the session caps the suite leaves out, with the
// counts set in the session's fields.
func TestSessionCaps(t *testing.T) {
	t.Parallel()
	s := New(func() time.Time { return t0 })
	journaltest.CheckSessionCaps(t, s, func(_ *testing.T, k journal.SessionKey, records, offers int) {
		ss := s.sessions[k]
		ss.mu.Lock()
		defer ss.mu.Unlock()
		ss.records = append(ss.records, make([]stored, records)...)
		for range offers {
			ss.inbox = append(ss.inbox, &journal.InboxRow{Seq: uint64(len(ss.inbox)) + 1, ConsumedBy: 1})
		}
	})
}
