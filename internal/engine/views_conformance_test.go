package engine_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/caphook"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// A Views is a journal.Store: the store conformance suite passes
// through it, over the memory store (every handle the same Views on one
// store, as one process sees it) and over SQLite (each handle a Views on
// a new connection pool on the file, as another process sees it). The
// segment_records cap is lowered (suiteSegmentRecords), so the test is
// not parallel; its subtests are.
func TestViewsConformance(t *testing.T) {
	caphook.Lower(t, journal.CapSegmentRecords, suiteSegmentRecords)
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		journaltest.Suite{New: func(t *testing.T, now func() time.Time) journaltest.Opener {
			v := views(t, memstore.New(now))
			return func(*testing.T) journal.Store { return v }
		}}.Run(t)
	})
	t.Run("sqlite", func(t *testing.T) {
		t.Parallel()
		journaltest.Suite{New: func(t *testing.T, now func() time.Time) journaltest.Opener {
			path := filepath.Join(t.TempDir(), "j.db")
			return func(t *testing.T) journal.Store {
				s, err := sqlitestore.Open(path, now)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				return views(t, s)
			}
		}}.Run(t)
	})
}

// suiteSegmentRecords is the segment_records cap the conformance suite
// runs at here (caphook.Lower): its rows at the cap (offer_room, reserve)
// fill a segment to it, not to journal.MaxSegmentRecords, which costs
// gigabytes under -race; the rules they check do not depend on its
// value. It leaves room for row 15's inbox_depth: journal.MaxInboxDepth
// messages, each holding journal.OfferRoom(journal.OfferMessage).
const suiteSegmentRecords = 6000
