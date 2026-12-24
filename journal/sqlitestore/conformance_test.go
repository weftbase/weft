package sqlitestore

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/caphook"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
)

// TestConformance runs the journal Store conformance suite on SQLite: one
// database file per subtest, each handle a new connection pool on it.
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

// newBacking is a fresh database file on clock now; each handle is a new
// connection pool on it.
func newBacking(t *testing.T, now func() time.Time) journaltest.Opener {
	path := filepath.Join(t.TempDir(), "j.db")
	return func(t *testing.T) journal.Store { return open(t, path, now) }
}

// kill is the engine's kill suite on SQLite, with the process rows: a
// child process opens the same database file.
var kill = journaltest.Kill{
	New: newBacking,
	Shared: &journaltest.Shared{
		New: func(t *testing.T) string { return filepath.Join(t.TempDir(), "j.db") },
		Open: func(path string, now func() time.Time) (journal.Store, error) {
			return Open(path, now)
		},
	},
}

// TestMain lets the kill suite's process rows re-execute this test
// binary as their child process.
func TestMain(m *testing.M) {
	kill.Child()
	os.Exit(m.Run())
}

// TestKill runs the engine's kill suite (conformance row 16) on SQLite.
func TestKill(t *testing.T) {
	t.Parallel()
	kill.Run(t)
}

// TestSessionCaps runs the session caps the suite leaves out, with the
// counts set on the session row.
func TestSessionCaps(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	journaltest.CheckSessionCaps(t, s, func(t *testing.T, k journal.SessionKey, records, offers int) {
		if _, err := s.db.Exec(`UPDATE sessions SET head_seq = head_seq + ?, inbox_seq = inbox_seq + ? WHERE ns = ? AND id = ?`,
			records, offers, k.Namespace, k.ID); err != nil {
			t.Fatal(err)
		}
	})
}
