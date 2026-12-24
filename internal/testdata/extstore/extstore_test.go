package extstore_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"example.com/extstore"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// memory is a fresh memory store behind extstore.Store; every handle is
// the same value.
func memory(_ *testing.T, now func() time.Time) journaltest.Opener {
	s := extstore.Store{Inner: memstore.New(now)}
	return func(*testing.T) journal.Store { return s }
}

// kill runs the kill suite on the wrapped memory store, and its process
// rows on a wrapped SQLite file a child process opens too: the re-exec
// hook (Kill.Child) used from another module.
var kill = journaltest.Kill{
	New: memory,
	Shared: &journaltest.Shared{
		New: func(t *testing.T) string { return filepath.Join(t.TempDir(), "j.db") },
		Open: func(path string, now func() time.Time) (journal.Store, error) {
			s, err := sqlitestore.Open(path, now)
			if err != nil {
				return nil, err
			}
			return extstore.Store{Inner: s}, nil
		},
	},
}

func TestMain(m *testing.M) {
	kill.Child()
	os.Exit(m.Run())
}

func TestConformance(t *testing.T) {
	t.Parallel()
	journaltest.Suite{New: memory}.Run(t)
}

func TestKill(t *testing.T) {
	t.Parallel()
	kill.Run(t)
}
