package journaltest_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// A store proves itself from its own tests: Suite runs the conformance
// rows and Kill the engine's kill-at-every-boundary suite, both on a
// factory for fresh, empty backing stores on the suite's clock. This is
// memstore's wiring; the functions below are the test file's.
func ExampleSuite() {
	newStore := func(_ *testing.T, now func() time.Time) journaltest.Opener {
		s := memstore.New(now) // the store must read now, never the wall clock
		return func(*testing.T) journal.Store { return s }
	}

	_ = func(t *testing.T) { // func TestConformance(t *testing.T)
		journaltest.Suite{New: newStore}.Run(t)
	}
	_ = func(t *testing.T) { // func TestKill(t *testing.T)
		journaltest.Kill{New: newStore}.Run(t)
	}
}

// A store two processes can open by name (a database file, a URL) also
// runs Kill's process rows: the test binary re-executes itself as a
// second process that is killed with SIGKILL at named boundaries.
// TestMain calls Child first. This is sqlitestore's wiring.
func ExampleKill() {
	open := func(loc string, now func() time.Time) (journal.Store, error) { return sqlitestore.Open(loc, now) }
	kill := journaltest.Kill{
		New: func(t *testing.T, now func() time.Time) journaltest.Opener {
			path := filepath.Join(t.TempDir(), "journal.db")
			return func(t *testing.T) journal.Store {
				s, err := open(path, now)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.(*sqlitestore.Store).Close() })
				return s
			}
		},
		Shared: &journaltest.Shared{
			New:  func(t *testing.T) string { return filepath.Join(t.TempDir(), "shared.db") },
			Open: open,
		},
	}

	_ = func(m *testing.M) { // func TestMain(m *testing.M)
		kill.Child() // in the re-executed child: runs its one wake and exits
		os.Exit(m.Run())
	}
	_ = func(t *testing.T) { // func TestKill(t *testing.T)
		kill.Run(t)
	}
}
