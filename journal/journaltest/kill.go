package journaltest

import (
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// Kill is the engine's kill-at-every-boundary suite (row 16)
// for one store that offers Wakes(). It drives weft's own engine over the
// store through journal.Store alone: scripted sessions (an approval, a
// cancel, a queued turn, a FaaS push budget, a child session) whose
// worker is killed at every named boundary, or twice, or paused past its
// lease while a second worker takes over, and then driven to their end by
// fresh workers. After every run it checks the invariants I1–I9: no
// effect runs twice, every committed record stays, the session ends as
// its clean run did.
//
// Call Run from a test of the store's package, with the same factory as
// Suite:
//
//	journaltest.Kill{New: newStore}.Run(t)
//
// With Shared set it also runs the process rows: the test binary is
// started again as a second OS process that runs one wake on the same
// backing store and is killed with SIGKILL at a boundary, or goes on as a
// zombie after a newer claim. Those need Child as the first call of the
// package's TestMain:
//
//	var kill = journaltest.Kill{New: newStore, Shared: &journaltest.Shared{New: newFile, Open: openFile}}
//
//	func TestMain(m *testing.M) {
//		kill.Child()
//		os.Exit(m.Run())
//	}
//
//	func TestKill(t *testing.T) { kill.Run(t) }
type Kill struct {
	// New prepares a fresh, empty backing store and returns the Opener for
	// it, as Suite.New does: the store reads now for every time rule and
	// never the wall clock. Run calls it once per run, in parallel.
	New func(t *testing.T, now func() time.Time) Opener
	// Shared, when set, runs the process rows. Nil skips them.
	Shared *Shared
	// Seed seeds the sampled pairs of the double-kill row; 0 is
	// 20261112. The seed is logged, so a failing pair can be re-run.
	Seed uint64
}

// defaultSeed is the double-kill row's seed when Kill.Seed is 0.
const defaultSeed = 20261112

// Shared is a backing store that two OS processes open by name, such as
// a database file: what the process rows of Kill need.
type Shared struct {
	// New prepares a fresh, empty backing store and returns its locator,
	// a string another process passes to Open (a file path in
	// t.TempDir(), a database URL).
	New func(t *testing.T) string
	// Open opens a handle on the backing store loc names, on the store
	// clock now, in the test process and in its child processes. A handle
	// that is an io.Closer is closed when its process is done with it.
	Open func(loc string, now func() time.Time) (journal.Store, error)
}

// Run runs the kill suite on k's store as parallel subtests of t: the
// kill matrix, the double kills, the zombie writer, the duplicate wake,
// the lost wakeup, the duplicate offer, the failed append, the fence
// value, a kill before a re-run attempt's started mark (on one store, and
// moved through Export and Import), model calls longer than the lease, many sessions woken by two
// pollers of Wakes().Due, a parent session with a child session killed at
// every boundary of both, and, with Shared set, the process rows (run
// once per test binary invocation, so -count and -cpu do not repeat
// them). Once the subtests end it logs the number of checked runs per
// row. A store whose Wakes returns nil fails.
func (k Kill) Run(t *testing.T) {
	t.Helper()
	if k.New == nil {
		t.Fatal("journaltest: Kill.New is nil")
	}
	if k.Shared != nil && (k.Shared.New == nil || k.Shared.Open == nil) {
		t.Fatal("journaltest: Kill.Shared needs both New and Open")
	}
	if k.New(t, func() time.Time { return t0 })(t).Wakes() == nil {
		t.Fatal("journaltest: Kill runs on a store that offers Wakes(); this store's Wakes is nil")
	}
	seed := k.Seed
	if seed == 0 {
		seed = defaultSeed
	}
	counts := &runCounts{m: map[string]int{}}
	t.Cleanup(func() { counts.log(t) })
	for _, row := range []struct {
		name string
		fn   func(*testing.T, backend)
	}{
		{"KillMatrix", killMatrix},
		{"DoubleKill", doubleKills},
		{"ZombieWriter", zombieWriter},
		{"DuplicateWake", duplicateWake},
		{"LostWakeup", lostWakeup},
		{"DuplicateOffer", duplicateOffer},
		{"FailedAppend", failedAppend},
		{"FenceValue", fenceValue},
		{"RerunBeforeMark", rerunBeforeMark},
		{"ModelLatencyPastTTL", modelLatencyPastTTL},
		{"ManySessionsTwoPollers", manySessionsTwoPollers},
		{"ChildKill", childKill},
		{"ProcessKill", processKill},
		{"ProcessZombie", processZombie},
	} {
		b := backend{name: "store", row: row.name, new: k.New, shared: k.Shared, seed: seed, counts: counts}
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			row.fn(t, b)
		})
	}
}

// Child makes this process a child of Kill's process rows when the test
// process started it as one: it runs the child's one wake on the backing
// store k.Shared opens, reports to its parent through pipes, and exits;
// it never returns then. In any other process it returns at once. Call it
// first in TestMain, on a Kill whose Shared is the one Run uses.
func (k Kill) Child() {
	if os.Getenv(childEnv) == "" {
		return
	}
	os.Exit(childMain(k.Shared))
}

// backend is the store under test, as one row of Run sees it.
type backend struct {
	name   string // the store's name in logs
	row    string // the row's name, the default label of its checked runs
	new    func(t *testing.T, now func() time.Time) Opener
	shared *Shared
	seed   uint64
	counts *runCounts
}

// opener is the Opener of the backing store loc names, on clock now.
func (sh *Shared) opener(loc string, now func() time.Time) Opener {
	return func(t *testing.T) journal.Store {
		s, err := sh.Open(loc, now)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeStore(s) })
		return s
	}
}

// closeStore closes s if it is an io.Closer.
func closeStore(s journal.Store) {
	if c, ok := s.(io.Closer); ok {
		_ = c.Close()
	}
}

// runCounts counts the checked runs of one Run per row label, so a
// report can cite exact numbers.
type runCounts struct {
	mu sync.Mutex
	m  map[string]int
}

func (c *runCounts) add(row string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[row]++
}

// log logs every row's count and the total.
func (c *runCounts) log(t *testing.T) {
	c.mu.Lock()
	defer c.mu.Unlock()
	rows := make([]string, 0, len(c.m))
	total := 0
	for row, n := range c.m {
		rows = append(rows, row)
		total += n
	}
	sort.Strings(rows)
	var b strings.Builder
	for _, row := range rows {
		fmt.Fprintf(&b, "runs: %-44s %5d\n", row, c.m[row])
	}
	fmt.Fprintf(&b, "runs: %-44s %5d", "TOTAL", total)
	t.Log("checked runs\n" + b.String())
}
