package thread_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// callStore is a store that counts its calls by method.
type callStore struct {
	journal.Store
	mu    sync.Mutex
	calls map[string]int
}

func newCallStore(s journal.Store) *callStore { return &callStore{Store: s, calls: map[string]int{}} }

func (c *callStore) hit(m string) {
	c.mu.Lock()
	c.calls[m]++
	c.mu.Unlock()
}

// take returns the counts since the last take and starts again.
func (c *callStore) take() callCounts {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := callCounts(c.calls)
	c.calls = map[string]int{}
	return out
}

// callCounts is a store's calls by method.
type callCounts map[string]int

func (n callCounts) total() int {
	t := 0
	for _, v := range n {
		t += v
	}
	return t
}

// changes is the calls that change a record or an inbox row.
func (n callCounts) changes() int { return n["Create"] + n["Append"] + n["Offer"] + n["Import"] }

func (n callCounts) String() string {
	var ks []string
	for k := range n {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	var b strings.Builder
	for _, k := range ks {
		fmt.Fprintf(&b, "%s=%d ", k, n[k])
	}
	return fmt.Sprintf("%d [%s]", n.total(), strings.TrimSpace(b.String()))
}

func (c *callStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	c.hit("Create")
	return c.Store.Create(ctx, h)
}

func (c *callStore) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	c.hit("Import")
	return c.Store.Import(ctx, x)
}

func (c *callStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.hit("Stat")
	return c.Store.Stat(ctx, k)
}

func (c *callStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.hit("Read")
	return c.Store.Read(ctx, k, after, limit)
}

func (c *callStore) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	c.hit("Claim")
	return c.Store.Claim(ctx, k, holder, ttl, r)
}

func (c *callStore) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	c.hit("Renew")
	return c.Store.Renew(ctx, k, token, ttl)
}

func (c *callStore) Append(ctx context.Context, k journal.SessionKey, ac journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	c.hit("Append")
	return c.Store.Append(ctx, k, ac, b)
}

func (c *callStore) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	c.hit("Release")
	return c.Store.Release(ctx, k, token, wake)
}

func (c *callStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	c.hit("Offer")
	return c.Store.Offer(ctx, k, m)
}

func (c *callStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.hit("Inbox")
	return c.Store.Inbox(ctx, k, limit)
}

func (c *callStore) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	c.hit("Erase")
	return c.Store.Erase(ctx, k, r)
}

func (c *callStore) Delete(ctx context.Context, k journal.SessionKey) error {
	c.hit("Delete")
	return c.Store.Delete(ctx, k)
}

func (c *callStore) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	c.hit("List")
	return c.Store.List(ctx, q)
}

// countsCost skips a test that counts store calls or allocations when
// WEFT_VIEWS_VERIFY is set: that mode reads the whole session at every
// read, by design.
func countsCost(t *testing.T) {
	t.Helper()
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
}

// sendWait counts the store calls of one Send and Wait of a one-step
// turn: the Wait parks on the queued turn, then one wake runs it. The
// Storage's clock never moves, so no poll adds a call: the count is the
// same on every run.
func sendWait(t *testing.T, cs *callStore) callCounts {
	t.Helper()
	ctx := context.Background()
	st := over(t, cs, thread.WithClock(newFakeClock()), thread.CacheIdleTTL(time.Hour))
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("hi"), wefttest.Say("again")), core.Name("test-agent")))
	wakeTalk(t, ctx, s, "warm") // the first turn reads the session in; count the second
	cs.take()
	turn, err := s.Send(ctx, core.User("hello"))
	if err != nil {
		t.Fatal(err)
	}
	done, parked := waitAsync(ctx, s, turn)
	recv(t, parked, "the Wait parks on the queued turn")
	wakeOK(t, s)
	if w := recv(t, done, "the Wait after the wake"); w.err != nil || w.res.State != thread.TurnAnswered {
		t.Fatalf("the Wait = %+v, %v; want answered", w.res, w.err)
	}
	return cs.take()
}

// A Send and Wait of a one-step turn costs a bounded number of store
// calls: the waiter reads the Stat a change gives it, no second one, and
// reads the inbox only while the turn is not in the records.
func TestSendWaitStoreCalls(t *testing.T) {
	countsCost(t)
	mem := sendWait(t, newCallStore(memstore.New(time.Now)))
	js, err := sqlitestore.Open(filepath.Join(t.TempDir(), "s.db"), time.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.Close() })
	lite := sendWait(t, newCallStore(js))
	t.Logf("Send+Wait of a one-step turn: memory %v; sqlite %v", mem, lite)
	if mem.total() > 36 {
		t.Fatalf("Send+Wait of a one-step turn on memory made %v store calls, want at most 36", mem)
	}
}

// longTurn is an agent whose one turn runs steps model steps: a plain
// tool call each, then an answer.
func longTurn(steps int) *core.Agent {
	var turns []wefttest.Step
	for i := range steps - 1 {
		turns = append(turns, wefttest.ToolCalls(wefttest.Call{Name: "noop", ID: fmt.Sprintf("c%d", i), Args: `{}`}))
	}
	turns = append(turns, wefttest.Say("done"))
	noop := core.Tool("noop", "Do nothing.", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.Idempotent(), core.NoApproval())
	return core.New(wefttest.Script(turns...), noop, core.MaxSteps(steps), core.Name("test-agent"))
}

// runLong runs a 200-step turn under waiters goroutines that Wait on it
// from the start, and returns the store calls of the turn. The
// Storage's clock never moves, so no poll adds a call: every Stat is a
// change's, however long the turn takes.
func runLong(t *testing.T, waiters int) callCounts {
	t.Helper()
	ctx := context.Background()
	cs := newCallStore(memstore.New(time.Now))
	s := mustCreateManual(t, ctx, over(t, cs, thread.WithClock(newFakeClock()), thread.CacheIdleTTL(time.Hour)), longTurn(200))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	var parked atomic.Int64
	thread.SetTestHookWaiting(s, func() { parked.Add(1) })
	var wg sync.WaitGroup
	for range waiters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.Turn(turn.ID()).Wait(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	until(t, "every waiter parks", func() bool { return parked.Load() >= int64(waiters) })
	cs.take()
	wakeOK(t, s)
	wg.Wait()
	return cs.take()
}

// A waiter costs at most one Stat per change of a record or an inbox
// row, and none per change of the lease alone; many waiters on one turn
// share those reads: the Stats of a turn are O(1) in its waiters. The
// poll a change made elsewhere is found by is shared too
// (engine.TestFollowSharedPoll); here no poll runs.
//
// Besides its follow reads, a waiter can cost a fold re-read: an Append
// whose writer finds the cached fold held by the waiter's read leaves it
// for the next View to advance (Views.appended never blocks), and that
// advance is one Read and the Stat after it (Views.sameLife), at most
// once per change. How often the two collide is the scheduler's, so the
// re-reads are counted by their Reads and taken out of the Stats; the
// follow reads left are held to one per change, the re-reads to one per
// change. A waiter's read of the inbox, when the turn is not in the
// records yet, reads one Stat with it (Turn.readOwn).
func TestWaitersShareReads(t *testing.T) {
	countsCost(t)
	none := runLong(t, 0)
	one := runLong(t, 1)
	many := runLong(t, 100)
	t.Logf("a 200-step turn: no waiter %v; one waiter %v; 100 waiters %v", none, one, many)
	changes := none.changes()
	rereads := max(one["Read"]-none["Read"], 0)
	if rereads > changes {
		t.Fatalf("one waiter added %d record reads over %d changes, want at most one each", rereads, changes)
	}
	follow := one["Stat"] - none["Stat"] - rereads
	if inbox := max(one["Inbox"]-none["Inbox"], 0); follow > changes+inbox {
		t.Fatalf("one waiter added %d Stats (%d besides its %d fold re-reads) over %d changes of records or rows, want at most one each",
			one["Stat"]-none["Stat"], follow, rereads, changes)
	}
	if n := one["Inbox"] - none["Inbox"]; n > 1 {
		t.Fatalf("one waiter added %d inbox reads to a turn it found in the records", n)
	}
	if extra := many["Stat"] - none["Stat"]; extra > 3*none.changes() {
		t.Fatalf("100 waiters added %d Stats over %d changes, want O(1) per change", extra, none.changes())
	}
}

// stateAllocs is the allocations of one State of an ended turn of steps
// model steps.
func stateAllocs(t *testing.T, steps int) float64 {
	t.Helper()
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), longTurn(steps))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	return testing.AllocsPerRun(20, func() {
		if st, err := turn.State(ctx); err != nil || st != thread.TurnAnswered {
			t.Fatalf("State = %v, %v", st, err)
		}
	})
}

// State of an ended turn reads where the turn stands and builds nothing
// more: its allocations do not grow with the turn's steps. The bound is
// the same State of a 10-step turn, not a fixed count: the constant
// differs by toolchain (about 200 on Go 1.26, about 110 on 1.27) and the
// race detector moves it by a few, while a per-step cost would add 190.
func TestStateOfALongTurnAllocates(t *testing.T) {
	countsCost(t)
	short, long := stateAllocs(t, 10), stateAllocs(t, 200)
	t.Logf("State of an ended turn: 10 steps %.0f allocations, 200 steps %.0f", short, long)
	if long > short+20 {
		t.Fatalf("State of an ended 200-step turn allocates %.0f times, a 10-step one %.0f: the cost grows with the steps", long, short)
	}
}

// A change of the lease alone (a wake's Claim and Release) wakes no
// follower: a watcher parked on an idle session adds no store call to
// wakes that change nothing else. The Storage runs on a clock the test
// holds still, so the watcher's poll (one Stat each PollMin, which
// TestSessionWatchFollowsAnotherProcess counts) is armed but never due
// while the wakes run: on the wall clock a window past 100 ms took one
// poll Stat into the count.
func TestFollowersIgnoreLeases(t *testing.T) {
	ctx := context.Background()
	clk := newFakeClock()
	cs := newCallStore(memstore.New(clk.Now))
	s := mustCreateManual(t, ctx, over(t, cs, thread.WithClock(clk)), core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent")))
	wakeTalk(t, ctx, s, "first")
	wakes := func() callCounts {
		cs.take()
		for range 10 {
			wakeOK(t, s)
		}
		return cs.take()
	}
	alone := wakes()
	if alone["Claim"] < 10 || alone.changes() != 0 {
		t.Fatalf("idle wakes made %v: want a Claim each and no other change", alone)
	}
	st, err := s.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	parked := make(chan struct{}, 64)
	thread.SetTestHookWaiting(s, func() { parked <- struct{}{} })
	wctx, cancel := context.WithCancel(ctx)
	_, done := followEntries(s.Watch(wctx, thread.After(st.Head)))
	recv(t, parked, "the watcher parks")
	waitTimer(t, clk, clk.Now().Add(engine.PollMin)) // the watcher's poll, not due in the window
	watched := wakes()
	cancel()
	if err := recv(t, done, "the canceled watch ends"); !errors.Is(err, context.Canceled) {
		t.Fatalf("the canceled watch ended with %v, want context.Canceled", err)
	}
	if watched["Stat"] != alone["Stat"] || len(parked) != 0 {
		t.Fatalf("idle wakes made %v with a watcher, %v without (%d more watch reads): the lease woke the watcher", watched, alone, len(parked))
	}
}
