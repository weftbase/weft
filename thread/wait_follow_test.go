package thread_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// errFlaky is the transient error flakyStat's Stat fails with.
var errFlaky = errors.New("flaky: store busy")

// flakyStat is a store whose Stat fails with errFlaky while failing is
// set, reporting each failure on failed.
type flakyStat struct {
	journal.Store
	failing atomic.Bool
	failed  chan struct{}
}

func (f *flakyStat) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if f.failing.Load() {
		select {
		case f.failed <- struct{}{}:
		default:
		}
		return journal.Stat{}, errFlaky
	}
	return f.Store.Stat(ctx, k)
}

// within receives from c, failing the test with what when nothing comes
// within d: a missed wake fails with a message instead of hanging.
func within[T any](t *testing.T, c <-chan T, d time.Duration, what string) T {
	t.Helper()
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case v := <-c:
		return v
	case <-timer.C:
		t.Fatalf("missed wake: %s did not come within %v", what, d)
		var zero T
		return zero
	}
}

// followFx is session A, on a Storage whose Stat can fail, holding the
// handle of a turn that runs in the wake of session B (another
// process on the same store), which holds the lease in a blocking tool.
type followFx struct {
	fl   *flakyStat
	stA  *thread.Storage
	rel  *release
	bt   *thread.Turn
	at   *thread.Turn
	sess *thread.Session
}

func newFollowFx(t *testing.T) *followFx {
	t.Helper()
	ctx := context.Background()
	js := memstore.New(time.Now)
	fl := &flakyStat{Store: js, failed: make(chan struct{}, 1024)}
	ttl := time.Minute // far past every bound below
	stB, stA := over(t, js, thread.LeaseTTL(ttl)), over(t, fl, thread.LeaseTTL(ttl))
	tool, rel := blockingTool()
	agent := func() *core.Agent {
		return core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "wait", Args: wefttest.Args(struct{}{})}),
			wefttest.Say("b done"),
			wefttest.Say("a answer"),
		), tool, core.Name("test-agent"))
	}
	b := mustCreate(t, ctx, stB, agent())
	a := mustOpen(t, ctx, stA, b.Key().ID, agent())
	t.Cleanup(rel.open) // first: a failed test does not leave B's wake blocked
	bt, err := b.Send(ctx, core.User("b"))
	if err != nil {
		t.Fatal(err)
	}
	within(t, rel.entered, 5*time.Second, "entry into B's blocking tool")
	at, err := a.Send(ctx, core.User("a"))
	if err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, a) // A's wake lost the claim
	return &followFx{fl: fl, stA: stA, rel: rel, bt: bt, at: at, sess: a}
}

// A Wait whose read of the store fails returns that error, and keeps
// nothing: a Wait again, once the store answers and B's wake has ended
// A's turn, returns its answer.
func TestWaitThroughFailedReads(t *testing.T) {
	f := newFollowFx(t)
	f.fl.failing.Store(true)
	if _, err := f.at.Wait(context.Background()); !errors.Is(err, errFlaky) {
		t.Fatalf("Wait with the store failing = %v, want its error", err)
	}
	f.fl.failing.Store(false)
	f.rel.open()
	if _, err := wait(t, f.bt); err != nil {
		t.Fatalf("B's turn = %v", err)
	}
	res, err := settleWithin(t, f.at, 10*time.Second)
	if err != nil {
		t.Fatalf("A's turn = %v", err)
	}
	if res.Text() != "a answer" {
		t.Errorf("A's turn answered %q", res.Text())
	}
}

// A Storage closed under a Wait ends it with ErrClosed.
func TestWaitStopsOnClose(t *testing.T) {
	f := newFollowFx(t)
	done, parked := waitAsync(context.Background(), f.sess, f.at)
	recv(t, parked, "A's Wait parks while B holds the lease")
	if err := f.stA.Close(); err != nil {
		t.Fatal(err)
	}
	if w := recv(t, done, "A's Wait after its Storage closed"); !errors.Is(w.err, thread.ErrClosed) {
		t.Fatalf("A's turn = %v, want ErrClosed", w.err)
	}
}
