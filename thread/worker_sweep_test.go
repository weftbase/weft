package thread_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// noWakes is a store without a wake index.
type noWakes struct{ journal.Store }

func (noWakes) Wakes() journal.Wakes { return nil }

// A Worker finds due sessions through its store's wake index: NewWorker
// refuses a Storage whose store has none, saying so.
func TestNewWorkerNeedsAWakeIndex(t *testing.T) {
	st := over(t, noWakes{memstore.New(time.Now)})
	_, err := thread.NewWorker(st, mustDefine(t, core.New(wefttest.Script(), core.Name("support"))))
	if !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), "wake index") {
		t.Fatalf("NewWorker over a store without a wake index = %v, want ErrBadInput naming the wake index", err)
	}
}

// The keys a Worker's Run refused, and the keys it rests, are forgotten
// once the store's Due no longer lists them, and a session deleted and
// created again under a definition the Worker serves is run, within a
// lease TTL, though its key never left Due.
func TestWorkerForgetsWhatDueNoLongerLists(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	billing := func(m core.Model) *core.Agent { return core.New(m, core.Name("billing")) }
	support := core.New(wefttest.Script(), core.Name("support"))
	worker := mustWorker(t, b, mustDefine(t, billing(wefttest.Script(wefttest.Say("billed")))))
	wait := thread.RunWorker(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	sweep := func() {
		t.Helper()
		if err := thread.SweepWorker(ctx, worker); err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
	}
	refused := func(id string) thread.SessionKey {
		t.Helper()
		s := mustCreateManualAt(t, ctx, a, thread.SessionKey{ID: id}, support)
		if _, err := s.Send(ctx, core.User("hi")); err != nil {
			t.Fatal(err)
		}
		sweep()
		if quiet, _ := thread.WorkerKeys(worker); quiet != 1 {
			t.Fatalf("the worker remembers %d refused keys, want 1", quiet)
		}
		return s.Key()
	}

	gone := refused(thread.NewSessionID())
	if err := a.Session(gone).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	sweep()
	if quiet, state := thread.WorkerKeys(worker); quiet != 0 || state != 0 {
		t.Fatalf("after the refused session left Due the worker remembers %d quiet and %d queued keys, want none", quiet, state)
	}

	again := refused(thread.NewSessionID())
	if err := a.Session(again).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	s := mustCreateManualAt(t, ctx, a, thread.SessionKey{ID: again.ID}, billing(wefttest.Script()))
	turn, err := s.Send(ctx, core.User("bill me"))
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(thread.DefaultLeaseTTL)
	sweep()
	if st := stateNow(turn); st != thread.TurnAnswered {
		t.Fatalf("the session created again under a served definition = %v, want answered", st)
	}
	if quiet, _ := thread.WorkerKeys(worker); quiet != 0 {
		t.Fatalf("the worker still remembers %d refused keys after serving the new session", quiet)
	}
}

// A definition's subagent definitions serve its sessions' children by
// name, whichever subagent started them: process A's wake of the parent
// creates the child of its subagent research; a Worker in B serving only
// the parent's definition, whose subagent dig binds the same definition,
// runs that child under the definition's options, and the parent's
// turn ends with the child's answer.
func TestWorkerRunsAChildNamedThroughASubagent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	researcher := func() *thread.Definition {
		return mustDefineAs(t, "researcher", core.New(wefttest.Script(wefttest.Say("shipped monday"))))
	}
	parent := func(m core.Model) *core.Agent { return core.New(m, core.Name("support")) }
	s := mustCreateManual(t, ctx, a, parent(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "d1", Args: `{"prompt":"ship date"}`}),
	)), thread.Subagent("research", "delegates research", researcher(), thread.ToolPolicy(core.NoApproval())))
	turn, err := s.Send(ctx, core.User("when did it ship?"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s) // A's wake creates the child
	if kids := childrenOf(t, ctx, s); len(kids) != 1 {
		t.Fatalf("children after A's wake = %v, want one", kids)
	}
	worker := mustWorker(t, b, mustDefine(t, parent(wefttest.Script(
		wefttest.Say("it shipped monday"),
	)), thread.Subagent("dig", "Dig deeper.", researcher(), thread.ToolPolicy(core.NoApproval()))))
	wait := thread.RunWorker(ctx, worker)
	if err := thread.SweepWorker(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if err := thread.WorkerQuiet(ctx, worker); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if st := stateNow(turn); st != thread.TurnAnswered || !strings.Contains(toolResultText(s), "shipped monday") {
		t.Fatalf("the parent's turn = %v reading %q, want answered with the child's answer", st, toolResultText(s))
	}
}

// A child whose definition no definition or subagent of the Worker names
// is refused, and the parent's sync call waits for it no
// longer than the call's deadline (DefaultChildTimeout, 24h, when the
// call has no Timeout of its own): once it passes, a sweep wakes the
// parent, which ends the call unknown and its turn goes on. Process A
// delegated to "researcher"; process B's definition of the parent
// delegates to another definition.
func TestWorkerUnknownChildEndsAtTheCallDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	research := func(child string) thread.DefineOption {
		return thread.Subagent("research", "delegates research", mustDefineAs(t, child, core.New(wefttest.Script(wefttest.Say("never")))), thread.ToolPolicy(core.NoApproval()))
	}
	parent := func(m core.Model) *core.Agent { return core.New(m, core.Name("support")) }
	s := mustCreateManual(t, ctx, a, parent(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "d1", Args: `{"prompt":"ship date"}`}),
	)), research("researcher"))
	turn, err := s.Send(ctx, core.User("when did it ship?"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s) // A's wake creates the child
	worker := mustWorker(t, b, mustDefine(t, parent(wefttest.Script(
		wefttest.Say("could not find out"),
	)), research("assistant")))
	wait := thread.RunWorker(ctx, worker)
	sweep := func() {
		t.Helper()
		if err := thread.SweepWorker(ctx, worker); err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
	}
	sweep()
	if st := stateNow(turn); st != thread.TurnRunning {
		t.Fatalf("the parent's turn while its child is refused = %v, want running", st)
	}
	clock.Advance(24*time.Hour - time.Second)
	sweep()
	if st := stateNow(turn); st != thread.TurnRunning {
		t.Fatalf("the parent's turn before the call's deadline = %v, want running", st)
	}
	clock.Advance(2 * time.Second)
	sweep()
	if st := stateNow(turn); st != thread.TurnAnswered {
		t.Fatalf("the parent's turn past the call's deadline = %v (tool results %q), want answered", st, toolResultText(s))
	}
	if got := toolResultText(s); !strings.Contains(got, core.CodeOutcomeUnknown) {
		t.Fatalf("the parent's model read %q, want the call's outcome unknown", got)
	}
	cancel()
	if err := wait(); err != nil {
		t.Fatal(err)
	}
}

// A store whose clock lags the Storage's: the Storage's clock says a
// waiting session is due before the store does, so its wake claims it
// and writes nothing. Run rests such a key for the sweep's maximum
// instead of claiming it again at every sweep.
func TestWorkerRestsAnEmptyClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	storeClock, local := newFakeClock(), newFakeClock()
	local.Advance(2 * time.Second)
	js := &claimCounter{Store: memstore.New(storeClock.Now)}
	st := over(t, js, thread.WithClock(local))
	var refunded runs
	agent := func(m core.Model) *core.Agent {
		return core.New(m, effect("refund", &refunded, nil, core.RequireApproval()), core.Name("support"))
	}
	s := mustCreateManual(t, ctx, st, agent(wefttest.Script()))
	turn, err := s.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	worker := mustWorker(t, st, mustDefine(t, agent(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done"))), thread.ApprovalExpiry(time.Minute)))
	wait := thread.RunWorker(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	if err := thread.WorkerQuiet(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if st := stateNow(turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, want parked", st)
	}
	// The Storage's clock is a second past the request's expiry, the
	// store's a second short of it.
	storeClock.Advance(time.Minute - time.Second)
	local.Advance(time.Minute - time.Second)
	claims := js.claims.Load()
	for range 20 {
		if err := thread.SweepWorker(ctx, worker); err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
		storeClock.Advance(40 * time.Millisecond)
		local.Advance(40 * time.Millisecond)
	}
	if n := js.claims.Load() - claims; n > 1 {
		t.Fatalf("20 sweeps over 800ms claimed the session the store does not hold due %d times, want at most once", n)
	}
	if st := stateNow(turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, want still parked", st)
	}
}

// A session of an older journal format (weft 0.25) is not servable by
// this build: Wake's error matches ErrNotServable as well as ErrFormat
// and the *FormatError.
func TestWorkerRefusesAnOlderFormat(t *testing.T) {
	ctx := context.Background()
	st := over(t, formatStore{thread.JournalOf(thread.Memory())})
	worker := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("support"))))
	_, err := worker.Wake(ctx, thread.SessionKey{ID: "s_old"})
	var fe *thread.FormatError
	if !errors.Is(err, thread.ErrNotServable) || !errors.Is(err, thread.ErrFormat) || !errors.As(err, &fe) {
		t.Fatalf("Wake of a weft 0.25 session = %v, want a FormatError that is not servable", err)
	}
}

// dueCounter counts the calls to its store's Wakes().Due.
type dueCounter struct {
	journal.Store
	dues atomic.Int32
}

func (d *dueCounter) Wakes() journal.Wakes { return countedWakes{d} }

type countedWakes struct{ d *dueCounter }

func (w countedWakes) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	w.d.dues.Add(1)
	return w.d.Store.Wakes().Due(ctx, before)
}

// Run sweeps Due on the Storage's clock 100ms after it starts, backing
// off to every second while nothing is found; a wake that wrote
// something brings the next sweep back to 100ms.
func TestWorkerSweepCadence(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	js := &dueCounter{Store: memstore.New(clock.Now)}
	st, other := over(t, js, thread.WithClock(clock)), over(t, js, thread.WithClock(clock))
	worker := mustWorker(t, st, mustDefine(t, core.New(repeatSay("done"), core.Name("test-agent"))))
	wait := thread.RunWorkerSweeping(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	// sweepIn waits for the next sweep to be armed d from now, moves the
	// clock there and waits for the sweep's Due.
	sweepIn := func(d time.Duration) {
		t.Helper()
		waitTimer(t, clock, clock.Now().Add(d))
		n := js.dues.Load()
		clock.Advance(d)
		for i := 0; js.dues.Load() == n; i++ {
			if i > 1_000_000 {
				t.Fatalf("no sweep %v on", d)
			}
			runtime.Gosched()
		}
	}
	for _, d := range []time.Duration{100, 200, 400, 800, 1000, 1000} {
		sweepIn(d * time.Millisecond)
	}
	// A turn sent through another Storage is found by the next sweep;
	// its wake writes, and the sweep after comes 100ms later.
	s := mustCreateManual(t, ctx, other, core.New(wefttest.Script(), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	sweepIn(time.Second)
	if err := thread.WorkerQuiet(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if st := stateNow(turn); st != thread.TurnAnswered {
		t.Fatalf("turn = %v, want answered", st)
	}
	sweepIn(100 * time.Millisecond)
	sweepIn(200 * time.Millisecond)
}

// flakyClaims fails every Claim while fail is set, counting them all.
type flakyClaims struct {
	journal.Store
	fail   atomic.Bool
	claims atomic.Int32
}

func (f *flakyClaims) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	f.claims.Add(1)
	if f.fail.Load() {
		return journal.Lease{}, errors.New("store down")
	}
	return f.Store.Claim(ctx, k, holder, ttl, r)
}

// A wake that failed transiently leaves its session out of Run's sweeps
// for a lease TTL, then the session is woken again; a resting session
// Due no longer lists is forgotten.
func TestWorkerRestsAFailedKey(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	js := &flakyClaims{Store: memstore.New(clock.Now)}
	st := over(t, js, thread.WithClock(clock))
	worker := mustWorker(t, st, mustDefine(t, core.New(repeatSay("done"), core.Name("test-agent"))))
	wait := thread.RunWorker(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	settle := func(sweep bool) {
		t.Helper()
		if sweep {
			if err := thread.SweepWorker(ctx, worker); err != nil {
				t.Fatal(err)
			}
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
	}
	starter := core.New(wefttest.Script(), core.Name("test-agent")) // starts the sessions; the Worker runs them
	s := mustCreateManual(t, ctx, st, starter)
	js.fail.Store(true)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	settle(false)
	for range 3 {
		clock.Advance(thread.DefaultLeaseTTL / 4)
		settle(true)
	}
	if n := js.claims.Load(); n != 1 {
		t.Fatalf("the failed session was claimed %d times within a lease TTL, want once", n)
	}
	js.fail.Store(false)
	clock.Advance(thread.DefaultLeaseTTL / 4)
	settle(true)
	if n, st := js.claims.Load(), stateNow(turn); n != 2 || st != thread.TurnAnswered {
		t.Fatalf("after a lease TTL: %d claims, turn %v; want the session woken again and answered", n, st)
	}

	gone := mustCreateManual(t, ctx, st, starter)
	js.fail.Store(true)
	if _, err := gone.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	settle(false)
	if rest, _ := thread.WorkerKeys(worker); rest != 1 {
		t.Fatalf("%d sessions rest after a failed wake, want 1", rest)
	}
	js.fail.Store(false)
	if err := st.Session(gone.Key()).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	settle(true)
	if rest, _ := thread.WorkerKeys(worker); rest != 0 {
		t.Fatalf("%d sessions rest after the resting one left Due, want none", rest)
	}
}

// slowClaims fails every Claim once it has announced it on entered and
// been let go on through resume.
type slowClaims struct {
	journal.Store
	entered, resume chan struct{}
}

func (s *slowClaims) Claim(context.Context, journal.SessionKey, string, time.Duration, journal.ReaderRange) (journal.Lease, error) {
	s.entered <- struct{}{}
	<-s.resume
	return journal.Lease{}, errors.New("store down")
}

// A wake that takes longer to fail than a sweep interval rests its
// session as a quick one does: the sweeps that list the session while
// the wake runs do not wake it again as soon as it failed. A row offered
// meanwhile does.
func TestWorkerRestsAKeyWhoseWakeFailedSlowly(t *testing.T) {
	for _, offered := range []bool{false, true} {
		t.Run(fmt.Sprintf("offered=%v", offered), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			clock := newFakeClock()
			js := &slowClaims{Store: memstore.New(clock.Now), entered: make(chan struct{}), resume: make(chan struct{})}
			st := over(t, js, thread.WithClock(clock))
			worker := mustWorker(t, st, mustDefine(t, core.New(repeatSay("done"), core.Name("test-agent"))))
			wait := thread.RunWorker(ctx, worker)
			defer func() {
				cancel()
				if err := wait(); err != nil {
					t.Error(err)
				}
			}()
			s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
			if _, err := s.Send(ctx, core.User("go")); err != nil {
				t.Fatal(err)
			}
			<-js.entered
			if err := thread.SweepWorker(ctx, worker); err != nil {
				t.Fatal(err)
			}
			if offered {
				if _, err := s.Send(ctx, core.User("more")); err != nil {
					t.Fatal(err)
				}
			}
			js.resume <- struct{}{}
			idle := make(chan error, 1)
			go func() { idle <- thread.WorkerQuiet(ctx, worker) }()
			select {
			case <-js.entered:
				if !offered {
					t.Error("the session was woken again as soon as its wake failed")
				}
				js.resume <- struct{}{}
				if err := <-idle; err != nil {
					t.Fatal(err)
				}
			case err := <-idle:
				if err != nil {
					t.Fatal(err)
				}
				if offered {
					t.Error("a row offered while the failing wake ran did not wake the session")
				}
			}
		})
	}
}

// holdRelease holds the first successful Release after hold is set
// until resume is closed, telling released.
type holdRelease struct {
	journal.Store
	hold     atomic.Bool
	released chan struct{}
	resume   chan struct{}
}

func (h *holdRelease) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := h.Store.Release(ctx, k, token, wake)
	if err == nil && h.hold.CompareAndSwap(true, false) {
		h.released <- struct{}{}
		<-h.resume
	}
	return err
}

// A row offered to a session after its running wake released, before
// the wake returned, is run at once when the wake ends, with no sweep.
func TestWorkerRunsARowThatArrivedAsTheWakeEnded(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	js := &holdRelease{Store: memstore.New(clock.Now), released: make(chan struct{}, 1), resume: make(chan struct{})}
	st := over(t, js, thread.WithClock(clock))
	worker := mustWorker(t, st, mustDefine(t, core.New(repeatSay("done"), core.Name("test-agent"))))
	wait := thread.RunWorker(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	js.hold.Store(true)
	first, err := s.Send(ctx, core.User("one"))
	if err != nil {
		t.Fatal(err)
	}
	<-js.released
	second, err := s.Send(ctx, core.User("two"))
	if err != nil {
		t.Fatal(err)
	}
	close(js.resume)
	if err := thread.WorkerQuiet(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if a, b := stateNow(first), stateNow(second); a != thread.TurnAnswered || b != thread.TurnAnswered {
		t.Fatalf("turns = %v, %v; want both answered without a sweep", a, b)
	}
}

// loopTickClock is a clock whose sweep timers armed by a Worker's Run
// loop deliver their tick only after release once hold is set: an
// Advance fires the timer, and the loop has not taken it.
type loopTickClock struct {
	*threadtest.Clock
	hold    atomic.Bool
	release chan struct{}
	taken   atomic.Bool
}

type loopTickTimer struct {
	thread.Timer
	out chan time.Time
}

func (t loopTickTimer) C() <-chan time.Time { return t.out }

func (c *loopTickClock) TimerAt(at time.Time) thread.Timer {
	t := c.Clock.TimerAt(at)
	pcs := make([]uintptr, 8)
	n := runtime.Callers(2, pcs)
	if f, _ := runtime.CallersFrames(pcs[:n]).Next(); !strings.HasSuffix(f.Function, "(*workerRun).armSweep") {
		return t
	}
	h := loopTickTimer{Timer: t, out: make(chan time.Time)}
	go func() {
		v := <-t.C()
		if c.hold.Load() {
			<-c.release
			c.taken.Store(true)
		}
		h.out <- v
	}()
	return h
}

// The kit's WaitIdle waits for its Run to take the sweep the clock
// reached: an Advance fires the Run's sweep timer, and a WaitIdle that
// returned before the Run took it would let that sweep run after it,
// finding work the test makes due next (a row another Storage offers)
// before the clock moves.
func TestWaitIdleWaitsForTheRunsOwedSweep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := &loopTickClock{Clock: newFakeClock(), release: make(chan struct{})}
	st := over(t, memstore.New(clock.Now), thread.WithClock(clock))
	worker := mustWorker(t, st, mustDefine(t, core.New(repeatSay("done"), core.Name("test-agent"))))
	owed := make(chan struct{})
	var once sync.Once
	thread.SetTestHookOwed(worker, func() { once.Do(func() { close(owed) }) })
	wait := thread.RunWorkerSweeping(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	waitTimer(t, clock.Clock, clock.Now().Add(100*time.Millisecond)) // the Run's sweep timer
	clock.hold.Store(true)
	clock.Advance(time.Second) // fires it
	idle := make(chan error, 1)
	go func() { idle <- thread.WorkerIdle(ctx, worker) }()
	select {
	case err := <-idle:
		close(clock.release)
		t.Fatalf("WaitIdle returned (%v) while its Run had not taken the sweep the clock reached", err)
	case <-owed:
	}
	close(clock.release)
	if err := <-idle; err != nil {
		t.Fatal(err)
	}
	if !clock.taken.Load() {
		t.Fatal("WaitIdle returned before the Run took its sweep")
	}
}
