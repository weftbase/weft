package threadtest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	weft "github.com/weftbase/weft"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
	"github.com/weftbase/weft/wefttest"
)

// start is the session at id of store, started from def.
func start(t *testing.T, store *thread.Storage, def *thread.Definition, id string) *thread.Session {
	t.Helper()
	s := store.Session(thread.SessionKey{ID: id})
	if _, err := s.Start(t.Context(), def); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return s
}

// send sends text to s.
func send(t *testing.T, s *thread.Session, text string) *thread.Turn {
	t.Helper()
	turn, err := s.Send(t.Context(), weft.User(text))
	if err != nil {
		t.Fatalf("Send: %v", err)
	}
	return turn
}

// define is Define, failing the test on an error.
func define(t *testing.T, name string, agent *weft.Agent, opts ...thread.DefineOption) *thread.Definition {
	t.Helper()
	def, err := thread.Define(name, agent, opts...)
	if err != nil {
		t.Fatalf("Define: %v", err)
	}
	return def
}

// answered fails the test unless turn is answered now (State reads it
// without waiting), and returns its text.
func answered(t *testing.T, turn *thread.Turn) string {
	t.Helper()
	if st, err := turn.State(t.Context()); err != nil || st != thread.TurnAnswered {
		t.Fatalf("turn = %v, %v; want it answered now", st, err)
	}
	res, err := turn.Wait(t.Context()) // at rest: returns at once
	if err != nil {
		t.Fatalf("Wait: %v", err)
	}
	return res.Run.Text()
}

// run builds the Worker of store serving defs and runs it until the
// test ends (threadtest.RunWorker).
func run(t *testing.T, store *thread.Storage, defs ...*thread.Definition) *thread.Worker {
	t.Helper()
	w, err := thread.NewWorker(store, defs...)
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	threadtest.RunWorker(t, w)
	return w
}

// quiet is an agent option that drops the agent's log lines.
var quiet = weft.Logger(slog.New(slog.NewTextHandler(io.Discard, nil)))

var start2026 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// lapsing is a store whose first Release comes after an hour on clock:
// the wake's lease has lapsed, and nobody claimed the session.
type lapsing struct {
	journal.Store
	clock *threadtest.Clock
	once  sync.Once
}

func (l *lapsing) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	l.once.Do(func() { l.clock.Advance(time.Hour) })
	return l.Store.Release(ctx, k, token, wake)
}

// A wake whose lease lapsed before it could release it (a test's Advance
// while it ends, a host that was suspended) is followed by another at
// once: the session does not rest as after a failed wake.
func TestAWakeThatLostItsLeaseIsFollowedAtOnce(t *testing.T) {
	clock := threadtest.NewClock(start2026)
	store, err := thread.NewStorage(&lapsing{Store: memstore.New(clock.Now), clock: clock}, thread.WithClock(clock), thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	pay := weft.Tool("pay", "Pays.", func(context.Context, struct{}) (string, error) { return "paid", nil }, weft.RequireApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay"}), wefttest.Say("not paid"))
	def := define(t, "payer", weft.New(model, pay, quiet), thread.ApprovalExpiry(time.Minute))
	w := run(t, store, def)
	turn := send(t, start(t, store, def, "t1"), "pay")
	threadtest.WaitIdle(t, w)
	if got := answered(t, turn); got != "not paid" {
		t.Errorf("the turn answered %q, want the answer over the expired approval", got)
	}
}

// An approval that waits past its expiry expires once the test moves the
// clock past it: the expired call reads as denied and the turn goes on.
// Only the public kit is used: no sleep, no wall-clock wait.
func TestApprovalExpiresWhenTheClockPassesIt(t *testing.T) {
	ctx := t.Context()
	var ran atomic.Int32
	deploy := weft.Tool("deploy", "Deploy the service.", func(context.Context, struct {
		Env string `json:"env"`
	}) (string, error) {
		ran.Add(1)
		return "deployed", nil
	}, weft.RequireApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "deploy", ID: "call_1", Args: `{"env":"prod"}`}),
		wefttest.Say("not deployed"),
	)
	def := define(t, "deployer", weft.New(model, deploy, weft.Name("deployer")), thread.ApprovalExpiry(24*time.Hour))
	clock := threadtest.NewClock(start2026)
	store := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = store.Close() })
	w := run(t, store, def)
	s := start(t, store, def, "t1")
	turn := send(t, s, "deploy to prod")
	res, err := turn.Wait(ctx)
	if err != nil || res.State != thread.TurnAwaitingApproval {
		t.Fatalf("Wait = %v, %v; want the turn awaiting approval", res.State, err)
	}

	clock.Advance(25 * time.Hour)
	threadtest.WaitIdle(t, w)

	if got := answered(t, turn); got != "not deployed" {
		t.Errorf("the turn answered %q, want the answer over the denial", got)
	}
	if pend, err := s.ToolApprovals(ctx); err != nil || len(pend) != 0 {
		t.Errorf("Pending = %v, %v; want the expired request gone", pend, err)
	}
	expired := 0
	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.AuditDecision && e.Outcome == weft.OutcomeExpired {
			expired++
		}
	}
	if expired != 1 {
		t.Errorf("%d expired decisions recorded, want 1", expired)
	}
	if n := ran.Load(); n != 0 {
		t.Errorf("the expired call ran %d times", n)
	}
}

// failingClaims fails every Claim while fail is set: a store that is
// down for a moment.
type failingClaims struct {
	journal.Store
	fail atomic.Bool
}

func (f *failingClaims) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	if f.fail.Load() {
		return journal.Lease{}, errors.New("store down")
	}
	return f.Store.Claim(ctx, k, holder, ttl, r)
}

// A wake that fails transiently is retried after a lease TTL: Advance
// past it and WaitIdle run the retry, exactly once, every time.
func TestAdvanceAndWaitIdleRunARetryOnce(t *testing.T) {
	const rounds = 200
	clock := threadtest.NewClock(start2026)
	js := &failingClaims{Store: memstore.New(clock.Now)}
	store, err := thread.NewStorage(js, thread.WithClock(clock), thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	steps := make([]wefttest.Step, rounds)
	for i := range steps {
		steps[i] = wefttest.Say("done")
	}
	model := wefttest.Script(steps...)
	def := define(t, "retrier", weft.New(model, weft.Name("retrier"), quiet))
	w := run(t, store, def)
	for i := range rounds {
		s := start(t, store, def, thread.NewSessionID())
		js.fail.Store(true)
		turn := send(t, s, "go")
		threadtest.WaitIdle(t, w)
		if n := len(model.Requests()); n != i {
			t.Fatalf("round %d: %d model calls before the retry, want %d", i, n, i)
		}
		js.fail.Store(false)
		clock.Advance(thread.DefaultLeaseTTL)
		threadtest.WaitIdle(t, w)
		if n := len(model.Requests()); n != i+1 {
			t.Fatalf("round %d: %d model calls after the retry, want %d", i, n, i+1)
		}
		answered(t, turn)
	}
}

// workerGoroutines counts the goroutines running a Worker's Run or one
// of its wakes.
func workerGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			s := string(buf[:n])
			return strings.Count(s, "thread.(*workerRun)") + strings.Count(s, "thread.(*Worker).")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// RunWorker's Run ends with the test: once the test's cleanup ran, no
// goroutine of the Worker is left. Two Workers on one Storage, each
// serving its own definition, each run their own sessions.
func TestRunWorkerStopsWithTheTest(t *testing.T) {
	before := workerGoroutines()
	t.Run("serve", func(t *testing.T) {
		store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
		t.Cleanup(func() { _ = store.Close() })
		a := define(t, "a", weft.New(wefttest.Script(wefttest.Say("from a")), weft.Name("a")))
		b := define(t, "b", weft.New(wefttest.Script(wefttest.Say("from b")), weft.Name("b")))
		wa := run(t, store, a)
		wb := run(t, store, b)
		ta := send(t, start(t, store, a, "sa"), "hi")
		tb := send(t, start(t, store, b, "sb"), "hi")
		threadtest.WaitIdle(t, wa)
		threadtest.WaitIdle(t, wb)
		if got := answered(t, ta); got != "from a" {
			t.Errorf("session a answered %q", got)
		}
		if got := answered(t, tb); got != "from b" {
			t.Errorf("session b answered %q", got)
		}
		if workerGoroutines() <= before {
			t.Error("no Worker goroutine while the Workers run")
		}
	})
	if n := workerGoroutines(); n > before {
		t.Errorf("%d Worker goroutines after the test, want at most the %d before it", n, before)
	}
}

// recordTB records what a kit helper reports, as testing.T would: a
// Fatalf ends its goroutine, an Errorf is kept, Cleanup functions are
// kept for the test to run, and Deadline is the one it is given, else
// the test's own.
type recordTB struct {
	testing.TB
	deadline time.Time
	mu       sync.Mutex
	msgs     []string
	cleanups []func()
}

func (r *recordTB) Helper() {}

func (r *recordTB) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

func (r *recordTB) Errorf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
}

func (r *recordTB) Cleanup(f func()) { r.cleanups = append(r.cleanups, f) }

func (r *recordTB) Deadline() (time.Time, bool) {
	if r.deadline.IsZero() {
		if d, ok := r.TB.(interface{ Deadline() (time.Time, bool) }); ok {
			return d.Deadline()
		}
	}
	return r.deadline, !r.deadline.IsZero()
}

// report is what the helpers reported, joined.
func (r *recordTB) report() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.msgs, "\n")
}

// on runs f with r on a goroutine of its own, as a test body, and
// returns once f returned or failed.
func (r *recordTB) on(f func(tb testing.TB)) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		f(r)
	}()
	<-done
}

// cleanup runs r's cleanups, the last registered first.
func (r *recordTB) cleanup() {
	for i := len(r.cleanups) - 1; i >= 0; i-- {
		r.cleanups[i]()
	}
}

// RunWorker fails the test, naming the cause, when the Run refuses to
// start; WaitIdle fails it on a Worker that does not run.
func TestRunWorkerFailsClearly(t *testing.T) {
	store := thread.Memory()
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "a", weft.New(wefttest.Script(), weft.Name("a")))
	w := run(t, store, def)
	again := &recordTB{TB: t}
	again.on(func(tb testing.TB) { threadtest.RunWorker(tb, w) })
	if msg := again.report(); !strings.Contains(msg, "already running") {
		t.Errorf("RunWorker of a running Worker: %q, want a failure naming it", msg)
	}
	idle, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	notRunning := &recordTB{TB: t}
	notRunning.on(func(tb testing.TB) { threadtest.WaitIdle(tb, idle) })
	if msg := notRunning.report(); !strings.Contains(msg, "not running") {
		t.Errorf("WaitIdle on a Worker not running: %q, want a failure naming it", msg)
	}
}

// gatedAgent is an agent named name whose one tool, slow, closes entered
// and returns once gate is closed, ignoring its context.
func gatedAgent(name string, entered, gate chan struct{}) *weft.Agent {
	slow := weft.Tool("slow", "Takes its time.", func(context.Context, struct{}) (string, error) {
		close(entered)
		<-gate
		return "ok", nil
	}, weft.NoApproval())
	return weft.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "slow", Args: `{}`}), wefttest.Say("done")), slow, weft.Name(name))
}

// A WaitIdle the Worker never satisfies fails the test once the bound
// before the test's deadline passes, naming the session still running
// and what its wake is doing; it never hangs until go test's timeout.
func TestWaitIdleFailsNamingWhatIsBusy(t *testing.T) {
	entered, gate := make(chan struct{}), make(chan struct{})
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "a", gatedAgent("a", entered, gate))
	w := run(t, store, def)
	defer close(gate) // before the cleanup ends the Run
	send(t, start(t, store, def, "stuck"), "go")
	<-entered
	tb := &recordTB{TB: t, deadline: time.Now().Add(200 * time.Millisecond)}
	tb.on(func(tb testing.TB) { threadtest.WaitIdle(tb, w) })
	if msg := tb.report(); !strings.Contains(msg, "session stuck: its wake runs") {
		t.Errorf("WaitIdle on a stuck wake: %q, want a failure naming the session and its wake", msg)
	}
}

// A handler that ignores its context holds the Run past the test: the
// cleanup fails the test once the bound passes, naming the session, and
// does not hang.
func TestRunWorkerCleanupFailsOnAStuckHandler(t *testing.T) {
	entered, gate := make(chan struct{}), make(chan struct{})
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "a", gatedAgent("a", entered, gate))
	w, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	tb := &recordTB{TB: t, deadline: time.Now().Add(200 * time.Millisecond)}
	tb.on(func(tb testing.TB) { threadtest.RunWorker(tb, w) })
	send(t, start(t, store, def, "stuck"), "go")
	<-entered
	tb.cleanup()
	msg := tb.report()
	close(gate)
	if !strings.Contains(msg, "did not return") || !strings.Contains(msg, "session stuck: its wake runs") {
		t.Errorf("cleanup with a stuck handler: %q, want a failure naming the session", msg)
	}
}

// releaseAfter sets released and closes gate once the goroutines that
// can run have run a while, so a WaitIdle that would return before gate
// is closed has returned by then.
func releaseAfter(released *atomic.Bool, gate chan struct{}) {
	go func() {
		yield()
		released.Store(true)
		close(gate)
	}()
}

// yield lets every runnable goroutine run a while, so a WaitIdle that
// would return too early has returned.
func yield() {
	for range 1000 {
		runtime.Gosched()
	}
}

// WaitIdle returns at once when the Worker has nothing to do.
func TestWaitIdleReturnsAtOnceWhenIdle(t *testing.T) {
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "a", weft.New(wefttest.Script(), weft.Name("a")))
	w := run(t, store, def)
	threadtest.WaitIdle(t, w)
	start(t, store, def, "s")
	threadtest.WaitIdle(t, w)
}

// WaitIdle does not return while a tool of a wake runs.
func TestWaitIdleWaitsForARunningTool(t *testing.T) {
	entered, gate := make(chan struct{}), make(chan struct{})
	slow := weft.Tool("slow", "Takes its time.", func(context.Context, struct{}) (string, error) {
		close(entered)
		<-gate
		return "ok", nil
	}, weft.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "slow", Args: `{}`}), wefttest.Say("done"))
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "a", weft.New(model, slow, weft.Name("a")))
	w := run(t, store, def)
	turn := send(t, start(t, store, def, "s"), "go")
	<-entered
	var released atomic.Bool
	releaseAfter(&released, gate)
	threadtest.WaitIdle(t, w)
	if !released.Load() {
		t.Fatal("WaitIdle returned while the tool ran")
	}
	if got := answered(t, turn); got != "done" {
		t.Errorf("the turn answered %q", got)
	}
}

// WaitIdle does not return while a wake's post-wake work runs: an
// OnApproval telling the approval the wake opened.
func TestWaitIdleWaitsForOnApproval(t *testing.T) {
	entered, gate := make(chan struct{}), make(chan struct{})
	var announced atomic.Int32
	onApproval := thread.OnApproval(func(context.Context, thread.ToolApproval) {
		announced.Add(1)
		close(entered)
		<-gate
	})
	deploy := weft.Tool("deploy", "Deploy.", func(context.Context, struct{}) (string, error) { return "ok", nil }, weft.RequireApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "deploy", Args: `{}`}))
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)), onApproval)
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "a", weft.New(model, deploy, weft.Name("a")))
	w := run(t, store, def)
	send(t, start(t, store, def, "s"), "go")
	<-entered
	var released atomic.Bool
	releaseAfter(&released, gate)
	threadtest.WaitIdle(t, w)
	if !released.Load() {
		t.Fatal("WaitIdle returned while OnApproval ran")
	}
	if n := announced.Load(); n != 1 {
		t.Errorf("OnApproval ran %d times, want 1", n)
	}
}

// WaitIdle waits for every session the Worker runs: two sessions whose
// tools run at once, released in turn.
func TestWaitIdleWaitsForEverySession(t *testing.T) {
	var entered sync.WaitGroup
	entered.Add(2)
	gates := map[string]chan struct{}{"one": make(chan struct{}), "two": make(chan struct{})}
	slow := weft.Tool("slow", "Takes its time.", func(_ context.Context, in struct {
		Gate string `json:"gate"`
	}) (string, error) {
		entered.Done()
		<-gates[in.Gate]
		return "ok", nil
	}, weft.NoApproval())
	newAgent := func(gate string) *weft.Agent {
		return weft.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "slow", Args: `{"gate":"` + gate + `"}`}),
			wefttest.Say("done "+gate),
		), slow, weft.Name("agent-"+gate))
	}
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
	t.Cleanup(func() { _ = store.Close() })
	one, two := define(t, "agent-one", newAgent("one")), define(t, "agent-two", newAgent("two"))
	w := run(t, store, one, two)
	t1 := send(t, start(t, store, one, "s1"), "go")
	t2 := send(t, start(t, store, two, "s2"), "go")
	entered.Wait()
	var released atomic.Bool
	close(gates["one"])
	releaseAfter(&released, gates["two"])
	threadtest.WaitIdle(t, w)
	if !released.Load() {
		t.Fatal("WaitIdle returned while the second session's tool ran")
	}
	if answered(t, t1) != "done one" || answered(t, t2) != "done two" {
		t.Error("the sessions did not answer")
	}
}

// WaitIdle waits for a child session the wake started and for the
// parent's turn the child's answer goes on.
func TestWaitIdleWaitsForAChildSession(t *testing.T) {
	child := define(t, "researcher", weft.New(wefttest.Script(wefttest.Say("the answer is 42"))))
	parent := weft.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", Args: `{"prompt":"find it"}`}),
		wefttest.Say("done"),
	), weft.Name("parent"))
	store := thread.Memory(thread.WithClock(threadtest.NewClock(start2026)))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "parent", parent, thread.Subagent("research", "Delegates research.", child, thread.ToolPolicy(weft.NoApproval())))
	w := run(t, store, def)
	s := start(t, store, def, "s")
	turn := send(t, s, "research")
	threadtest.WaitIdle(t, w)
	if got := answered(t, turn); got != "done" {
		t.Errorf("the parent answered %q", got)
	}
	var kids []thread.ChildInfo
	for c, err := range s.Children(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		kids = append(kids, c)
	}
	if len(kids) != 1 || kids[0].State != thread.TurnAnswered {
		t.Errorf("Children = %+v; want the child done", kids)
	}
}

// fired reports whether timer has fired, without waiting.
func fired(timer thread.Timer) bool {
	select {
	case <-timer.C():
		return true
	default:
		return false
	}
}

// The Clock's timers fire in the Advance that reaches them, earliest
// first; a timer at or before the clock's time fires at once; Stop
// disarms; Advance never goes back.
func TestClockTimers(t *testing.T) {
	c := threadtest.NewClock(start2026)
	if !c.Now().Equal(start2026) {
		t.Fatalf("Now = %v, want %v", c.Now(), start2026)
	}
	late := c.TimerAt(start2026.Add(2 * time.Second))
	early := c.TimerAt(start2026.Add(time.Second))
	if got := c.Pending(); len(got) != 2 || !got[0].Equal(start2026.Add(time.Second)) || !got[1].Equal(start2026.Add(2*time.Second)) {
		t.Fatalf("Pending = %v, want the two times, earliest first", got)
	}
	c.Advance(time.Second)
	if !fired(early) || fired(late) {
		t.Fatal("Advance to the early timer's time did not fire it alone")
	}
	c.Advance(time.Second)
	select {
	case at := <-late.C():
		if !at.Equal(start2026.Add(2 * time.Second)) {
			t.Errorf("the timer fired with %v, want the clock's time", at)
		}
	default:
		t.Fatal("the late timer did not fire")
	}
	if late.Stop() {
		t.Error("Stop of a fired timer reported it armed")
	}

	if past := c.TimerAt(c.Now().Add(-time.Hour)); !fired(past) {
		t.Error("a timer in the past did not fire at once")
	}
	if at := c.TimerAt(c.Now()); !fired(at) {
		t.Error("a timer at the clock's time did not fire at once")
	}

	stopped := c.TimerAt(c.Now().Add(time.Minute))
	if !stopped.Stop() {
		t.Error("Stop of an armed timer reported it not armed")
	}
	if stopped.Stop() {
		t.Error("a second Stop reported the timer armed")
	}
	c.Advance(time.Hour)
	if fired(stopped) || len(c.Pending()) != 0 {
		t.Error("a stopped timer fired")
	}

	defer func() {
		if recover() == nil {
			t.Error("Advance by a negative duration did not panic")
		}
	}()
	c.Advance(-time.Second)
}

// Timers fire in the order of their times, not of their arming: each
// second of Advance fires the one timer due then.
func TestClockFiresInTimeOrder(t *testing.T) {
	c := threadtest.NewClock(start2026)
	var timers []thread.Timer
	for _, d := range []time.Duration{5, 1, 4, 2, 3} {
		timers = append(timers, c.TimerAt(start2026.Add(d*time.Second)))
	}
	for i := range 5 {
		c.Advance(time.Second)
		n := 0
		for _, tm := range timers {
			if fired(tm) {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("second %d: %d timers fired, want 1", i+1, n)
		}
	}
}

// Advance, TimerAt, Stop and Now are safe for concurrent use: every
// timer either fires or is stopped.
func TestClockConcurrentUse(t *testing.T) {
	c := threadtest.NewClock(start2026)
	var wg sync.WaitGroup
	var firedN, stoppedN atomic.Int32
	const each = 200
	for g := range 4 {
		wg.Go(func() {
			for i := range each {
				tm := c.TimerAt(c.Now().Add(time.Duration(i%3+1) * time.Millisecond))
				if g%2 == 0 && tm.Stop() {
					stoppedN.Add(1)
					continue
				}
				<-tm.C()
				firedN.Add(1)
			}
		})
	}
	stop := make(chan struct{})
	advanced := make(chan struct{})
	go func() {
		defer close(advanced)
		for {
			select {
			case <-stop:
				return
			default:
				c.Advance(time.Millisecond)
				runtime.Gosched()
			}
		}
	}()
	wg.Wait()
	close(stop)
	<-advanced
	if got := firedN.Load() + stoppedN.Load(); got != 4*each {
		t.Fatalf("%d timers fired or stopped, want %d", got, 4*each)
	}
}

// The kit never sleeps nor waits on the wall clock: no file of the
// package calls time.Sleep, time.After, time.AfterFunc, time.NewTimer,
// time.NewTicker or time.Tick.
func TestKitNeverSleeps(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{"time.Sleep(", "time.After(", "time.AfterFunc(", "time.NewTimer(", "time.NewTicker(", "time.Tick("} {
			if strings.Contains(string(b), bad) {
				t.Errorf("%s calls %s", f, bad)
			}
		}
	}
}

// WaitArmed returns at once for a timer pending at its time, waits for
// one armed later, and ends with its context.
func TestClockWaitArmed(t *testing.T) {
	c := threadtest.NewClock(start2026)
	at := start2026.Add(time.Minute)
	c.TimerAt(at)
	if err := c.WaitArmed(t.Context(), at); err != nil {
		t.Fatalf("WaitArmed of a pending timer: %v", err)
	}

	later := start2026.Add(time.Hour)
	armed := make(chan error, 1)
	go func() { armed <- c.WaitArmed(context.Background(), later) }()
	yield()
	select {
	case err := <-armed:
		t.Fatalf("WaitArmed returned %v before the timer was armed", err)
	default:
	}
	c.TimerAt(start2026.Add(2 * time.Hour)) // another time: no wake
	c.TimerAt(later)
	if err := <-armed; err != nil {
		t.Fatalf("WaitArmed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.WaitArmed(ctx, start2026.Add(3*time.Hour)); !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitArmed under an ended context: %v, want context.Canceled", err)
	}
}

// A model that never answers is cut off by the definition's ModelTimeout, a
// timer the wake arms while it runs: WaitArmed waits for it, Advance
// fires it, WaitIdle sees the turn end. No poll. The Storage's LeaseTTL
// is longer than the Advance, so the wake keeps its lease meanwhile.
func TestModelTimeoutArmedInAWake(t *testing.T) {
	const timeout = time.Minute
	clock := threadtest.NewClock(start2026)
	store := thread.Memory(thread.WithClock(clock), thread.LeaseTTL(5*time.Minute))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "hangs", weft.New(wefttest.Script(wefttest.Hang()), weft.Name("hangs"), quiet), thread.ModelTimeout(timeout))
	w, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	turn := send(t, start(t, store, def, "s"), "hello")
	if err := clock.WaitArmed(t.Context(), start2026.Add(timeout)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(timeout)
	threadtest.WaitIdle(t, w)
	if st, err := turn.State(t.Context()); err != nil || st != thread.TurnFailed {
		t.Fatalf("turn = %v, %v; want it failed by the model timeout", st, err)
	}
}

// An approval rule that never answers is given up on at its own bound
// (ApprovalRuleTimeout), a timer the wake arms while it runs, also under
// a WakeBudget, which reserves the bound for the batch: the call parks
// for a person to decide.
func TestApprovalRuleBoundArmedInAWake(t *testing.T) {
	const budget, toolTimeout, bound = 20 * time.Second, 5 * time.Second, 8 * time.Second // the bound under 0.9 × the default LeaseTTL (see WaitArmed)
	clock := threadtest.NewClock(start2026)
	store := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = store.Close() })
	asked := make(chan struct{}, 1)
	rule := weft.ApprovalRule(func(ctx context.Context, _ weft.ToolCallPart) weft.Verdict {
		asked <- struct{}{}
		<-ctx.Done()
		return weft.AutoApprove() // too late: dropped
	})
	deploy := weft.Tool("deploy", "Deploy.", func(context.Context, struct{}) (string, error) { return "ok", nil }, rule,
		weft.Timeout(toolTimeout), weft.ApprovalRuleTimeout(bound))
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "deploy", ID: "call_1", Args: `{}`}))
	def := define(t, "a", weft.New(model, deploy, weft.Name("a")), thread.ModelTimeout(time.Second))
	w, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w, thread.WakeBudget(budget))
	s := start(t, store, def, "s")
	turn := send(t, s, "deploy")
	<-asked // the model answered; the rule holds the wake
	if err := clock.WaitArmed(t.Context(), start2026.Add(bound)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(bound)
	threadtest.WaitIdle(t, w)
	if st, err := turn.State(t.Context()); err != nil || st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, %v; want the call parked once the rule's bound passed", st, err)
	}
	if pend, err := s.ToolApprovals(t.Context()); err != nil || len(pend) != 1 {
		t.Fatalf("Pending = %v, %v; want the parked call", pend, err)
	}
}

// A reader on a second Storage (a front end built with ExternalWorkers)
// sees the Worker's writes by a poll on the Storage clock, so under the
// kit's Clock it returns once the clock moves: after WaitIdle,
// Advance(time.Second) lets its WaitApplied (or Wait, or Events)
// return. Or answer without WaitApplied, WaitIdle, then repeat the verb
// with WaitApplied: the retry returns at once. docs/testing-your-agent.md
// gives both recipes.
func TestASecondStorageReadsByThePollOnTheClock(t *testing.T) {
	ctx := t.Context()
	deploy := weft.Tool("deploy", "Deploy the service.", func(context.Context, struct {
		Env string `json:"env"`
	}) (string, error) {
		return "deployed", nil
	}, weft.RequireApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "deploy", ID: "call_1", Args: `{"env":"prod"}`}),
		wefttest.Say("deployed to prod"),
		wefttest.ToolCalls(wefttest.Call{Name: "deploy", ID: "call_2", Args: `{"env":"eu"}`}),
		wefttest.Say("deployed to eu"),
	)
	def := define(t, "deployer", weft.New(model, deploy, weft.Name("deployer"), quiet))
	clock := threadtest.NewClock(start2026)
	path := filepath.Join(t.TempDir(), "sessions.db")
	back, err := thread.SQLite(path, thread.WithClock(clock), thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = back.Close() })
	front, err := thread.SQLite(path, thread.WithClock(clock), thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = front.Close() })
	w := run(t, back, def)

	s := start(t, front, def, "t1")
	pending := func(turn *thread.Turn) thread.ToolApproval {
		t.Helper()
		threadtest.WaitIdle(t, w)
		res, err := turn.Wait(ctx) // at rest before it started: returns at once
		if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
			t.Fatalf("Wait = %v, %v, %d approvals; want one approval open", res.State, err, len(res.ToolApprovals))
		}
		return res.ToolApprovals[0]
	}

	// WaitApplied parked on the front end; WaitIdle, then one Advance.
	turn := send(t, s, "deploy to prod")
	a := pending(turn)
	clock.Advance(time.Second) // past the Worker's sweep after its wake
	threadtest.WaitIdle(t, w)  // and its Run took that sweep: no timer of its is armed until the clock moves
	poll := clock.Now().Add(100 * time.Millisecond)
	if slices.Contains(clock.Pending(), poll) {
		t.Fatalf("a timer is armed at %v before the reader starts: the poll's WaitArmed would not tell it", poll)
	}
	done := make(chan error, 1)
	go func() { done <- front.ToolApproval(a.ID).Approve(ctx, thread.WaitApplied()) }()
	if err := clock.WaitArmed(ctx, poll); err != nil {
		t.Fatal(err) // the answer is offered and its WaitApplied parked on its poll
	}
	threadtest.WaitIdle(t, w) // the Worker applied it; the front end has not read it yet
	select {
	case err := <-done:
		t.Fatalf("WaitApplied returned %v before the clock moved", err)
	default:
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatalf("WaitApplied = %v", err)
	}
	if got := answered(t, turn); got != "deployed to prod" {
		t.Errorf("the turn answered %q", got)
	}

	// Answer without WaitApplied, WaitIdle, then the same verb with
	// WaitApplied: a retry, which returns at once.
	turn = send(t, s, "deploy to eu")
	a = pending(turn)
	h := front.ToolApproval(a.ID)
	if err := h.Approve(ctx); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, w)
	if err := h.Approve(ctx, thread.WaitApplied()); err != nil {
		t.Fatalf("the retry with WaitApplied = %v", err)
	}
	if got := answered(t, turn); got != "deployed to eu" {
		t.Errorf("the turn answered %q", got)
	}
}

// holdingStore is a store whose first Stat after a decision row is
// offered waits for release, having signalled held: the Stat a reader
// that follows the answer (WaitApplied) reads first.
type holdingStore struct {
	journal.Store
	mu      sync.Mutex
	armed   bool
	held    chan struct{}
	release chan struct{}
}

func (h *holdingStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	r, err := h.Store.Offer(ctx, k, m)
	if err == nil && m.Kind == "decision" {
		h.mu.Lock()
		h.armed = true
		h.mu.Unlock()
	}
	return r, err
}

func (h *holdingStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	h.mu.Lock()
	hold := h.armed
	h.armed = false
	h.mu.Unlock()
	if hold {
		close(h.held)
		<-h.release
	}
	return h.Store.Stat(ctx, k)
}

// A reader on a second Storage arms its poll when it parks, after its
// first read found nothing: while that read is in flight no poll is
// armed, so the clock's WaitArmed for the poll (the recipe
// TestASecondStorageReadsByThePollOnTheClock follows) returns only once
// the reader has read, and a wake applying the answer after it is seen
// by the poll alone, when the clock moves.
func TestAReaderArmsItsPollWhenItParks(t *testing.T) {
	ctx := t.Context()
	deploy := weft.Tool("deploy", "Deploy the service.", func(context.Context, struct {
		Env string `json:"env"`
	}) (string, error) {
		return "deployed", nil
	}, weft.RequireApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "deploy", ID: "call_1", Args: `{"env":"prod"}`}),
		wefttest.Say("deployed to prod"),
	)
	def := define(t, "deployer", weft.New(model, deploy, weft.Name("deployer"), quiet))
	clock := threadtest.NewClock(start2026)
	path := filepath.Join(t.TempDir(), "sessions.db")
	back, err := thread.SQLite(path, thread.WithClock(clock), thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = back.Close() })
	js, err := sqlitestore.Open(path, clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.Close() })
	hs := &holdingStore{Store: js, held: make(chan struct{}), release: make(chan struct{})}
	front, err := thread.NewStorage(hs, thread.WithClock(clock), thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = front.Close() })
	w := run(t, back, def)

	turn := send(t, start(t, front, def, "t1"), "deploy to prod")
	threadtest.WaitIdle(t, w)
	res, err := turn.Wait(ctx)
	if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
		t.Fatalf("Wait = %v, %v; want one approval open", res.State, err)
	}
	clock.Advance(time.Second) // past the Worker's sweep after its wake
	threadtest.WaitIdle(t, w)  // and its Run took that sweep: no timer of its is armed until the clock moves
	poll := clock.Now().Add(100 * time.Millisecond)
	if slices.Contains(clock.Pending(), poll) {
		t.Fatalf("a timer is armed at %v before the reader starts: the poll's WaitArmed would not tell it", poll)
	}
	done := make(chan error, 1)
	go func() { done <- front.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx, thread.WaitApplied()) }()
	<-hs.held // the reader's first read is in flight
	early := slices.Contains(clock.Pending(), poll)
	close(hs.release) // before any failure: Close waits for the Stat
	if early {
		t.Fatalf("the reader's poll was armed (%v) before its first read", poll)
	}
	if err := clock.WaitArmed(ctx, poll); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, w)
	select {
	case err := <-done:
		t.Fatalf("WaitApplied returned %v before the clock moved", err)
	default:
	}
	clock.Advance(time.Second)
	if err := <-done; err != nil {
		t.Fatalf("WaitApplied = %v", err)
	}
}

// WaitListening returns once a reader of the turn's events is attached:
// the read started before the Worker ran the turn gets the model's
// deltas live (Seq 0), which only an attached reader receives.
func TestWaitListeningAttachesTheReader(t *testing.T) {
	clock := threadtest.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = store.Close() })
	def := define(t, "talker", weft.New(wefttest.Script(wefttest.Say("hello there")), weft.Name("talker")))
	w, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	s := start(t, store, def, "t1")
	turn := send(t, s, "hi")
	live := make(chan int, 1)
	go func() {
		n := 0
		for ev, err := range turn.Events(t.Context()) {
			if err != nil {
				break
			}
			if _, ok := ev.Event.(weft.TextDelta); ok && ev.Seq == 0 {
				n++
			}
		}
		live <- n
	}()
	threadtest.WaitListening(t, turn)
	threadtest.RunWorker(t, w)
	threadtest.WaitIdle(t, w)
	if n := <-live; n == 0 {
		t.Fatal("the reader attached before the turn ran got no live delta")
	}
}

// The crash recipe of docs/testing-your-agent.md: a Storage closed while
// its wake's tool calls run is the process dying mid-call; a Worker on
// the file opened again, once the dead wake's lease has passed, recovers
// each call by its replay class.
func TestCrashMidCallRecoversByClass(t *testing.T) {
	ctx := t.Context()
	clock := threadtest.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	path := filepath.Join(t.TempDir(), "s.db")
	open := func() *thread.Storage {
		st, err := thread.SQLite(path, thread.WithClock(clock), thread.InsecureDerivedKeys())
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	var mu sync.Mutex
	runs := map[string][]string{} // tool → the idempotency key of each run
	started, release := make(chan struct{}, 4), make(chan struct{})
	tool := func(name string, opts ...weft.ToolOption) *weft.ToolDef {
		return weft.Tool(name, "A call with an effect.", func(ctx context.Context, _ struct{}) (string, error) {
			call, _ := weft.CallFromContext(ctx)
			mu.Lock()
			runs[name] = append(runs[name], call.IdempotencyKey)
			first := len(runs[name]) == 1
			mu.Unlock()
			if first {
				started <- struct{}{}
				<-release // the process dies here
			}
			return name + " ok", nil
		}, weft.NoApproval()).With(opts...)
	}
	model := wefttest.Script(wefttest.ToolCalls(
		wefttest.Call{Name: "safe", ID: "c1"}, wefttest.Call{Name: "keyed", ID: "c2"},
		wefttest.Call{Name: "plain", ID: "c3"}, wefttest.Call{Name: "checked", ID: "c4"}),
		wefttest.Say("done"))
	def := define(t, "payer", weft.New(model, weft.Name("payer"),
		tool("safe", weft.Idempotent()), tool("keyed", weft.IdempotentByKey()), tool("plain"),
		tool("checked", weft.Reconcile(func(context.Context, string) (bool, string, error) {
			return true, "checked: found in the ledger", nil
		}))))

	st1 := open()
	w1, err := thread.NewWorker(st1, def)
	if err != nil {
		t.Fatal(err)
	}
	s := start(t, st1, def, "t1")
	turn := send(t, s, "pay")
	woke := make(chan error, 1)
	go func() { _, err := w1.Wake(ctx, s.Key()); woke <- err }()
	for range 4 {
		<-started
	}
	if err := st1.Close(); err != nil { // the crash: nothing the wake writes from here lands
		t.Fatal(err)
	}
	close(release)
	if err := <-woke; !errors.Is(err, thread.ErrClosed) {
		t.Fatalf("the cut-off wake returned %v, want ErrClosed", err)
	}

	st2 := open() // the restarted process
	t.Cleanup(func() { _ = st2.Close() })
	w2, err := thread.NewWorker(st2, def)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w2)
	clock.Advance(thread.DefaultLeaseTTL) // the dead wake's lease ends
	threadtest.WaitIdle(t, w2)
	if got := answered(t, st2.Session(s.Key()).Turn(turn.ID())); got != "done" {
		t.Fatalf("the recovered turn answered %q", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(runs["safe"]) != 2 || len(runs["keyed"]) != 2 || runs["keyed"][0] != runs["keyed"][1] || len(runs["plain"]) != 1 || len(runs["checked"]) != 1 {
		t.Fatalf("runs %v: want safe and keyed (same key) run again, plain and checked not", runs)
	}
	reqs := model.Requests()
	results := map[string]string{}
	for _, m := range reqs[len(reqs)-1].Messages {
		for _, p := range m.Content {
			if r, ok := p.(weft.ToolResultPart); ok {
				results[r.CallID] = r.Content
			}
		}
	}
	if results["c1"] != "safe ok" || results["c2"] != "keyed ok" || !strings.HasPrefix(results["c3"], "OUTCOME_UNKNOWN:") || results["c4"] != "checked: found in the ledger" {
		t.Fatalf("the model read %q", results)
	}
}
