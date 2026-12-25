package thread_test

import (
	"context"
	"errors"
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

// twoProcesses returns one store on the clock and two Storages over it:
// two processes sharing the store.
func twoProcesses(t *testing.T, clock *threadtest.Clock, opts ...thread.StorageOption) (js journal.Store, a, b *thread.Storage) {
	t.Helper()
	js = memstore.New(clock.Now)
	opts = append([]thread.StorageOption{thread.WithClock(clock)}, opts...)
	return js, over(t, js, opts...), over(t, js, opts...)
}

// requestLog collects the approvals OnApproval was told of.
type requestLog struct {
	mu  sync.Mutex
	got []thread.ToolApproval
}

func (l *requestLog) add(_ context.Context, r thread.ToolApproval) {
	l.mu.Lock()
	l.got = append(l.got, r)
	l.mu.Unlock()
}

func (l *requestLog) calls() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.got))
	for i, r := range l.got {
		out[i] = r.Call.ID
	}
	return out
}

// supportTools are a lookup and a refund that needs an approval, each
// logging its runs.
func supportTools(looked, refunded *runs) []core.Option {
	return []core.Option{effect("lookup", looked, nil), effect("refund", refunded, nil, core.RequireApproval())}
}

// supportScript looks up, asks to refund, then answers.
func supportScript() core.Model {
	return wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c2"}),
		wefttest.Say("refunded"),
	)
}

// A session process A started, with no Worker, runs to its answer in
// process B, through Wake and through Run on a fake clock: a tool call,
// an approval park told once (OnApproval, in B), a decision process A
// writes, and the answer.
func TestWorkerRunsASessionOfAnotherProcess(t *testing.T) {
	for _, via := range []string{"wake", "run"} {
		t.Run(via, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			clock := newFakeClock()
			var told requestLog
			js, a, _ := twoProcesses(t, clock)
			b := over(t, js, thread.WithClock(clock), thread.OnApproval(told.add))
			var looked, refunded runs
			s := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), append(supportTools(&looked, &refunded), core.Name("support"))...))
			turn, err := s.Send(ctx, core.User("refund order 7"))
			if err != nil {
				t.Fatal(err)
			}
			worker := mustWorker(t, b, mustDefine(t, core.New(supportScript(), append(supportTools(&looked, &refunded), core.Name("support"))...)))
			advance := func() {
				t.Helper()
				if via == "wake" {
					due, err := worker.Due(ctx)
					if err != nil || len(due) != 1 || due[0] != s.Key() {
						t.Fatalf("Due = %v, %v; want the session", due, err)
					}
					if again, err := worker.Wake(ctx, s.Key()); err != nil || again {
						t.Fatalf("Wake = %v, %v", again, err)
					}
					return
				}
				// Run's sweep, a second on: a wake that found nothing
				// rests its session that long.
				clock.Advance(time.Second)
				if err := thread.SweepWorker(ctx, worker); err != nil {
					t.Fatal(err)
				}
				if err := thread.WorkerQuiet(ctx, worker); err != nil {
					t.Fatal(err)
				}
			}
			if via == "run" {
				wait := thread.RunWorker(ctx, worker)
				defer func() {
					cancel()
					if err := wait(); err != nil {
						t.Errorf("Run = %v", err)
					}
				}()
			}
			advance()
			if st := stateNow(turn); st != thread.TurnAwaitingApproval || looked.n() != 1 || refunded.n() != 0 {
				t.Fatalf("after the first wake: %v, lookup ran %d, refund ran %d; want parked after one lookup", st, looked.n(), refunded.n())
			}
			if got := told.calls(); len(got) != 1 || got[0] != "c2" {
				t.Fatalf("OnApproval told %v, want c2 once", got)
			}
			if _, err := worker.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
			if got := told.calls(); len(got) != 1 {
				t.Fatalf("a wake that changed no approval told OnApproval again: %v", got)
			}
			decide(t, ctx, s, approveCall("c2"))
			advance()
			if st := stateNow(turn); st != thread.TurnAnswered || refunded.n() != 1 {
				t.Fatalf("after the decision: %v, refund ran %d; want answered after one refund", st, refunded.n())
			}
			if got := contextTexts(s); got[len(got)-1] != "refunded" {
				t.Fatalf("Context = %v", got)
			}
		})
	}
}

// A wake whose process crashes mid-turn leaves the session to the next:
// once the dead process's lease lapses, another process's Worker finds
// the session through Due and runs the turn to its answer.
func TestWorkerRecoversACrashedWake(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
	s := w.create(w.proc(), core.New(wefttest.Script(), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	var asked atomic.Int32
	p := w.proc()
	dying := mustWorker(t, p.st, mustDefine(t, crashingAgent(p, &asked)))
	if _, err := dying.Wake(ctx, s.Key()); err == nil || !p.crashed() || errors.Is(err, thread.ErrNotServable) {
		t.Fatalf("the crashing wake = %v (crashed %v), want a transient error", err, p.crashed())
	}
	next := mustWorker(t, w.proc().st, mustDefine(t, core.New(wefttest.Script(wefttest.Say("recovered")), core.Name("test-agent"))))
	if due, err := next.Due(ctx); err != nil || len(due) != 0 {
		t.Fatalf("Due under the dead process's live lease = %v, %v; want none", due, err)
	}
	w.lapse()
	due, err := next.Due(ctx)
	if err != nil || len(due) != 1 || due[0] != s.Key() {
		t.Fatalf("Due once the lease lapsed = %v, %v", due, err)
	}
	if _, err := next.Wake(ctx, due[0]); err != nil {
		t.Fatal(err)
	}
	if st := stateNow(turn); st != thread.TurnAnswered || asked.Load() != 1 {
		t.Fatalf("turn %v, the crashing model asked %d times; want answered after one crash", st, asked.Load())
	}
}

// A child session runs under the definition its header names, resolved
// through the Worker's definitions (the tree): a Worker serving the
// parent, whose subagent's definition is the researcher, runs the
// parent's turn, the child and the parent's answer; one serving neither
// refuses the child.
func TestWorkerRunsAChildByItsDefinition(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	researcher := mustDefineAs(t, "researcher", core.New(wefttest.Script(wefttest.Say("shipped monday"))))
	research := thread.Subagent("research", "delegates research", researcher, thread.ToolPolicy(core.NoApproval()))
	parentAgent := func(m core.Model) *core.Agent { return core.New(m, core.Name("support")) }
	s := mustCreateManual(t, ctx, a, parentAgent(wefttest.Script()), research)
	turn, err := s.Send(ctx, core.User("when did it ship?"))
	if err != nil {
		t.Fatal(err)
	}
	support := mustDefine(t, parentAgent(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "d1", Args: `{"prompt":"ship date of order 7"}`}),
		wefttest.Say("it shipped monday"),
	)), research)
	worker := mustWorker(t, b, support)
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
	if st := stateNow(turn); st != thread.TurnAnswered {
		t.Fatalf("the parent's turn = %v, want answered", st)
	}
	kids := childrenOf(t, context.Background(), s)
	if len(kids) != 1 {
		t.Fatalf("Children = %v", kids)
	}
	if got := contextTexts(s); got[len(got)-1] != "it shipped monday" || !strings.Contains(toolResultText(s), "shipped monday") {
		t.Fatalf("Context = %v, tool results %q", got, toolResultText(s))
	}
	child := thread.SessionKey{Namespace: s.Key().Namespace, ID: kids[0]}
	unrelated := mustWorker(t, b, mustDefineAs(t, "billing", core.New(wefttest.Script())))
	if _, err := unrelated.Wake(context.Background(), child); !errors.Is(err, thread.ErrUnknownDefinition) || !errors.Is(err, thread.ErrNotServable) {
		t.Fatalf("a Worker serving neither the parent nor the researcher wakes the child: %v, want ErrUnknownDefinition", err)
	}
}

// toolResultText is the text of every tool result s's model reads.
func toolResultText(s *thread.Session) string {
	var b strings.Builder
	for _, r := range resultParts(messagesOf(s)) {
		b.WriteString(r.Content)
	}
	return b.String()
}

// modelGate is a model hook that blocks each call until the test releases
// one, or the call's context ends: it counts the calls and the most
// that ran at once.
type modelGate struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int32
	active  atomic.Int32
	peak    atomic.Int32
}

func newModelGate() *modelGate {
	return &modelGate{started: make(chan struct{}, 64), release: make(chan struct{})}
}

func (g *modelGate) fn(ctx context.Context) {
	g.calls.Add(1)
	n := g.active.Add(1)
	for {
		p := g.peak.Load()
		if n <= p || g.peak.CompareAndSwap(p, n) {
			break
		}
	}
	g.started <- struct{}{}
	select {
	case <-g.release:
	case <-ctx.Done():
	}
	g.active.Add(-1)
}

// A queue may deliver a key twice, at once or later: two Workers of two
// processes waking one key at the same moment run the model once, the
// second acknowledging (nil, not again) while the first holds the lease;
// a delivery after the turn ended is acknowledged too. A key never
// delivered is listed by Due.
func TestWorkerQueueSafety(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	js, a, b := twoProcesses(t, clock)
	b2 := over(t, js, thread.WithClock(clock))
	starter := core.New(wefttest.Script(), core.Name("test-agent")) // starts the sessions; the Workers run them
	s := mustCreateManual(t, ctx, a, starter)
	lost := mustCreateManual(t, ctx, a, starter)
	turn, err := s.Send(ctx, core.User("once"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lost.Send(ctx, core.User("never pushed")); err != nil {
		t.Fatal(err)
	}
	g := newModelGate()
	def := mustDefine(t, core.New(spyModel{Model: wefttest.Script(wefttest.Say("done")), fn: g.fn}, core.Name("test-agent")))
	first, second := mustWorker(t, b, def), mustWorker(t, b2, def)
	done := make(chan error, 1)
	go func() {
		_, err := first.Wake(ctx, s.Key())
		done <- err
	}()
	<-g.started
	if again, err := second.Wake(ctx, s.Key()); err != nil || again {
		t.Fatalf("the second delivery while the first runs = %v, %v; want an acknowledgement", again, err)
	}
	g.release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if again, err := second.Wake(ctx, s.Key()); err != nil || again {
		t.Fatalf("a delivery after the turn ended = %v, %v; want an acknowledgement", again, err)
	}
	if n := g.calls.Load(); n != 1 || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("the model was asked %d times, turn %v; want once, answered", n, stateNow(turn))
	}
	due, err := second.Due(ctx)
	if err != nil || len(due) != 1 || due[0] != lost.Key() {
		t.Fatalf("Due = %v, %v; want the session whose key was never pushed", due, err)
	}
}

// again is true only when a WakeBudget ran out with work left: the first
// wake fits one model step and its tool call, not the second step, and
// says again; the next wake finishes the turn and does not.
func TestWorkerWakeAgain(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	s := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	var looked runs
	slow := spyModel{Model: wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("done")),
		fn: func(context.Context) { clock.Advance(5 * time.Second) }}
	worker := mustWorker(t, b, mustDefine(t, core.New(slow, effect("lookup", &looked, nil, core.Timeout(time.Second)), core.Name("test-agent")), thread.ModelTimeout(6*time.Second)))
	budget := []thread.WakeOption{thread.WakeBudget(10 * time.Second)}
	again, err := worker.Wake(ctx, s.Key(), budget...)
	if err != nil || !again || looked.n() != 1 || stateNow(turn) == thread.TurnAnswered {
		t.Fatalf("the first wake = %v, %v (lookup ran %d, turn %v); want again after the lookup", again, err, looked.n(), stateNow(turn))
	}
	if due, err := worker.Due(ctx); err != nil || len(due) != 1 {
		t.Fatalf("Due after a wake with work left = %v, %v; want the session", due, err)
	}
	again, err = worker.Wake(ctx, s.Key(), budget...)
	if err != nil || again || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("the second wake = %v, %v (turn %v); want done, not again", again, err, stateNow(turn))
	}
}

// lateClaims is a store whose claims each take took on clock.
type lateClaims struct {
	journal.Store
	clock  *threadtest.Clock
	took   *atomic.Int64
	claims *atomic.Int64
}

func (s lateClaims) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	s.claims.Add(1)
	s.clock.Advance(time.Duration(s.took.Load()))
	return s.Store.Claim(ctx, k, holder, ttl, r)
}

// lateSession is a session with a message to run, over a store of
// lateClaims, and a Worker whose definition fits a WakeBudget of 10 s
// with 4 s to spare.
func lateSession(t *testing.T, ctx context.Context) (lateClaims, *thread.Worker, *thread.Session, *thread.Turn) {
	t.Helper()
	clock := newFakeClock()
	js := lateClaims{Store: memstore.New(clock.Now), clock: clock, took: new(atomic.Int64), claims: new(atomic.Int64)}
	st := over(t, js, thread.WithClock(clock))
	agent := core.New(repeatSay("done"), core.Name("test-agent"))
	worker := mustWorker(t, st, mustDefine(t, agent, thread.ModelTimeout(6*time.Second)))
	s := mustCreateManual(t, ctx, st, agent)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	return js, worker, s, turn
}

// A wake whose claim was slow has no time for a step the budget fits: it
// says again, not that the session cannot be served, and the next wake
// answers.
func TestWakeWithASlowClaimIsServable(t *testing.T) {
	ctx := context.Background()
	js, worker, s, turn := lateSession(t, ctx)
	js.took.Store(int64(5 * time.Second))
	for i := range 3 { // the first starts the turn, the others write nothing
		if again, err := worker.Wake(ctx, s.Key(), thread.WakeBudget(10*time.Second)); err != nil || !again {
			t.Fatalf("slow wake %d = %v, %v; want again", i+1, again, err)
		}
	}
	js.took.Store(0)
	if again, err := worker.Wake(ctx, s.Key(), thread.WakeBudget(10*time.Second)); err != nil || again || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("the next wake = %v, %v (turn %v); want the answer", again, err, stateNow(turn))
	}
}

// Run does not spin on a session whose claims are slow each time: it
// rests the key after a wake that had no time for a step, and serves it
// once a claim is quick, with nothing sent to it.
func TestRunRestsASessionWhoseClaimsAreSlow(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	js, worker, _, turn := lateSession(t, ctx)
	js.took.Store(int64(5 * time.Second))
	wait := thread.RunWorker(ctx, worker, thread.WakeBudget(10*time.Second))
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	quiet := func() {
		t.Helper()
		qctx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		if err := thread.WorkerQuiet(qctx, worker); err != nil {
			t.Fatalf("the Run does not come to rest: %v after %d claims", err, js.claims.Load())
		}
	}
	quiet()
	if n, _ := thread.WorkerKeys(worker); n != 1 {
		t.Fatalf("%d keys rest, want the session", n)
	}
	js.took.Store(0)
	js.clock.Advance(time.Second)
	if err := thread.SweepWorker(ctx, worker); err != nil {
		t.Fatal(err)
	}
	quiet()
	if got := stateNow(turn); got != thread.TurnAnswered {
		t.Fatalf("the turn is %v after a quick claim, want answered", got)
	}
}

// claimCounter counts the claims and listings a store is asked for (a
// header read is a listing).
type claimCounter struct {
	journal.Store
	claims, lists atomic.Int32
}

func (c *claimCounter) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	c.claims.Add(1)
	return c.Store.Claim(ctx, k, holder, ttl, r)
}

func (c *claimCounter) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	c.lists.Add(1)
	return c.Store.List(ctx, q)
}

// A session this Worker cannot serve is refused before any claim with
// an error matching both its member and ErrNotServable: a definition
// name it does not serve, a header that requires signed decisions on a
// Storage with no approver keys. A definition serves the sessions of its
// aliases. Due keeps nothing, so a refused key stays listed (its host
// keeps it out of its queue), and Run never wakes it again.
func TestWorkerNotServable(t *testing.T) {
	ctx := context.Background()
	t.Run("unknown definition", func(t *testing.T) {
		clock := newFakeClock()
		_, a, b := twoProcesses(t, clock)
		s := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), core.Name("support")))
		if _, err := s.Send(ctx, core.User("hi")); err != nil {
			t.Fatal(err)
		}
		worker := mustWorker(t, b, mustDefine(t, core.New(wefttest.Script(), core.Name("billing"))))
		if due, err := worker.Due(ctx); err != nil || len(due) != 1 {
			t.Fatalf("Due before the refusal = %v, %v", due, err)
		}
		_, err := worker.Wake(ctx, s.Key())
		if !errors.Is(err, thread.ErrUnknownDefinition) || !errors.Is(err, thread.ErrNotServable) || !strings.Contains(err.Error(), `"support"`) {
			t.Fatalf("Wake = %v, want ErrUnknownDefinition naming support", err)
		}
		if due, err := worker.Due(ctx); err != nil || len(due) != 1 {
			t.Fatalf("Due after the refusal = %v, %v; want the key still listed: a Worker woken key by key keeps nothing", due, err)
		}
	})
	t.Run("alias", func(t *testing.T) {
		clock := newFakeClock()
		_, a, b := twoProcesses(t, clock)
		s := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), core.Name("support")))
		turn, err := s.Send(ctx, core.User("hi"))
		if err != nil {
			t.Fatal(err)
		}
		renamed, err := thread.Define("support-v2", core.New(wefttest.Script(wefttest.Say("hello")), core.Name("support-v2")), thread.Aliases("support"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mustWorker(t, b, renamed).Wake(ctx, s.Key()); err != nil || stateNow(turn) != thread.TurnAnswered {
			t.Fatalf("Wake by alias = %v, turn %v", err, stateNow(turn))
		}
	})
	t.Run("signed decisions without approver keys", func(t *testing.T) {
		clock := newFakeClock()
		js, a, b := twoProcesses(t, clock)
		s := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), core.Name("test-agent")), thread.RequireSignedDecisions())
		turn, err := s.Send(ctx, core.User("hi"))
		if err != nil {
			t.Fatal(err)
		}
		def := mustDefine(t, core.New(wefttest.Script(wefttest.Say("signed only")), core.Name("test-agent")))
		_, err = mustWorker(t, b, def).Wake(ctx, s.Key())
		if !errors.Is(err, thread.ErrNoKeyring) || !errors.Is(err, thread.ErrNotServable) {
			t.Fatalf("Wake without approver keys = %v, want ErrNoKeyring", err)
		}
		keyed := over(t, js, thread.WithClock(clock), thread.ApproverKeys(testRing(t)))
		if _, err := mustWorker(t, keyed, def).Wake(ctx, s.Key()); err != nil || stateNow(turn) != thread.TurnAnswered {
			t.Fatalf("Wake with approver keys = %v, turn %v", err, stateNow(turn))
		}
	})
	t.Run("run does not spin", func(t *testing.T) {
		clock := newFakeClock()
		js := &claimCounter{Store: memstore.New(clock.Now)}
		st := over(t, js, thread.WithClock(clock))
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("support")))
		worker := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("billing"))))
		rctx, cancel := context.WithCancel(ctx)
		wait := thread.RunWorker(rctx, worker)
		if _, err := s.Send(ctx, core.User("hi")); err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
		lists := js.lists.Load()
		round := func() {
			t.Helper()
			if _, err := s.Send(ctx, core.User("again")); err != nil {
				t.Fatal(err)
			}
			if err := thread.SweepWorker(ctx, worker); err != nil {
				t.Fatal(err)
			}
			if err := thread.WorkerQuiet(ctx, worker); err != nil {
				t.Fatal(err)
			}
		}
		for range 5 { // within the lease TTL of the refusal
			clock.Advance(thread.DefaultLeaseTTL / 6)
			round()
		}
		if n := js.lists.Load() - lists; n != 0 {
			t.Fatalf("Run read the refused session's header %d more times within a lease TTL of refusing it", n)
		}
		clock.Advance(thread.DefaultLeaseTTL / 6)
		round()
		round()
		cancel()
		if err := wait(); err != nil {
			t.Fatal(err)
		}
		if n := js.claims.Load(); n != 0 {
			t.Fatalf("Run claimed a session it cannot serve %d times", n)
		}
		if n := js.lists.Load() - lists; n != 1 {
			t.Fatalf("Run read the refused session's header %d times once its refusal was a lease TTL old, want once", n)
		}
	})
}

// workerGoroutines counts the goroutines running a Worker's Run or one
// of its wakes. Run returns once each of them has done its last work; a
// goroutine may still be returning then, so it counts again, yielding,
// while any is left, up to a bound.
func workerGoroutines() int {
	n := 0
	for range 10_000 {
		if n = countWorkerGoroutines(); n == 0 {
			return 0
		}
		runtime.Gosched()
	}
	return n
}

func countWorkerGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			s := string(buf[:n])
			return strings.Count(s, "thread.(*workerRun)") + strings.Count(s, "thread.(*Worker).wake(")
		}
		buf = make([]byte, 2*len(buf))
	}
}

// waitTimer waits until clock has a timer armed at at (WaitArmed),
// failing the test when none is within a minute.
func waitTimer(t *testing.T, clock *threadtest.Clock, at time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if err := clock.WaitArmed(ctx, at); err != nil {
		t.Fatalf("no timer armed at %v: %v", at, err)
	}
}

// Run starts at most Concurrency wakes at once; the sessions beyond wait
// for a slot and all run to their answers.
func TestWorkerRunConcurrency(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st := thread.Memory(thread.WithClock(newFakeClock()))
	g := newModelGate()
	worker := mustWorker(t, st, mustDefine(t, core.New(spyModel{Model: repeatSay("done"), fn: g.fn}, core.Name("test-agent"))))
	wait := thread.RunWorker(ctx, worker, thread.Concurrency(2))
	var turns []*thread.Turn
	starter := core.New(wefttest.Script(), core.Name("test-agent")) // starts the sessions; the Worker runs them
	for range 4 {
		s := mustCreateManual(t, ctx, st, starter)
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		turns = append(turns, turn)
	}
	<-g.started
	<-g.started
	for range 4 {
		g.release <- struct{}{}
	}
	if err := thread.WorkerQuiet(ctx, worker); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := wait(); err != nil {
		t.Fatal(err)
	}
	if p := g.peak.Load(); p != 2 {
		t.Fatalf("peak wakes at once = %d, want the bound 2", p)
	}
	for i, turn := range turns {
		if st := stateNow(turn); st != thread.TurnAnswered {
			t.Errorf("turn %d = %v, want answered", i, st)
		}
	}
	if n := workerGoroutines(); n != 0 {
		t.Fatalf("%d goroutines of the Worker after Run returned", n)
	}
	if _, err := thread.NewWorker(st, mustDefine(t, core.New(wefttest.Script(), core.Name("x")))); err != nil {
		t.Fatal(err)
	}
	if err := worker.Run(context.Background(), thread.Concurrency(-1)); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("Run with Concurrency(-1) = %v, want ErrBadInput", err)
	}
}

// repeatSay is a model that answers text to every call.
func repeatSay(text string) core.Model {
	var turns []wefttest.Step
	for range 16 {
		turns = append(turns, wefttest.Say(text))
	}
	return wefttest.Script(turns...)
}

// When Run's context ends it starts nothing more and lets the running
// wake finish within ShutdownGrace; past the grace, on the Storage's
// clock, it cancels the wake and returns. Either way no goroutine of
// the Worker is left.
func TestWorkerRunShutdownGrace(t *testing.T) {
	for _, finish := range []string{"within the grace", "past the grace"} {
		t.Run(finish, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			clock := newFakeClock()
			st := thread.Memory(thread.WithClock(clock), thread.LeaseTTL(time.Hour))
			g := newModelGate()
			worker := mustWorker(t, st, mustDefine(t, core.New(spyModel{Model: repeatSay("done"), fn: g.fn}, core.Name("test-agent"))))
			wait := thread.RunWorker(ctx, worker, thread.ShutdownGrace(time.Minute))
			s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
			turn, err := s.Send(ctx, core.User("go"))
			if err != nil {
				t.Fatal(err)
			}
			<-g.started
			returned := make(chan error, 1)
			go func() { returned <- wait() }()
			cancel()
			waitTimer(t, clock, clock.Now().Add(time.Minute))
			select {
			case err := <-returned:
				t.Fatalf("Run returned (%v) while its wake ran within the grace", err)
			default:
			}
			if finish == "within the grace" {
				g.release <- struct{}{}
			} else {
				clock.Advance(time.Minute)
			}
			if err := <-returned; err != nil {
				t.Fatalf("Run = %v, want nil", err)
			}
			want := thread.TurnAnswered
			if finish == "past the grace" {
				want = thread.TurnRunning
			}
			if got := stateNow(turn); got != want {
				t.Fatalf("turn = %v, want %v", got, want)
			}
			if n := workerGoroutines(); n != 0 {
				t.Fatalf("%d goroutines of the Worker after Run returned", n)
			}
		})
	}
}

// Run's WakeOptions apply to each wake: Run refuses up front a
// WakeBudget that a definition it serves (a subagent's included) has no
// ModelTimeout for, or one longer than the budget, which would make
// every session of it not servable; the definition's ModelTimeout ends
// a model call that outlives it.
func TestWorkerRunWakeOptions(t *testing.T) {
	t.Run("budget", func(t *testing.T) {
		st := thread.Memory(thread.WithClock(newFakeClock()))
		say := func() *core.Agent { return core.New(wefttest.Script(wefttest.Say("done")), core.Name("test-agent")) }
		for name, def := range map[string]*thread.Definition{
			"none":          mustDefine(t, say()),
			"too long":      mustDefine(t, say(), thread.ModelTimeout(2*time.Minute)),
			"subagent none": mustDefineAs(t, "parent", say(), thread.ModelTimeout(time.Minute), thread.Subagent("h", "a subagent", mustDefineAs(t, "child", say()), thread.ToolPolicy(core.NoApproval()))),
		} {
			w := mustWorker(t, st, def)
			err := w.Run(context.Background(), thread.WakeBudget(time.Minute))
			if !errors.Is(err, thread.ErrBadInput) || !errors.Is(err, thread.ErrWakeBudgetTooSmall) {
				t.Errorf("%s: Run = %v, want ErrBadInput and ErrWakeBudgetTooSmall", name, err)
			}

		}
		worker := mustWorker(t, st, mustDefine(t, say(), thread.ModelTimeout(time.Minute)))
		ctx, cancel := context.WithCancel(context.Background())
		wait := thread.RunWorker(ctx, worker, thread.WakeBudget(time.Minute))
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
		if st := stateNow(turn); st != thread.TurnAnswered {
			t.Fatalf("turn under a budget its ModelTimeout fits = %v, want answered", st)
		}
		cancel()
		if err := wait(); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("model timeout", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		clock := newFakeClock()
		st := thread.Memory(thread.WithClock(clock), thread.LeaseTTL(time.Hour))
		g := newModelGate()
		worker := mustWorker(t, st, mustDefine(t, core.New(spyModel{Model: repeatSay("done"), fn: g.fn}, core.Name("test-agent")), thread.ModelTimeout(time.Second)))
		wait := thread.RunWorker(ctx, worker)
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		<-g.started
		waitTimer(t, clock, clock.Now().Add(time.Second))
		clock.Advance(time.Second)
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
		if st := stateNow(turn); st != thread.TurnFailed {
			t.Fatalf("turn = %v, want failed by the model timeout", st)
		}
		cancel()
		if err := wait(); err != nil {
			t.Fatal(err)
		}
	})
}

// NewWorker refuses what it could never serve: no definition, a nil or
// zero one, and two definitions answering to one name.
func TestNewWorkerRefusals(t *testing.T) {
	st := thread.Memory()
	a := mustDefine(t, core.New(wefttest.Script(), core.Name("support")))
	b, err := thread.Define("billing", core.New(wefttest.Script(), core.Name("billing")), thread.Aliases("support"))
	if err != nil {
		t.Fatal(err)
	}
	for name, defs := range map[string][]*thread.Definition{
		"none":         nil,
		"nil":          {nil},
		"zero":         {{}},
		"a name twice": {a, b},
	} {
		if _, err := thread.NewWorker(st, defs...); !errors.Is(err, thread.ErrBadInput) {
			t.Errorf("%s: NewWorker = %v, want ErrBadInput", name, err)
		}
	}
	if _, err := thread.NewWorker(st, a, a); err != nil {
		t.Errorf("the same definition twice = %v, want it served once", err)
	}
}

// A queue-fed host with no Run needs its periodic Due job: waking only
// the keys its front end pushed leaves the turn of a parent that
// delegated unanswered, since nothing pushes the child's key or the
// parent's again once the child answers (ExampleWorker_Wake_queue runs
// the job).
func TestQueueWithoutTheDueJobStalls(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	front := over(t, js, thread.ExternalWorkers())
	back := over(t, js)
	support, err := delegating("Refund issued after research.")
	if err != nil {
		t.Fatal(err)
	}
	s := front.Session(thread.SessionKey{ID: "chat-7"})
	if _, err := s.Start(ctx, support); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("Refund order 7."))
	if err != nil {
		t.Fatal(err)
	}
	worker := mustWorker(t, back, support)
	for range 3 { // every delivery the front end made, and redeliveries
		if _, err := worker.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
	}
	if st := stateNow(turn); st.Final() {
		t.Fatalf("the turn is %v with no Due job; want it still waiting on its child", st)
	}
	keys, err := worker.Due(ctx)
	if err != nil || len(keys) != 1 || keys[0] == s.Key() {
		t.Fatalf("Due = %v, %v; want the child session alone, which only the Due job finds", keys, err)
	}
}
