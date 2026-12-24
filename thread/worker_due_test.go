package thread_test

import (
	"bytes"
	"context"
	"iter"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// doneModel answers "done" to every call, counting the calls.
type doneModel struct{ calls atomic.Int32 }

func (m *doneModel) Info() core.ModelInfo { return core.InfoOf(wefttest.Script()) }

func (m *doneModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.calls.Add(1)
	return wefttest.Script(wefttest.Say("done")).Stream(ctx, req)
}

// A fork of a session parked on an approval is left due, as an import
// is: a Worker of another Storage, which never heard of the fork, finds
// it in a sweep, its first wake sets the request's expiry as the fork's
// wake time, and once the expiry passes a sweep wakes it and the expired
// request ends the turn.
func TestForkOfAParkedSessionIsDue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	var refunded runs
	agent := func(m core.Model) *core.Agent {
		return core.New(m, effect("refund", &refunded, nil, core.RequireApproval()), core.Name("support"))
	}
	s := mustCreateManual(t, ctx, a, agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}))),
		thread.ApprovalExpiry(time.Minute))
	turn, err := s.Send(ctx, core.User("refund it"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if st := stateNow(turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, want parked", st)
	}
	fork, err := s.Fork(ctx, mustLeaf(t, s))
	if err != nil {
		t.Fatal(err)
	}
	worker := mustWorker(t, b, mustDefine(t, agent(repeatSay("done")), thread.ApprovalExpiry(time.Minute)))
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
	sweep()
	clock.Advance(2 * time.Minute)
	sweep()
	st, err := b.Session(fork.Key()).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.OpenTurn != "" || st.OpenToolApprovals != 0 {
		t.Fatalf("the fork past its request's expiry: open turn %q, %d open requests; want the request expired and the turn ended", st.OpenTurn, st.OpenToolApprovals)
	}
	if n := refunded.n(); n != 0 {
		t.Fatalf("the expired refund ran %d times", n)
	}
}

// A Worker woken key by key keeps nothing of a key: after it refused a
// session it does not serve, a session it serves started under the same
// key is listed by Due and served at once, with no lease TTL to wait.
func TestWakeOnlyWorkerKeepsNothing(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	billing := core.New(wefttest.Script(wefttest.Say("billed")), core.Name("billing"))
	worker := mustWorker(t, b, mustDefine(t, billing))
	k := thread.SessionKey{ID: thread.NewSessionID()}
	s := mustCreateManualAt(t, ctx, a, k, core.New(wefttest.Script(), core.Name("support")))
	if _, err := s.Send(ctx, core.User("hi")); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Wake(ctx, k); err == nil {
		t.Fatal("Wake of a session of another definition = nil, want a refusal")
	}
	if err := a.Session(k).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	served := mustCreateManualAt(t, ctx, a, k, core.New(wefttest.Script(), core.Name("billing")))
	turn, err := served.Send(ctx, core.User("bill me"))
	if err != nil {
		t.Fatal(err)
	}
	due, err := worker.Due(ctx)
	if err != nil || len(due) != 1 || due[0] != k {
		t.Fatalf("Due = %v, %v; want the session started again under the key", due, err)
	}
	if _, err := worker.Wake(ctx, k); err != nil || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("Wake = %v, turn %v; want answered", err, stateNow(turn))
	}
}

// A row offered while the session's wake runs is consumed by that wake
// (the store refuses a release while a row is unread): Run claims and
// releases the session once, answers both turns, and does not rest the
// key afterwards.
func TestWorkerRowDuringAWakeCostsNoSecondClaim(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	cs := newCallStore(memstore.New(clock.Now))
	st := over(t, cs, thread.WithClock(clock))
	g := newGate()
	worker := mustWorker(t, st, mustDefine(t, core.New(gated(repeatSay("done"), g, 0), core.Name("test-agent"))))
	wait := thread.RunWorker(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	cs.take()
	first, err := s.Send(ctx, core.User("one"))
	if err != nil {
		t.Fatal(err)
	}
	<-g.entered
	second, err := s.Send(ctx, core.User("two"))
	if err != nil {
		t.Fatal(err)
	}
	g.open()
	if err := thread.WorkerQuiet(ctx, worker); err != nil {
		t.Fatal(err)
	}
	if a, b := stateNow(first), stateNow(second); a != thread.TurnAnswered || b != thread.TurnAnswered {
		t.Fatalf("turns = %v, %v; want both answered", a, b)
	}
	n := cs.take()
	t.Logf("two turns, the second sent mid-wake: %v", n)
	if n["Claim"] != 1 || n["Release"] != 1 {
		t.Fatalf("store calls %v: want one Claim and one Release", n)
	}
	if quiet, state := thread.WorkerKeys(worker); quiet != 0 || state != 0 {
		t.Fatalf("the worker holds %d quiet and %d queued keys, want none", quiet, state)
	}
}

// statGate holds every Stat while armed, until open is closed.
type statGate struct {
	*callStore
	armed atomic.Bool
	open  chan struct{}
}

func (g *statGate) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if g.armed.Load() {
		<-g.open
	}
	return g.callStore.Stat(ctx, k)
}

// Two Workers of two processes sweep one store and list the same due
// sessions: the second one's wakes read each session's Stat once the
// first one's wakes hold the leases, and claim nothing; once the first
// one's wakes are done, a sweep of the second finds nothing due. Each
// session is served once.
func TestRacingWorkersWasteNoClaims(t *testing.T) {
	const sessions = 200
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	cs := newCallStore(memstore.New(clock.Now))
	gb := &statGate{callStore: cs, open: make(chan struct{})}
	a, b := over(t, cs, thread.WithClock(clock)), over(t, gb, thread.WithClock(clock))
	front := over(t, cs, thread.WithClock(clock), thread.ExternalWorkers())
	g := newModelGate()
	g.started = make(chan struct{}, sessions)
	model := &doneModel{}
	def := mustDefine(t, core.New(spyModel{Model: model, fn: g.fn}, core.Name("test-agent")))
	wa, wb := mustWorker(t, a, def), mustWorker(t, b, def)
	waitA, waitB := thread.RunWorker(ctx, wa, thread.Concurrency(sessions)), thread.RunWorker(ctx, wb)
	defer func() {
		cancel()
		for _, wait := range []func() error{waitA, waitB} {
			if err := wait(); err != nil {
				t.Error(err)
			}
		}
	}()
	starter := mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent")))
	turns := make([]*thread.Turn, sessions)
	for i := range turns {
		s := front.Session(thread.SessionKey{ID: thread.NewSessionID()})
		if _, err := s.Start(ctx, starter); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		turns[i] = turn
	}
	cs.take()
	gb.armed.Store(true)
	if err := thread.SweepWorker(ctx, wb); err != nil { // lists every session; its wakes wait at their Stat
		t.Fatal(err)
	}
	if err := thread.SweepWorker(ctx, wa); err != nil {
		t.Fatal(err)
	}
	for range sessions { // every lease is held by a's wakes, in their model calls
		<-g.started
	}
	gb.armed.Store(false)
	close(gb.open)
	if err := thread.WorkerQuiet(ctx, wb); err != nil {
		t.Fatal(err)
	}
	close(g.release)
	if err := thread.WorkerQuiet(ctx, wa); err != nil {
		t.Fatal(err)
	}
	if err := thread.SweepWorker(ctx, wb); err != nil {
		t.Fatal(err)
	}
	if err := thread.WorkerQuiet(ctx, wb); err != nil {
		t.Fatal(err)
	}
	for i, turn := range turns {
		if st := stateNow(turn); st != thread.TurnAnswered {
			t.Fatalf("turn %d = %v, want answered", i, st)
		}
	}
	n := cs.take()
	t.Logf("%d sessions, two Workers sweeping them: %v", sessions, n)
	if got := model.calls.Load(); got != sessions {
		t.Fatalf("the model was called %d times for %d turns, want once each", got, sessions)
	}
	if n["Claim"] != sessions || n["Release"] != sessions {
		t.Fatalf("%v for %d sessions: want one Claim and one Release each, none wasted", n, sessions)
	}
}

// A wake cut off by ShutdownGrace mid model call releases its lease as
// Run returns: another Worker claims the session at once, with no lease
// TTL to wait on the clock, and answers the turn; the cut-off call never
// answers.
func TestWorkerCutOffWakeReleasesItsLease(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	_, a, b := twoProcesses(t, clock)
	g := newGate()
	cut := &doneModel{}
	worker := mustWorker(t, a, mustDefine(t, core.New(gated(cut, g, 0), core.Name("test-agent"))))
	wait := thread.RunWorker(ctx, worker, thread.ShutdownGrace(time.Second))
	s := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-g.entered
	returned := make(chan error, 1)
	go func() { returned <- wait() }()
	cancel()
	waitTimer(t, clock, clock.Now().Add(time.Second))
	clock.Advance(time.Second)
	if err := <-returned; err != nil {
		t.Fatalf("Run = %v, want nil", err)
	}
	next := &doneModel{}
	if _, err := mustWorker(t, b, mustDefine(t, core.New(next, core.Name("test-agent")))).Wake(context.Background(), s.Key()); err != nil {
		t.Fatal(err)
	}
	if st := stateNow(turn); st != thread.TurnAnswered {
		t.Fatalf("turn after the other Worker's wake = %v, want answered at once", st)
	}
	if c, n := cut.calls.Load(), next.calls.Load(); c != 0 || n != 1 {
		t.Fatalf("model calls: %d answered by the cut-off wake, %d by the next; want 0 and 1", c, n)
	}
}

// A one-step wake reads the session's header once: the engine takes the
// header the Worker read.
func TestOneStepWakeStoreCalls(t *testing.T) {
	countsCost(t)
	ctx := context.Background()
	clock := newFakeClock()
	cs := newCallStore(memstore.New(clock.Now))
	st := over(t, cs, thread.WithClock(clock), thread.CacheIdleTTL(time.Hour))
	s := mustCreateManual(t, ctx, st, core.New(repeatSay("done"), core.Name("test-agent")))
	wakeTalk(t, ctx, s, "warm") // the first turn reads the session in; count the second
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	cs.take()
	wakeOK(t, s)
	n := cs.take()
	t.Logf("a one-step wake: %v", n)
	if st := stateNow(turn); st != thread.TurnAnswered {
		t.Fatalf("turn = %v, want answered", st)
	}
	if n["List"] != 1 {
		t.Fatalf("a one-step wake made %v: want one List (one header read)", n)
	}
}

// A Run refusing a session of a definition it does not serve logs it at
// Debug, once for the session's life (another Worker on the store may
// serve it); a session it can never serve for another cause is logged
// at Warn.
func TestWorkerLogsAnUnknownDefinitionAtDebug(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock := newFakeClock()
	js, a, b := twoProcesses(t, clock)
	var logs bytes.Buffer
	logged := core.Logger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	worker := mustWorker(t, b, mustDefine(t, core.New(wefttest.Script(), core.Name("billing"), logged)),
		mustDefine(t, core.New(wefttest.Script(), core.Name("signed"), logged)))
	wait := thread.RunWorker(ctx, worker)
	defer func() {
		cancel()
		if err := wait(); err != nil {
			t.Error(err)
		}
	}()
	other := mustCreateManual(t, ctx, a, core.New(wefttest.Script(), core.Name("support")))
	signed := mustCreateManual(t, ctx, over(t, js, thread.WithClock(clock), thread.ApproverKeys(testRing(t))),
		core.New(wefttest.Script(), core.Name("signed")), thread.RequireSignedDecisions())
	for range 3 {
		for _, s := range []*thread.Session{other, signed} {
			if _, err := a.Session(s.Key()).Send(ctx, core.User("hi")); err != nil {
				t.Fatal(err)
			}
		}
		if err := thread.SweepWorker(ctx, worker); err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, worker); err != nil {
			t.Fatal(err)
		}
		clock.Advance(thread.DefaultLeaseTTL)
	}
	var debug, warn int
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		switch {
		case strings.Contains(line, "level=DEBUG") && strings.Contains(line, "cannot serve") && strings.Contains(line, other.Key().ID):
			debug++
		case strings.Contains(line, "level=WARN") && strings.Contains(line, "cannot serve") && strings.Contains(line, signed.Key().ID):
			warn++
		case strings.Contains(line, "cannot serve"):
			t.Errorf("unexpected line %q", line)
		}
	}
	if debug != 1 || warn != 1 {
		t.Fatalf("logs:\n%s\nwant one Debug line for the unknown definition and one Warn line for the missing keyring", logs.String())
	}
}
