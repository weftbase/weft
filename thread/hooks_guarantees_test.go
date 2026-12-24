package thread_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// hookWorld is one session on a store of its own, woken by hand by a
// Worker serving def.
type hookWorld struct {
	clock  *threadtest.Clock
	js     journal.Store
	st     *thread.Storage
	worker *thread.Worker
	s      *thread.Session
}

func newHookWorld(t *testing.T, def *thread.Definition, opts ...thread.StorageOption) *hookWorld {
	t.Helper()
	clock := newFakeClock()
	w := &hookWorld{clock: clock, js: memstore.New(clock.Now)}
	w.st = over(t, w.js, append([]thread.StorageOption{thread.WithClock(clock)}, opts...)...)
	w.worker = mustWorker(t, w.st, def)
	w.s = w.st.Session(thread.SessionKey{ID: thread.NewSessionID()})
	if _, err := w.s.Start(context.Background(), def); err != nil {
		t.Fatal(err)
	}
	return w
}

func (w *hookWorld) send(t *testing.T, text string) {
	t.Helper()
	if _, err := w.s.Send(context.Background(), core.User(text)); err != nil {
		t.Fatal(err)
	}
}

func (w *hookWorld) holder(t *testing.T) string {
	t.Helper()
	st, err := w.js.Stat(context.Background(), w.s.Key())
	if err != nil {
		t.Fatal(err)
	}
	return st.Holder
}

// hookLog is a logger whose lines a test reads.
type hookLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *hookLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// panics counts the "hook panicked" lines naming hook.
func (l *hookLog) panics(hook string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.Contains(line, "hook panicked") && strings.Contains(line, "hook="+hook+" ") {
			n++
		}
	}
	return n
}

func (l *hookLog) option() core.Option { return core.Logger(slog.New(slog.NewTextHandler(l, nil))) }

// An approval rule's panic is evidence, the call parks, and the panic is
// logged once (the hook named "ApprovalRule").
func TestApprovalRulePanicIsLogged(t *testing.T) {
	log := &hookLog{}
	ran := &ranLog{}
	refund := core.Tool("refund", "Refund an order.", func(ctx context.Context, in refundInput) (string, error) {
		c, _ := core.CallFromContext(ctx)
		ran.add(c.Approved)
		return "refunded", nil
	}, core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { panic("rule blew up") }))
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done")),
		core.Name("approvals-test"), refund, log.option())
	def, err := thread.Define("support", agent)
	if err != nil {
		t.Fatal(err)
	}
	w := newHookWorld(t, def)
	w.send(t, "refund it")
	if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
		t.Fatalf("Wake = %v, want nil", err)
	}
	if ps := mustPending(t, w.s); len(ps) != 1 || len(ran.snapshot()) != 0 {
		t.Fatalf("pending %+v, ran %v; want the call parked", ps, ran.snapshot())
	}
	if n := log.panics("ApprovalRule"); n != 1 {
		t.Fatalf("logged %d ApprovalRule panics, want 1:\n%s", n, log.buf.String())
	}
}

// An Estimator's panic fails the compaction that asked, never the wake
// or the caller: Failed gets the error, the panic is logged, the
// session stays servable and its next turn is answered;
// PreviewCompaction returns an error.
func TestEstimatorPanicIsContained(t *testing.T) {
	boom := estimatorFunc(func([]core.Message) int64 { panic("estimator blew up") })
	t.Run("automatic compaction", func(t *testing.T) {
		log := &hookLog{}
		var mu sync.Mutex
		var failed []error
		def, err := thread.Define("support", core.New(wefttest.Script(heavy(4)...), core.Name("test-agent"), log.option()),
			thread.Compaction(thread.CompactionConfig{Window: 4000, Reserve: 500, KeepRecent: 500, Summarizer: &sumRec{}, Estimator: boom,
				Failed: func(_ context.Context, _ thread.Reason, err error) {
					mu.Lock()
					failed = append(failed, err)
					mu.Unlock()
				}}))
		if err != nil {
			t.Fatal(err)
		}
		w := newHookWorld(t, def)
		for _, text := range []string{long("a"), long("b"), "short", "and again"} {
			turn, err := w.s.Send(context.Background(), core.User(text))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
				t.Fatalf("Wake = %v, want nil", err)
			}
			if st := stateNow(turn); st != thread.TurnAnswered {
				t.Fatalf("turn %q: %v, want answered", text, st)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if len(failed) == 0 || !strings.Contains(failed[0].Error(), "the estimator panicked") {
			t.Fatalf("Failed got %v, want the Estimator's panic", failed)
		}
		if log.panics("CompactionConfig.Estimator") == 0 {
			t.Fatalf("the Estimator's panic was not logged:\n%s", log.buf.String())
		}
		if w.holder(t) != "" {
			t.Fatal("the lease is still held")
		}
	})
	t.Run("preview", func(t *testing.T) {
		def, err := thread.Define("support", core.New(wefttest.Script(says(3)...), core.Name("test-agent")),
			thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Estimator: boom}))
		if err != nil {
			t.Fatal(err)
		}
		w := newHookWorld(t, def)
		for _, text := range []string{"q1", "q2", "q3"} {
			w.send(t, text)
			if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := w.worker.PreviewCompaction(context.Background(), w.s.Key()); err == nil || !strings.Contains(err.Error(), "the estimator panicked") {
			t.Fatalf("PreviewCompaction = %v, want the Estimator's panic as its error", err)
		}
		if _, err := w.worker.Compact(context.Background(), w.s.Key()); err == nil {
			t.Fatal("Compact succeeded under a panicking Estimator")
		}
	})
}

// An Estimator that fails is reported once per wake, through Failed
// and one log line, whether or not a compaction would have fired: the
// wake asks it no more, and every model step of the turn is still asked.
// Here four model steps run in one wake, each small enough that no
// compaction would fire.
func TestEstimateFailureIsReportedOncePerWake(t *testing.T) {
	log := &hookLog{}
	var failed atomic.Int32
	small := core.Usage{InputTokens: 10, OutputTokens: 5}
	noop := core.Tool("noop", "Do nothing.", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.Idempotent(), core.NoApproval())
	var turns []wefttest.Step
	turns = append(turns, wefttest.Say("hello").WithUsage(small))
	for i := range 3 {
		turns = append(turns, wefttest.ToolCalls(wefttest.Call{Name: "noop", ID: "c" + string(rune('1'+i)), Args: `{}`}).WithUsage(small))
	}
	turns = append(turns, wefttest.Say("done").WithUsage(small))
	def, err := thread.Define("support", core.New(wefttest.Script(turns...), noop, core.Name("test-agent"), log.option()),
		thread.Compaction(thread.CompactionConfig{Window: 100_000, Summarizer: &sumRec{}, Estimator: estimatorFunc(func([]core.Message) int64 { panic("estimator blew up") }), Failed: func(context.Context, thread.Reason, error) { failed.Add(1) }}))
	if err != nil {
		t.Fatal(err)
	}
	w := newHookWorld(t, def)
	for i, text := range []string{"first", "second"} {
		turn, err := w.s.Send(context.Background(), core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
			t.Fatalf("Wake = %v, want nil", err)
		}
		if st := stateNow(turn); st != thread.TurnAnswered {
			t.Fatalf("turn %q: %v, want answered", text, st)
		}
		if got, logged := failed.Load(), log.panics("CompactionConfig.Estimator"); got != int32(i) || logged != i {
			t.Fatalf("after wake %d: Failed %d times, %d log lines; want %d of each (once per wake that asked)", i+1, got, logged, i)
		}
	}
}

// The After and Failed hooks' panics are contained and logged,
// once per panic, as OnApproval's are; the wake goes on.
func TestCompactionHookPanicsAreLogged(t *testing.T) {
	var calls atomic.Int32
	for _, c := range []struct {
		hook string
		cfg  thread.CompactionConfig
	}{
		{"CompactionConfig.After", thread.CompactionConfig{Summarizer: &sumRec{}, After: func(context.Context, thread.CompactionPlan) { calls.Add(1); panic("after blew up") }}},
		{"CompactionConfig.Failed", thread.CompactionConfig{Summarizer: &sumRec{}, Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.CompactionVerdict{}, errors.New("no")
		}, Failed: func(context.Context, thread.Reason, error) { calls.Add(1); panic("failed blew up") }}},
	} {
		calls.Store(0)
		t.Run(c.hook, func(t *testing.T) {
			log := &hookLog{}
			cfg := c.cfg
			cfg.Window, cfg.Reserve, cfg.KeepRecent = 4000, 500, 500
			def, err := thread.Define("support", core.New(wefttest.Script(heavy(3)...), core.Name("test-agent"), log.option()), thread.Compaction(cfg))
			if err != nil {
				t.Fatal(err)
			}
			w := newHookWorld(t, def)
			for _, text := range []string{long("a"), long("b"), "short"} {
				w.send(t, text)
				if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
					t.Fatalf("Wake = %v, want nil", err)
				}
			}
			if n := log.panics(c.hook); n == 0 || n != int(calls.Load()) {
				t.Fatalf("logged %d %s panics for %d calls, want one per call:\n%s", n, c.hook, calls.Load(), log.buf.String())
			}
		})
	}
}

// KeySource.Secret runs on the wake's goroutine before the claim: its
// panic is its error, which fails the wake as a transient error with no
// lease taken, as an error from it does.
func TestKeySourceInTheWake(t *testing.T) {
	var mode atomic.Int32 // 0 answer, 1 panic, 2 error
	src := secrets(func(_ context.Context, ref string) ([]byte, error) {
		switch mode.Load() {
		case 1:
			panic("kms blew up")
		case 2:
			return nil, errors.New("kms unavailable")
		}
		return []byte("secret:" + ref), nil
	})
	log := &hookLog{}
	def, err := thread.Define("support", core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent"), log.option()))
	if err != nil {
		t.Fatal(err)
	}
	w := newHookWorld(t, def, thread.Keys(src))
	w.send(t, "hello")
	for _, m := range []int32{1, 2} {
		mode.Store(m)
		_, err := w.worker.Wake(context.Background(), w.s.Key())
		if err == nil || errors.Is(err, thread.ErrNotServable) || errors.Is(err, thread.WakePanicked) {
			t.Fatalf("Wake under KeySource mode %d = %v, want a transient error", m, err)
		}
		if w.holder(t) != "" {
			t.Fatal("a lease was taken before the secret was read")
		}
		if n := log.panics("KeySource"); n != 1 {
			t.Fatalf("after mode %d: %d KeySource panic lines, want the one panic's\n%s", m, n, log.buf.String())
		}
	}
	mode.Store(1)
	if _, err := w.st.Session(thread.SessionKey{ID: "another"}).Start(context.Background(), def); err == nil || !strings.Contains(err.Error(), "KeySource panicked") {
		t.Fatalf("Start under a panicking KeySource = %v, want its panic as the error", err)
	}
	if n := log.panics("KeySource"); n != 2 {
		t.Fatalf("%d KeySource panic lines, want the Start's too", n)
	}
	mode.Store(0)
	if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
		t.Fatalf("Wake once the KeySource answers: %v", err)
	}
}

// A panic in a StopWhen condition is contained (the turn ends with the
// condition's error, as core's loop ends a run) and logged once.
func TestStopWhenPanicIsLogged(t *testing.T) {
	log := &hookLog{}
	noop := core.Tool("noop", "Do nothing.", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.Idempotent(), core.NoApproval())
	def, err := thread.Define("support", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "noop", ID: "c1", Args: `{}`}), wefttest.Say("done")),
		noop, core.Name("test-agent"), log.option(), core.StopWhen(core.StopFunc(func([]core.StepRecord) bool { panic("stop blew up") }))))
	if err != nil {
		t.Fatal(err)
	}
	w := newHookWorld(t, def)
	turn, err := w.s.Send(context.Background(), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
		t.Fatalf("Wake = %v, want nil", err)
	}
	if st := stateNow(turn); !st.Final() {
		t.Fatalf("turn %v, want ended", st)
	}
	if n := log.panics("StopWhen"); n != 1 {
		t.Fatalf("%d StopWhen panic lines, want 1\n%s", n, log.buf.String())
	}
}

// A panic in an agent's ParkSource is contained and logged once; its set
// is unknown, so the call parks (failing closed, as a core run does).
func TestParkSourcePanicIsLogged(t *testing.T) {
	log := &hookLog{}
	noop := core.Tool("noop", "Do nothing.", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.Idempotent(), core.NoApproval())
	def, err := thread.Define("support", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "noop", ID: "c1", Args: `{}`}), wefttest.Say("done")),
		noop, core.Name("test-agent"), log.option(), seam.ParkSource(func(context.Context) []string { panic("source blew up") })))
	if err != nil {
		t.Fatal(err)
	}
	w := newHookWorld(t, def)
	w.send(t, "go")
	if _, err := w.worker.Wake(context.Background(), w.s.Key()); err != nil {
		t.Fatalf("Wake = %v, want nil", err)
	}
	if ps := mustPending(t, w.s); len(ps) != 1 || ps[0].Call.ID != "c1" {
		t.Fatalf("pending = %+v, want c1 parked", ps)
	}
	if n := log.panics("ParkSource"); n != 1 {
		t.Fatalf("%d ParkSource panic lines, want 1\n%s", n, log.buf.String())
	}
}

// OnApproval runs after its wake released the lease, on the wake's
// goroutine: while it blocks, Wake does not return, yet the session is
// free, so a decision and another wake go on without it.
func TestOnApprovalBlocksItsWakeNotTheSession(t *testing.T) {
	ctx := context.Background()
	entered, release := make(chan thread.ToolApproval, 1), make(chan struct{})
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	def, err := thread.Define("support", agent)
	if err != nil {
		t.Fatal(err)
	}
	var first atomic.Bool // the park blocks; the second wake's close does not
	w := newHookWorld(t, def, thread.OnApproval(func(_ context.Context, r thread.ToolApproval) {
		if first.CompareAndSwap(false, true) {
			entered <- r
			<-release
		}
	}))
	w.send(t, "refund it")
	done := make(chan error, 1)
	go func() {
		_, err := w.worker.Wake(ctx, w.s.Key())
		done <- err
	}()
	r := <-entered
	if h := w.holder(t); h != "" {
		t.Fatalf("OnApproval runs under the lease (holder %q)", h)
	}
	select {
	case err := <-done:
		t.Fatalf("Wake returned (%v) while OnApproval blocks", err)
	default:
	}
	if _, err := decideAll(ctx, w.s, approveCall("call_1").Bind(r)); err != nil {
		t.Fatal(err)
	}
	if _, err := mustWorker(t, w.st, def).Wake(ctx, w.s.Key()); err != nil {
		t.Fatalf("a second wake while OnApproval blocks: %v", err)
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("ran = %v, want the decided call run by the second wake", got)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("the first Wake: %v", err)
	}
}

// defaultLog captures slog.Default, the logger of a call no definition
// is in (Branch, Erase), for the rest of a test that is not parallel.
func defaultLog(t *testing.T) *hookLog {
	t.Helper()
	log := &hookLog{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(log, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return log
}

// A panic in a SummarizeAbandoned function is its error: Branch fails,
// writes nothing and leaves the leaf where it was, as an error from the
// function does, and one line reports it.
func TestSummarizeAbandonedPanicIsItsError(t *testing.T) {
	log := defaultLog(t)
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(2)...), core.Name("test-agent")))
	talk(t, s, "base", "tried a rewrite")
	leaf, rows := mustLeaf(t, s), inboxRows(t, s)
	boom := errors.New("model down")
	for _, panics := range []bool{false, true} {
		err := s.Branch(ctx, ends(t, s, 1), thread.SummarizeAbandoned(func(context.Context, []core.Message) (string, error) {
			if panics {
				panic("summarizer blew up")
			}
			return "", boom
		}))
		if panics && (err == nil || !strings.Contains(err.Error(), "SummarizeAbandoned panicked: summarizer blew up")) {
			t.Fatalf("Branch under a panicking summarizer = %v, want its panic as the error", err)
		}
		if !panics && !errors.Is(err, boom) {
			t.Fatalf("Branch under a failing summarizer = %v, want its error", err)
		}
		if inboxRows(t, s) != rows || mustLeaf(t, s) != leaf {
			t.Fatalf("a failed Branch (panic %v) wrote something", panics)
		}
	}
	if n := log.panics("SummarizeAbandoned"); n != 1 {
		t.Fatalf("%d SummarizeAbandoned panic lines, want the one panic's:\n%s", n, log.buf.String())
	}
}

// A panic in KeyDestroyer.Destroy is its error: Erase ends as it does
// when Destroy fails (the content erased, the error wrapping
// ErrKeyNotDestroyed, the SQLite log checkpointed), one line reports it,
// and a repeat destroys the secret once Destroy works.
func TestKeyDestroyerPanicIsItsError(t *testing.T) {
	log := defaultLog(t)
	src := newKMS()
	keyedBackends(t, src, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		before := log.panics("KeyDestroyer")
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
		exampleTalk(s, "hello")
		k := thread.SessionKey{ID: s.Key().ID}
		src.onDestroy = func(string) { panic("kms blew up") }
		err := st.Session(k).Erase(ctx, "op1")
		if !errors.Is(err, thread.ErrKeyNotDestroyed) || errors.Is(err, thread.ErrErasureIncomplete) || !strings.Contains(err.Error(), "Destroy panicked: kms blew up") {
			t.Fatalf("Erase under a panicking Destroy = %v, want ErrKeyNotDestroyed with the panic, the log checkpointed", err)
		}
		erased(t, ctx, st, k, "op1")
		if n := log.panics("KeyDestroyer") - before; n != 1 {
			t.Fatalf("%d KeyDestroyer panic lines, want the one panic's:\n%s", n, log.buf.String())
		}
		src.onDestroy = nil
		if err := st.Session(k).Erase(ctx, "op1"); err != nil {
			t.Fatalf("Erase once Destroy works = %v, want nil", err)
		}
	})
}
