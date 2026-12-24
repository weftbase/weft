package thread_test

import (
	"context"
	"errors"
	"iter"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// Wait gives up on its own context without cancelling the turn.
func TestTurnWaitContext(t *testing.T) {
	ctx := context.Background()
	s, turn, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")})
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if res, err := runOf(turn.Wait(gone)); res != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait(done ctx) = %v, %v", res, err)
	}
	if st := stateNow(turn); st != thread.TurnRunning {
		t.Fatalf("the turn is %v while the tool blocks", st)
	}
	r.open()
	if res, err := waitRun(turn); err != nil || res.Text() != "done" || s.Key().ID == "" {
		t.Fatalf("Wait = %v, %v", res, err)
	}
}

// Every way a Send can settle, and what State reports.
func TestTurnOutcomes(t *testing.T) {
	ctx := context.Background()
	if TurnString := thread.TurnDropped.String(); TurnString != "dropped" {
		t.Errorf("String = %q", TurnString)
	}
	// Dropped: Turn.Cancel of a queued send.
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")})
	queued, err := s.Send(ctx, core.User("later"))
	if err != nil {
		t.Fatal(err)
	}
	if err := queued.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	r.open()
	if _, err := wait(t, first); err != nil || stateNow(first) != thread.TurnAnswered {
		t.Fatalf("first = %v, %v", err, stateNow(first))
	}
	if _, err := wait(t, queued); !errors.Is(err, thread.ErrDropped) || stateNow(queued) != thread.TurnDropped {
		t.Fatalf("dropped = %v, %v", err, stateNow(queued))
	}
	// Delivered: a steer into the open turn.
	s2, open2, r2 := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("steered")})
	steer, err := s2.Send(ctx, core.User("also this"), thread.BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s2) > 0 })
	r2.open()
	if _, err := wait(t, open2); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, steer); err != nil || stateNow(steer) != thread.TurnSteered {
		t.Fatalf("steer = %v, %v", err, stateNow(steer))
	}
	if got := contextTexts(s2); !equalStrings(got, []string{"start", "released", "also this", "steered"}) && !equalStrings(got, []string{"start", "also this", "steered"}) {
		t.Errorf("Context = %v: the steer reaches the model", got)
	}
}

// inboxRows counts the session's unconsumed inbox rows.
func inboxRows(t *testing.T, s *thread.Session) int {
	t.Helper()
	rows, err := thread.JournalOf(thread.StorageOf(s)).Inbox(context.Background(), thread.SessionKey{ID: s.Key().ID}, 0)
	if err != nil {
		t.Fatal(err)
	}
	return len(rows)
}

// Close waits for the running turn and the queue to drain.
func TestCloseDrainsRunningTurnAndQueue(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("one"), wefttest.Say("two")})
	second, err := s.Send(ctx, core.User("second"))
	if err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- closeSession(ctx, s) }()
	r.open()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	for _, turn := range []*thread.Turn{first, second} {
		if stateNow(turn) != thread.TurnAnswered {
			t.Errorf("after Close: %v", stateNow(turn))
		}
	}
}

// A Close whose context ends first cancels the running wake with cause
// errShutdown: it writes nothing more, the turn stays open in the
// storage, and the next wake (another process) recovers it. The store
// and the session share a clock only the test moves, so no lease timer
// fires while the handler runs.
func TestCloseContextEndCancelsTheTurn(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	st := thread.Memory(thread.WithClock(clock))
	var cause atomic.Value
	entered := make(chan struct{})
	tool := core.Tool("wait", "blocks until its context ends", func(ctx context.Context, in struct{}) (string, error) {
		close(entered)
		<-ctx.Done()
		cause.Store(context.Cause(ctx))
		return "", ctx.Err()
	}, core.Idempotent(), core.NoApproval())
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"})), tool, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	// The handler must be running: the tool's intent alone is recorded
	// before its dispatch, and a wake canceled between the two never
	// starts the handler (a flake once waited for a cause no handler
	// would see).
	<-entered
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if err := closeSession(gone, s); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close = %v, want the context's error", err)
	}
	// Close does not wait for the handler: it sees its cause
	// once the wake is canceled.
	eventually(t, func() bool { return cause.Load() != nil })
	if c := cause.Load().(error); !errors.Is(c, thread.ShutdownCause) || !errors.Is(c, core.CancelCause(thread.ShutdownKind)) || !errors.Is(c, context.Canceled) {
		t.Errorf("the handler's cause = %v, want the shutdown cause, a weft.CancelCause of kind %q", c, thread.ShutdownKind)
	}
	if st := stateNow(turn); st != thread.TurnRunning {
		t.Errorf("the open turn after a shutdown wake = %v, want running", st)
	}
	again := reopen(t, ctx, st, s)
	if pending := mustEntries(t, again); pending[len(pending)-1].Kind == journal.KindTurn && pending[len(pending)-1].Phase == journal.PhaseEnd {
		t.Error("a shutdown wake ended the turn")
	}
}

// Start runs nothing, attaching as creating: the work a session holds
// waits for a Worker's wake.
func TestStartRunsNothing(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	if _, err := s.Send(ctx, core.User("held")); err != nil {
		t.Fatal(err)
	}
	var asked atomic.Int32
	agent := core.New(spyModel{Model: wefttest.Script(wefttest.Say("ran")), fn: func(context.Context) { asked.Add(1) }}, core.Name("test-agent"))
	open, err := attach(ctx, st, s.Key().ID, agent)
	if err != nil {
		t.Fatal(err)
	}
	if asked.Load() != 0 || len(mustEntries(t, open)) != 0 {
		t.Fatalf("Start ran: %d asks, %d records", asked.Load(), len(mustEntries(t, open)))
	}
	turn, err := continueTurn(ctx, open)
	if err != nil || turn == nil {
		t.Fatalf("a wake = %v, %v; want the queued turn", turn, err)
	}
	if res, err := wait(t, turn); err != nil || res.Text() != "ran" {
		t.Fatalf("the woken turn = %v, %v", res, err)
	}
}

// The store's clock stamps every record (WithClock).
func TestClockPinsTimestamps(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	at := clock.Now()
	st := thread.Memory(thread.WithClock(clock))
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("a")), core.Name("test-agent")))
	turn, _ := s.Send(ctx, core.User("one"))
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	for _, e := range mustEntries(t, s) {
		if !e.At.Equal(at) {
			t.Errorf("record %s at %v, want %v", e.Kind, e.At, at)
		}
	}
}

// SetInfo refuses a reserved metadata key.
func TestSetInfoRules(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(), core.Name("test-agent")))
	if err := s.SetInfo(ctx, thread.Metadata(map[string]string{"weft.session.id": "x"})); !errors.Is(err, thread.ErrReservedKey) {
		t.Errorf("SetInfo reserved key = %v", err)
	}
	if err := s.AddRecord(ctx, "weft/mine", nil); !errors.Is(err, thread.ErrReservedKey) {
		t.Errorf("Custom reserved kind = %v", err)
	}
}

// Queued sends are in the storage: after a restart a new process finds
// them and its wake runs them in acceptance order, before a later Send.
func TestQueuedSendSurvivesARestart(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		for _, q := range []string{"one", "two"} {
			if _, err := s.Send(ctx, core.User(q)); err != nil {
				t.Fatal(err)
			}
		}
		agent := core.New(wefttest.Script(wefttest.Say("a"), wefttest.Say("b"), wefttest.Say("c")), core.Name("test-agent"))
		again, err := attach(ctx, st, s.Key().ID, agent)
		if err != nil {
			t.Fatal(err)
		}
		if q := queueOf(t, again); len(q) != 2 || q[0].Message.Text() != "one" {
			t.Fatalf("Queue = %+v", q)
		}
		serveAuto(t, st, agent, nil, true)
		defer func() { _ = closeSession(ctx, again) }()
		third, err := again.Send(ctx, core.User("three"))
		if err != nil {
			t.Fatal(err)
		}
		if res, err := wait(t, third); err != nil || res.Text() != "c" {
			t.Fatalf("third = %v, %v", res, err)
		}
		if got := contextTexts(again); !equalStrings(got, []string{"one", "a", "two", "b", "three", "c"}) {
			t.Errorf("Context = %v", got)
		}
	})
}

// A call that needs approval beside one that does not: the plain call
// runs, the turn parks on the other, and a decision after a reopen
// resumes it.
func TestMixedBatchAcrossReopen(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		var looked atomic.Int32
		tools := func() []core.Option {
			return []core.Option{
				core.Tool("lookup", "reads", func(ctx context.Context, in struct{}) (string, error) { looked.Add(1); return "found", nil }, core.NoApproval()),
				core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) { return "refunded", nil }, core.RequireApproval()),
			}
		}
		script := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "a"}, wefttest.Call{Name: "refund", ID: "b"}), wefttest.Say("done"))
		s := mustCreate(t, ctx, st, core.New(script, append([]core.Option{core.Name("test-agent")}, tools()...)...))
		turn, _ := s.Send(ctx, core.User("go"))
		if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
			t.Fatalf("parked = %v, %v", err, stateNow(turn))
		}
		if looked.Load() != 1 {
			t.Fatalf("lookup ran %d times", looked.Load())
		}
		_ = closeSession(ctx, s)
		again, err := attachAuto(t, ctx, st, s.Key().ID, core.New(script, append([]core.Option{core.Name("test-agent")}, tools()...)...))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = closeSession(ctx, again) }()
		ps := mustPending(t, again)
		if len(ps) != 1 || ps[0].Call.ID != "b" {
			t.Fatalf("Pending = %+v", ps)
		}
		if _, err := decideAll(ctx, again, approveCall("b").Bind(ps[0])); err != nil {
			t.Fatal(err)
		}
		if err := waitIdle(ctx, again); err != nil {
			t.Fatal(err)
		}
		if got := contextTexts(again); len(got) == 0 || got[len(got)-1] != "done" || looked.Load() != 1 {
			t.Errorf("Context = %v, lookup ran %d times", got, looked.Load())
		}
	})
}

// CustomMessage is between turns only.
func TestCustomMessageRefusedWhileATurnRuns(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")})
	if err := s.AddMessage(ctx, "app/note", core.User("note")); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("CustomMessage during a turn = %v, want ErrBusy", err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
}

// A callback that panics (OnApproval) is contained in its wake: the
// session goes on serving.
func TestCallbackPanicNeverWedgesTheSession(t *testing.T) {
	ctx := context.Background()
	refund := core.Tool("refund", "refunds", func(ctx context.Context, in struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	st := thread.Memory(thread.OnApproval(func(context.Context, thread.ToolApproval) { panic("hook") }))
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done")), refund, core.Name("test-agent")))
	turn, _ := s.Send(ctx, core.User("go"))
	if err := waitIdle(ctx, s); err != nil {
		t.Fatal(err)
	}
	ps := mustPending(t, s)
	if len(ps) != 1 {
		t.Fatalf("Pending = %+v", ps)
	}
	next, err := decideAll(ctx, s, approveCall("c1").Bind(ps[0]))
	if err != nil {
		t.Fatal(err)
	}
	if next == nil || next.ID() != turn.ID() {
		t.Fatalf("Decide's handle %v, want the parked turn %s", next, turn.ID())
	}
	if res, err := wait(t, next); err != nil || res.Text() != "done" {
		t.Fatalf("after a panicking hook = %v, %v", res, err)
	}
}

// Two processes on one session hand over through the storage: one
// stops, the other carries on with every record the first wrote.
func TestTwoSessionsOneSession(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a := mustCreate(t, ctx, over(t, js), core.New(wefttest.Script(wefttest.Say("from a")), core.Name("test-agent")))
	ta, _ := a.Send(ctx, core.User("one"))
	if _, err := wait(t, ta); err != nil {
		t.Fatal(err)
	}
	// The handle settles at the turn end's append, while a's wake still
	// runs: a message offered before that wake releases is a's to run.
	// Hand over once a's process is idle.
	if err := waitIdle(ctx, a); err != nil {
		t.Fatal(err)
	}
	b2, err := attachAuto(t, ctx, over(t, js), a.Key().ID, core.New(wefttest.Script(wefttest.Say("from b")), core.Name("test-agent")))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closeSession(ctx, b2) }()
	tb, _ := b2.Send(ctx, core.User("two"))
	if _, err := wait(t, tb); err != nil {
		t.Fatal(err)
	}
	if got := contextTexts(a); !equalStrings(got, []string{"one", "from a", "two", "from b"}) {
		t.Errorf("the first Session reads %v", got)
	}
}

// spyModel calls fn with each model call's context.
type spyModel struct {
	core.Model
	fn func(ctx context.Context)
}

func (m spyModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.fn(ctx)
	return m.Model.Stream(ctx, req)
}

// hangStore makes every Append wait for its context: a storage write
// that hangs.
type hangStore struct {
	journal.Store
	entered chan struct{}
}

func (h hangStore) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	select {
	case h.entered <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return nil, time.Time{}, ctx.Err()
}

// Close gives up on time while a storage write hangs.
func TestCloseGivesUpWhileAStorageWriteHangs(t *testing.T) {
	ctx := context.Background()
	st := hangStore{Store: thread.JournalOf(thread.Memory()), entered: make(chan struct{}, 1)}
	s, err := startNewAuto(t, ctx, over(t, st), core.New(wefttest.Script(wefttest.Say("a")), core.Name("test-agent")))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	<-st.entered
	gone, cancel := context.WithCancel(ctx)
	cancel()
	if err := closeSession(gone, s); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close = %v", err)
	}
}

// A ToolSource that reads the session (from its wake) does not deadlock:
// the session holds no lock across the agent's code.
func TestToolSourceMayReadTheSession(t *testing.T) {
	ctx := context.Background()
	var reads atomic.Int32
	var self atomic.Pointer[thread.Session]
	agent := core.New(spyModel{Model: wefttest.Script(wefttest.Say("ok")), fn: func(ctx context.Context) {
		if s := thread.SessionFromContext(ctx); s != nil && self.Load() != nil && s.Key() == self.Load().Key() {
			_ = mustMessages(t, s)
			_ = mustPending(t, s)
			reads.Add(1)
		}
	}}, core.ToolSource(func() []*core.ToolDef {
		if s := self.Load(); s != nil {
			_ = mustEntries(t, s) // a source that reads the session from the wake
		}
		return nil
	}), core.Name("test-agent"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	self.Store(s)
	turn, _ := s.Send(ctx, core.User("go"))
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	if reads.Load() == 0 {
		t.Error("the model never saw its session on the context")
	}
}
