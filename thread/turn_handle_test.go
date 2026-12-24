package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// guard bounds a wait a passing test never reaches: it only fails a hung
// test with a message.
const guard = time.Minute

// waitResult is what one Turn.Wait returned.
type waitResult struct {
	res thread.Result
	err error
}

// waitAsync runs turn.Wait(ctx) on its own goroutine. parked receives
// once each time the Wait finds the turn not at rest and is about to
// wait (the hook of the turn's Session s).
func waitAsync(ctx context.Context, s *thread.Session, turn *thread.Turn) (done <-chan waitResult, parked <-chan struct{}) {
	d, p := make(chan waitResult, 1), make(chan struct{}, 16)
	thread.SetTestHookWaiting(s, func() { p <- struct{}{} })
	go func() {
		res, err := turn.Wait(ctx)
		d <- waitResult{res, err}
	}()
	return d, p
}

// recv receives from c, failing the test when nothing arrives within the
// guard.
func recv[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(guard):
		t.Fatalf("%s: nothing within %v", what, guard)
		panic("unreachable")
	}
}

// manualSession creates a session the test wakes itself over st playing turns with
// the approval-gated refund tool.
func manualSession(t *testing.T, ctx context.Context, st *thread.Storage, turns ...wefttest.Step) *thread.Session {
	t.Helper()
	agent, _ := refundAgent(turns...)
	return mustCreateManual(t, ctx, st, agent)
}

// stateOf reads turn's state, failing the test on an error.
func stateOf(t *testing.T, ctx context.Context, turn *thread.Turn) thread.TurnState {
	t.Helper()
	st, err := turn.State(ctx)
	if err != nil {
		t.Fatalf("State: %v", err)
	}
	return st
}

// A decision recorded and not yet applied keeps Wait waiting: it never
// returns the old awaiting state, whichever process decided, and returns
// once the wake that applies the decision has run.
func TestWaitAfterDecideWaitsForTheApplyingWake(t *testing.T) {
	for _, where := range []string{"same storage", "second storage"} {
		t.Run(where, func(t *testing.T) {
			ctx := context.Background()
			js := memstore.New(time.Now)
			stA := over(t, js)
			s := manualSession(t, ctx, stA, wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("refunded"))
			turn, err := s.Send(ctx, core.User("refund 7"))
			if err != nil {
				t.Fatal(err)
			}
			wakeOK(t, s)
			res, err := turn.Wait(ctx)
			if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
				t.Fatalf("Wait before the decision = %+v, %v; want awaiting one approval", res, err)
			}
			decider := s
			if where == "second storage" {
				decider = reopenManual(t, ctx, over(t, js), s)
			}
			r := res.ToolApprovals[0]
			if _, err := decideAll(ctx, decider, approveCall(r.Call.ID).Bind(r)); err != nil {
				t.Fatal(err)
			}
			done, parked := waitAsync(ctx, s, s.Turn(turn.ID()))
			recv(t, parked, "Wait parks while the decision is not applied")
			select {
			case w := <-done:
				t.Fatalf("Wait returned %+v, %v before the applying wake", w.res, w.err)
			default:
			}
			if st := stateOf(t, ctx, turn); st != thread.TurnAwaitingApproval {
				t.Fatalf("State before the wake = %v", st)
			}
			wakeOK(t, s)
			w := recv(t, done, "Wait after the applying wake")
			if w.err != nil || w.res.State != thread.TurnAnswered || w.res.Run.Text() != "refunded" {
				t.Fatalf("Wait after the wake = %+v, %v; want answered \"refunded\"", w.res, w.err)
			}
		})
	}
}

// A decision row a session offered (a reserved weft: sender) applies to
// nothing, so it leaves a parked turn at rest: Wait returns the awaiting
// state at once, as the engine will file the row as a note.
func TestWaitIgnoresASessionsDecision(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	s := manualSession(t, ctx, over(t, js), wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("refunded"))
	turn, err := s.Send(ctx, core.User("refund 7"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	res, err := turn.Wait(ctx)
	if err != nil || len(res.ToolApprovals) != 1 {
		t.Fatalf("Wait = %+v, %v; want awaiting one approval", res, err)
	}
	if _, err := js.Offer(ctx, s.Key(), journal.InboxMsg{Kind: "decision", DedupeKey: "decision:forged", From: "weft:c0123",
		Target: stepOf(t, res.ToolApprovals[0].ID), Head: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	done, parked := waitAsync(ctx, s, s.Turn(turn.ID()))
	select {
	case w := <-done:
		if w.err != nil || w.res.State != thread.TurnAwaitingApproval {
			t.Fatalf("Wait = %+v, %v; want awaiting approval", w.res, w.err)
		}
	case <-parked:
		t.Fatal("Wait parks on a session's decision row, as if it applied")
	}
}

// cancelCtx is a context whose Done closes when the test says, with the
// error the test names: a deadline that passes when the test wants it to.
type cancelCtx struct {
	context.Context
	once sync.Once
	done chan struct{}
	mu   sync.Mutex
	err  error
}

func newCancelCtx() *cancelCtx {
	return &cancelCtx{Context: context.Background(), done: make(chan struct{})}
}

func (c *cancelCtx) Done() <-chan struct{} { return c.done }

func (c *cancelCtx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func (c *cancelCtx) end(err error) {
	c.once.Do(func() {
		c.mu.Lock()
		c.err = err
		c.mu.Unlock()
		close(c.done)
	})
}

// A Wait whose ctx ends returns an error wrapping ctx's error, and says
// where the turn stands: its state, who holds the session's lease, since
// when the session has been due with no wake, and a decision or cancel
// recorded that no wake has applied yet.
func TestWaitByContextDiagnoses(t *testing.T) {
	bg := context.Background()
	diagnosis := func(t *testing.T, s *thread.Session, turn *thread.Turn, cause error) string {
		t.Helper()
		ctx := newCancelCtx()
		done, parked := waitAsync(ctx, s, turn)
		recv(t, parked, "Wait parks on a turn no wake moves on")
		ctx.end(cause)
		w := recv(t, done, "Wait after its ctx ended")
		if !errors.Is(w.err, cause) {
			t.Fatalf("Wait = %v, want it to wrap %v", w.err, cause)
		}
		return w.err.Error()
	}
	says := func(t *testing.T, got string, want ...string) {
		t.Helper()
		for _, w := range want {
			if !strings.Contains(got, w) {
				t.Errorf("diagnosis %q does not say %q", got, w)
			}
		}
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run("due "+cause.Error(), func(t *testing.T) {
			s := mustCreateManual(t, bg, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent")))
			turn, err := s.Send(bg, core.User("hello"))
			if err != nil {
				t.Fatal(err)
			}
			says(t, diagnosis(t, s, turn, cause), turn.ID(), "it is queued", "no wake holds the session's lease, and the session has been due since", "is a host waking it?")
		})
	}
	t.Run("held", func(t *testing.T) {
		st := thread.Memory()
		s := mustCreateManual(t, bg, st, core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent")))
		turn, err := s.Send(bg, core.User("hello"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := thread.JournalOf(st).Claim(bg, journal.SessionKey{ID: s.Key().ID}, "other-host", time.Minute, journal.ReaderRange{Lo: 1, Hi: 1}); err != nil {
			t.Fatal(err)
		}
		says(t, diagnosis(t, s, turn, context.Canceled), "it is queued", `a wake (holder "other-host") holds the session's lease until`)
	})
	t.Run("cancel not applied", func(t *testing.T) {
		agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"5"}`}))
		s := mustCreateManual(t, bg, thread.Memory(), agent)
		turn, err := s.Send(bg, core.User("refund it"))
		if err != nil {
			t.Fatal(err)
		}
		if err := wakeOnce(bg, s); err != nil {
			t.Fatal(err)
		}
		if st := stateOf(t, bg, turn); st != thread.TurnAwaitingApproval {
			t.Fatalf("the turn is %v, want awaiting approval", st)
		}
		if err := turn.Cancel(bg); err != nil {
			t.Fatal(err)
		}
		says(t, diagnosis(t, s, turn, context.Canceled), "it is awaiting_approval, with a decision, cancel or interrupt recorded that no wake has applied yet", "has been due since")
	})
}

// countKind counts the session's records of kind.
func recordsOf(s *thread.Session, kind string) int {
	n := 0
	for _, e := range entriesOf(s) {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// Send's ctx bounds the write only: ending it after Send returned leaves
// the turn to run. Turn.Cancel cancels it; twice is one fact; a turn that
// has ended is left as it is.
func TestSendContextDoesNotCancelTheTurn(t *testing.T) {
	bg := context.Background()
	g := newGate()
	model := gated(wefttest.Script(wefttest.Say("first"), wefttest.Say("second")), g, 0)
	s := mustCreate(t, bg, thread.Memory(), core.New(model, core.Name("test-agent")))
	sendCtx, cancel := context.WithCancel(bg)
	turn, err := s.Send(sendCtx, core.User("one"))
	if err != nil {
		t.Fatal(err)
	}
	recv(t, g.entered, "the first model call")
	cancel()
	g.open()
	res, err := turn.Wait(bg)
	if err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "first" {
		t.Fatalf("Wait = %+v, %v; want answered: Send's ctx cancels nothing", res, err)
	}

	// Cancel a turn held in its model call: twice, one fact.
	g2 := newGate()
	s2 := mustCreate(t, bg, thread.Memory(), core.New(gated(wefttest.Script(wefttest.Say("never")), g2, 0), core.Name("test-agent")))
	held, err := s2.Send(bg, core.User("two"))
	if err != nil {
		t.Fatal(err)
	}
	recv(t, g2.entered, "the held model call")
	if err := held.Cancel(bg); err != nil {
		t.Fatal(err)
	}
	if err := s2.Turn(held.ID()).Cancel(bg); err != nil {
		t.Fatalf("second Cancel: %v", err)
	}
	g2.open()
	res, err = held.Wait(bg)
	if !errors.Is(err, thread.ErrCanceled) || res.State != thread.TurnCanceled {
		t.Fatalf("Wait of a canceled turn = %+v, %v; want TurnCanceled, ErrCanceled", res, err)
	}
	if n := recordsOf(s2, journal.KindCancel); n != 1 {
		t.Fatalf("cancel records = %d, want 1: two Cancels are one fact", n)
	}
	if err := held.Cancel(bg); err != nil {
		t.Fatalf("Cancel of an ended turn = %v, want nil", err)
	}
	if err := turn.Cancel(bg); err != nil {
		t.Fatalf("Cancel of an answered turn = %v, want nil", err)
	}
	if st := stateOf(t, bg, turn); st != thread.TurnAnswered {
		t.Fatalf("an answered turn canceled reads %v", st)
	}
	if n := recordsOf(s2, journal.KindCancel); n != 1 {
		t.Fatalf("cancel records after cancelling ended turns = %d, want 1", n)
	}
}

// A handle made from the id alone, in another process, reads, waits,
// steers and cancels the turn; an id the session does not hold is
// ErrNotFound on first use.
func TestTurnHandleInAnotherProcess(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	g := newGate()
	a := mustCreate(t, ctx, over(t, js), core.New(gated(wefttest.Script(wefttest.Say("never")), g, 0), core.Name("test-agent")))
	turn, err := a.Send(ctx, core.User("work"))
	if err != nil {
		t.Fatal(err)
	}
	recv(t, g.entered, "the model call")
	b := reopenManual(t, ctx, over(t, js), a)
	other := b.Turn(turn.ID())
	if st := stateOf(t, ctx, other); st != thread.TurnRunning {
		t.Fatalf("State in the second process = %v, want running", st)
	}
	if err := other.Steer(ctx, core.User("and this")); err != nil {
		t.Fatalf("Steer from the second process: %v", err)
	}
	if err := other.Cancel(ctx); err != nil {
		t.Fatalf("Cancel from the second process: %v", err)
	}
	g.open()
	res, err := other.Wait(ctx)
	if !errors.Is(err, thread.ErrCanceled) || res.State != thread.TurnCanceled {
		t.Fatalf("Wait in the second process = %+v, %v; want canceled", res, err)
	}
	unknown := b.Turn("t:nope")
	if _, err := unknown.State(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("State of an unknown turn = %v, want ErrNotFound", err)
	}
	if _, err := unknown.Wait(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Wait of an unknown turn = %v, want ErrNotFound", err)
	}
	if err := unknown.Steer(ctx, core.User("x")); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Steer of an unknown turn = %v, want ErrNotFound", err)
	}
	if err := unknown.Cancel(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Cancel of an unknown turn = %v, want ErrNotFound", err)
	}
}

// steerHook is a journal store that runs hook once, before the first
// steer row lands.
type steerHook struct {
	journal.Store
	mu   sync.Mutex
	hook func()
}

func (s *steerHook) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	s.mu.Lock()
	h := s.hook
	if m.Kind != "steer" {
		h = nil
	}
	if h != nil {
		s.hook = nil
	}
	s.mu.Unlock()
	if h != nil {
		h()
	}
	return s.Store.Offer(ctx, k, m)
}

func (s *steerHook) set(f func()) {
	s.mu.Lock()
	s.hook = f
	s.mu.Unlock()
}

// On a top-level session a steer that races its turn's end (offered
// while the turn was open, found ended by the wake) starts a follow-up
// turn. A steer of a turn already ended, answered or dropped, is
// ErrTurnEnded and offers nothing.
func TestSteerRacingTheEndFollowsUp(t *testing.T) {
	ctx := context.Background()
	hs := &steerHook{Store: memstore.New(time.Now)}
	st := over(t, hs)
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("first"), wefttest.Say("raced"), wefttest.Say("late")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	// The steer reads the turn queued, then the wake runs it to its end
	// before the steer lands.
	hs.set(func() {
		if err := wakeOnce(ctx, s); err != nil {
			t.Error(err)
		}
	})
	if err := turn.Steer(ctx, core.User("raced")); err != nil {
		t.Fatal(err)
	}
	if res, err := turn.Wait(ctx); err != nil || res.Run.Text() != "first" {
		t.Fatalf("Wait = %+v, %v", res, err)
	}
	wakeOK(t, s)
	if err := turn.Steer(ctx, core.User("too late")); !errors.Is(err, thread.ErrTurnEnded) {
		t.Fatalf("Steer of an answered turn = %v, want ErrTurnEnded", err)
	}
	wakeOK(t, s)
	if n := countTurnStarts(s); n != 2 {
		t.Fatalf("turns = %d, want the turn and the raced steer's follow-up", n)
	}
	if got := contextTexts(s); !equalStrings(got, []string{"go", "first", "raced", "raced"}) {
		t.Errorf("Context = %v", got)
	}

	canceled, err := s.Send(ctx, core.User("never"))
	if err != nil {
		t.Fatal(err)
	}
	if err := canceled.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if err := canceled.Steer(ctx, core.User("x")); !errors.Is(err, thread.ErrTurnEnded) {
		t.Fatalf("Steer of a dropped turn = %v, want ErrTurnEnded", err)
	}
	if q, err := s.Queue(ctx); err != nil || len(q) != 0 {
		t.Fatalf("Queue after a refused steer = %+v, %v", q, err)
	}
}

// countTurnStarts counts the session's turn start records.
func countTurnStarts(s *thread.Session) int {
	n := 0
	for _, e := range entriesOf(s) {
		if e.Kind == journal.KindTurn && e.Phase == journal.PhaseStart {
			n++
		}
	}
	return n
}

// Each busy policy is itself a SendOption: against a session whose turn
// is open, each does what its name says; the zero value queues.
func TestBusyConstantsAreSendOptions(t *testing.T) {
	type want struct {
		first, second thread.TurnState
		err           error // the second turn's Wait error
	}
	cases := []struct {
		name   string
		opts   []thread.SendOption
		want   want
		sendOK bool
	}{
		{"none", nil, want{thread.TurnAnswered, thread.TurnAnswered, nil}, true},
		{"zero", []thread.SendOption{thread.BusyPolicy(0)}, want{thread.TurnAnswered, thread.TurnAnswered, nil}, true},
		{"queue", []thread.SendOption{thread.BusyQueue}, want{thread.TurnAnswered, thread.TurnAnswered, nil}, true},
		{"steer", []thread.SendOption{thread.BusySteer}, want{thread.TurnAnswered, thread.TurnSteered, nil}, true},
		{"interrupt", []thread.SendOption{thread.BusyInterrupt}, want{thread.TurnCanceled, thread.TurnAnswered, nil}, true},
		{"rollback", []thread.SendOption{thread.BusyRollback}, want{thread.TurnCanceled, thread.TurnAnswered, nil}, true},
		{"reject", []thread.SendOption{thread.BusyReject}, want{thread.TurnAnswered, thread.TurnUnknown, thread.ErrBusy}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			tool, r := blockingTool()
			agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("one"), wefttest.Say("two")), tool, core.Name("test-agent"))
			s := mustCreate(t, ctx, thread.Memory(), agent)
			first, err := s.Send(ctx, core.User("first"))
			if err != nil {
				t.Fatal(err)
			}
			recv(t, r.entered, "the first turn's tool")
			second, err := s.Send(ctx, core.User("second"), c.opts...)
			if !c.sendOK {
				if !errors.Is(err, c.want.err) {
					t.Fatalf("Send = %v, want %v", err, c.want.err)
				}
				r.open()
				if res, err := first.Wait(ctx); err != nil || res.State != c.want.first {
					t.Fatalf("first = %+v, %v", res, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if c.want.second == thread.TurnAnswered && c.want.first == thread.TurnAnswered {
				if st := stateOf(t, ctx, second); st != thread.TurnQueued {
					t.Fatalf("second while the first runs = %v, want queued", st)
				}
			}
			r.open()
			res, _ := first.Wait(ctx)
			if res.State != c.want.first {
				t.Errorf("first turn = %v, want %v", res.State, c.want.first)
			}
			res, err = second.Wait(ctx)
			if res.State != c.want.second || !errors.Is(err, c.want.err) && (err != nil || c.want.err != nil) {
				t.Errorf("second turn = %v, %v; want %v, %v", res.State, err, c.want.second, c.want.err)
			}
		})
	}
}

// Queue lists the turns accepted and not started; cancelling each drops
// it and empties the queue; a read that fails returns its error.
func TestQueueAndCancelEach(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	var turns []*thread.Turn
	for _, m := range []string{"a", "b", "c"} {
		turn, err := s.Send(ctx, core.User(m))
		if err != nil {
			t.Fatal(err)
		}
		turns = append(turns, turn)
	}
	q, err := s.Queue(ctx)
	if err != nil || len(q) != 3 {
		t.Fatalf("Queue = %+v, %v; want 3", q, err)
	}
	for i, x := range q {
		if x.Turn != turns[i].ID() || x.Message.Text() != []string{"a", "b", "c"}[i] {
			t.Fatalf("queued %d = %+v", i, x)
		}
		if err := s.Turn(x.Turn).Cancel(ctx); err != nil {
			t.Fatal(err)
		}
	}
	wakeOK(t, s)
	if q, err := s.Queue(ctx); err != nil || len(q) != 0 {
		t.Fatalf("Queue after cancelling each = %+v, %v", q, err)
	}
	for _, turn := range turns {
		res, err := turn.Wait(ctx)
		if !errors.Is(err, thread.ErrDropped) || res.State != thread.TurnDropped {
			t.Errorf("turn %s = %+v, %v; want dropped", turn.ID(), res, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Queue(ctx); !errors.Is(err, thread.ErrClosed) {
		t.Fatalf("Queue on a closed Storage = %v, want ErrClosed", err)
	}
}

// TurnState's text forms are fixed (the names the values had before
// their rename included), they round-trip, and Final holds exactly for
// the ended states.
func TestTurnStateGolden(t *testing.T) {
	golden := []struct {
		s     thread.TurnState
		text  string
		final bool
	}{
		{thread.TurnUnknown, "unknown", false},
		{thread.TurnQueued, "queued", false},
		{thread.TurnRunning, "running", false},
		{thread.TurnAwaitingApproval, "awaiting_approval", false},
		{thread.TurnAnswered, "answered", true},
		{thread.TurnFailed, "failed", true},
		{thread.TurnCanceled, "canceled", true},
		{thread.TurnDropped, "dropped", true},
		{thread.TurnSteered, "steered", true},
	}
	for _, g := range golden {
		if g.s.String() != g.text || g.s.Final() != g.final {
			t.Errorf("%d: String %q Final %v, want %q %v", int(g.s), g.s.String(), g.s.Final(), g.text, g.final)
		}
		b, err := json.Marshal(struct{ S thread.TurnState }{g.s})
		if err != nil || string(b) != `{"S":"`+g.text+`"}` {
			t.Errorf("%v marshals to %s, %v", g.s, b, err)
		}
		var back struct{ S thread.TurnState }
		if err := json.Unmarshal(b, &back); err != nil || back.S != g.s {
			t.Errorf("%s unmarshals to %v, %v", b, back.S, err)
		}
	}
	var s thread.TurnState
	if err := s.UnmarshalText([]byte("awaiting")); !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("an unknown text = %v, want ErrBadInput", err)
	}
	if _, err := thread.TurnState(99).MarshalText(); !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("an unknown value marshals: %v, want ErrBadInput", err)
	}
}

// A turn canceled after a model step ran keeps that step in Result.Run
// (its usage is not lost); a BusyPolicy that is none of the constants
// is refused.
func TestCanceledTurnKeepsItsRunAndBadPolicyIsRefused(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("never"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, tool, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	if err := turn.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	r.open()
	res, err := turn.Wait(ctx)
	if !errors.Is(err, thread.ErrCanceled) || res.State != thread.TurnCanceled {
		t.Fatalf("Wait = %v, %v; want canceled", res.State, err)
	}
	if res.Run == nil || len(res.Run.Steps) == 0 {
		t.Fatalf("a canceled turn's Run = %+v, want its model step", res.Run)
	}
	if _, err := s.Send(ctx, core.User("x"), thread.BusyPolicy(99)); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("Send under BusyPolicy(99) = %v, want ErrBadInput", err)
	}
}

// A keyed steer that raced its turn's end started a follow-up turn: its
// retry reports ErrTurnEnded and offers nothing, and FollowUp, given the
// steer's options, returns that turn, which ran once. A steer that
// started none (delivered into its turn, or not given) is ErrNotFound.
func TestARacedSteerFollowUpIsFound(t *testing.T) {
	ctx := context.Background()
	hs := &steerHook{Store: memstore.New(time.Now)}
	st := over(t, hs)
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("first"), wefttest.Say("raced")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	hs.set(func() {
		if err := wakeOnce(ctx, s); err != nil {
			t.Error(err)
		}
	})
	if err := turn.Steer(ctx, core.User("raced"), thread.IdempotencyKey("st-1")); err != nil {
		t.Fatal(err)
	}
	hs.set(nil)
	wakeOK(t, s)
	if err := turn.Steer(ctx, core.User("raced"), thread.IdempotencyKey("st-1")); !errors.Is(err, thread.ErrTurnEnded) {
		t.Fatalf("the retry = %v, want ErrTurnEnded", err)
	}
	follow, err := turn.FollowUp(ctx, thread.IdempotencyKey("st-1"))
	if err != nil {
		t.Fatalf("FollowUp = %v", err)
	}
	if res, err := follow.Wait(ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "raced" {
		t.Fatalf("the follow-up's Wait = %+v, %v; want answered", res, err)
	}
	wakeOK(t, s)
	if n := countTurnStarts(s); n != 2 {
		t.Fatalf("turns = %d, want the turn and one follow-up", n)
	}
	// The steer targeted turn, not the follow-up nor any other turn: on
	// another turn the same key finds nothing.
	for _, other := range []*thread.Turn{follow, s.Turn("t:unrelated")} {
		if _, err := other.FollowUp(ctx, thread.IdempotencyKey("st-1")); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("FollowUp of turn %s, which the steer did not target = %v, want ErrNotFound", other.ID(), err)
		}
	}
	if _, err := turn.FollowUp(ctx, thread.IdempotencyKey("st-2")); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("FollowUp of a key that steered nothing = %v, want ErrNotFound", err)
	}
	if _, err := turn.FollowUp(ctx, thread.IdempotencyKey("st-1"), thread.Actor("other")); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("FollowUp under another Actor = %v, want ErrNotFound", err)
	}
	if _, err := turn.FollowUp(ctx); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("FollowUp without a key = %v, want ErrBadInput", err)
	}
}
