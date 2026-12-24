package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"reflect"
	"runtime"
	"strings"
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

// eventsAgent plays one turn: a step that says a text and calls a plain
// tool, an approval-gated tool and a sync subagent (eventsLeaf), then a
// step that answers.
func eventsAgent() *core.Agent {
	lookup := core.Tool("lookup", "Look up.", func(context.Context, struct{}) (string, error) { return "found", nil }, core.NoApproval())
	refund := core.Tool("refund", "Refund.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval(), core.AllowAlways())
	return core.New(wefttest.Script(
		wefttest.Raw(
			core.ModelTextDelta{Text: "Checking."},
			core.ModelToolCall{ID: "c1", Name: "lookup", Args: json.RawMessage(`{}`)},
			core.ModelToolCall{ID: "c2", Name: "refund", Args: json.RawMessage(`{}`)},
			core.ModelToolCall{ID: "c3", Name: "leaf", Args: json.RawMessage(`{"prompt":"q"}`)},
			core.ModelFinish{Reason: core.StopToolCalls, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}},
		),
		wefttest.Say("All done."),
	), lookup, refund, core.Name("test-agent"))
}

// eventsLeaf is eventsAgent's subagent "leaf", whose definition answers
// "leaf answer".
func eventsLeaf() thread.DefineOption {
	leaf, err := thread.Define("leaf", core.New(wefttest.Script(wefttest.Say("leaf answer"))))
	if err != nil {
		panic(err)
	}
	return thread.Subagent("leaf", "Ask the leaf.", leaf, thread.ToolPolicy(core.NoApproval()))
}

// wantKinds is the event sequence of eventsAgent's turn.
var wantKinds = []string{
	"RunStart",
	"StepStart", "TextDelta", "StepFinish",
	"ToolStart",                      // lookup
	"ToolApprovalRequested",          // the refund waits for a person
	"ToolStart",                      // the subagent
	"ToolFinish",                     // lookup
	"nested:RunFinish", "ToolFinish", // the subagent
	"ToolApprovalDecided", "ToolStart", "ToolFinish", // the refund, approved, runs
	"StepStart", "TextDelta", "StepFinish",
	"RunFinish",
}

// events ranges seq to its end, failing the test on an error.
func events(t *testing.T, seq iter.Seq2[thread.TurnEvent, error]) []thread.TurnEvent {
	t.Helper()
	var out []thread.TurnEvent
	for ev, err := range seq {
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		out = append(out, ev)
	}
	return out
}

// drain ranges seq to its end and returns the number of events and the
// error it ended with.
func drain(seq iter.Seq2[thread.TurnEvent, error]) (int, error) {
	n := 0
	for _, err := range seq {
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

// recorded is what turn id's records yield now: the events up to the
// end of what is recorded, read by an iterator stopped where it would
// wait.
func recorded(t *testing.T, s *thread.Session, id string) []thread.TurnEvent {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	thread.SetTestHookWaiting(s, cancel)
	defer thread.SetTestHookWaiting(s, nil)
	var out []thread.TurnEvent
	for ev, err := range s.Turn(id).Events(ctx) {
		if errors.Is(err, context.Canceled) {
			break
		}
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		out = append(out, ev)
	}
	return out
}

// eventKinds names each event's type, a Nested by its inner one.
func eventKinds(evs []thread.TurnEvent) []string {
	out := make([]string, len(evs))
	for i, ev := range evs {
		if n, ok := ev.Event.(core.Nested); ok {
			out[i] = "nested:" + reflect.TypeOf(n.Event).Name()
			continue
		}
		out[i] = reflect.TypeOf(ev.Event).Name()
	}
	return out
}

// checkSeqs fails unless every Seq is above 0 and above the one before.
func checkSeqs(t *testing.T, evs []thread.TurnEvent) {
	t.Helper()
	var last uint64
	for i, ev := range evs {
		if ev.Seq == 0 || ev.Seq <= last {
			t.Fatalf("event %d (%T) has Seq %d after %d", i, ev.Event, ev.Seq, last)
		}
		last = ev.Seq
	}
}

// driveTo wakes s until turn is in state want, calling step after each
// wake.
func driveTo(t *testing.T, ctx context.Context, s *thread.Session, turn *thread.Turn, want thread.TurnState, step func()) {
	t.Helper()
	for i := 0; stateOf(t, ctx, turn) != want; i++ {
		if i == 50 {
			t.Fatalf("turn did not reach %v in 50 wakes: it is %v", want, stateOf(t, ctx, turn))
		}
		wakeOK(t, s)
		for _, id := range childrenOf(t, ctx, s) {
			c, err := openChild(ctx, s, id)
			if err != nil {
				t.Fatal(err)
			}
			wakeOK(t, c)
		}
		step()
	}
}

// approveRefund approves the refund eventsAgent's turn parked on.
func approveRefund(t *testing.T, ctx context.Context, s *thread.Session) {
	t.Helper()
	p := mustPending(t, s)
	if len(p) != 1 || p[0].Call.ID != "c2" {
		t.Fatalf("Pending = %+v, want the refund", p)
	}
	if _, err := decideAll(ctx, s, approveCall("c2").Bind(p[0])); err != nil {
		t.Fatal(err)
	}
}

// runScenario runs eventsAgent's turn on s, waking it itself, to its end:
// parked on the refund, approved, answered. step runs after each change.
func runScenario(t *testing.T, ctx context.Context, s *thread.Session, step func(id string)) *thread.Turn {
	t.Helper()
	turn, err := s.Send(ctx, core.User("refund order 7"))
	if err != nil {
		t.Fatal(err)
	}
	each := func() { step(turn.ID()) }
	each()
	driveTo(t, ctx, s, turn, thread.TurnAwaitingApproval, each)
	approveRefund(t, ctx, s)
	each()
	driveTo(t, ctx, s, turn, thread.TurnAnswered, each)
	return turn
}

func noStep(string) {}

// pump receives from got until want events arrived, moving clk (when
// set) while nothing comes, so a poll on it runs; it fails the test past
// the guard.
func pump(t *testing.T, got <-chan thread.TurnEvent, have []thread.TurnEvent, want int, clk *threadtest.Clock) []thread.TurnEvent {
	t.Helper()
	start := time.Now()
	for len(have) < want {
		select {
		case ev := <-got:
			have = append(have, ev)
			continue
		default:
		}
		if clk != nil {
			clk.Advance(time.Second)
		}
		runtime.Gosched()
		if time.Since(start) > guard {
			t.Fatalf("the reader has %d events, want %d: %v", len(have), want, eventKinds(have))
		}
	}
	return have
}

// follow ranges seq on its own goroutine, sending each event on the
// first channel and the error it ended with (nil at the turn's end) on
// the second.
func follow(seq iter.Seq2[thread.TurnEvent, error]) (<-chan thread.TurnEvent, <-chan error) {
	got, done := make(chan thread.TurnEvent, 256), make(chan error, 1)
	go func() {
		for ev, err := range seq {
			if err != nil {
				done <- err
				return
			}
			got <- ev
		}
		done <- nil
	}()
	return got, done
}

// A turn's events are rebuilt from its records: a reader on another
// Storage over the same store (another process) yields the same events,
// Seqs and payloads as a reader on the Storage whose Session ran the
// turn, once it has ended and while it runs, followed live wake by
// wake.
func TestTurnEventsSameInEveryProcess(t *testing.T) {
	ctx := context.Background()
	t.Run("ended", func(t *testing.T) {
		js := memstore.New(time.Now)
		a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
		turn := runScenario(t, ctx, a, noStep)
		here := events(t, turn.Events(ctx))
		checkSeqs(t, here)
		if got := eventKinds(here); !reflect.DeepEqual(got, wantKinds) {
			t.Fatalf("events = %v\nwant %v", got, wantKinds)
		}
		b := reopenManual(t, ctx, over(t, js), a)
		if there := events(t, b.Turn(turn.ID()).Events(ctx)); !reflect.DeepEqual(here, there) {
			t.Fatalf("another process yields\n%+v\nwant\n%+v", there, here)
		}
		checkPayloads(t, turn.ID(), here)
	})
	t.Run("while it runs", func(t *testing.T) {
		js := memstore.New(time.Now)
		clk := newFakeClock()
		a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
		b := reopenManual(t, ctx, over(t, js, thread.WithClock(clk)), a)
		var (
			live    []thread.TurnEvent
			got     <-chan thread.TurnEvent
			done    <-chan error
			matched int
		)
		turn := runScenario(t, ctx, a, func(id string) {
			if got == nil {
				got, done = follow(b.Turn(id).Events(ctx))
			}
			want := recorded(t, a, id)
			live = pump(t, got, live, len(want), clk)
			if !reflect.DeepEqual(live, want) {
				t.Fatalf("live in another process\n%v\nwant\n%v", eventKinds(live), eventKinds(want))
			}
			matched++
		})
		if err := recv(t, done, "the live reader ends with the turn"); err != nil {
			t.Fatalf("the live reader ended with %v", err)
		}
		if all := events(t, turn.Events(ctx)); !reflect.DeepEqual(live, all) {
			t.Fatalf("followed live\n%v\nwant\n%v", eventKinds(live), eventKinds(all))
		}
		if matched < 4 {
			t.Fatalf("compared at %d points, want one per wake", matched)
		}
	})
}

// checkPayloads checks the events' content against eventsAgent's turn.
func checkPayloads(t *testing.T, turnID string, evs []thread.TurnEvent) {
	t.Helper()
	if rs := evs[0].Event.(core.RunStart); rs.ID != turnID || rs.Agent != "test-agent" {
		t.Errorf("RunStart = %+v, want the turn's id and the agent's name", rs)
	}
	if d := evs[2].Event.(core.TextDelta); d.Text != "Checking." || d.RunID != turnID {
		t.Errorf("first step text = %+v", d)
	}
	if f := evs[3].Event.(core.StepFinish); f.Index != 0 || f.Reason != core.StopToolCalls || f.Usage.OutputTokens != 5 {
		t.Errorf("first StepFinish = %+v", f)
	}
	if s := evs[4].Event.(core.ToolStart); s.CallID != "c1" || s.Name != "lookup" {
		t.Errorf("lookup's ToolStart = %+v", s)
	}
	req := evs[5].Event.(core.ToolApprovalRequested)
	if req.Call.ID != "c2" || req.Call.Name != "refund" || req.ID == "" || req.Approvers != 1 || !req.AllowAlways || req.ExpiresAt.IsZero() {
		t.Errorf("the refund's ToolApprovalRequested = %+v", req)
	}
	if s := evs[6].Event.(core.ToolStart); s.CallID != "c3" || s.Name != "leaf" {
		t.Errorf("the subagent's ToolStart = %+v", s)
	}
	if f := evs[7].Event.(core.ToolFinish); f.CallID != "c1" || f.Content != "found" || f.IsError {
		t.Errorf("lookup's ToolFinish = %+v", f)
	}
	n := evs[8].Event.(core.Nested)
	if rf, ok := n.Event.(core.RunFinish); !ok || n.CallID != "c3" || rf.RunID == "" {
		t.Errorf("the subagent's Nested = %+v, want its RunFinish under call c3", n)
	}
	if f := evs[9].Event.(core.ToolFinish); f.CallID != "c3" || f.Content != "leaf answer" {
		t.Errorf("the subagent's ToolFinish = %+v", f)
	}
	if d := evs[10].Event.(core.ToolApprovalDecided); d.ID != req.ID || d.CallID != "c2" || d.Outcome != core.OutcomeApprove || d.Actor == "" {
		t.Errorf("the refund's ToolApprovalDecided = %+v", d)
	}
	if s := evs[11].Event.(core.ToolStart); s.CallID != "c2" || s.Name != "refund" {
		t.Errorf("the refund's ToolStart = %+v", s)
	}
	if f := evs[12].Event.(core.ToolFinish); f.CallID != "c2" || f.Content != "refunded" {
		t.Errorf("the refund's ToolFinish = %+v", f)
	}
	if s := evs[13].Event.(core.StepStart); s.Index != 1 {
		t.Errorf("second StepStart = %+v", s)
	}
	if d := evs[14].Event.(core.TextDelta); d.Text != "All done." {
		t.Errorf("second step text = %+v", d)
	}
	if rf := evs[16].Event.(core.RunFinish); rf.RunID != turnID || rf.Steps != 2 || rf.Usage.OutputTokens != 10 {
		t.Errorf("RunFinish = %+v, want 2 steps and their usage", rf)
	}
	var seq int64
	for _, ev := range evs {
		var inner int64
		switch e := ev.Event.(type) {
		case core.ToolStart:
			inner = e.Seq
		case core.ToolFinish:
			inner = e.Seq
		case core.Nested:
			inner = e.Seq
		case core.ToolApprovalRequested:
			inner = e.Seq
		case core.ToolApprovalDecided:
			inner = e.Seq
		default:
			continue
		}
		if inner != seq+1 {
			t.Errorf("%T has the run Seq %d after %d", ev.Event, inner, seq)
		}
		seq = inner
	}
	b, err := json.Marshal(evs)
	if err != nil {
		t.Fatal(err)
	}
	var back []thread.TurnEvent
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(back, evs) {
		t.Errorf("a JSON round trip gives\n%+v\nwant\n%+v", back, evs)
	}
}

// After(seq) yields exactly the events after seq, for every prefix of a
// turn's events, including a seq between two events of one record (a
// step's text and its StepFinish); a read that starts at a step's text
// after its StepStart first yields that StepStart again, with Seq 0.
func TestTurnEventsAfterEveryPrefix(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
	turn := runScenario(t, ctx, a, noStep)
	all := events(t, turn.Events(ctx))
	b := reopenManual(t, ctx, over(t, js), a)
	for k := 0; k <= len(all); k++ {
		var after uint64
		if k > 0 {
			after = all[k-1].Seq
		}
		got := events(t, b.Turn(turn.ID()).Events(ctx, thread.After(after)))
		want := all[k:]
		if _, text := firstEvent(want).(core.TextDelta); text {
			want = append([]thread.TurnEvent{{Event: all[k-1].Event}}, want...)
		}
		if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
			t.Fatalf("After(%d) (k=%d) yields %v, want %v", after, k, eventKinds(got), eventKinds(want))
		}
	}
	if got := events(t, turn.Events(ctx, thread.After(all[2].Seq))); len(got) == 0 || eventKinds(got)[0] != "StepFinish" {
		t.Fatalf("After the step's text yields %v first, want its StepFinish", eventKinds(got))
	}
}

// firstEvent is the event of evs[0], nil when there is none.
func firstEvent(evs []thread.TurnEvent) core.Event {
	if len(evs) == 0 {
		return nil
	}
	return evs[0].Event
}

// A reader that reached the end of what is recorded waits, and yields
// the next event once it is appended: at once through the same Storage
// (whose clock never moves), by the poll on the reader's clock through
// another. It ends when the turn ends, and one that stops early leaves
// no goroutine, timer or waiter behind.
func TestTurnEventsFollowLive(t *testing.T) {
	ctx := context.Background()
	for _, where := range []string{"same storage", "second storage"} {
		t.Run(where, func(t *testing.T) {
			js := memstore.New(time.Now)
			clkA, clkB := newFakeClock(), newFakeClock()
			agent := core.New(wefttest.Script(wefttest.Say("first"), wefttest.Say("second")), core.Name("test-agent"))
			a := mustCreateManual(t, ctx, over(t, js, thread.WithClock(clkA)), agent)
			reader, poll := a, (*threadtest.Clock)(nil)
			if where == "second storage" {
				reader, poll = reopenManual(t, ctx, over(t, js, thread.WithClock(clkB)), a), clkB
			}
			turn, err := a.Send(ctx, core.User("hi"))
			if err != nil {
				t.Fatal(err)
			}
			stateOf(t, ctx, turn) // each Storage's cache holds the session: its idle sweep is armed
			stateOf(t, ctx, reader.Turn(turn.ID()))
			runtime.GC()
			base := runtime.NumGoroutine()
			timers := len(clkB.Pending())
			parked := make(chan struct{}, 16)
			thread.SetTestHookWaiting(reader, func() { parked <- struct{}{} })
			got, done := follow(reader.Turn(turn.ID()).Events(ctx))
			recv(t, parked, "the reader waits on a queued turn")
			select {
			case ev := <-got:
				t.Fatalf("an event before any wake: %+v", ev)
			default:
			}
			wakeOK(t, a)
			evs := pump(t, got, nil, 5, poll)
			if k := eventKinds(evs); !reflect.DeepEqual(k, []string{"RunStart", "StepStart", "TextDelta", "StepFinish", "RunFinish"}) {
				t.Fatalf("followed %v", k)
			}
			if err := recv(t, done, "the reader ends with the turn"); err != nil {
				t.Fatalf("the reader ended with %v", err)
			}

			// A reader that breaks out of its loop at its first event,
			// which it waited for.
			next, err := a.Send(ctx, core.User("again"))
			if err != nil {
				t.Fatal(err)
			}
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				for range reader.Turn(next.ID()).Events(ctx) {
					break
				}
			}()
			recv(t, parked, "the second reader waits")
			wakeOK(t, a)
			start := time.Now()
			for waiting := true; waiting; {
				select {
				case <-stopped:
					waiting = false
				default:
					if poll != nil {
						poll.Advance(time.Second)
					}
					runtime.Gosched()
					if time.Since(start) > guard {
						t.Fatal("the second reader did not stop at its first event")
					}
				}
			}
			settleGoroutines(t, base)
			if n := len(clkB.Pending()); n > timers {
				t.Fatalf("%d timers armed on the reader's clock, want at most %d", n, timers)
			}
		})
	}
}

// flakyRead is a store whose next records read fails once failRead is
// armed, and whose next Stat fails once failStat is.
type flakyRead struct {
	journal.Store
	failRead, failStat atomic.Bool
}

func (f *flakyRead) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if f.failStat.CompareAndSwap(true, false) {
		return journal.Stat{}, errFlaky
	}
	return f.Store.Stat(ctx, k)
}

func (f *flakyRead) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if f.failRead.CompareAndSwap(true, false) {
		return nil, errFlaky
	}
	return f.Store.Read(ctx, k, after, limit)
}

// Events fails as its reads fail: an unknown turn is ErrNotFound, a
// session erased under the reader ErrErased, a Storage closed under it
// ErrClosed, a ctx that ends its error, and a read that fails its error,
// yielded, after which Events with After(the last Seq) goes on with no
// gap and no repeat.
func TestTurnEventsErrors(t *testing.T) {
	ctx := context.Background()
	// waiting runs Events for turn id on reader until it waits, then
	// calls act and returns the error the iterator ends with.
	waiting := func(t *testing.T, ctx context.Context, reader *thread.Session, id string, act func()) error {
		t.Helper()
		parked := make(chan struct{}, 16)
		thread.SetTestHookWaiting(reader, func() { parked <- struct{}{} })
		_, done := follow(reader.Turn(id).Events(ctx))
		recv(t, parked, "the reader waits")
		act()
		return recv(t, done, "the reader ends")
	}
	held := func(t *testing.T, st *thread.Storage) (*thread.Session, *thread.Turn) {
		t.Helper()
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("held"))
		if err != nil {
			t.Fatal(err)
		}
		return s, turn
	}

	t.Run("unknown turn", func(t *testing.T) {
		s, _ := held(t, thread.Memory())
		if _, err := drain(s.Turn("t:nope").Events(ctx)); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("Events of an unknown turn = %v, want ErrNotFound", err)
		}
	})
	t.Run("erased", func(t *testing.T) {
		st := thread.Memory()
		s, turn := held(t, st)
		err := waiting(t, ctx, s, turn.ID(), func() {
			if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); err != nil {
				t.Fatal(err)
			}
		})
		if !errors.Is(err, thread.ErrErased) {
			t.Fatalf("Events across an erasure = %v, want ErrErased", err)
		}
	})
	t.Run("closed storage", func(t *testing.T) {
		js := memstore.New(time.Now)
		a, turn := held(t, over(t, js))
		stB := over(t, js)
		b := reopenManual(t, ctx, stB, a)
		if err := waiting(t, ctx, b, turn.ID(), func() { _ = stB.Close() }); !errors.Is(err, thread.ErrClosed) {
			t.Fatalf("Events across Storage.Close = %v, want ErrClosed", err)
		}
		if _, err := drain(b.Turn(turn.ID()).Events(ctx)); !errors.Is(err, thread.ErrClosed) {
			t.Fatalf("Events on a closed Storage = %v, want ErrClosed", err)
		}
	})
	t.Run("ctx ends", func(t *testing.T) {
		s, turn := held(t, thread.Memory())
		cctx, cancel := context.WithCancel(ctx)
		if err := waiting(t, cctx, s, turn.ID(), cancel); !errors.Is(err, context.Canceled) {
			t.Fatalf("Events after its ctx ended = %v, want context.Canceled", err)
		}
	})
	t.Run("a read fails", func(t *testing.T) {
		js := memstore.New(time.Now)
		fl := &flakyRead{Store: js}
		clk := newFakeClock()
		a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
		b := reopenManual(t, ctx, over(t, fl, thread.WithClock(clk)), a)
		turn, err := a.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		driveTo(t, ctx, a, turn, thread.TurnAwaitingApproval, func() {})
		parked := make(chan struct{}, 16)
		thread.SetTestHookWaiting(b, func() { parked <- struct{}{} })
		got, done := follow(b.Turn(turn.ID()).Events(ctx))
		recv(t, parked, "the reader waits on the parked turn")
		fl.failRead.Store(true)
		approveRefund(t, ctx, a)
		driveTo(t, ctx, a, turn, thread.TurnAnswered, func() {})
		var (
			seen   []thread.TurnEvent
			failed error
		)
		start := time.Now()
		for failed == nil {
			select {
			case ev := <-got:
				seen = append(seen, ev)
			case failed = <-done:
				if failed == nil {
					t.Fatal("the reader ended with no error over a failed read")
				}
			default:
				clk.Advance(time.Second)
				runtime.Gosched()
				if time.Since(start) > guard {
					t.Fatal("the reader did not meet the failed read")
				}
			}
		}
		for len(got) > 0 {
			seen = append(seen, <-got)
		}
		if !errors.Is(failed, errFlaky) {
			t.Fatalf("Events over a failing read = %v, want the read's error", failed)
		}
		all := events(t, turn.Events(ctx))
		rest := events(t, b.Turn(turn.ID()).Events(ctx, thread.After(seen[len(seen)-1].Seq)))
		if got := append(seen, rest...); !reflect.DeepEqual(got, all) {
			t.Fatalf("resumed after a failed read: %v, want %v", eventKinds(got), eventKinds(all))
		}
		fl.failStat.Store(true)
		if n, err := drain(b.Turn(turn.ID()).Events(ctx)); n != 0 || !errors.Is(err, errFlaky) {
			t.Fatalf("Events whose first read fails = %d events, %v; want the error and no event", n, err)
		}
	})
}

// Records are the source of every recorded event: a reader far behind
// the turn still yields every one of them, in Seq order, and the step's
// text once (whole, or as the deltas the hub kept for the reader, far
// under its bound), with no error.
func TestTurnEventsNeverLostFromRecords(t *testing.T) {
	ctx := context.Background()
	const n = 40
	turns := make([]wefttest.Step, 0, n+1)
	for range n {
		turns = append(turns, wefttest.ToolCalls(wefttest.Call{Name: "lookup"}))
	}
	turns = append(turns, wefttest.Say("done"))
	lookup := core.Tool("lookup", "Look up.", func(context.Context, struct{}) (string, error) { return "found", nil }, core.NoApproval())
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(turns...), lookup, core.Name("test-agent"), core.MaxSteps(2*n)))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	next, stop := iter.Pull2(turn.Events(ctx))
	defer stop()
	first, err, ok := next()
	if !ok || err != nil {
		t.Fatalf("first event: %v, %v", ok, err)
	}
	if _, err := wait(t, turn); err != nil { // the reader falls behind the whole turn
		t.Fatal(err)
	}
	evs := []thread.TurnEvent{first}
	for {
		ev, err, ok := next()
		if !ok {
			break
		}
		if err != nil {
			t.Fatalf("a reader far behind ended with %v", err)
		}
		evs = append(evs, ev)
	}
	_, rec := split(evs)
	checkSeqs(t, rec)
	if got := reduce(evs); got != strings.Repeat("|", n)+"done" {
		t.Fatalf("the client rule makes %q", got)
	}
	// RunStart; per tool step StepStart, StepFinish, ToolStart,
	// ToolFinish; the answer's StepStart, TextDelta, StepFinish; RunFinish.
	if want := 1 + 4*n + 3 + 1; len(evs) != want {
		t.Fatalf("%d events, want %d: %v", len(evs), want, eventKinds(evs))
	}
}

// A Turn and a Session keep no event of their own: no field reaches an
// event, and a turn whose sending Session is closed yields every event
// from a fresh Storage, and from the closed Session's handle.
func TestTurnEventsKeepNoLog(t *testing.T) {
	eventType := reflect.TypeFor[core.Event]()
	var holds func(ty reflect.Type, seen map[reflect.Type]bool) bool
	holds = func(ty reflect.Type, seen map[reflect.Type]bool) bool {
		if seen[ty] {
			return false
		}
		seen[ty] = true
		switch ty.Kind() {
		case reflect.Interface:
			return ty == eventType
		case reflect.Slice, reflect.Array, reflect.Chan, reflect.Pointer:
			return holds(ty.Elem(), seen)
		case reflect.Map:
			return holds(ty.Key(), seen) || holds(ty.Elem(), seen)
		case reflect.Struct:
			if ty.PkgPath() != reflect.TypeFor[thread.Turn]().PkgPath() {
				return false // another package's type holds no log of this one
			}
			if ty.Name() == "hub" {
				return false // the Storage's hub: live events in flight to readers, bounded per reader, not a log
			}
			for i := range ty.NumField() {
				if holds(ty.Field(i).Type, seen) {
					return true
				}
			}
		}
		return false
	}
	for _, ty := range []reflect.Type{reflect.TypeFor[thread.Session](), reflect.TypeFor[thread.Turn]()} {
		if holds(ty, map[reflect.Type]bool{}) {
			t.Errorf("%v reaches a core.Event: a log of events", ty)
		}
	}
	if n := reflect.TypeFor[thread.Turn]().NumField(); n != 2 {
		t.Errorf("Turn has %d fields, want the session and the id", n)
	}

	ctx := context.Background()
	js := memstore.New(time.Now)
	a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
	turn := runScenario(t, ctx, a, noStep)
	all := events(t, turn.Events(ctx))
	mustClose(t, ctx, a)
	fresh := reopenManual(t, ctx, over(t, js), a)
	if got := events(t, fresh.Turn(turn.ID()).Events(ctx)); !reflect.DeepEqual(got, all) || len(got) != len(wantKinds) {
		t.Fatalf("after Close, a fresh Storage yields %v, want %v", eventKinds(got), eventKinds(all))
	}
	if got := events(t, turn.Events(ctx)); !reflect.DeepEqual(got, all) {
		t.Fatalf("the closed Session's handle yields %v, want %v", eventKinds(got), eventKinds(all))
	}
}
