package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Ported from the format-7 steer_test.go, steer_verb_test.go,
// steer_settle_test.go and send_unwind_test.go. Format 8 has no
// receipt entries: a steer is a `steer` record in the open turn,
// a queued send a queued turn, and a Turn's state tells what
// became of the message (TurnSteered, TurnDropped, a turn of its own).

// inContext reports whether a user message with text is on the context.
func inContext(s *thread.Session, text string) bool {
	for _, m := range messagesOf(s) {
		if m.Role == core.RoleUser && m.Text() == text {
			return true
		}
	}
	return false
}

// A steer sent while the turn's tool runs is delivered after that
// step's results: the next model call ends with the steer, right after
// the tool message, and no second turn starts.
func TestSteerDuringToolStep(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		tool, r := blockingTool()
		model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}, wefttest.Call{Name: "wait"}), wefttest.Say("done"))
		s := mustCreate(t, ctx, st, core.New(model, tool, core.Name("test-agent")))
		t1, err := s.Send(ctx, core.User("convert this"))
		if err != nil {
			t.Fatal(err)
		}
		<-r.entered
		steer, err := s.Send(ctx, core.User("switch to metric units"), thread.BusySteer)
		if err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return inboxRows(t, s) > 0 })
		r.open()
		res, err := wait(t, t1)
		if err != nil || res.Text() != "done" {
			t.Fatalf("turn = %v, %v", res, err)
		}
		if _, err := wait(t, steer); err != nil || stateNow(steer) != thread.TurnSteered {
			t.Fatalf("steer = %v, outcome %v; want delivered", err, stateNow(steer))
		}
		reqs := model.Requests()
		if len(reqs) != 2 {
			t.Fatalf("model called %d times", len(reqs))
		}
		second := reqs[1].Messages
		if n := second[len(second)-1]; n.Role != core.RoleUser || n.Text() != "switch to metric units" {
			t.Errorf("second request ends with %+v, want the steer", n)
		}
		if n := second[len(second)-2]; n.Role != core.RoleTool {
			t.Errorf("message before the steer = %+v, want the tool results", n)
		}
		if ends := countPhase(s, "turn", "start"); ends != 1 {
			t.Errorf("turn starts = %d, want the steer inside the one turn", ends)
		}
	})
}

// countPhase counts the records of kind and phase.
func countPhase(s *thread.Session, kind, phase string) int {
	n := 0
	for _, e := range entriesOf(s) {
		if e.Kind == kind && e.Phase == phase {
			n++
		}
	}
	return n
}

// A steer arriving during what would have been the final model step
// redirects the turn into one more step: the steer is shown to the next
// model call of the same turn.
func TestSteerAtFinalStepRedirects(t *testing.T) {
	ctx := context.Background()
	gate := newGate()
	model := wefttest.Script(wefttest.Say("first answer"), wefttest.Say("redirected"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(gated(model, gate, 0), core.Name("test-agent")))
	t1, err := s.Send(ctx, core.User("q"))
	if err != nil {
		t.Fatal(err)
	}
	<-gate.entered
	steer, err := s.Send(ctx, core.User("actually, shorter"), thread.BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	gate.open()
	res, err := wait(t, t1)
	if err != nil || res.Text() != "redirected" {
		t.Fatalf("turn = %v, %v; want the redirected answer", res, err)
	}
	if _, err := wait(t, steer); err != nil || stateNow(steer) != thread.TurnSteered {
		t.Fatalf("steer = %v, %v", err, stateNow(steer))
	}
	if got := contextTexts(s); !equalStrings(got, []string{"q", "first answer", "actually, shorter", "redirected"}) {
		t.Errorf("Context = %v", got)
	}
}

// A steer never resolves a parked call. Sent while only the approval
// boundary holds the session, the steer joins the parked turn (a steer
// record in the open turn) and the model is shown it once the boundary
// resolves. Format 8: the parked turn is still open, so the steer is
// delivered into it rather than deferred to a follow-up turn (the
// format-7 receipt "deferred" and Turn.Next of a steer are gone).
func TestSteerVsApprovals(t *testing.T) {
	ctx := context.Background()
	gateTool := core.Tool("gate", "", func(context.Context, struct{}) (string, error) { return "g", nil }, core.RequireApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "gate", ID: "g1"}), wefttest.Say("resumed"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, gateTool, core.Name("test-agent")))
	t1, err := s.Send(ctx, core.User("run the gate"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, t1); err != nil || stateNow(t1) != thread.TurnAwaitingApproval {
		t.Fatalf("parked = %v, %v", err, stateNow(t1))
	}
	steer, err := s.Send(ctx, core.User("and then check the totals"), thread.BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if p := mustPending(t, s); len(p) != 1 {
		t.Fatalf("the steer resolved the parked call: pending %v", p)
	}
	next, err := decideAll(ctx, s, approveCall("g1").Bind(mustPending(t, s)[0]))
	if err != nil {
		t.Fatal(err)
	}
	if res, err := wait(t, next); err != nil || res.Text() != "resumed" {
		t.Fatalf("resume = %v, %v", res, err)
	}
	if _, err := wait(t, steer); err != nil || stateNow(steer) != thread.TurnSteered {
		t.Fatalf("steer = %v, %v", err, stateNow(steer))
	}
	last := model.Requests()[1].Messages
	if m := last[len(last)-1]; m.Text() != "and then check the totals" {
		t.Errorf("resumed model call ends with %+v, want the steer", m)
	}
}

// The busy policy is the Send's own: BusySteer delivers the message into
// the open turn; BusyQueue holds it for a turn of its own.
func TestBusyPolicyPerSend(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		send    thread.BusyPolicy
		steered bool
	}{
		{"steer", thread.BusySteer, true},
		{"queue", thread.BusyQueue, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{
				wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("one"), wefttest.Say("two")})
			second, err := s.Send(ctx, core.User("more"), tc.send)
			if err != nil {
				t.Fatal(err)
			}
			if tc.steered {
				eventually(t, func() bool { return inboxRows(t, s) > 0 })
			} else {
				eventually(t, func() bool { return len(queueOf(t, s)) == 1 })
			}
			r.open()
			if _, err := wait(t, first); err != nil {
				t.Fatal(err)
			}
			if _, err := wait(t, second); err != nil {
				t.Fatal(err)
			}
			want := thread.TurnAnswered
			if tc.steered {
				want = thread.TurnSteered
			}
			if stateNow(second) != want {
				t.Errorf("second outcome = %v, want %v", stateNow(second), want)
			}
			if got := countPhase(s, "turn", "start"); (got == 1) != tc.steered {
				t.Errorf("turns = %d", got)
			}
		})
	}
}

// Turn.Cancel of each queued turn drops it before it reaches a model:
// its state is TurnDropped (ErrDropped), nothing of it is shown to a
// model, and the running turn ends normally. Queue lists what is live
// before the cancels. Steers are recorded in the open turn at once and
// cannot be dropped. A dropped turn's input stays on the records.
func TestCancelQueuedTurns(t *testing.T) {
	ctx := context.Background()
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"))
	tool, r := blockingTool()
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, tool, core.Name("test-agent")))
	first, err := s.Send(ctx, core.User("start"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	a, _ := s.Send(ctx, core.User("queued a"))
	b, _ := s.Send(ctx, core.User("queued b"))
	eventually(t, func() bool { return len(queueOf(t, s)) == 2 })
	q := queueOf(t, s)
	if q[0].Message.Text() != "queued a" || q[1].Turn != b.ID() {
		t.Fatalf("Queue = %+v", q)
	}
	for _, x := range q {
		if err := s.Turn(x.Turn).Cancel(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r.open()
	if res, err := wait(t, first); err != nil || res.Text() != "done" {
		t.Fatalf("running turn = %v, %v", res, err)
	}
	for _, d := range []*thread.Turn{a, b} {
		if _, err := wait(t, d); !errors.Is(err, thread.ErrDropped) || stateNow(d) != thread.TurnDropped {
			t.Errorf("dropped turn = %v, %v", err, stateNow(d))
		}
	}
	if len(model.Requests()) != 2 || len(queueOf(t, s)) != 0 {
		t.Errorf("a dropped send reached a model: %d calls, queue %v", len(model.Requests()), queueOf(t, s))
	}
}

// A steered message must be a user message; anything else fails the
// Send or the Steer before anything is written.
func TestSteerRejectsNonUserRole(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("ok")})
	before := inboxRows(t, s)
	if _, err := s.Send(ctx, core.Message{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "x"}}}, thread.BusySteer); err == nil {
		t.Error("an assistant message was accepted as a steer")
	}
	if err := first.Steer(ctx, core.Message{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "x"}}}); err == nil {
		t.Error("Steer accepted an assistant message")
	}
	if inboxRows(t, s) != before {
		t.Error("a refused steer wrote a row")
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
}

// Steers accepted while one model step runs are shown to the next model
// call together, in acceptance order.
func TestSteersDeliverInAcceptanceOrder(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, tool, core.Name("test-agent")))
	t1, _ := s.Send(ctx, core.User("go"))
	<-r.entered
	texts := []string{"one", "two", "three"}
	for _, x := range texts {
		if _, err := s.Send(ctx, core.User(x), thread.BusySteer); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool { return inboxRows(t, s) == 3 })
	r.open()
	if _, err := wait(t, t1); err != nil {
		t.Fatal(err)
	}
	msgs := model.Requests()[1].Messages
	tail := msgs[len(msgs)-3:]
	for i, m := range tail {
		if m.Text() != texts[i] {
			t.Errorf("delivered %d = %q, want %q", i, m.Text(), texts[i])
		}
	}
}

// Turn.Steer delivers into its turn while it runs: the model sees it, no
// second turn starts. A turn the session does not hold is ErrNotFound, a
// turn that has ended ErrTurnEnded, and neither writes anything. (A
// steer that races the end: TestSteerRacingTheEndFollowsUp.)
func TestSteer(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, tool, core.Name("test-agent")))
	if err := s.Turn("t_none").Steer(ctx, core.User("idle")); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Steer on an idle session = %v, want ErrNotFound", err)
	}
	t1, _ := s.Send(ctx, core.User("go"))
	<-r.entered
	if err := s.Turn("t_other").Steer(ctx, core.User("x")); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Steer naming another turn = %v, want ErrNotFound", err)
	}
	if err := t1.Steer(ctx, core.User("use the cache")); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	r.open()
	if _, err := wait(t, t1); err != nil {
		t.Fatal(err)
	}
	if got := countPhase(s, "turn", "start"); got != 1 || !inContext(s, "use the cache") {
		t.Errorf("turns %d, context %v", got, contextTexts(s))
	}
	before := inboxRows(t, s)
	if err := t1.Steer(ctx, core.User("late")); !errors.Is(err, thread.ErrTurnEnded) {
		t.Errorf("Steer on an ended turn = %v, want ErrTurnEnded", err)
	}
	if inboxRows(t, s) != before {
		t.Error("a refused steer wrote a row")
	}
}

// What a Send accepted survives a restart: the queued sends are the
// storage's rows, so another process that attaches to the session finds
// them queued, nothing run by attaching, and its one wake runs them both:
// the rows and records are the state.
func TestReceiptsAcrossRestart(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		if _, err := s.Send(ctx, core.User("first")); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Send(ctx, core.User("second")); err != nil {
			t.Fatal(err)
		}
		model := wefttest.Script(wefttest.Say("one"), wefttest.Say("two"))
		again := mustOpenManual(t, ctx, st, s.Key().ID, core.New(model, core.Name("test-agent")))
		if len(mustEntries(t, again)) != 0 || len(queueOf(t, again)) != 2 {
			t.Fatalf("attaching ran something: %d records, queue %v", len(mustEntries(t, again)), queueOf(t, again))
		}
		wakeOK(t, again)
		if n := countPhase(again, "turn", "end"); n != 2 {
			t.Fatalf("the wake ended %d turns, want 2", n)
		}
		if got := contextTexts(again); !equalStrings(got, []string{"first", "one", "second", "two"}) {
			t.Errorf("Context = %v", got)
		}
	})
}

// A turn that dies before its model runs (canceled while it is still
// queued) leaves the turns behind it to run. A queued turn canceled
// before it starts is dropped (ErrDropped), and the next message runs as
// its own turn.
func TestSteerSettlesWhenTurnDiesEarly(t *testing.T) {
	ctx := context.Background()
	s, first, r := busy(t, ctx, thread.Memory(), []wefttest.Step{
		wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("one"), wefttest.Say("follow")})
	doomed, err := s.Send(ctx, core.User("doomed"))
	if err != nil {
		t.Fatal(err)
	}
	follow, err := s.Send(ctx, core.User("follow-up"))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(queueOf(t, s)); n != 2 {
		t.Fatalf("queue holds %d turns, want 2", n)
	}
	if err := doomed.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, doomed); !errors.Is(err, thread.ErrDropped) {
		t.Errorf("doomed = %v, want ErrDropped", err)
	}
	if res, err := wait(t, follow); err != nil || res.Text() != "follow" {
		t.Errorf("follow-up = %v, %v", res, err)
	}
}

// A steered message's Wait returns a nil error and a Result whose Run is
// nil: no model step ran for it. RunResult's read accessors are nil-safe,
// so the obvious program reads an empty text, never panics.
func TestSteeredResultReadsEmpty(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, tool, core.Name("test-agent")))
	t1, err := s.Send(ctx, core.User("convert this"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	steer, err := s.Send(ctx, core.User("switch to metric units"), thread.BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	r.open()
	if _, err := wait(t, t1); err != nil {
		t.Fatal(err)
	}
	res, err := steer.Wait(ctx)
	if err != nil || res.State != thread.TurnSteered {
		t.Fatalf("Wait of the steered message = %+v, %v; want TurnSteered, nil", res, err)
	}
	if res.Run != nil {
		t.Fatalf("a steered message's Result.Run = %+v, want nil", res.Run)
	}
	if text := res.Run.Text(); text != "" {
		t.Fatalf("a nil RunResult reads %q; want empty", text)
	}
}
