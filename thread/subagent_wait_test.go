package thread_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// twoSubagentCalls is the parent model's one step calling the subagent
// "research" twice at once.
func twoSubagentCalls() wefttest.Step {
	return wefttest.ToolCalls(
		wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
		wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`})
}

// approvalIDs are the IDs of as, in order.
func approvalIDs(as []thread.ToolApproval) []string {
	var out []string
	for _, a := range as {
		out = append(out, a.ID)
	}
	return out
}

// childApprovals are the open approvals Children lists, child by child.
func childApprovals(t *testing.T, r *subagentRig) []thread.ToolApproval {
	t.Helper()
	var out []thread.ToolApproval
	for _, c := range mustChildren(t, r.ctx, r.s) {
		out = append(out, c.ToolApprovals...)
	}
	return out
}

// A parent whose model called two sync subagents at once, each child
// parked on its own tool's approval, is awaiting approval: its turn's
// Wait and State say so, and its Result, Session.ToolApprovals,
// Children and the pool's Pending list the same two approvals, each in
// its child (Session the child, Parent the parent). Answered from
// another process, each lets its child go on; a Wait after an answer
// never reports it again; once both children answered, the parent
// answers.
func TestSubagentApprovalTwoLevel(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		parent := core.New(wefttest.Script(twoSubagentCalls(), wefttest.Say("both done")))
		r := newSubagentRig(t, js, clock, parent, payingDef(t, payCall(), payCall(), wefttest.Say("paid"), wefttest.Say("paid")), nil, nil)
		b := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		turn := r.send(t, "pay both")

		res, err := b.Session(r.s.Key()).Turn(turn.ID()).Wait(r.ctx)
		if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 2 {
			t.Fatalf("parent turn = %+v, %v; want awaiting its subagents' two approvals", res, err)
		}
		kids := mustChildren(t, r.ctx, r.s)
		if len(kids) != 2 {
			t.Fatalf("children = %+v", kids)
		}
		for i, a := range res.ToolApprovals {
			if a.Session != kids[i].Key || a.Parent != r.s.Key() || a.Call.Name != "pay" || a.State != thread.ToolApprovalOpen {
				t.Fatalf("approval %d = %+v; want child %v's call of pay, parent %v", i, a, kids[i].Key, r.s.Key())
			}
			if kids[i].State != thread.TurnAwaitingApproval || !reflect.DeepEqual(kids[i].ToolApprovals, []thread.ToolApproval{a}) {
				t.Fatalf("child %d = %+v; want awaiting %v", i, kids[i], a.ID)
			}
		}
		if st := stateOf(t, r.ctx, turn); st != thread.TurnAwaitingApproval {
			t.Fatalf("parent State = %v, want awaiting approval", st)
		}
		listed, err := r.s.ToolApprovals(r.ctx)
		if err != nil || !reflect.DeepEqual(listed, res.ToolApprovals) {
			t.Fatalf("Session.ToolApprovals = %+v, %v; want the Result's %+v", listed, err, res.ToolApprovals)
		}
		if got := childApprovals(t, r); !reflect.DeepEqual(got, res.ToolApprovals) {
			t.Fatalf("Children's approvals = %+v; want the Result's", got)
		}

		// The first answered from B, without waiting: a Wait begun after
		// it, before any wake applied it, never returns it open again.
		// (B's own reads would find the Worker's writes by its Stat poll,
		// on a clock no one moves here: the waits read through A.)
		if err := b.ToolApproval(res.ToolApprovals[0].ID).Approve(r.ctx); err != nil {
			t.Fatal(err)
		}
		done, _ := waitAsync(r.ctx, r.s, turn)
		threadtest.WaitIdle(t, r.worker)
		again := recv(t, done, "the Wait after the first answer")
		if again.err != nil || again.res.State != thread.TurnAwaitingApproval || !slices.Equal(approvalIDs(again.res.ToolApprovals), []string{res.ToolApprovals[1].ID}) {
			t.Fatalf("parent turn after one answer = %+v, %v; want awaiting only %s", again.res, again.err, res.ToolApprovals[1].ID)
		}
		if err := b.ToolApproval(res.ToolApprovals[1].ID).Approve(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		end, err := turn.Wait(r.ctx)
		if err != nil || end.State != thread.TurnAnswered || end.Run.Text() != "both done" || len(end.ToolApprovals) != 0 {
			t.Fatalf("parent turn = %+v, %v; want answered", end, err)
		}
		for _, id := range []string{"h1", "h2"} {
			if got, _ := resultOf(r.s, id); got.Content != "paid" {
				t.Fatalf("subagent call %s result = %+v", id, got)
			}
		}
		if listed, err := r.s.ToolApprovals(r.ctx); err != nil || len(listed) != 0 {
			t.Fatalf("Session.ToolApprovals after = %+v, %v", listed, err)
		}
	})
}

// The subagent call's own approval (ToolPolicy) is the parent's: Session
// the parent, no Parent. Approved, the child is created and parks on its
// tool's approval, which the parent's turn then reports.
func TestSubagentCallApprovalThenChildApproval(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parent := core.New(wefttest.Script(researchCall("pay"), wefttest.Say("done")))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, payingDef(t, payCall(), wefttest.Say("paid")),
			[]thread.SubagentOption{thread.ToolPolicy(core.RequireApproval())}, nil)
		turn := r.send(t, "pay")
		res, err := turn.Wait(r.ctx)
		if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if a := res.ToolApprovals[0]; a.Session != r.s.Key() || a.Parent != (thread.SessionKey{}) || a.Call.Name != "research" {
			t.Fatalf("approval = %+v; want the parent's own call of the subagent", a)
		}
		if err := r.st.ToolApproval(res.ToolApprovals[0].ID).Approve(r.ctx, thread.WaitApplied()); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		res, err = turn.Wait(r.ctx)
		if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		kids := mustChildren(t, r.ctx, r.s)
		if a := res.ToolApprovals[0]; len(kids) != 1 || a.Session != kids[0].Key || a.Parent != r.s.Key() || a.Call.Name != "pay" {
			t.Fatalf("approval = %+v, children %+v; want the child's call of pay", a, kids)
		}
		listed, err := r.s.ToolApprovals(r.ctx)
		if err != nil || !reflect.DeepEqual(listed, res.ToolApprovals) {
			t.Fatalf("Session.ToolApprovals = %+v, %v", listed, err)
		}
		if err := r.st.ToolApproval(res.ToolApprovals[0].ID).Approve(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "done" {
			t.Fatalf("turn = %+v, %v", res, err)
		}
	})
}

// An Async subagent never blocks its parent's turn, which answers; its
// child's approval is listed by the parent's Session.ToolApprovals and
// Children, not by the turn's Result. So is the approval of a child a
// delegation by code started.
func TestNonBlockingChildApprovals(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parent := core.New(wefttest.Script(researchCall("pay"), wefttest.Say("started")))
		child := payingDef(t, payCall(), payCall())
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, child, []thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())}, nil)
		turn := r.send(t, "pay")
		res, err := turn.Wait(r.ctx)
		if err != nil || res.State != thread.TurnAnswered || len(res.ToolApprovals) != 0 {
			t.Fatalf("turn = %+v, %v; want answered, listing nothing", res, err)
		}
		del, err := r.s.Delegate(r.ctx, child, "pay too", thread.IdempotencyKey("job-1"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if st := stateOf(t, r.ctx, del); st != thread.TurnAwaitingApproval {
			t.Fatalf("delegation = %v", st)
		}
		listed, err := r.s.ToolApprovals(r.ctx)
		if err != nil || len(listed) != 2 {
			t.Fatalf("Session.ToolApprovals = %+v, %v; want the async child's and the delegation's", listed, err)
		}
		if got := childApprovals(t, r); !reflect.DeepEqual(got, listed) {
			t.Fatalf("Children's approvals = %+v; want Session.ToolApprovals' %+v", got, listed)
		}
		for _, a := range listed {
			if a.Session == r.s.Key() || a.Parent != r.s.Key() || a.Call.Name != "pay" {
				t.Fatalf("approval = %+v; want a child's", a)
			}
		}
	})
}

// A child gone (erased) is no longer waiting on anything: the parent's
// turn reads running and lists none of its approvals until a wake
// applies the gone answer, then ends with its child read gone. A
// delegation to a definition no Worker serves stays queued and lists
// nothing.
func TestSubagentApprovalChildGone(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		parent := core.New(wefttest.Script(researchCall("pay"), wefttest.Say("done")))
		r := newSubagentRig(t, js, clock, parent, payingDef(t, payCall()), nil, nil)
		turn := r.send(t, "pay")
		if st := stateOf(t, r.ctx, turn); st != thread.TurnAwaitingApproval {
			t.Fatalf("turn = %v", st)
		}
		kids := mustChildren(t, r.ctx, r.s)
		// A child erased alone keeps its secret, derived from its
		// parent's: Erase says so, and the child is erased. It is erased
		// from another process (a Storage of its own): the gone answer
		// Erase offers the parent reaches the Worker only at its next
		// sweep (WaitIdle's), so the turn is read before the wake that
		// applies it. Erased through the Worker's Storage, the offer
		// wakes the parent at once, racing the read.
		operator := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		if err := operator.Session(kids[0].Key).Erase(r.ctx, thread.Actor("operator")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Fatal(err)
		}
		if st := stateOf(t, r.ctx, turn); st != thread.TurnRunning {
			t.Fatalf("turn with its child erased = %v, want running", st)
		}
		if listed, err := r.s.ToolApprovals(r.ctx); err != nil || len(listed) != 0 {
			t.Fatalf("Session.ToolApprovals = %+v, %v", listed, err)
		}
		// The sweep wakes the parent: the call reads its child gone and the
		// turn ends.
		threadtest.WaitIdle(t, r.worker)
		if st := stateOf(t, r.ctx, turn); st != thread.TurnAnswered {
			t.Fatalf("turn after the sweep = %v, want answered", st)
		}
		if got := mustChildren(t, r.ctx, r.s); len(got) != 1 || got[0].Gone != thread.ChildGoneErased {
			t.Fatalf("children after the sweep = %+v, want the one child, gone erased", got)
		}

		stray, err := thread.Define("stray", core.New(wefttest.Script(payCall())))
		if err != nil {
			t.Fatal(err)
		}
		del, err := r.s.Delegate(r.ctx, stray, "nobody serves this", thread.IdempotencyKey("job-x"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if st := stateOf(t, r.ctx, del); st != thread.TurnQueued {
			t.Fatalf("delegation = %v, want queued", st)
		}
		if listed, err := r.s.ToolApprovals(r.ctx); err != nil || len(listed) != 0 {
			t.Fatalf("Session.ToolApprovals = %+v, %v", listed, err)
		}
	})
}

// A Wait on the parent's turn, parked while its subagent's child runs,
// returns when the child parks on an approval: the parent's own records
// do not change, the child's do. In the Worker's process a write wakes
// it at once; in another process the shared poll of the child's Stat
// does. Nothing sleeps.
func TestParentWaitWakesWhenChildParks(t *testing.T) {
	for _, row := range []string{"same Storage", "another process"} {
		t.Run(row, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				clock := newFakeClock()
				js := open(t, clock.Now)
				slow, rel := blockingTool()
				pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
				child, err := thread.Define("researcher", core.New(wefttest.Script(
					wefttest.ToolCalls(wefttest.Call{ID: "w1", Name: "wait", Args: `{}`}), payCall(), wefttest.Say("paid")),
					slow, pay))
				if err != nil {
					t.Fatal(err)
				}
				parent := core.New(wefttest.Script(researchCall("pay"), wefttest.Say("done")))
				r := newSubagentRig(t, js, clock, parent, child, nil, nil)
				turn, err := r.s.Send(r.ctx, core.User("pay"))
				if err != nil {
					t.Fatal(err)
				}
				recv(t, rel.entered, "the child runs its slow tool")
				reader, rclock := r.s, clock
				if row == "another process" {
					rclock = newFakeClock()
					reader = over(t, js, thread.WithClock(rclock), thread.ExternalWorkers()).Session(r.s.Key())
				}
				done, parked := waitAsync(r.ctx, reader, reader.Turn(turn.ID()))
				recv(t, parked, "the parent's Wait parks while the child runs")
				rel.open()
				threadtest.WaitIdle(t, r.worker)
				if row == "another process" {
					waitTimer(t, rclock, rclock.Now().Add(engine.PollMin))
					rclock.Advance(engine.PollMin)
				}
				got := recv(t, done, "the parent's Wait returns")
				if got.err != nil || got.res.State != thread.TurnAwaitingApproval || len(got.res.ToolApprovals) != 1 || got.res.ToolApprovals[0].Call.Name != "pay" {
					t.Fatalf("Wait = %+v, %v; want awaiting the child's approval", got.res, got.err)
				}
			})
		})
	}
}

// Status, Turn.State and Session.ToolApprovals agree: a parent blocked
// only through a sync subagent's child that awaits approval reads
// TurnAwaitingApproval from Turn.State, its Status counts the child's
// open approval, and ToolApprovals lists it. Status reads no child of a
// session with none unfinished, and one Stat per unfinished child.
func TestStatusCountsUnfinishedChildren(t *testing.T) {
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	clock := newFakeClock()
	cs := &callCount{Store: newMemJournal()}
	parent := core.New(wefttest.Script(researchCall("pay"), wefttest.Say("done")))
	r := newSubagentRig(t, cs, clock, parent, payingDef(t, payCall(), wefttest.Say("paid")), nil, nil)
	if _, err := r.s.Status(r.ctx); err != nil { // warm the cache
		t.Fatal(err)
	}
	cs.snapshot()
	if st, err := r.s.Status(r.ctx); err != nil || st.OpenToolApprovals != 0 {
		t.Fatalf("Status = %+v, %v", st, err)
	}
	if got, want := cs.snapshot(), [4]int{1, 0, 0, 1}; got != want {
		t.Fatalf("Status with no child: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
	turn := r.send(t, "pay")
	if st := stateOf(t, r.ctx, turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, want awaiting its subagent's approval", st)
	}
	if _, err := r.s.Status(r.ctx); err != nil { // warm the cache
		t.Fatal(err)
	}
	cs.snapshot()
	st, err := r.s.Status(r.ctx)
	if err != nil || st.OpenTurn != turn.ID() || st.OpenToolApprovals != 1 {
		t.Fatalf("Status = %+v, %v; want the open turn and its child's approval", st, err)
	}
	if got, want := cs.snapshot(), [4]int{1 + 1, 0, 0, 1}; got != want {
		t.Fatalf("Status with one unfinished child: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
	listed, err := r.s.ToolApprovals(r.ctx)
	if err != nil || len(listed) != st.OpenToolApprovals || listed[0].Session == r.s.Key() {
		t.Fatalf("ToolApprovals = %+v, %v; want the child's, as Status counts", listed, err)
	}
	if err := r.st.ToolApproval(listed[0].ID).Approve(r.ctx); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	if _, err := r.s.Status(r.ctx); err != nil { // warm the cache
		t.Fatal(err)
	}
	cs.snapshot()
	if st, err := r.s.Status(r.ctx); err != nil || st.OpenTurn != "" || st.OpenToolApprovals != 0 {
		t.Fatalf("Status once the child answered = %+v, %v", st, err)
	}
	if got, want := cs.snapshot(), [4]int{1, 0, 0, 1}; got != want {
		t.Fatalf("Status with one answered child: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
}

// Session.ToolApprovals reads no child whose answer the parent's own
// records hold: of 50 answered delegations and one parked, it costs one
// Stat of the parent, one List and one Stat of the parked child.
func TestToolApprovalsSkipsAnsweredChildren(t *testing.T) {
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	clock := newFakeClock()
	cs := &callCount{Store: newMemJournal()}
	child := payingDef(t, payCall(), wefttest.Say("paid"))
	r := newSubagentRig(t, cs, clock, core.New(wefttest.Script()), child, nil, nil)
	quick := mustDefineAs(t, "quick", core.New(wefttest.Script(wefttest.Say("ok"))))
	w, err := thread.NewWorker(r.st, quick)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	for i := range 50 {
		if _, err := r.s.Delegate(r.ctx, quick, "quick", thread.IdempotencyKey(fmt.Sprintf("q-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	threadtest.WaitIdle(t, w)
	threadtest.WaitIdle(t, r.worker)
	if _, err := r.s.Delegate(r.ctx, child, "pay", thread.IdempotencyKey("parked")); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	threadtest.WaitIdle(t, w)
	if _, err := r.s.ToolApprovals(r.ctx); err != nil { // warm the cache
		t.Fatal(err)
	}
	cs.snapshot()
	listed, err := r.s.ToolApprovals(r.ctx)
	if err != nil || len(listed) != 1 {
		t.Fatalf("ToolApprovals = %+v, %v", listed, err)
	}
	if got, want := cs.snapshot(), [4]int{1 + 1, 0, 1, 0}; got != want {
		t.Fatalf("ToolApprovals of 50 answered children and 1 parked: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
	if got := mustChildren(t, r.ctx, r.s); len(got) != 51 {
		t.Fatalf("children = %d, want every child listed", len(got))
	}
}

// Session.ToolApprovals of a parent with k children costs one Stat of
// the parent, one List and one Stat per child. One read of a Wait on a parent
// blocked on k subagent calls whose children await approval costs, per
// session (the parent and each child), two Stats and one inbox read, and no
// record read: it is O(k). While parked, each blocked child adds one key to
// the shared cross-Storage Stat poll every wait already uses; a write through
// the same Storage wakes it with no extra read.
func TestSubagentApprovalCost(t *testing.T) {
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	clock := newFakeClock()
	cs := &callCount{Store: newMemJournal()}
	parent := core.New(wefttest.Script(twoSubagentCalls()))
	r := newSubagentRig(t, cs, clock, parent, payingDef(t, payCall(), payCall()), nil, nil)
	turn := r.send(t, "pay both")
	if _, err := r.s.ToolApprovals(r.ctx); err != nil { // warm the cache
		t.Fatal(err)
	}
	cs.snapshot()
	if listed, err := r.s.ToolApprovals(r.ctx); err != nil || len(listed) != 2 {
		t.Fatalf("Session.ToolApprovals = %+v, %v", listed, err)
	}
	if got, want := cs.snapshot(), [4]int{1 + 2, 0, 1, 0}; got != want {
		t.Fatalf("Session.ToolApprovals of 2 children: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
	if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAwaitingApproval {
		t.Fatalf("Wait = %+v, %v", res, err)
	}
	cs.snapshot()
	if res, err := turn.Wait(r.ctx); err != nil || len(res.ToolApprovals) != 2 {
		t.Fatalf("Wait = %+v, %v", res, err)
	}
	// The parent's read and each child's: a Stat, the inbox (a decision
	// waiting to be applied), the records again at a Stat.
	if got, want := cs.snapshot(), [4]int{2 + 2*2, 0, 0, 1 + 2}; got != want {
		t.Fatalf("a Wait on a parent blocked on 2 subagent calls: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
}

// Under MaxSubagents(1), two sync subagent calls: the first child parks on
// an approval and the second call waits for its slot, its child not
// created. Only a person can move the turn, so it rests:
// TurnAwaitingApproval, and Wait returns with the parked child's
// approval; once it is approved the second child runs and the turn
// ends.
func TestSubagentQueuedBehindAParkedChildRests(t *testing.T) {
	clock := newFakeClock()
	two := wefttest.ToolCalls(
		wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
		wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`})
	parent := core.New(wefttest.Script(two, wefttest.Say("done")))
	child := payingDef(t, payCall(), wefttest.Say("first done"), payCall(), wefttest.Say("second done"))
	r := newSubagentRig(t, newMemJournal(), clock, parent, child, nil, []thread.DefineOption{thread.MaxSubagents(1)})
	turn := r.send(t, "start two")
	if st := stateOf(t, r.ctx, turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, want awaiting approval: only a person moves it", st)
	}
	for range 2 {
		res, err := turn.Wait(r.ctx)
		if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
			t.Fatalf("Wait = %+v, %v; want it at rest on the parked child's approval", res, err)
		}
		if err := r.st.ToolApproval(res.ToolApprovals[0].ID).Approve(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
	}
	if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("Wait = %+v, %v; want answered", res, err)
	}
}

// An earlier turn's Async child parks on an approval and holds
// the only MaxSubagents slot; a later turn's sync subagent call waits for
// it. The later turn awaits approval, and its Result lists the approval
// of the child holding the slot: answering every approval Wait returns
// finishes the turn.
func TestSubagentQueuedBehindAnAsyncChildListsItsApproval(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := t.Context()
		clock := newFakeClock()
		st := over(t, open(t, clock.Now), thread.WithClock(clock))
		call := func(id, name string) wefttest.Step {
			return wefttest.ToolCalls(wefttest.Call{ID: id, Name: name, Args: `{"prompt":"go"}`})
		}
		child := payingDef(t, payCall(), wefttest.Say("background done"), payCall(), wefttest.Say("research done"))
		lead := mustDefineAs(t, "lead", core.New(wefttest.Script(
			call("b1", "background"), wefttest.Say("started"),
			call("r1", "research"), wefttest.Say("done"))),
			thread.Subagent("background", "Work in the background.", child, thread.Async(), thread.ToolPolicy(core.NoApproval())),
			thread.Subagent("research", "Research.", child, thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1))
		w := mustWorker(t, st, lead)
		threadtest.RunWorker(t, w)
		s := st.Session(thread.SessionKey{ID: "s1"})
		if _, err := s.Start(ctx, lead); err != nil {
			t.Fatal(err)
		}
		first, err := s.Send(ctx, core.User("start the background work"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, w)
		if res, err := first.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("first turn = %+v, %v", res, err)
		}
		turn, err := s.Send(ctx, core.User("research it"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, w)
		for n := 0; ; n++ {
			res, err := turn.Wait(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if res.State == thread.TurnAnswered {
				break
			}
			if res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) == 0 || n > 3 {
				t.Fatalf("Wait = %v with approvals %+v; want awaiting approval with what a person must answer", res.State, res.ToolApprovals)
			}
			for _, a := range res.ToolApprovals {
				if err := st.ToolApproval(a.ID).Approve(ctx); err != nil {
					t.Fatal(err)
				}
			}
			threadtest.WaitIdle(t, w)
		}
	})
}
