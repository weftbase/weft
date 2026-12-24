package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// The pool-era fixtures are exports written by the 0.26 line's delegation
// package, which started children from a bare agent (no definition) by
// a wrapped tool of the parent's model, sync or Async, or by a host
// submission under a random key. The parent "pool-era-lead"
// (definition "fixture-pool-lead") holds, in its children's order:
//
//	c1 research (sync)        answered "found-a"
//	c2 pay_async (Async)      parked on its refund's approval
//	c3 research_async         canceled
//	c4 research_async         deleted before it answered
//	c5 research_async         created, never woken (an export holds
//	                          no inbox row: its input is not in it)
//	c6 research_async         erased
//	c7 pay (sync)             parked on its refund's approval; the
//	                          parent's third turn waits on it
//	a submission              parked on its refund's approval
//
// research children ran "fixture-pool-answerer", pay children and the
// submission "fixture-pool-payer". "pool-era-depth-lead" has one child,
// "fixture-pool-nester", whose model called a wrapped tool of its own
// and read the SUBAGENT_DEPTH line.
var poolEraChildren = []string{"answered", "async-parked", "canceled", "queued", "erased", "submitted", "sync-parked"}

// poolEraLead imports the pool-era parent and its children into st and
// returns the parent.
func poolEraLead(t *testing.T, ctx context.Context, st *thread.Storage) *thread.Session {
	t.Helper()
	lead := importFixture(t, ctx, st, "testdata/pool-era-lead.jsonl")
	for _, c := range poolEraChildren {
		importFixture(t, ctx, st, "testdata/pool-era-"+c+".jsonl")
	}
	return st.Session(lead)
}

// poolEraDefs are definitions serving the pool-era sessions under the
// names their headers record: the parent's model answers "done-3", the
// payer's "paid" after its refund ran, the answerer's "found-g".
func poolEraDefs(t *testing.T, ran *ranLog) (lead, payer, answerer *thread.Definition) {
	t.Helper()
	lead = mustDefineAs(t, "fixture-pool-lead", core.New(wefttest.Script(wefttest.Say("done-3"))))
	payer = mustDefineAs(t, "fixture-pool-payer", core.New(wefttest.Script(wefttest.Say("paid"), wefttest.Say("paid"), wefttest.Say("paid")), quorumRefundTool(ran, 1)))
	answerer = mustDefineAs(t, "fixture-pool-answerer", core.New(wefttest.Script(wefttest.Say("found-g"))))
	return lead, payer, answerer
}

// openTurn is the parent's open turn.
func openTurn(t *testing.T, ctx context.Context, s *thread.Session) *thread.Turn {
	t.Helper()
	st, err := s.Status(ctx)
	if err != nil || st.OpenTurn == "" {
		t.Fatalf("status = %+v, %v; want an open turn", st, err)
	}
	return s.Turn(st.OpenTurn)
}

// The children of a parent that delegated through the removed package
// read as any session's: every subagent call and the submission, in
// order, each with its state, its gone mark and its approvals; the
// parent's open turn waits on its parked sync child, and its
// ToolApprovals lists the three parked children's approvals.
func TestPoolEraChildrenRead(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	s := poolEraLead(t, ctx, st)
	got := mustChildren(t, ctx, s)
	type want struct {
		subagent, call, def string
		state               thread.TurnState
		gone                thread.ChildGone
		stop                string
		approvals           int
	}
	wants := []want{
		{"research", "c1", "fixture-pool-answerer", thread.TurnAnswered, "", "found-a", 0},
		{"pay_async", "c2", "fixture-pool-payer", thread.TurnAwaitingApproval, "", "", 1},
		{"research_async", "c3", "fixture-pool-answerer", thread.TurnCanceled, "", "the child session's turn was canceled", 0},
		{"research_async", "c4", "", thread.TurnUnknown, thread.ChildGoneNotFound, "", 0},
		{"research_async", "c5", "fixture-pool-answerer", thread.TurnQueued, "", "", 0},
		{"research_async", "c6", "fixture-pool-answerer", thread.TurnUnknown, thread.ChildGoneErased, "", 0},
		{"pay", "c7", "fixture-pool-payer", thread.TurnAwaitingApproval, "", "", 1},
		{"", "", "fixture-pool-payer", thread.TurnAwaitingApproval, "", "", 1},
	}
	if len(got) != len(wants) {
		t.Fatalf("children = %+v, want %d", got, len(wants))
	}
	for i, w := range wants {
		c := got[i]
		if c.Subagent != w.subagent || c.CallID != w.call || c.Definition != w.def || c.State != w.state || c.Gone != w.gone || c.Result != w.stop || len(c.ToolApprovals) != w.approvals || c.Turn == "" {
			t.Errorf("child %d = %+v, want %+v", i, c, w)
		}
	}
	as, err := s.ToolApprovals(ctx)
	if err != nil || len(as) != 3 {
		t.Fatalf("approvals = %+v, %v; want the three parked children's", as, err)
	}
	for i, j := range []int{1, 6, 7} {
		if as[i].Session != got[j].Key || as[i].Parent != s.Key() || as[i].Call.Name != "refund" {
			t.Errorf("approval %d = %+v, want child %v's", i, as[i], got[j].Key)
		}
	}
	if state, err := openTurn(t, ctx, s).State(ctx); err != nil || state != thread.TurnAwaitingApproval {
		t.Fatalf("the parent's open turn = %v, %v; want awaiting its parked child", state, err)
	}
	// A child's own reads.
	info, err := st.Session(got[7].Key).Info(ctx)
	if err != nil || info.Parent != s.Key() || info.Definition != "fixture-pool-payer" {
		t.Fatalf("the submission's info = %+v, %v", info, err)
	}
}

// Under a Worker that serves the names the headers record, each parked
// child's approval is answered through its handle: the children resume
// and answer, and the parent's waiting turn ends
// with its sync child's answer, although the parent's definition no
// longer offers the tool its model called.
func TestPoolEraApprovalsResume(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	s := poolEraLead(t, ctx, st)
	ran := &ranLog{}
	lead, payer, answerer := poolEraDefs(t, ran)
	w := mustWorker(t, st, lead, payer, answerer)
	threadtest.RunWorker(t, w)
	as, err := s.ToolApprovals(ctx)
	if err != nil || len(as) != 3 {
		t.Fatalf("approvals = %+v, %v", as, err)
	}
	turn := openTurn(t, ctx, s)
	for _, a := range as {
		if err := st.ToolApproval(a.ID).Approve(ctx); err != nil {
			t.Fatal(err)
		}
	}
	threadtest.WaitIdle(t, w)
	if got := ran.snapshot(); len(got) != 3 || !got[0] || !got[1] || !got[2] {
		t.Fatalf("refunds ran %v, want three, approved", got)
	}
	res, err := turn.Wait(ctx)
	if err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "done-3" {
		t.Fatalf("the parent's turn = %+v, %v; want answered", res, err)
	}
	if got := toolResultText(s); !strings.Contains(got, "paid") {
		t.Fatalf("the parent's tool results %q, want the sync child's answer", got)
	}
	got := mustChildren(t, ctx, s)
	for _, i := range []int{1, 6, 7} {
		if got[i].State != thread.TurnAnswered || got[i].Result != "paid" {
			t.Errorf("child %d = %+v, want answered", i, got[i])
		}
	}
}

// A pool-era child's turn takes the turn verbs: a steer of the parked
// Async child reaches its model once its approval is answered, and a
// cancel of the parked sync child ends
// it canceled, which ends the parent's waiting call with the
// SUBAGENT_CANCELED line its model reads; the parent's turn goes on.
func TestPoolEraChildTurnVerbs(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	s := poolEraLead(t, ctx, st)
	lead, payer, answerer := poolEraDefs(t, &ranLog{})
	w := mustWorker(t, st, lead, payer, answerer)
	got := mustChildren(t, ctx, s)
	async := st.Session(got[1].Key).Turn(got[1].Turn)
	if state, err := async.State(ctx); err != nil || state != thread.TurnAwaitingApproval {
		t.Fatalf("the parked Async child's turn = %v, %v", state, err)
	}
	if err := async.Steer(ctx, core.User("also this")); err != nil {
		t.Fatalf("steer of the parked Async child: %v", err)
	}
	if err := st.ToolApproval(got[1].ToolApprovals[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	parked := st.Session(got[6].Key).Turn(got[6].Turn)
	if err := parked.Cancel(ctx); err != nil {
		t.Fatalf("cancel of the parked child: %v", err)
	}
	turn := openTurn(t, ctx, s)
	threadtest.RunWorker(t, w)
	threadtest.WaitIdle(t, w)
	if res, err := parked.Wait(ctx); res.State != thread.TurnCanceled || !errors.Is(err, thread.ErrCanceled) {
		t.Fatalf("the canceled child = %+v, %v", res, err)
	}
	if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "done-3" {
		t.Fatalf("the parent's turn = %+v, %v; want answered", res, err)
	}
	if got := toolResultText(s); !strings.Contains(got, "SUBAGENT_CANCELED") {
		t.Fatalf("the parent's tool results %q, want SUBAGENT_CANCELED", got)
	}
	if res, err := async.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("the steered child = %+v, %v", res, err)
	}
	if got := contextTexts(st.Session(got[1].Key)); !strings.Contains(strings.Join(got, "|"), "also this") {
		t.Fatalf("the steered child's context %q, want the steer", got)
	}
}

// A Worker that has no definition of a pool-era child's recorded name
// refuses it (ErrUnknownDefinition, an ErrNotServable): Wake writes
// nothing, and Run never claims the child, sweep after sweep. The
// parent's sync call waits no longer than its deadline (24 hours, the
// call's frozen default), then ends unknown and the parent's turn goes
// on.
func TestPoolEraChildWithoutDefinition(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clock := threadtest.NewClock(time.Date(2026, 12, 16, 1, 43, 6, 0, time.UTC))
	js := newCallStore(memstore.New(clock.Now))
	st := over(t, js, thread.WithClock(clock))
	s := poolEraLead(t, ctx, st)
	lead, _, _ := poolEraDefs(t, &ranLog{})
	w := mustWorker(t, st, lead)
	got := mustChildren(t, ctx, s)
	for _, i := range []int{1, 4, 6, 7} {
		if _, err := w.Wake(ctx, got[i].Key); !errors.Is(err, thread.ErrUnknownDefinition) || !errors.Is(err, thread.ErrNotServable) {
			t.Fatalf("Wake of child %d = %v, want ErrUnknownDefinition", i, err)
		}
	}
	turn := openTurn(t, ctx, s)
	wait := thread.RunWorker(ctx, w)
	sweep := func() {
		t.Helper()
		if err := thread.SweepWorker(ctx, w); err != nil {
			t.Fatal(err)
		}
		if err := thread.WorkerQuiet(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	sweep()
	js.take()
	for range 10 {
		clock.Advance(time.Second)
		sweep()
	}
	if n := js.take(); n["Claim"] != 0 || n.changes() != 0 {
		t.Fatalf("ten sweeps over refused children cost %v, want no claim and no write", n)
	}
	if state := stateNow(turn); state != thread.TurnAwaitingApproval {
		t.Fatalf("the parent's turn = %v, want still awaiting its child", state)
	}
	clock.Advance(24 * time.Hour)
	sweep()
	if state := stateNow(turn); state != thread.TurnAnswered {
		t.Fatalf("the parent's turn past the call's deadline = %v (tool results %q), want answered", state, toolResultText(s))
	}
	if got := toolResultText(s); !strings.Contains(got, core.CodeOutcomeUnknown) {
		t.Fatalf("the parent's model read %q, want the call's outcome unknown", got)
	}
	cancel()
	if err := wait(); err != nil {
		t.Fatal(err)
	}
}

// A child that called a delegating tool of its own under the 0.26 line read
// the SUBAGENT_DEPTH line: the code is gone, its records still read.
func TestPoolEraDepthRecordStillReads(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	lead := importFixture(t, ctx, st, "testdata/pool-era-depth-lead.jsonl")
	ck := importFixture(t, ctx, st, "testdata/pool-era-depth-child.jsonl")
	if got := toolResultText(st.Session(ck)); !strings.HasPrefix(got, "SUBAGENT_DEPTH: ") {
		t.Fatalf("the child's tool result %q, want the SUBAGENT_DEPTH line", got)
	}
	got := mustChildren(t, ctx, st.Session(lead))
	if len(got) != 1 || got[0].Key != ck || got[0].State != thread.TurnAnswered || got[0].Result != "no depth" {
		t.Fatalf("children = %+v", got)
	}
}

var _ journal.Store = (*callStore)(nil)

// The pool-era-<mode>-queued fixtures, written by the 0.26 line: the parent
// "fixture-pool-lead" called its pool-wrapped tool "pay" twice (calls q1
// and q2) under a limit of one child; q1's child ("fixture-pool-payer")
// parked on its refund's approval, and q2 waited for the slot, its child
// not created. In "async" both calls were Async, so q2 holds only its
// receipt and the parent's turn ended; in "sync" the parent's turn waits
// on both.
func poolEraQueued(t *testing.T, ctx context.Context, st *thread.Storage, mode string) *thread.Session {
	t.Helper()
	lead := importFixture(t, ctx, st, "testdata/pool-era-"+mode+"-queued-lead.jsonl")
	importFixture(t, ctx, st, "testdata/pool-era-"+mode+"-queued-child.jsonl")
	return st.Session(lead)
}

// queuedPayer is the definition the queued fixtures' children ran: its
// refund needs a person's approval, then it answers "paid".
func queuedPayer(t *testing.T) *thread.Definition {
	t.Helper()
	refund := core.Tool("refund", "Refund.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	return mustDefineAs(t, "fixture-pool-payer", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "r1", Name: "refund", Args: `{}`}), wefttest.Say("paid"), wefttest.Say("paid")), refund))
}

// A call waiting for a slot whose tool the serving definition no longer
// has settles with the missing-tool result, sync or Async: the parent's
// wake does not fail on it, sweep after sweep; a sync call's turn reads
// the result at once, and an Async call's child is never created
// (Children lists it failed with the reason). The parent runs new turns.
func TestPoolEraQueuedCallWhoseToolIsGone(t *testing.T) {
	for _, mode := range []string{"async", "sync"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			clock := threadtest.NewClock(time.Date(2026, 12, 16, 1, 43, 6, 0, time.UTC))
			js := newCallStore(memstore.New(clock.Now))
			st := over(t, js, thread.WithClock(clock))
			s := poolEraQueued(t, ctx, st, mode)
			lead := mustDefineAs(t, "fixture-pool-lead", core.New(wefttest.Script(wefttest.Say("done"), wefttest.Say("again"))))
			w := mustWorker(t, st, lead, queuedPayer(t))
			wait := thread.RunWorker(ctx, w)
			sweep := func() {
				t.Helper()
				if err := thread.SweepWorker(ctx, w); err != nil {
					t.Fatal(err)
				}
				if err := thread.WorkerQuiet(ctx, w); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				t.Fatalf("the parent's wake = %v, want no error", err)
			}
			sweep()
			const gone = `tool "pay" is no longer available; the call was not run`
			if mode == "sync" {
				if got := toolResultText(s); !strings.Contains(got, gone) {
					t.Fatalf("the parent's model read %q, want q2 settled at once: %q", got, gone)
				}
			}
			kids := mustChildren(t, ctx, s)
			if len(kids) != 2 || kids[1].CallID != "q2" || kids[1].State != thread.TurnFailed || !strings.Contains(kids[1].Result, gone) {
				t.Fatalf("children = %+v, want q2 failed: %q", kids, gone)
			}
			js.take()
			for range 10 {
				clock.Advance(time.Minute)
				sweep()
			}
			if n := js.take(); n["Claim"] != 0 || n.changes() != 0 {
				t.Fatalf("ten sweeps cost %v, want no wake: nothing is due", n)
			}
			if err := st.Session(kids[0].Key).Turn(kids[0].Turn).Cancel(ctx); err != nil {
				t.Fatal(err)
			}
			if err := thread.WorkerQuiet(ctx, w); err != nil {
				t.Fatal(err)
			}
			if got := mustChildren(t, ctx, s); got[0].State != thread.TurnCanceled || got[1].State != thread.TurnFailed {
				t.Fatalf("children = %+v, want q1 canceled, q2 still failed", got)
			}
			if _, err := st.Session(kids[1].Key).Info(ctx); !errors.Is(err, thread.ErrNotFound) {
				t.Fatalf("q2's child = %v, want never created", err)
			}
			turn, err := s.Send(ctx, core.User("again"))
			if err != nil {
				t.Fatal(err)
			}
			if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
				t.Fatalf("a new turn = %+v, %v", res, err)
			}
			cancel()
			if err := wait(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A parent definition that binds a subagent of the queued call's tool name
// to the child's definition, Async under MaxSubagents(1), serves the
// queued call: once q1's child answers, q2's child is created and runs.
func TestPoolEraQueuedCallServedByASubagent(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	s := poolEraQueued(t, ctx, st, "async")
	payer := queuedPayer(t)
	lead := mustDefineAs(t, "fixture-pool-lead", core.New(wefttest.Script(wefttest.Say("done"))),
		thread.Subagent("pay", "Pay.", payer, thread.Async(), thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1))
	w := mustWorker(t, st, lead, payer)
	threadtest.RunWorker(t, w)
	threadtest.WaitIdle(t, w)
	if got := mustChildren(t, ctx, s); got[1].State != thread.TurnQueued {
		t.Fatalf("children = %+v, want q2 still waiting for the slot", got)
	}
	for _, want := range []int{1, 1} {
		as, err := s.ToolApprovals(ctx)
		if err != nil || len(as) != want {
			t.Fatalf("approvals = %+v, %v; want %d", as, err, want)
		}
		if err := st.ToolApproval(as[0].ID).Approve(ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, w)
	}
	got := mustChildren(t, ctx, s)
	for i, c := range got {
		if c.State != thread.TurnAnswered || c.Result != "paid" {
			t.Errorf("child %d = %+v, want answered", i, c)
		}
	}
}
