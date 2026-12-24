package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// ErrSubagentDepth has one meaning, depth 1: a child session cannot start
// a child session. Define refuses a subagent's definition with subagents;
// Delegate refuses a definition with subagents and a child session's
// handle, which it reads from the header's lineage, so a process with no
// definition and no Worker knows it; a child session runs its
// definition without its subagents, so a child whose definition gained
// subagents after it started (a redeploy) is never shown them: its model's
// call of one is an unknown tool's, and it starts nothing.
func TestSubagentDepth(t *testing.T) {
	ctx := t.Context()
	js := newMemJournal()
	st := over(t, js)
	researcher, err := thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("found"))))
	if err != nil {
		t.Fatal(err)
	}
	// boss has a subagent; its sessions may run as children by name only.
	bossModel := wefttest.Script(researchCall("dig"), wefttest.Say("tried"))
	boss, err := thread.Define("boss", core.New(bossModel, core.Name("boss")), thread.Subagent("research", "Research.", researcher, thread.ToolPolicy(core.NoApproval())))
	if err != nil {
		t.Fatal(err)
	}
	lead, err := thread.Define("lead", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, lead, boss)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, lead); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Delegate(ctx, researcher, "find", thread.IdempotencyKey("k1"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := turn.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	child := childrenOf(t, ctx, s)[0]
	// A process with no definition and no Worker of its own.
	front := over(t, js, thread.ExternalWorkers())
	for _, c := range []struct {
		name  string
		err   func() error
		input bool // matches ErrBadInput too
	}{
		{"Define: a subagent's definition with subagents", func() error {
			_, err := thread.Define("top", core.New(wefttest.Script()), thread.Subagent("delegate", "Lead.", boss, thread.ToolPolicy(core.NoApproval())))
			return err
		}, true},
		{"Delegate: a definition with subagents", func() error {
			_, err := s.Delegate(ctx, boss, "lead", thread.IdempotencyKey("k2"))
			return err
		}, true},
		{"Delegate: a child session's handle, in a process without definitions", func() error {
			_, err := front.Session(thread.SessionKey{ID: child}).Delegate(ctx, researcher, "more", thread.IdempotencyKey("k3"))
			return err
		}, false},
	} {
		err := c.err()
		if !errors.Is(err, thread.ErrSubagentDepth) || errors.Is(err, thread.ErrBadInput) != c.input {
			t.Errorf("%s: %v; want ErrSubagentDepth (ErrBadInput: %v)", c.name, err, c.input)
		}
		if err != nil && !strings.HasSuffix(err.Error(), ", and a child session cannot start a child session (depth 1)") {
			t.Errorf("%s: %q does not end with the depth rule", c.name, err)
		}
	}
	// A child of "boss" delegated before boss had subagents (an earlier
	// deploy, here a process of its own): the Worker serving boss with
	// its subagent runs it without the subagent.
	plain, err := thread.Define("boss", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	early := over(t, js, thread.ExternalWorkers())
	bt, err := early.Session(s.Key()).Delegate(ctx, plain, "go", thread.IdempotencyKey("k4"))
	if err != nil {
		t.Fatal(err)
	}
	var bossKid string
	for c, err := range s.Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if c.Turn == bt.ID() {
			bossKid = c.Key.ID
		}
	}
	if res, err := st.Session(thread.SessionKey{ID: bossKid}).Turn(bt.ID()).Wait(ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("the boss child's turn = %+v, %v; want answered", res, err)
	}
	got, ok := resultOf(st.Session(thread.SessionKey{ID: bossKid}), "h1")
	if !ok || !got.IsError || strings.HasPrefix(got.Content, "SUBAGENT_") {
		t.Fatalf("the child's subagent call: %+v, want an unknown tool's error", got)
	}
	if n := len(childrenOf(t, ctx, st.Session(thread.SessionKey{ID: bossKid}))); n != 0 {
		t.Fatalf("the child has %d children, want none", n)
	}
}

// payCall is a model's call of the approval-gated tool "pay".
func payCall() wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{ID: "p1", Name: "pay", Args: wefttest.Args(struct{}{})})
}

// payingDef is "researcher", whose model answers answers and whose tool
// "pay" needs a person's approval: a child of it parks there, running.
func payingDef(t *testing.T, answers ...wefttest.Step) *thread.Definition {
	t.Helper()
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
	d, err := thread.Define("researcher", core.New(wefttest.Script(answers...), pay))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// approveChild approves the one open approval of child session id.
func approveChild(t *testing.T, r *subagentRig, id string) {
	t.Helper()
	as, err := r.st.Session(thread.SessionKey{ID: id}).ToolApprovals(r.ctx)
	if err != nil || len(as) != 1 {
		t.Fatalf("approvals of %s: %v, %v", id, as, err)
	}
	if err := r.st.ToolApproval(as[0].ID).Approve(r.ctx); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
}

// Under MaxSubagents a subagent call waits, its child not created, while
// the bound's children run; once one ends, the parent's next wake
// creates it. An Async call is answered with its receipt at once.
func TestMaxSubagentsHoldsSubagentCalls(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		two := wefttest.ToolCalls(
			wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
			wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`})
		parent := core.New(wefttest.Script(two, wefttest.Say("started")))
		child := payingDef(t, payCall(), wefttest.Say("first done"), wefttest.Say("second done"))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, child,
			[]thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())}, []thread.DefineOption{thread.MaxSubagents(1)})
		turn := r.send(t, "start two")
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		kids := r.children(t)
		if len(kids) != 1 {
			t.Fatalf("children created = %v, want one under MaxSubagents(1)", kids)
		}
		for _, id := range []string{"h1", "h2"} {
			if got, _ := resultOf(r.s, id); got.IsError || !strings.Contains(got.Content, "receipt ") {
				t.Fatalf("%s's result = %+v, want its receipt", id, got)
			}
		}
		approveChild(t, r, kids[0])
		if got := r.children(t); len(got) != 2 {
			t.Fatalf("children once the first ended = %v, want two", got)
		}
	})
}

// MaxSubagents bounds the subagent calls the model starts, nothing else: a
// code delegation neither counts toward it nor waits for it. With
// MaxSubagents(1) and two delegations running (one parked on an
// approval, one whose definition no Worker serves), the model's subagent
// call creates its child at once.
func TestMaxSubagentsLeavesDelegationsOut(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parent := core.New(wefttest.Script(researchCall("help"), wefttest.Say("asked")))
		child := payingDef(t, payCall(), payCall(), wefttest.Say("helped"))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, child,
			[]thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())}, []thread.DefineOption{thread.MaxSubagents(1)})
		ghost, err := thread.Define("ghost", core.New(wefttest.Script(wefttest.Say("never"))))
		if err != nil {
			t.Fatal(err)
		}
		parked, err := r.s.Delegate(r.ctx, child, "pay the vendor", thread.IdempotencyKey("job-1"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.Delegate(r.ctx, ghost, "wait for a worker", thread.IdempotencyKey("job-2")); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if st, err := parked.State(r.ctx); err != nil || st != thread.TurnAwaitingApproval {
			t.Fatalf("delegation = %v, %v; want it running, awaiting approval", st, err)
		}
		turn := r.send(t, "ask for help")
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if got := r.children(t); len(got) != 3 {
			t.Fatalf("children = %v, want the subagent call's created beside the two delegations", got)
		}
	})
}
