package thread_test

import (
	"context"
	"errors"
	"iter"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// eraseOrDelete runs test once with the child erased, once deleted.
func eraseOrDelete(t *testing.T, test func(t *testing.T, erase bool)) {
	for _, erase := range []bool{true, false} {
		name := "delete"
		if erase {
			name = "erase"
		}
		t.Run(name, func(t *testing.T) { test(t, erase) })
	}
}

// goneChild erases or deletes child session k.
func goneChild(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey, erase bool) {
	t.Helper()
	s := st.Session(k)
	var err error
	if erase {
		err = s.Erase(ctx, "test")
	} else {
		err = s.Delete(ctx)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// stillGone fails unless child session k is still gone: erased (erase),
// or absent, never created again.
func stillGone(t *testing.T, ctx context.Context, js journal.Store, k thread.SessionKey, erase bool) {
	t.Helper()
	stat, err := js.Stat(ctx, k)
	switch {
	case erase && (err != nil || stat.Status != journal.StatusErased):
		t.Fatalf("erased child %s: stat %+v, %v; want still erased", k.ID, stat, err)
	case !erase && err == nil:
		t.Fatalf("deleted child %s was created again: %+v", k.ID, stat)
	}
}

// inputsOf counts the user messages of session k: a child created once
// read its one input.
func inputsOf(t *testing.T, st *thread.Storage, k thread.SessionKey) int {
	t.Helper()
	n := 0
	for _, m := range mustMessages(t, st.Session(k)) {
		if m.Role == core.RoleUser {
			n++
		}
	}
	return n
}

// wakeTree wakes s, then each of its children that exists, three
// rounds: what a host that only calls Wake does.
func wakeTree(t *testing.T, ctx context.Context, w *thread.Worker, s *thread.Session) {
	t.Helper()
	for range 3 {
		if _, err := w.Wake(ctx, s.Key()); err != nil {
			t.Fatalf("wake %s: %v", s.Key().ID, err)
		}
		for c, err := range s.Children(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Wake(ctx, c.Key); err != nil && !errors.Is(err, thread.ErrNotFound) {
				t.Fatalf("wake %s: %v", c.Key.ID, err)
			}
		}
	}
}

// Under MaxSubagents(1) two Async subagent calls: A's child holds the slot
// (parked on an approval) and B's waits. Erasing or deleting A's child
// frees the slot: B's child is created once, and A's, which a Stat
// cannot tell from not created yet once deleted, is never created again:
// its erasure or deletion answered the parent for A's step, which the
// parent keeps on the step (its receipt settled it). Under a Worker's
// Run, and under Wakes of what Due names.
func TestGoneAsyncChildNeverRecreated(t *testing.T) {
	for _, mode := range []string{"run", "wake"} {
		t.Run(mode, func(t *testing.T) {
			eraseOrDelete(t, func(t *testing.T, erase bool) {
				ctx := t.Context()
				clock := newFakeClock()
				js := newMemJournal()
				st := over(t, js, thread.WithClock(clock))
				two := wefttest.ToolCalls(
					wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
					wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`})
				// One script for both children: A parks on its payment, B
				// answers.
				child := payingDef(t, payCall(), wefttest.Say("paid"))
				lead := mustDefineAs(t, "lead", core.New(wefttest.Script(two, wefttest.Say("accepted"))),
					thread.Subagent("research", "Research.", child, thread.Async(), thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1))
				w := mustWorker(t, st, lead)
				s := st.Session(thread.SessionKey{ID: "s1"})
				drive := func() { wakeTree(t, ctx, w, s) }
				if mode == "run" {
					threadtest.RunWorker(t, w)
					drive = func() { threadtest.WaitIdle(t, w) }
				}
				if _, err := s.Start(ctx, lead); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Send(ctx, core.User("go")); err != nil {
					t.Fatal(err)
				}
				drive()
				kids := mustChildren(t, ctx, s)
				if len(kids) != 2 || kids[0].State != thread.TurnAwaitingApproval || kids[1].State != thread.TurnQueued {
					t.Fatalf("children = %+v, want A parked and B waiting", kids)
				}
				a, b := kids[0].Key, kids[1].Key
				goneChild(t, ctx, st, a, erase)
				drive()
				stillGone(t, ctx, js, a, erase)
				if n := inputsOf(t, st, b); n != 1 {
					t.Fatalf("B's child read %d inputs, want one: created once", n)
				}
				for range 3 {
					if _, err := w.Wake(ctx, s.Key()); err != nil {
						t.Fatal(err)
					}
				}
				stillGone(t, ctx, js, a, erase)
				drive()
				if got := mustChildren(t, ctx, s); got[0].Gone == "" || got[1].State != thread.TurnAnswered {
					t.Fatalf("children = %+v, want A gone and B answered", got)
				}
			})
		})
	}
}

// A child that answered its parent already is erased with no error,
// twice: its kick is not its answer (the answer stands, so the kick is
// dropped), the parent's records are left as they were, and the parent
// still reads.
func TestEraseOfAnsweredChildLeavesParent(t *testing.T) {
	clock := newFakeClock()
	js := newMemJournal()
	parent := core.New(wefttest.Script(researchCall("ship"), wefttest.Say("all done")))
	r := newSubagentRig(t, js, clock, parent, childDef(t, []wefttest.Step{wefttest.Say("shipped")}), nil, nil)
	if res, err := r.send(t, "go").Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("turn = %+v, %v", res, err)
	}
	before := len(mustEntries(t, r.s))
	ck := mustChildren(t, r.ctx, r.s)[0].Key
	for range 2 {
		goneChild(t, r.ctx, r.st, ck, true)
	}
	threadtest.WaitIdle(t, r.worker)
	rows, err := js.Inbox(r.ctx, r.s.Key(), 0)
	if err != nil || len(rows) != 0 {
		t.Fatalf("parent inbox %v, %v; want no kick over the child's answer", rows, err)
	}
	if got := len(mustEntries(t, r.s)); got != before {
		t.Fatalf("parent entries %d → %d", before, got)
	}
	if got := toolResultText(r.s); got != "shipped" {
		t.Fatalf("the parent's tool results %q, want the child's answer", got)
	}
	if kids := mustChildren(t, r.ctx, r.s); len(kids) != 1 || kids[0].Gone != thread.ChildGoneErased {
		t.Fatalf("children = %+v, want the one child erased", kids)
	}
}

// Deleting a parent deletes its children, a subagent call's and a code
// delegation's alike; a fork of it is no child and is kept.
func TestDeleteOfParentReachesItsChildren(t *testing.T) {
	clock := newFakeClock()
	parent := core.New(wefttest.Script(researchCall("ship"), wefttest.Say("all done")))
	child := childDef(t, []wefttest.Step{wefttest.Say("shipped"), wefttest.Say("again")})
	r := newSubagentRig(t, newMemJournal(), clock, parent, child, nil, nil)
	r.send(t, "go")
	if _, err := r.s.Delegate(r.ctx, child, "ship again", thread.IdempotencyKey("job-1")); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	kids := mustChildren(t, r.ctx, r.s)
	if len(kids) != 2 {
		t.Fatalf("children = %+v, want the subagent call's and the delegation's", kids)
	}
	fork, err := r.s.Fork(r.ctx, mustLeaf(t, r.s))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.s.Delete(r.ctx); err != nil {
		t.Fatal(err)
	}
	for _, c := range kids {
		if _, err := r.st.Session(c.Key).Info(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("child %s = %v, want deleted with its parent", c.Key.ID, err)
		}
	}
	if _, err := fork.Info(r.ctx); err != nil {
		t.Fatalf("the fork = %v, want kept", err)
	}
}

// panicky is a model whose stream panics.
type panicky struct{}

func (panicky) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(func(core.ModelEvent, error) bool) { panic("the model blew up") }
}

// A child whose model panics fails and frees its MaxSubagents slot: the
// call waiting behind it gets its child, which answers.
func TestPanickingChildFreesItsSlot(t *testing.T) {
	clock := newFakeClock()
	st := over(t, newMemJournal(), thread.WithClock(clock))
	boom := mustDefineAs(t, "boom", core.New(panicky{}))
	fine := mustDefineAs(t, "fine", core.New(wefttest.Script(wefttest.Say("fine"))))
	two := wefttest.ToolCalls(
		wefttest.Call{ID: "h1", Name: "explode", Args: `{"prompt":"one"}`},
		wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`})
	lead := mustDefineAs(t, "lead", core.New(wefttest.Script(two, wefttest.Say("done"))),
		thread.Subagent("explode", "Explode.", boom, thread.ToolPolicy(core.NoApproval())), thread.Subagent("research", "Research.", fine, thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1))
	w := mustWorker(t, st, lead)
	threadtest.RunWorker(t, w)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(t.Context(), lead); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(t.Context(), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, w)
	if res, err := turn.Wait(t.Context()); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("turn = %+v, %v", res, err)
	}
	kids := mustChildren(t, t.Context(), s)
	if len(kids) != 2 || kids[0].State != thread.TurnFailed || kids[1].State != thread.TurnAnswered || kids[1].Result != "fine" {
		t.Fatalf("children = %+v, want the panicking one failed and the next answered", kids)
	}
	if got := toolResultText(s); !strings.Contains(got, "fine") {
		t.Fatalf("the parent's tool results %q", got)
	}
}

// After a delegated child is deleted, the same IdempotencyKey creates a
// fresh child under the same id, which runs the task again.
func TestDelegateAfterDeleteCreatesAFreshChild(t *testing.T) {
	clock := newFakeClock()
	parent := core.New(wefttest.Script())
	child := childDef(t, []wefttest.Step{wefttest.Say("first"), wefttest.Say("second")})
	r := newSubagentRig(t, newMemJournal(), clock, parent, child, nil, nil)
	first, err := r.s.Delegate(r.ctx, child, "ship it", thread.IdempotencyKey("job-1"))
	if err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	k := mustChildren(t, r.ctx, r.s)[0].Key
	if err := r.st.Session(k).Delete(r.ctx); err != nil {
		t.Fatal(err)
	}
	again, err := r.s.Delegate(r.ctx, child, "ship it", thread.IdempotencyKey("job-1"))
	if err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	res, err := again.Wait(r.ctx)
	if err != nil || res.State != thread.TurnAnswered || again.ID() != first.ID() || inputsOf(t, r.st, k) != 1 {
		t.Fatalf("the second Delegate = %+v, %v (turn %s, first %s); want a fresh child that answers", res, err, again.ID(), first.ID())
	}
	if got := mustMessages(t, r.st.Session(k)); got[len(got)-1].Text() != "second" {
		t.Fatalf("the fresh child said %q, want its own run", got[len(got)-1].Text())
	}
}
