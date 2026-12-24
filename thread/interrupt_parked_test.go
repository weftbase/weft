package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// parkedRig is a session whose turn awaits approval, served by a Worker
// woken by hand (back), beside a writer with no Worker (front).
type parkedRig struct {
	*idemRig
	parked *thread.Turn
}

// atRest waits for turn id of session k through st until Wait finds it
// at rest (its Result) or parks once on a read that does not (false):
// the parking cancels the Wait.
func atRest(t *testing.T, st *thread.Storage, k thread.SessionKey, id string) (thread.Result, bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := st.Session(k)
	thread.SetTestHookWaiting(s, cancel)
	res, err := s.Turn(id).Wait(ctx)
	switch {
	case errors.Is(err, context.Canceled):
		return thread.Result{}, false
	case err != nil && res.State == thread.TurnUnknown:
		t.Fatalf("Wait: %v", err)
	}
	return res, true
}

// An interrupt cancels the open turn (BusyInterrupt, BusyRollback): a
// turn awaiting approval, on its own call or through a subagent's child,
// with such a message offered and not yet applied is about to end, so
// it is not at rest: Wait does not return TurnAwaitingApproval for it,
// in the process that sent the message or any other, and returns
// TurnCanceled once a wake applied the message. State, which does not
// wait, reads TurnAwaitingApproval until then.
func TestAParkedTurnAboutToBeInterruptedIsNotAtRest(t *testing.T) {
	for _, policy := range []thread.BusyPolicy{thread.BusyInterrupt, thread.BusyRollback} {
		for _, via := range []string{"own", "subagent"} {
			t.Run(policy.String()+"/"+via, func(t *testing.T) {
				eachJournal(t, func(t *testing.T, open openJournal) {
					r := newParkedRig(t, open, via)
					if res, ok := atRest(t, r.back, r.key, r.parked.ID()); !ok || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
						t.Fatalf("before the interrupt Wait = %+v, %v; want awaiting one approval", res, ok)
					}
					next, err := r.front.Session(r.key).Send(r.ctx, core.User("forget it"), policy)
					if err != nil {
						t.Fatal(err)
					}
					for _, st := range []*thread.Storage{r.front, r.back} {
						if res, ok := atRest(t, st, r.key, r.parked.ID()); ok {
							t.Fatalf("with the interrupt offered Wait = %+v; want the turn not at rest", res)
						}
						// State reads where the turn stands, which is still
						// awaiting approval: only Wait judges rest.
						if got, err := st.Session(r.key).Turn(r.parked.ID()).State(r.ctx); err != nil || got != thread.TurnAwaitingApproval {
							t.Fatalf("with the interrupt offered State = %v, %v; want awaiting approval", got, err)
						}
					}
					r.settle()
					res, err := r.parked.Wait(r.ctx)
					if res.State != thread.TurnCanceled || !errors.Is(err, thread.ErrCanceled) {
						t.Fatalf("after the wake Wait = %+v, %v; want canceled", res, err)
					}
					if res, err := next.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
						t.Fatalf("the interrupting turn = %+v, %v; want answered", res, err)
					}
				})
			})
		}
	}
}

// A queued message (BusyQueue) or a steer does not end the parked turn:
// Wait returns TurnAwaitingApproval at once.
func TestAParkedTurnWithAQueuedMessageIsAtRest(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newParkedRig(t, open, "own")
		if _, err := r.front.Session(r.key).Send(r.ctx, core.User("later")); err != nil {
			t.Fatal(err)
		}
		if res, ok := atRest(t, r.front, r.key, r.parked.ID()); !ok || res.State != thread.TurnAwaitingApproval {
			t.Fatalf("Wait = %+v, %v; want awaiting approval", res, ok)
		}
	})
}

// newParkedRig starts a session whose first turn awaits approval: of its
// own call to "run" (via "own"), or of the "pay" call of the child its
// subagent call started (via "subagent").
func newParkedRig(t *testing.T, open openJournal, via string) *parkedRig {
	t.Helper()
	r := newIdemRig(t, open)
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "run", Args: `{"command":"ls"}`}), wefttest.Say("next"))
	var opts []thread.DefineOption
	if via == "subagent" {
		model = wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`}), wefttest.Say("next"))
		opts = append(opts, thread.Subagent("research", "Research a question.", payingDef(t, payCall(), wefttest.Say("paid")), thread.ToolPolicy(core.NoApproval())))
	}
	r.def = mustDefineAs(t, "parked", core.New(model, quorumRunTool(&cmdLog{}, 1)), opts...)
	r.worker = mustWorker(t, r.back, r.def)
	r.workers = map[*thread.Storage]*thread.Worker{r.back: r.worker}
	r.key = thread.SessionKey{ID: "p1"}
	if _, err := r.back.Session(r.key).Start(r.ctx, r.def); err != nil {
		t.Fatal(err)
	}
	turn, err := r.back.Session(r.key).Send(r.ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	r.settle()
	return &parkedRig{idemRig: r, parked: turn}
}
