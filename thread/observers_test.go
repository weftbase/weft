package thread_test

import (
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// observedTurn runs one turn of agent in a session of its own, by a
// Worker on a memory Storage, and returns its result once the Worker
// has returned, so the wake's observers have seen everything.
func observedTurn(t *testing.T, agent *core.Agent, opts ...thread.DefineOption) thread.Result {
	t.Helper()
	st := thread.Memory()
	def, err := thread.Define("lead", agent, opts...)
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(run) }()
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return res
}

// plainLook is an ordinary tool: no approval rule.
func plainLook() *core.ToolDef {
	return core.Tool("look", "Looks.", func(context.Context, struct{}) (string, error) { return "seen", nil }, core.NoApproval())
}

// lookThenSay is a model that calls look once and then answers.
func lookThenSay() *wefttest.Model {
	return wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "look"}), wefttest.Say("done"))
}

// The agent's observers never read a session's call as one that waits for
// a person because the engine dispatches it: neither Tap's RunFinish nor
// OnRunEnd's result lists it, and no run ends "parked".
func TestSessionCallsAreNoApprovalsToObservers(t *testing.T) {
	var stopped []string
	waiting, ended := 0, 0
	observedTurn(t, core.New(lookThenSay(), plainLook(),
		core.Tap(func(_ context.Context, ev core.Event) {
			if e, ok := ev.(core.RunFinish); ok {
				waiting += len(e.ToolApprovals)
				stopped = append(stopped, e.StoppedBy)
			}
		}),
		core.OnRunEnd(func(_ context.Context, res *core.RunResult, _ error) {
			ended++
			waiting += len(res.ToolApprovals)
		})))
	if waiting != 0 {
		t.Errorf("no tool asks for approval, yet the observers read %d waiting calls", waiting)
	}
	if len(stopped) != 2 || stopped[0] != "calls_returned" || stopped[1] != "final_answer" || ended != 2 {
		t.Errorf("runs stopped by %v, %d OnRunEnd; want calls_returned and final_answer, one per model step", stopped, ended)
	}
}
