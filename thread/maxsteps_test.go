package thread_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// lookups is a script of n steps that each call lookup, ids from first.
func lookups(first, n int) []wefttest.Step {
	out := make([]wefttest.Step, n)
	for i := range out {
		out[i] = wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: fmt.Sprintf("c%d", first+i)})
	}
	return out
}

func lookupTool() *core.ToolDef {
	return core.Tool("lookup", "looks up", func(context.Context, struct{}) (string, error) { return "found", nil }, core.NoApproval())
}

// The agent's MaxSteps bounds a turn's model steps as it bounds a
// core run's, 10 when unset: a turn that would ask the model again past
// it ends with core.ErrMaxSteps (a *core.RunError at step MaxSteps
// carrying the turn's result), the last step's calls run, as a core run
// of the same agent fails.
func TestMaxStepsBoundsTheTurn(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		for _, c := range []struct {
			name string
			opts []core.Option
			want int
		}{{"default", nil, 10}, {"three", []core.Option{core.MaxSteps(3)}, 3}} {
			t.Run(c.name, func(t *testing.T) {
				opts := append([]core.Option{lookupTool()}, c.opts...)
				_, coreErr := core.New(wefttest.Script(lookups(0, 20)...), opts...).Generate(ctx, core.Prompt("loop"))
				var coreRun *core.RunError
				if !errors.As(coreErr, &coreRun) || !errors.Is(coreErr, core.ErrMaxSteps) || coreRun.Step != c.want {
					t.Fatalf("core run: %v", coreErr)
				}

				model := wefttest.Script(lookups(0, 20)...)
				s := mustCreate(t, ctx, st, core.New(model, append([]core.Option{core.Name("test-agent")}, opts...)...))
				tu, err := s.Send(ctx, core.User("loop"))
				if err != nil {
					t.Fatal(err)
				}
				_, err = wait(t, tu)
				var re *core.RunError
				if !errors.As(err, &re) || !errors.Is(err, core.ErrMaxSteps) || re.Step != coreRun.Step || stateNow(tu) != thread.TurnFailed {
					t.Fatalf("turn: %v (outcome %v), want core's %v", err, stateNow(tu), coreErr)
				}
				if n := len(model.Requests()); n != c.want {
					t.Fatalf("%d model requests, want %d", n, c.want)
				}
				if re.Result == nil || len(re.Result.Steps) != c.want || len(re.Result.Steps[c.want-1].Results) != 1 {
					t.Fatalf("result %+v: want %d steps, the last call answered", re.Result, c.want)
				}
				ends := turnHeads[journal.TurnEndHead](t, s, journal.PhaseEnd)
				if len(ends) != 1 || ends[0].Reason != "max_steps" {
					t.Fatalf("turn ends %+v", ends)
				}
			})
		}
	})
}

// The budget is counted from the turn's records, so a turn
// resumed in another process spends what is left of it, not a fresh one.
func TestMaxStepsHoldsAcrossARestart(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		refund := func() *core.ToolDef {
			return core.Tool("refund", "refunds", func(context.Context, struct{}) (string, error) { return "refunded", nil },
				core.RequireApproval())
		}
		first := wefttest.Script(append(lookups(0, 1), wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "r1"}))...)
		s := mustCreate(t, ctx, st, core.New(first, lookupTool(), refund(), core.MaxSteps(4), core.Name("test-agent")))
		tu, err := s.Send(ctx, core.User("refund after a lookup"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, tu); err != nil || stateNow(tu) != thread.TurnAwaitingApproval {
			t.Fatalf("parked: %v, %v", err, stateNow(tu))
		}
		mustClose(t, ctx, s)

		// Two steps spent; the reopened agent loops forever.
		model := wefttest.Script(lookups(10, 20)...)
		again := mustOpen(t, ctx, st, s.Key().ID, core.New(model, lookupTool(), refund(), core.MaxSteps(4), core.Name("test-agent")))
		ps := mustPending(t, again)
		if len(ps) != 1 {
			t.Fatalf("Pending = %+v", ps)
		}
		if _, err := decideAll(ctx, again, approveCall("r1").Bind(ps[0])); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool { return len(turnHeads[journal.TurnEndHead](t, again, journal.PhaseEnd)) == 1 })
		if ends := turnHeads[journal.TurnEndHead](t, again, journal.PhaseEnd); ends[0].Reason != "max_steps" {
			t.Fatalf("turn end %+v, want max_steps", ends[0])
		}
		if n := len(model.Requests()); n != 2 {
			t.Fatalf("%d model requests after the restart, want 2 (4 − the 2 recorded)", n)
		}
	})
}
