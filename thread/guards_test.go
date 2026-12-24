package thread_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// guardCase is one of core's per-run guards an agent sets: the turn it
// bounds ends as a core run of the same agent fails.
type guardCase struct {
	name   string
	opt    core.Option
	err    error  // the guard's sentinel
	reason string // the turn end reason, core's token
	// tool answers every lookup call; nil: lookupTool's "found".
	tool func() *core.ToolDef
}

var guardCases = []guardCase{
	// Three scripted steps use 30 input tokens, over 25.
	{name: "usage limit", opt: core.UsageLimit(core.Usage{InputTokens: 25}), err: core.ErrUsageLimit, reason: "usage_limit"},
	{name: "detect loops", opt: core.DetectLoops(3), err: core.ErrLoopDetected, reason: "loop_detected"},
	// Three RETRY results in a row, past 2; the RETRY is wrapped,
	// as core's loop reads it through the chain.
	{name: "model retries", opt: core.MaxModelRetries(2), err: core.ErrModelRetriesExceeded, reason: "model_retries_exceeded",
		tool: func() *core.ToolDef { return lookupAnswering(fmt.Errorf("lookup: %w", core.ModelRetry("name a city"))) }},
	// A RETRY text that is not core's ModelRetry is an ordinary error:
	// neither counts, and the step budget ends the turn as it ends the run.
	{name: "RETRY text is no retry", opt: core.Options(core.MaxModelRetries(1), core.MaxSteps(3)), err: core.ErrMaxSteps, reason: "max_steps",
		tool: func() *core.ToolDef { return lookupAnswering(errors.New("RETRY: name a city")) }},
}

// lookupAnswering is the lookup tool failing every call with err.
func lookupAnswering(err error) *core.ToolDef {
	return core.Tool("lookup", "looks up", func(context.Context, struct{}) (string, error) { return "", err }, core.NoApproval())
}

// toolOf is c's lookup tool.
func (c guardCase) toolOf() *core.ToolDef {
	if c.tool == nil {
		return lookupTool()
	}
	return c.tool()
}

// The agent's UsageLimit, DetectLoops and MaxModelRetries
// bound a turn as they bound a core run: a turn that would ask the model again past one ends
// with core's error (its text, the counts included), a *core.RunError at
// the same step carrying the turn's result, and core's stop token as its
// end reason.
func TestGuardsBoundTheTurn(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		for _, c := range guardCases {
			t.Run(c.name, func(t *testing.T) {
				_, coreErr := core.New(wefttest.Script(lookups(0, 20)...), c.toolOf(), c.opt, core.Name("test-agent")).Generate(ctx, core.Prompt("loop"))
				var coreRun *core.RunError
				if !errors.As(coreErr, &coreRun) || !errors.Is(coreErr, c.err) {
					t.Fatalf("core run: %v", coreErr)
				}

				model := wefttest.Script(lookups(0, 20)...)
				s := mustCreate(t, ctx, st, core.New(model, c.toolOf(), c.opt, core.Name("test-agent")))
				tu, err := s.Send(ctx, core.User("loop"))
				if err != nil {
					t.Fatal(err)
				}
				_, err = wait(t, tu)
				var re *core.RunError
				if !errors.As(err, &re) || !errors.Is(err, c.err) || re.Err.Error() != coreRun.Err.Error() || re.Step != coreRun.Step ||
					stateNow(tu) != thread.TurnFailed {
					t.Fatalf("turn: %v at step %d (outcome %v), want core's %v at step %d", err, re.Step, stateNow(tu), coreErr, coreRun.Step)
				}
				if n := len(model.Requests()); n != 3 {
					t.Fatalf("%d model requests, want 3", n)
				}
				if re.Result == nil || len(re.Result.Steps) != 3 || len(re.Result.Steps[2].Results) != 1 {
					t.Fatalf("result %+v: want 3 steps, the last call answered", re.Result)
				}
				ends := turnHeads[journal.TurnEndHead](t, s, journal.PhaseEnd)
				if len(ends) != 1 || ends[0].Reason != c.reason {
					t.Fatalf("turn ends %+v", ends)
				}
			})
		}
	})
}

// The guards are judged from the turn's records, so a turn
// resumed in another process counts the steps before the restart: the
// first step parks (a ParkSource names lookup), the reopened agent
// repeats it, and the turn ends after two more steps, not three.
func TestGuardsHoldAcrossARestart(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		for _, c := range guardCases {
			t.Run(c.name, func(t *testing.T) {
				park := seam.ParkSource(func(context.Context) []string { return []string{"lookup"} })
				s := mustCreate(t, ctx, st, core.New(wefttest.Script(lookups(0, 1)...), c.toolOf(), c.opt, park, core.Name("test-agent")))
				tu, err := s.Send(ctx, core.User("loop"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wait(t, tu); err != nil || stateNow(tu) != thread.TurnAwaitingApproval {
					t.Fatalf("parked: %v, %v", err, stateNow(tu))
				}
				mustClose(t, ctx, s)

				model := wefttest.Script(lookups(10, 20)...)
				again := mustOpen(t, ctx, st, s.Key().ID, core.New(model, c.toolOf(), c.opt, core.Name("test-agent")))
				ps := mustPending(t, again)
				if len(ps) != 1 {
					t.Fatalf("Pending = %+v", ps)
				}
				if _, err := decideAll(ctx, again, approveCall(ps[0].Call.ID).Bind(ps[0])); err != nil {
					t.Fatal(err)
				}
				eventually(t, func() bool { return len(turnHeads[journal.TurnEndHead](t, again, journal.PhaseEnd)) == 1 })
				if ends := turnHeads[journal.TurnEndHead](t, again, journal.PhaseEnd); ends[0].Reason != c.reason {
					t.Fatalf("turn end %+v, want %s", ends[0], c.reason)
				}
				if n := len(model.Requests()); n != 2 {
					t.Fatalf("%d model requests after the restart, want 2 (the step before it counts)", n)
				}
			})
		}
	})
}
