package core_test

// ReturnCalls — the run that executes no tool call: its caller (a
// durable engine) records each call and dispatches it itself, through
// seam.ServeCallAs, so the agent's WrapTools chain runs once per call,
// at that dispatch, never inside the model step.

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

type submitted struct {
	Answer string `json:"answer"`
}

// Every call of the first step with calls is returned before any
// middleware, ToolStart or handler: the known tool, the unknown name and
// the agent's own Output submission alike, on the caller's result alone.
func TestReturnCallsRunsNoMiddlewareAndNoTool(t *testing.T) {
	var mw, ran atomic.Int64
	var events []core.Event
	var ended *core.RunResult
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(
			wefttest.Call{Name: "lookup", ID: "c1"},
			wefttest.Call{Name: "nosuch", ID: "c2"},
			wefttest.Call{Name: "submit_output", ID: "c3", Args: `{"answer":"x"}`},
		),
	), countedTool("lookup", &ran), core.Output[submitted](),
		core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				mw.Add(1)
				return next(ctx, call)
			}
		}),
		core.Tap(func(_ context.Context, ev core.Event) { events = append(events, ev) }),
		core.OnRunEnd(func(_ context.Context, res *core.RunResult, _ error) { ended = res }))
	res, err := agt.Generate(context.Background(), core.Prompt("x"), seam.ReturnCalls())
	if err != nil {
		t.Fatal(err)
	}
	if mw.Load() != 0 || ran.Load() != 0 {
		t.Fatalf("middleware ran %d, handler %d: a returned call runs nothing", mw.Load(), ran.Load())
	}
	var ids []string
	for _, c := range res.ToolApprovals {
		ids = append(ids, c.Call.ID)
	}
	if !reflect.DeepEqual(ids, []string{"c1", "c2", "c3"}) {
		t.Fatalf("pending %v", ids)
	}
	// Nobody is asked about a returned call: no observer reads it as one
	// that waits.
	for _, ev := range events {
		switch e := ev.(type) {
		case core.ToolStart, core.ToolFinish, core.ToolApprovalRequested:
			t.Fatalf("event %T for a returned call", ev)
		case core.RunFinish:
			if len(e.ToolApprovals) != 0 || e.StoppedBy != "calls_returned" {
				t.Fatalf("RunFinish %+v, want no waiting call and calls_returned", e)
			}
		}
	}
	if ended == nil || len(ended.ToolApprovals) != 0 {
		t.Fatalf("OnRunEnd saw %+v, want a result with no waiting call", ended)
	}
	if last := res.Messages[len(res.Messages)-1]; last.Role != core.RoleAssistant || len(res.Steps) != 1 {
		t.Fatalf("transcript ends %+v after %d steps", last, len(res.Steps))
	}
}

// Rule 11 holds under ReturnCalls: a max_tokens step's calls are answered
// "not executed" and never returned, and the run ends there, so its caller
// counts the step and decides whether the model is asked again.
func TestReturnCallsKeepsTheMaxTokensRule(t *testing.T) {
	var ran atomic.Int64
	agt := core.New(wefttest.Script(
		wefttest.Raw(core.ModelToolCall{ID: "c1", Name: "lookup", Args: json.RawMessage(`{}`)},
			core.ModelFinish{Reason: core.StopMaxTokens}),
		wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c2"}),
	), countedTool("lookup", &ran))
	res, err := agt.Generate(context.Background(), core.Prompt("x"), seam.ReturnCalls())
	if err != nil {
		t.Fatal(err)
	}
	if ran.Load() != 0 || len(res.ToolApprovals) != 0 || len(res.Steps) != 1 || res.StopReason != core.StopMaxTokens {
		t.Fatalf("ran %d, pending %v, %d steps, stop reason %q", ran.Load(), res.ToolApprovals, len(res.Steps), res.StopReason)
	}
	if rs := res.Steps[0].Results; len(rs) != 1 || rs[0].CallID != "c1" || !rs[0].IsError {
		t.Fatalf("results %+v, want c1 answered not executed", rs)
	}
}

// A resume runs the calls its decisions name, so it cannot also return
// every call: the combination is refused before any model call.
func TestReturnCallsRefusesAResume(t *testing.T) {
	var ran atomic.Int64
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("done")), countedTool("lookup", &ran))
	parked, err := agt.Generate(context.Background(), core.Prompt("x"), seam.ParkOn("lookup"))
	if err != nil || len(parked.ToolApprovals) != 1 {
		t.Fatalf("park: %v, %v", parked, err)
	}
	_, err = agt.Generate(context.Background(), parked.Resume(core.ApproveToolCall("c1")), seam.ReturnCalls())
	if !errors.Is(err, core.ErrInvalidRunOption) || ran.Load() != 0 {
		t.Fatalf("err %v, ran %d", err, ran.Load())
	}
}

// A host that runs one step of a turn per run numbers it by its place in
// the turn (seam.FirstStep): the events, the result and an error say it,
// and the budget still counts the run's own steps.
func TestFirstStepNumbersTheSteps(t *testing.T) {
	var seen []int
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look", ID: "c1"}), wefttest.ToolCalls(wefttest.Call{Name: "look", ID: "c2"})),
		core.Tool("look", "", func(ctx context.Context, _ struct{}) (string, error) {
			c, _ := core.CallFromContext(ctx)
			seen = append(seen, c.Step)
			return "ok", nil
		}, core.NoApproval()),
		core.MaxSteps(2), core.Tap(func(_ context.Context, ev core.Event) {
			switch e := ev.(type) {
			case core.StepStart:
				seen = append(seen, e.Index)
			case core.StepFinish:
				seen = append(seen, e.Index)
			}
		}))
	_, err := agt.Generate(context.Background(), core.Prompt("x"), seam.FirstStep(3))
	var re *core.RunError
	if !errors.As(err, &re) || !errors.Is(err, core.ErrMaxSteps) || re.Step != 5 || len(re.Result.Steps) != 2 || re.Result.Steps[1].Index != 4 {
		t.Fatalf("err %v, want the budget spent after steps 3 and 4", err)
	}
	if want := []int{3, 3, 3, 4, 4, 4}; !reflect.DeepEqual(seen, want) {
		t.Fatalf("steps %v, want %v", seen, want)
	}
}
