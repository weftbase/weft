package core_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// The examples in this file are for a host that drives the loop itself —
// a durable engine that records every call before it runs it (weft's
// journal engine) or a runtime that runs a delegation elsewhere
// (weft/thread's subagents). Everyday code runs Generate and needs none of
// it.

// A run stops at a call that needs a person and lists it on
// ToolApprovals; Resume continues the run with one decision per waiting
// call. Here two RequireApproval tools hold their calls back: one is
// approved, the other answered by hand.
func ExampleRunResult_Resume() {
	noop := func(context.Context, struct{}) (string, error) { return "done", nil }
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(
			wefttest.Call{Name: "delete_account", ID: "c1"},
			wefttest.Call{Name: "refund", ID: "c2"},
		),
		wefttest.Say("closed and refunded"),
	), core.Tool("delete_account", "", noop, core.RequireApproval()), core.Tool("refund", "", noop, core.RequireApproval()))
	ctx := context.Background()
	res, err := agt.Generate(ctx, core.Prompt("close and refund"))
	if err != nil {
		return
	}
	for _, a := range res.ToolApprovals {
		fmt.Println("waiting:", a.Call.Name)
	}
	res, err = agt.Generate(ctx, res.Resume(
		core.ApproveToolCall("c1"),
		core.ResolveToolCall("c2", "refunded at the counter"),
	))
	if err != nil {
		return
	}
	fmt.Println(res.Text())
	// Output:
	// waiting: delete_account
	// waiting: refund
	// closed and refunded
}

// SubagentFailed is the SUBAGENT_FAILED text a parent model reads when a
// delegation's child run failed: a runtime that runs the child elsewhere
// renders the failure with it, so the parent reads the same words
// wherever the child ran.
func ExampleSubagentFailed() {
	child := &core.RunError{Step: 2, Err: errors.New("model unavailable")}
	err := core.SubagentFailed("research", child)
	fmt.Println(err)
	fmt.Println(errors.Is(err, child.Err))
	// Output:
	// SUBAGENT_FAILED: agent "research" failed at step 2: model unavailable
	// true
}

// OutputFromTranscript decodes an agent's structured output from a
// transcript alone, for a host that keeps the messages rather than the
// RunResult; OutputTool names the tool whose valid submission is the
// answer.
func ExampleOutputFromTranscript() {
	type Verdict struct {
		Approved bool `json:"approved"`
	}
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "submit_output", Args: `{"approved":true}`}),
	), core.Output[Verdict]())
	res, err := agt.Generate(context.Background(), core.Prompt("review PR 12"))
	if err != nil {
		return
	}
	v, err := core.OutputFromTranscript[Verdict](res.Messages)
	fmt.Println(agt.OutputTool(), v.Approved, err)
	// Output: submit_output true <nil>
}
