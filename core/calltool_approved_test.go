package core_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// A handler running under an approval that dispatches another tool through
// seam.CallTool must not lend that call its approval: the inner call
// is a fresh, unapproved call, so a RequireApproval tool refuses with
// ErrApprovalRequired — and the inner handler sees its own call, not
// the outer one.
func TestCallToolDoesNotInheritApproval(t *testing.T) {
	var refunded atomic.Int64
	var innerCall core.Call
	var innerOK bool
	var innerErr error
	var agt *core.Agent
	refund := core.Tool("refund", "Refunds.", func(ctx context.Context, _ struct{}) (string, error) {
		refunded.Add(1)
		innerCall, innerOK = core.CallFromContext(ctx)
		return "refunded", nil
	}, core.RequireApproval())
	peek := core.Tool("peek", "Peeks.", func(ctx context.Context, _ struct{}) (string, error) {
		innerCall, innerOK = core.CallFromContext(ctx)
		return "peeked", nil
	}, core.NoApproval())
	review := core.Tool("review", "Reviews, then refunds.", func(ctx context.Context, _ struct{}) (string, error) {
		_, innerErr = seam.CallTool(ctx, agt, core.ToolCallPart{ID: "inner", Name: "refund"})
		return "reviewed", nil
	}, core.RequireApproval())
	agt = core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "review", ID: "c1"}),
		wefttest.Say("done"),
	), refund, peek, review)
	res, err := agt.Generate(context.Background(), core.Prompt("x"))
	if err != nil || len(res.ToolApprovals) != 1 {
		t.Fatalf("pending = %v, err = %v; want review parked", res.ToolApprovals, err)
	}
	if _, err := agt.Generate(context.Background(), res.Resume(core.ApproveToolCall("c1"))); err != nil {
		t.Fatal(err)
	}
	if refunded.Load() != 0 || !errors.Is(innerErr, core.ErrApprovalRequired) {
		t.Errorf("CallTool from an approved handler: refund ran %d times, err = %v; want ErrApprovalRequired",
			refunded.Load(), innerErr)
	}

	// The nested handler sees its own call.
	outer := core.Tool("outer", "Dispatches peek.", func(ctx context.Context, _ struct{}) (string, error) {
		return seam.CallTool(ctx, agt, core.ToolCallPart{ID: "inner2", Name: "peek"})
	}, core.NoApproval())
	agt2 := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "outer", ID: "c2"}),
		wefttest.Say("done"),
	), outer)
	if _, err := agt2.Generate(context.Background(), core.Prompt("x"), core.RunID("r")); err != nil {
		t.Fatal(err)
	}
	if !innerOK || innerCall.CallID != "inner2" || innerCall.Name != "peek" || innerCall.Approved || innerCall.RunID != "r" {
		t.Errorf("nested handler saw %+v (ok=%v), want its own call inner2/peek in run r, unapproved", innerCall, innerOK)
	}
}

// A handler that returns the park of a call it
// dispatched with CallTool does not park its own call. The approval
// would name the outer call only — the inner call never inherits it
// (above) — so a rerun would park again, for ever. The outer call
// fails instead, with a result naming the inner tool; the handler
// still reads ErrApprovalRequired from CallTool.
func TestCallToolParkReturnedByTheHandlerFailsTheOuterCall(t *testing.T) {
	var agt *core.Agent
	var innerErr error
	pay := core.Tool("pay", "Pays.", func(context.Context, struct{}) (string, error) {
		return "paid", nil
	}, core.RequireApproval())
	checkout := core.Tool("checkout", "Checks out.", func(ctx context.Context, _ struct{}) (string, error) {
		out, err := seam.CallTool(ctx, agt, core.ToolCallPart{ID: "inner", Name: "pay", Args: []byte(`{}`)})
		innerErr = err
		return out, err
	}, core.NoApproval())
	agt = core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "checkout", ID: "c1", Args: `{}`}),
		wefttest.Say("done"),
	), pay, checkout)
	res, err := agt.Generate(context.Background(), core.Prompt("x"))
	if err != nil || len(res.ToolApprovals) != 0 || res.Text() != "done" {
		t.Fatalf("Generate = %+v, %v; want the run to answer, nothing pending", res, err)
	}
	if !errors.Is(innerErr, core.ErrApprovalRequired) {
		t.Fatalf("CallTool err = %v, want ErrApprovalRequired", innerErr)
	}
	r := res.Steps[0].Results[0]
	const want = `tool "pay", dispatched by this call's handler, requires approval and did not run: a dispatched call is never parked for one`
	if !r.IsError || r.Content != want {
		t.Fatalf("checkout's result = %+v\nwant the error %q", r, want)
	}
}
