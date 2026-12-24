package main

import (
	"context"
	"testing"

	"github.com/weftbase/weft"
)

func TestApprovalRoundTrip(t *testing.T) {
	agt := newAgent()
	res, err := agt.Generate(context.Background(), weft.Prompt("Please refund order 1234 in full."))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.Name != "refund_order" {
		t.Fatalf("ToolApprovals = %+v", res.ToolApprovals)
	}
	res, err = agt.Generate(context.Background(), res.Resume(weft.DenyToolCall(res.ToolApprovals[0].Call.ID, "test")))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() == "" || len(res.ToolApprovals) != 0 {
		t.Errorf("resumed: text=%q pending=%v", res.Text(), res.ToolApprovals)
	}
}

// The approve leg: the parked call executes through the tool chain and
// its result lands in the transcript the model then sees.
func TestApprovalApproveExecutesRefund(t *testing.T) {
	agt := newAgent()
	res, err := agt.Generate(context.Background(), weft.Prompt("Please refund order 1234 in full."))
	if err != nil {
		t.Fatal(err)
	}
	res, err = agt.Generate(context.Background(), res.Resume(weft.ApproveToolCall(res.ToolApprovals[0].Call.ID)))
	if err != nil {
		t.Fatal(err)
	}
	var refunded string
	for _, m := range res.Messages {
		if m.Role != weft.RoleTool {
			continue
		}
		for _, p := range m.Content {
			if r, ok := p.(weft.ToolResultPart); ok && r.Name == "refund_order" && !r.IsError {
				refunded = r.Content
			}
		}
	}
	if refunded != "refunded $129.99 on order 1234" {
		t.Errorf("refund_order result = %q, want the executed refund", refunded)
	}
}

// The resolve leg: the parked call never executes; the pasted result
// is what the model sees.
func TestApprovalResolvePastesRowCount(t *testing.T) {
	agt := runSQLAgent()
	res, err := agt.Generate(context.Background(), weft.Prompt("How many orders are there?"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.Name != "run_sql" {
		t.Fatalf("ToolApprovals = %+v, want the parked run_sql call", res.ToolApprovals)
	}
	res, err = agt.Generate(context.Background(),
		res.Resume(weft.ResolveToolCall(res.ToolApprovals[0].Call.ID, "row_count: 42")))
	if err != nil {
		t.Fatal(err)
	}
	var pasted string
	for _, m := range res.Messages {
		if m.Role != weft.RoleTool {
			continue
		}
		for _, p := range m.Content {
			if r, ok := p.(weft.ToolResultPart); ok && r.Name == "run_sql" {
				pasted = r.Content
			}
		}
	}
	if pasted != "row_count: 42" {
		t.Errorf("run_sql result = %q, want the pasted row count", pasted)
	}
}
