// Command approval shows the approval boundary end to end, offline: a
// tool's approval rule runs small refunds at once and leaves larger ones
// to a person, so that call parks, the run ends with the
// call on ToolApprovals, a person decides, and a second run resumes
// with res.Resume and the decision. Nothing is persisted here — the
// transcript is the only state, so the same two calls work across a
// queue, a database, or an HTTP round trip.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/wefttest"
)

type RefundInput struct {
	OrderID string  `json:"order_id" jsonschema:"the order to refund"`
	Amount  float64 `json:"amount" jsonschema:"amount in dollars"`
}

func newAgent() *weft.Agent {
	refund := weft.Tool("refund_order", "Refund an order. Large refunds need a human decision.",
		func(_ context.Context, in RefundInput) (string, error) {
			return fmt.Sprintf("refunded $%.2f on order %s", in.Amount, in.OrderID), nil
		},
		// The rule reads the model's arguments as written: up to $50 runs
		// at once, anything else (or arguments it cannot read) asks a person.
		weft.ApprovalRule(func(_ context.Context, call weft.ToolCallPart) weft.Verdict {
			var in RefundInput
			if json.Unmarshal(call.Args, &in) == nil && in.Amount > 0 && in.Amount <= 50 {
				return weft.AutoApprove()
			}
			return weft.AskApprover()
		}),
	)
	lookup := weft.Tool("lookup_order", "Look up an order by ID.",
		func(_ context.Context, in struct {
			OrderID string `json:"order_id"`
		}) (map[string]any, error) {
			return map[string]any{"id": in.OrderID, "total": 129.99, "status": "delivered"}, nil
		},
		weft.NoApproval()) // a read: nobody has to approve it

	// A scripted model, so the example runs without a key: it looks the
	// order up and asks for the refund in one step, then wraps up once
	// it sees the refund's result.
	model := wefttest.Script(
		wefttest.ToolCalls(
			wefttest.Call{ID: "c1", Name: "lookup_order", Args: `{"order_id":"1234"}`},
			wefttest.Call{ID: "c2", Name: "refund_order", Args: `{"order_id":"1234","amount":129.99}`},
		),
		wefttest.Say("All set — I have processed the refund for order 1234."),
	)
	return weft.New(model,
		weft.Name("refund-desk"),
		weft.Instructions("You are a support agent. Refund when the customer asks."),
		lookup, refund,
	)
}

func main() {
	ctx := context.Background()
	agt := newAgent()

	res, err := agt.Generate(ctx, weft.Prompt("Please refund order 1234 in full."))
	if err != nil {
		log.Fatal(err)
	}
	if len(res.ToolApprovals) == 0 {
		fmt.Println(res.Text())
		return
	}

	// The run ended successfully, with work parked. The other tool in
	// the step (lookup_order) already ran; its result is in the
	// transcript.
	var ds []weft.Decision
	in := bufio.NewReader(os.Stdin)
	for _, a := range res.ToolApprovals {
		fmt.Printf("The agent wants to call %s with %s\nApprove? [y/N] ", a.Call.Name, a.Call.Args)
		line, _ := in.ReadString('\n')
		if strings.EqualFold(strings.TrimSpace(line), "y") {
			ds = append(ds, weft.ApproveToolCall(a.Call.ID))
		} else {
			ds = append(ds, weft.DenyToolCall(a.Call.ID, "declined by the operator"))
		}
	}

	// Resume: one decision per waiting call. Approved calls run, denied
	// ones become DENIED results, and the model continues.
	res, err = agt.Generate(ctx, res.Resume(ds...))
	if err != nil {
		log.Fatal(err)
	}
	for _, m := range res.Messages {
		if m.Role != weft.RoleTool {
			continue
		}
		for _, p := range m.Content {
			if r, ok := p.(weft.ToolResultPart); ok && r.Name == "refund_order" {
				fmt.Printf("refund_order → %s\n", r.Content)
			}
		}
	}
	fmt.Println(res.Text())
}

// runSQLAgent parks a query for a human to execute outside the
// process — the resolve half of the boundary: the operator runs the
// SQL in prod, pastes what happened, and the next model call sees it.
// The handler below would refuse anyway; resolved, it never runs.
func runSQLAgent() *weft.Agent {
	runSQL := weft.Tool("run_sql", "Run a read-only SQL query. A human executes it.",
		func(_ context.Context, in struct {
			SQL string `json:"sql"`
		}) (string, error) {
			return "", &weft.ToolError{Code: "NOT_EXECUTED", Message: "this tool only runs through a human"}
		},
		weft.RequireApproval(),
	)
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{ID: "q1", Name: "run_sql", Args: `{"sql":"SELECT COUNT(*) FROM orders"}`}),
		wefttest.Say("There are 42 orders."),
	)
	return weft.New(model, weft.Name("sql-desk"), runSQL)
}
