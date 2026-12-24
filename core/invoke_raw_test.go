package core_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
)

// Invoke is the raw handler call: no approval rule, no policy, no
// middleware, no timeout and no result cap stand between it and the
// handler. A RequireApproval tool runs; an ApprovalRule that denies is
// never asked; a WrapHandler middleware never runs; a Timeout shorter
// than the handler does not end it; MaxResultBytes does not cut the
// result.
func TestInvokeIsTheRawHandlerCall(t *testing.T) {
	var asked, wrapped bool
	tool := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		time.Sleep(20 * time.Millisecond)
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return strings.Repeat("x", 64), nil
	},
		core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
			asked = true
			return core.AutoDeny("no")
		}),
		core.WrapHandler(func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				wrapped = true
				return next(ctx, call)
			}
		}),
		core.Timeout(time.Millisecond),
		core.MaxResultBytes(8),
	)
	out, err := tool.Invoke(context.Background(), json.RawMessage(`{}`))
	if err != nil || len(out) != 64 {
		t.Fatalf("Invoke = %q, %v; want the handler's 64 bytes, nil", out, err)
	}
	if asked || wrapped {
		t.Errorf("rule asked %v, middleware ran %v; Invoke runs neither", asked, wrapped)
	}
	gated := core.Tool("refund", "Refund.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	if out, err := gated.Invoke(context.Background(), json.RawMessage(`{}`)); err != nil || out != "refunded" {
		t.Errorf("RequireApproval tool Invoke = %q, %v; want refunded, nil", out, err)
	}
}
