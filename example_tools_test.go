package weft_test

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/mw"
	"github.com/weftbase/weft/wefttest"
)

// Tools and middleware: a tool declares its approval, its replay class
// and its deadline as options; a slice of tools (weft/mcp's Tools
// returns one) goes in as one option; With derives a copy of a tool
// someone else built with more options. Refusing a call is the tool's
// approval rule answering AutoDeny, not a middleware.
func Example_toolsAndMiddleware() {
	type buildIn struct{ Build string }
	type orderIn struct {
		Order  string
		Amount float64
	}
	deployFn := func(ctx context.Context, in buildIn) (string, error) { return "deployed " + in.Build, nil }
	refundFn := func(ctx context.Context, in orderIn) (string, error) {
		call, _ := weft.CallFromContext(ctx) // pass call.IdempotencyKey to the payment API
		_ = call
		return "refunded " + in.Order, nil
	}
	refundRule := func(_ context.Context, call weft.ToolCallPart) weft.Verdict {
		var in orderIn
		if json.Unmarshal(call.Args, &in) == nil && in.Amount > 500 {
			return weft.AutoDeny("refunds above 500 go through support")
		}
		return weft.AutoApprove()
	}
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "refund", Args: `{"Order":"42","Amount":900}`}),
		wefttest.Say("I cannot refund that."))
	mcpTools := []*weft.ToolDef{weft.Tool("search", "Search the docs.", func(context.Context, struct{}) (string, error) { return "", nil }, weft.NoApproval())}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	lookup := weft.Tool("lookup", "Look up an order.", func(context.Context, orderIn) (string, error) { return "shipped", nil }, weft.NoApproval())

	deploy := weft.Tool("deploy", "Deploy a build.", deployFn,
		weft.RequireApproval(), weft.Timeout(30*time.Second), weft.Idempotent())
	refund := weft.Tool("refund", "Refund an order.", refundFn,
		weft.IdempotentByKey(), weft.ApprovalRule(refundRule)) // 2.5
	agt := weft.New(model, deploy, refund, weft.Tools(mcpTools...),
		weft.WrapModel(mw.Retry(), mw.Log(logger)), weft.WrapTools(mw.Audit(logger)))
	gated := lookup.With(weft.RequireApproval()) // a copy; lookup is unchanged
	_, _ = agt, gated

	res, err := agt.Generate(context.Background(), weft.Prompt("refund order 42"))
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(res.Steps[0].Results[0].Content)
	fmt.Println(len(agt.Tools()), "tools")
	// Output:
	// DENIED: refunds above 500 go through support
	// 3 tools
}

// With is the per-tool override (an imported tool, a tool from a
// package): a copy with more options; the last one wins, and an
// approval rule given here replaces the tool's.
func ExampleToolDef_With() {
	lookup := weft.Tool("lookup", "Look up an order.", func(context.Context, struct{}) (string, error) { return "shipped", nil }, weft.NoApproval())
	gated := lookup.With(weft.RequireApproval())
	for _, t := range []*weft.ToolDef{lookup, gated} {
		res, _ := weft.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "lookup"}), wefttest.Say("ok")), t).
			Generate(context.Background(), weft.Prompt("where is my order"))
		fmt.Println(len(res.ToolApprovals), "waiting")
	}
	// Output:
	// 0 waiting
	// 1 waiting
}

// ReportProgress tells a UI watching the run how far a long call has
// got: a ToolProgress event between the call's ToolStart and
// ToolFinish, never seen by the model.
func ExampleReportProgress() {
	export := weft.Tool("export", "Export the report.", func(ctx context.Context, _ struct{}) (string, error) {
		for page := 1; page <= 2; page++ {
			weft.ReportProgress(ctx, map[string]int{"page": page, "of": 2})
		}
		return "exported", nil
	}, weft.NoApproval())
	agt := weft.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "export"}), wefttest.Say("done")), export)
	for ev, err := range agt.Stream(context.Background(), weft.Prompt("export it")).Events() {
		if err != nil {
			fmt.Println(err)
			return
		}
		if p, ok := ev.(weft.ToolProgress); ok {
			fmt.Println(p.Name, string(p.Data))
		}
	}
	// Output:
	// export {"of":2,"page":1}
	// export {"of":2,"page":2}
}

// NotIdempotent takes back a class that came from shared defaults: a
// refund that must never run twice, among tools that may. The same
// override works on a tool someone else built (mcp.Tools' imports):
// tool.With(weft.NotIdempotent()).
func ExampleNotIdempotent() {
	defaults := weft.ToolOptions(weft.Idempotent(), weft.Timeout(10*time.Second))
	noop := func(context.Context, struct{}) (string, error) { return "ok", nil }
	lookup := weft.Tool("lookup_order", "Look up an order.", noop, defaults, weft.NoApproval())
	refund := weft.Tool("refund", "Refund an order.", noop, defaults, weft.NotIdempotent(), weft.RequireApproval())
	classes := func(tools ...*weft.ToolDef) {
		b, err := weft.Manifest(weft.New(wefttest.Script(), weft.Name("support"), weft.Tools(tools...)))
		if err != nil {
			return
		}
		var doc struct {
			Agents []struct {
				Tools []struct {
					Name  string `json:"name"`
					Class string `json:"replay_policy"`
				} `json:"tools"`
			} `json:"agents"`
		}
		_ = json.Unmarshal(b, &doc)
		for _, t := range doc.Agents[0].Tools {
			fmt.Println(t.Name+":", cmp.Or(t.Class, "never"))
		}
	}
	classes(lookup, refund)
	classes(lookup.With(weft.NotIdempotent()))
	// Output:
	// lookup_order: safe
	// refund: never
	// lookup_order: never
}
