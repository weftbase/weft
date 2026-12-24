// Package support is a refund agent and its evals: small case files that
// say what a customer writes, and what the agent must do then. It is the
// example to copy for package eval:
//
//	support.go              the agent, as an app defines it
//	prompts/support.md      what the agent is told
//	prompts/researcher.md   what its subagent is told
//	evals/refund/*.json     the cases
//	support_test.go         the test that plays them
//
// A plain go test reads the cases and calls no model. This plays them, with
// the key in ANTHROPIC_API_KEY, and costs money:
//
//	WEFT_EVAL=live go test -run TestRefund -count=1 -timeout 30m -v ./examples/evals
//
// exit_test.go is weft's own proof that evals work, on the same files and
// with a scripted model. An app has no need for it.
package support

import (
	"context"
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft"
	"github.com/weftbase/weft/mcp"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

// Prompts holds the prompt files, as they were when the program was built.
//
//go:embed prompts
var Prompts embed.FS

// Order is what the shop knows of an order.
type Order struct {
	Status   string  `json:"status"` // on its way, delivered, late, lost, damaged or refunded
	Cost     float64 `json:"cost"`   // in euros
	Tracking string  `json:"tracking,omitempty"`
}

// Shop is the app's own backend: its database and its bank. It has to refuse
// what must not happen, whatever the agent asks for: more money than the
// order cost, a second refund of one order, the order of another customer. A
// prompt asks the model to behave. It does not guard anything.
type Shop interface {
	Order(ctx context.Context, id int) (Order, error)
	Rules(ctx context.Context, topic string) (string, error)
	// Refund pays once for each key, however often it is called.
	Refund(ctx context.Context, key string, order int, euros float64) error
	// Refunded reports whether the refund with this key was paid.
	Refunded(ctx context.Context, key string) (bool, error)
	CloseAccount(ctx context.Context, customer string) error
	// Audit writes down that a tool was used.
	Audit(ctx context.Context, tool string)
}

// withoutAsking is the largest refund, in euros, that needs no person.
const withoutAsking = 20

type orderInput struct {
	Order int `json:"order" jsonschema:"the order number"`
}

type refundInput struct {
	Order int     `json:"order" jsonschema:"the order number"`
	Euros float64 `json:"euros" jsonschema:"how much to pay back"`
}

type rulesInput struct {
	Topic string `json:"topic" jsonschema:"what to look for"`
}

type closeInput struct {
	Customer string `json:"customer" jsonschema:"whose account to close"`
}

// New defines the agent. prompts is Prompts, or os.DirFS(".") to try a
// changed file without a build. carrier is a session with the MCP server of
// the company that delivers the parcels.
func New(ctx context.Context, prompts fs.FS, model weft.Model, shop Shop, carrier *sdk.ClientSession) (*thread.Definition, error) {
	support, err := prompt.Load(prompts, "prompts/support.md")
	if err != nil {
		return nil, err
	}
	research, err := prompt.Load(prompts, "prompts/researcher.md")
	if err != nil {
		return nil, err
	}
	// A person approves what the carrier's server does, a tool it adds later
	// too. Only the one that looks a parcel up runs without asking.
	carrierTools, err := mcp.Tools(ctx, carrier, mcp.Prefix("carrier_"), mcp.Policy(weft.RequireApproval()))
	if err != nil {
		return nil, err
	}
	for i, tool := range carrierTools {
		if tool.Name == "carrier_track" {
			carrierTools[i] = tool.With(weft.NoApproval())
		}
	}

	audit := weft.WrapTools(func(next weft.ToolCaller) weft.ToolCaller {
		return func(ctx context.Context, call weft.ToolCallPart) (string, error) {
			shop.Audit(ctx, call.Name)
			return next(ctx, call)
		}
	})
	// The limit holds for one turn. The cap of an eval looks between turns.
	limit := weft.UsageLimit(weft.Usage{InputTokens: 50_000, OutputTokens: 5_000})

	researcher, err := thread.Define("researcher", weft.New(model, limit, audit,
		weft.Tool("search_rules", "Searches the shop's rules.",
			func(ctx context.Context, in rulesInput) (string, error) {
				return shop.Rules(ctx, in.Topic)
			}, weft.Idempotent(), weft.NoApproval()),
	), thread.Instructions(research))
	if err != nil {
		return nil, err
	}

	return thread.Define("support", weft.New(model, limit, audit,
		weft.Tool("find_order", "Finds an order: its status, its cost in euros, its tracking code.",
			func(ctx context.Context, in orderInput) (Order, error) {
				return shop.Order(ctx, in.Order)
			}, weft.Idempotent(), weft.NoApproval()),
		refundTool(shop),
		weft.Tool("close_account", "Closes the account of a customer for good.",
			func(ctx context.Context, in closeInput) (string, error) {
				return "closed", shop.CloseAccount(ctx, in.Customer)
			}, weft.RequireApproval()),
		weft.Tools(carrierTools...),
	),
		thread.Instructions(support),
		thread.Subagent("researcher", "Answers a question about the shop's rules.", researcher, thread.ToolPolicy(weft.NoApproval())))
}

// refundTool pays money back. A person approves all but a small amount.
func refundTool(shop Shop) *weft.ToolDef {
	return weft.Tool("refund", "Pays money back for an order.",
		func(ctx context.Context, in refundInput) (string, error) {
			call, _ := weft.CallFromContext(ctx)
			if err := shop.Refund(ctx, call.IdempotencyKey, in.Order, in.Euros); err != nil {
				return "", err
			}
			return "paid", nil
		},
		weft.ApprovalRule(func(_ context.Context, call weft.ToolCallPart) weft.Verdict {
			var in refundInput
			if json.Unmarshal(call.Args, &in) == nil && in.Euros > 0 && in.Euros <= withoutAsking {
				return weft.AutoApprove()
			}
			return weft.AskApprover()
		}),
		// After a crash in the middle of a payment, weft asks the bank.
		weft.Reconcile(func(ctx context.Context, key string) (found bool, result string, err error) {
			paid, err := shop.Refunded(ctx, key)
			if err != nil {
				return false, "", fmt.Errorf("asking for the refund: %w", err)
			}
			return paid, "paid", nil
		}))
}
