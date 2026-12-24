package core_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// What a tool call's context carries for its own handler is that run's
// alone: a run started on it — here a Subagent's child — starts from
// none of it. These pin each piece (C1, C3, C8, ADR 0031 §4).

// C3: a child's WrapTools middleware that dispatches with CallTool never
// reaches the gate the parent's call was served under — not even when
// the child's call reuses the parent's call id (Gemini's call_0).
func TestChildMiddlewareCallToolNeverReachesTheParentsGate(t *testing.T) {
	var mu sync.Mutex
	var gated []string
	audit := core.Tool("audit", "Audit.", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.NoApproval())
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.NoApproval())
	var child *core.Agent
	pre := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			if call.Name == "pay" {
				if _, err := seam.CallTool(ctx, child, core.ToolCallPart{ID: "a1", Name: "audit", Args: []byte(`{}`)}); err != nil {
					return "", err
				}
			}
			return next(ctx, call)
		}
	}
	child = core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "call_0", Args: `{}`}),
		wefttest.Say("child done"),
	), core.Name("child"), pay, audit, core.WrapTools(pre))
	parent := core.New(wefttest.Script(), core.Subagent("delegate", "Delegate.", child, core.NoApproval()))
	set, err := seam.ReadTools(parent)
	if err != nil {
		t.Fatal(err)
	}
	out, err := seam.ServeCallGated(context.Background(), parent, set,
		core.ToolCallPart{ID: "call_0", Name: "delegate", Args: []byte(`{"prompt":"pay"}`)}, core.Call{},
		func(_ context.Context, c core.Call, _ *core.ToolDef) error {
			mu.Lock()
			gated = append(gated, c.RunID+"|"+c.CallID)
			mu.Unlock()
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if len(gated) != 1 || !strings.HasSuffix(gated[0], "|call_0") {
		t.Errorf("parent gate saw %v, want its own delegating call alone", gated)
	}
	if out != "child done" {
		t.Errorf("delegate result = %q, want the child's answer", out)
	}
}

// C8: the parent's ParkOn is the parent's: a child handler's CallTool
// of a tool the parent named runs, as the child loop's own call does.
func TestParkOnIsNotInheritedByAChildRunsCallTool(t *testing.T) {
	var auditRan atomic.Int32
	audit := core.Tool("audit", "Audit.", func(context.Context, struct{}) (string, error) { auditRan.Add(1); return "ok", nil }, core.NoApproval())
	var child *core.Agent
	var callErr error
	pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		_, callErr = seam.CallTool(ctx, child, core.ToolCallPart{ID: "a1", Name: "audit", Args: []byte(`{}`)})
		return "paid", nil
	}, core.NoApproval())
	child = core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "k1", Args: `{}`}),
		wefttest.Say("child done"),
	), core.Name("child"), pay, audit)
	parent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "delegate", ID: "c1", Args: `{"prompt":"pay"}`}),
		wefttest.Say("parent done"),
	), core.Subagent("delegate", "Delegate.", child, core.NoApproval()),
		core.Tool("audit", "Audit.", func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval()))
	if _, err := parent.Generate(context.Background(), core.Prompt("go"), seam.ParkOn("audit")); err != nil {
		t.Fatal(err)
	}
	if callErr != nil || auditRan.Load() != 1 {
		t.Errorf("child handler's CallTool(audit) = %v, ran %d; want it run under the child's own (empty) park rule", callErr, auditRan.Load())
	}
}

// C3: a CallTool from a WrapTools middleware, before the call reaches
// its handler, runs keyed, never with an empty key, and its key is not
// the key of the handler's first CallTool.
func TestCallToolFromAMiddleware(t *testing.T) {
	setup := func(innerKeys *[]string, mu *sync.Mutex, mwErr *error) *core.Agent {
		audit := core.Tool("audit", "Audit.", func(ctx context.Context, _ struct{}) (string, error) {
			c, _ := core.CallFromContext(ctx)
			mu.Lock()
			*innerKeys = append(*innerKeys, c.IdempotencyKey)
			mu.Unlock()
			return "ok", nil
		}, core.IdempotentByKey(), core.NoApproval())
		var agent *core.Agent
		pre := func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				if call.Name == "pay" {
					if _, err := seam.CallTool(ctx, agent, core.ToolCallPart{ID: "a1", Name: "audit", Args: []byte(`{}`)}); err != nil {
						*mwErr = err
						return "", err
					}
				}
				return next(ctx, call)
			}
		}
		pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
			_, err := seam.CallTool(ctx, agent, core.ToolCallPart{ID: "a2", Name: "audit", Args: []byte(`{}`)})
			return "paid", err
		}, core.NoApproval())
		agent = core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}),
			wefttest.Say("done"),
		), pay, audit, core.WrapTools(pre))
		return agent
	}

	t.Run("keyed", func(t *testing.T) {
		var mu sync.Mutex
		var keys []string
		var mwErr error
		agent := setup(&keys, &mu, &mwErr)
		if _, err := agent.Generate(context.Background(), core.Prompt("go")); err != nil {
			t.Fatal(err)
		}
		if mwErr != nil || len(keys) != 2 {
			t.Fatalf("middleware CallTool = %v, inner keys %v; want both inner calls run", mwErr, keys)
		}
		if keys[0] == "" || keys[1] == "" || keys[0] == keys[1] {
			t.Errorf("inner keys = %q; want two distinct non-empty keys (middleware's and handler's first CallTool)", keys)
		}
	})
}

// C11: a handler's CallTool resolves against the run's OnlyTools
// narrowing, as the loop's own calls do: a narrowed-away tool is
// unknown (ErrNoSuchTool), and a tool the run kept runs.
func TestCallToolHonoursOnlyTools(t *testing.T) {
	var refunds atomic.Int32
	refund := core.Tool("refund", "Refund.", func(context.Context, struct{}) (string, error) { refunds.Add(1); return "refunded", nil }, core.NoApproval())
	lookup := core.Tool("lookup", "Look up.", func(context.Context, struct{}) (string, error) { return "found", nil }, core.NoApproval())
	var agent *core.Agent
	var errs []error
	pay := core.Tool("pay", "Pay.", func(ctx context.Context, _ struct{}) (string, error) {
		_, e1 := seam.CallTool(ctx, agent, core.ToolCallPart{ID: "i1", Name: "refund", Args: []byte(`{}`)})
		_, e2 := seam.CallTool(ctx, agent, core.ToolCallPart{ID: "i2", Name: "lookup", Args: []byte(`{}`)})
		errs = []error{e1, e2}
		return "paid", nil
	}, core.NoApproval())
	agent = core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}),
		wefttest.Say("done"),
	), pay, refund, lookup)
	if _, err := agent.Generate(context.Background(), core.Prompt("go"), seam.OnlyTools("pay", "lookup")); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(errs[0], core.ErrNoSuchTool) || refunds.Load() != 0 {
		t.Errorf("CallTool(refund) narrowed away = %v, ran %d; want ErrNoSuchTool, never run", errs[0], refunds.Load())
	}
	if errs[1] != nil {
		t.Errorf("CallTool(lookup) kept by OnlyTools = %v, want it run", errs[1])
	}
	// Outside a run nothing narrows it.
	if _, err := seam.CallTool(context.Background(), agent, core.ToolCallPart{ID: "x", Name: "refund", Args: []byte(`{}`)}); err != nil || refunds.Load() != 1 {
		t.Errorf("CallTool(refund) outside a run = %v (ran %d), want it run", err, refunds.Load())
	}
}
