package thread_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Ported from the format-7 calltool_gate_test.go (inner
// CallTool keys, J2). Format 8: an inner call's key derives from
// its outer call's stored key and its ordinal.

// A call a handler dispatches with CallTool carries a key derived from
// the outer call's key, distinct from it. Not ported: the format-7
// refusal of an Idempotent handler's inner effect (ErrNotDispatched) —
// under the engine a Safe handler's CallTool runs (reported as a gap).
func TestCallToolInnerCallsUnderTheSessionGate(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		var mu sync.Mutex
		var keys []string
		charge := core.Tool("charge", "Charge.", func(ctx context.Context, _ struct{}) (string, error) {
			c, _ := core.CallFromContext(ctx)
			mu.Lock()
			keys = append(keys, c.IdempotencyKey)
			mu.Unlock()
			return "charged", nil
		}, core.NoApproval())
		var agent *core.Agent
		var outerKey string
		errs := map[string]error{}
		hand := func(name string, opts ...core.ToolOption) *core.ToolDef {
			return core.Tool(name, "By hand.", func(ctx context.Context, _ struct{}) (string, error) {
				c, _ := core.CallFromContext(ctx)
				_, err := seam.CallTool(ctx, agent, core.ToolCallPart{ID: "in-" + c.CallID, Name: "charge", Args: []byte(`{}`)})
				mu.Lock()
				errs[name] = err
				if name == "checkout" {
					outerKey = c.IdempotencyKey
				}
				mu.Unlock()
				return "done", nil
			}, core.NoApproval()).With(opts...)
		}
		agent = core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "checkout", ID: "c1", Args: `{}`}),
			wefttest.Say("ok"),
		), charge, hand("checkout"), core.Name("test-agent"))
		s := mustCreate(t, ctx, st, agent)
		talk(t, s, "go")
		mu.Lock()
		defer mu.Unlock()
		if errs["checkout"] != nil || len(keys) != 1 || keys[0] == "" || keys[0] == outerKey {
			t.Fatalf("checkout's inner call: err %v, keys %v (outer %q)", errs["checkout"], keys, outerKey)
		}
	})
}

// CallTool at depth: a non-safe tool's handler dispatches a non-safe
// tool whose handler dispatches the charge; the charge runs once with a
// key. (The format-7 refusal under an Idempotent tool is not ported: see
// above.)
func TestCallToolNestedUnderTheSessionGate(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var keys []string
	var agent *core.Agent
	var innerErr, nestedErr error
	charge := core.Tool("charge", "Charge.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		mu.Lock()
		keys = append(keys, c.IdempotencyKey)
		mu.Unlock()
		return "charged", nil
	}, core.NoApproval())
	wrap := core.Tool("wrap", "Wrap.", func(ctx context.Context, _ struct{}) (string, error) {
		_, err := seam.CallTool(ctx, agent, core.ToolCallPart{ID: "n1", Name: "charge", Args: []byte(`{}`)})
		nestedErr = err
		return "wrapped", err
	}, core.NoApproval())
	checkout := core.Tool("checkout", "Checkout.", func(ctx context.Context, _ struct{}) (string, error) {
		_, innerErr = seam.CallTool(ctx, agent, core.ToolCallPart{ID: "i1", Name: "wrap", Args: []byte(`{}`)})
		return "done", nil
	}, core.NoApproval())
	agent = core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "checkout", ID: "c1", Args: `{}`}), wefttest.Say("ok")),
		charge, wrap, checkout, core.Name("test-agent"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	talk(t, s, "go")
	if innerErr != nil || nestedErr != nil {
		t.Fatalf("inner %v, nested %v", innerErr, nestedErr)
	}
	if len(keys) != 1 || keys[0] == "" {
		t.Fatalf("charge keys %v, want one run with a key", keys)
	}
}

// A handler that returns the park of a call it dispatched (CallTool on a
// RequireApproval tool) never runs the inner tool, and the error is an
// ordinary one: the outer call's result names the inner tool and the
// turn goes on; nothing waits for a person.
func TestCallToolParkReturnedByTheHandlerDoesNotPark(t *testing.T) {
	ctx := context.Background()
	paid := 0
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { paid++; return "paid", nil }, core.RequireApproval())
	var agent *core.Agent
	outer := core.Tool("checkout", "Checkout.", func(ctx context.Context, _ struct{}) (string, error) {
		return seam.CallTool(ctx, agent, core.ToolCallPart{ID: "inner-1", Name: "pay", Args: []byte(`{}`)})
	}, core.NoApproval())
	agent = core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "checkout", ID: "c1", Args: `{}`}), wefttest.Say("ok")), pay, outer, core.Name("test-agent"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	turn, _ := s.Send(ctx, core.User("go"))
	res, err := wait(t, turn)
	if err != nil || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("turn = %v, %v (%v); want it answered", res, err, stateNow(turn))
	}
	if got := res.Steps[0].Results; len(got) != 1 || !got[0].IsError || !strings.Contains(got[0].Content, `tool "pay"`) {
		t.Fatalf("outer result = %+v, want an error naming the inner tool", got)
	}
	if p := mustPending(t, s); len(p) != 0 {
		t.Fatalf("Pending = %+v, want none", p)
	}
	if paid != 0 {
		t.Fatalf("pay ran %d times", paid)
	}
}

// A handler the engine serves runs for the session's agent
// (core.AgentFromContext), so a bare core.Subagent under it refuses a
// delegation back to that agent (SUBAGENT_CYCLE) before any model call,
// as in a core run: A's model is asked exactly twice.
func TestSubagentCycleUnderTheEngine(t *testing.T) {
	ctx := context.Background()
	aModel := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "use_b", Args: `{"prompt":"go"}`}), wefttest.Say("done"))
	var a *core.Agent
	b := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "use_a", Args: `{"prompt":"again"}`}), wefttest.Say("b done")),
		core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{core.Subagent("use_a", "", a, core.NoApproval())} }), core.Name("test-agent"))
	a = core.New(aModel, core.Subagent("use_b", "", b, core.NoApproval()), core.Name("test-agent"))
	s := mustCreate(t, ctx, thread.Memory(), a)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := wait(t, turn)
	if err != nil || res.Text() != "done" {
		t.Fatalf("turn = %v, %v", res, err)
	}
	if n := len(aModel.Requests()); n != 2 {
		t.Errorf("A's model was asked %d times, want 2 (the inner A never ran)", n)
	}
}
