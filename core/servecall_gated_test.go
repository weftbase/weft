package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// ServeCallGated runs the gate for the served call and, as an inner call
// naming it in Call.Outer, for every call its handler dispatches with
// CallTool: a refusal reaches the caller, or the dispatching handler,
// wrapping ErrNotDispatched, and the refused handler never runs.
func TestServeCallGated(t *testing.T) {
	ctx := context.Background()
	var a *core.Agent
	var ran []string
	var inner error
	leaf := core.Tool("leaf", "", func(context.Context, struct{}) (string, error) {
		ran = append(ran, "leaf")
		return "leaf", nil
	}, core.NoApproval())
	outer := core.Tool("outer", "", func(ctx context.Context, _ struct{}) (string, error) {
		ran = append(ran, "outer")
		_, inner = seam.CallTool(ctx, a, core.ToolCallPart{ID: "in1", Name: "leaf", Args: json.RawMessage(`{}`)})
		return "outer", nil
	}, core.NoApproval())
	a = core.New(wefttest.Script(), leaf, outer)
	set, err := seam.ReadTools(a)
	if err != nil {
		t.Fatal(err)
	}
	var seen []core.Call
	gate := func(_ context.Context, c core.Call, _ *core.ToolDef) error {
		seen = append(seen, c)
		if c.Outer != "" {
			return errors.New("no inner effects")
		}
		return nil
	}
	out, err := seam.ServeCallGated(ctx, a, set, core.ToolCallPart{ID: "c1", Name: "outer", Args: json.RawMessage(`{}`)}, core.Call{IdempotencyKey: "k"}, gate)
	if err != nil || out != "outer" {
		t.Fatalf("served: %q %v", out, err)
	}
	if !errors.Is(inner, core.ErrNotDispatched) || len(ran) != 1 {
		t.Fatalf("inner: %v, ran %v", inner, ran)
	}
	if len(seen) != 2 || seen[0].CallID != "c1" || seen[0].Outer != "" || seen[1].CallID != "in1" || seen[1].Outer != "c1" {
		t.Fatalf("gate saw %+v", seen)
	}
	refuse := func(context.Context, core.Call, *core.ToolDef) error { return errors.New("closed") }
	if _, err := seam.ServeCallGated(ctx, a, set, core.ToolCallPart{ID: "c2", Name: "leaf", Args: json.RawMessage(`{}`)}, core.Call{}, refuse); !errors.Is(err, core.ErrNotDispatched) || len(ran) != 1 {
		t.Fatalf("refused served call: %v, ran %v", err, ran)
	}
}

// ServeCallGated leaves the deadline to its caller: a handler slower than
// its tool's Timeout is not abandoned there, and its answer comes back
// (ServeCallAs answers the same call as of unknown outcome at the
// A CallTool from a WrapTools middleware of a call ServeCallGated
// serves goes to the same gate as a call of its own: the gate sees it
// with Call.Outer naming the served call and no IdempotencyKey. A gate
// that lets it through runs it; a gate that refuses stops it with
// ErrNotDispatched before its handler.
func TestServeCallGatedMiddlewareInnerCall(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		var a *core.Agent
		var leafRan, outerRan int
		var inner error
		var seen []core.Call
		leaf := core.Tool("leaf", "", func(context.Context, struct{}) (string, error) {
			leafRan++
			return "leaf", nil
		}, core.NoApproval())
		outer := core.Tool("outer", "", func(context.Context, struct{}) (string, error) {
			outerRan++
			return "outer", nil
		}, core.NoApproval())
		mw := func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				if call.Name == "outer" {
					_, inner = seam.CallTool(ctx, a, core.ToolCallPart{ID: "in1", Name: "leaf", Args: json.RawMessage(`{}`)})
				}
				return next(ctx, call)
			}
		}
		a = core.New(wefttest.Script(), leaf, outer, core.WrapTools(mw))
		set, err := seam.ReadTools(a)
		if err != nil {
			t.Fatal(err)
		}
		gate := func(_ context.Context, c core.Call, _ *core.ToolDef) error {
			seen = append(seen, c)
			if refuse && c.CallID == "in1" {
				return errors.New("no effect yet")
			}
			return nil
		}
		out, err := seam.ServeCallGated(context.Background(), a, set,
			core.ToolCallPart{ID: "c1", Name: "outer", Args: json.RawMessage(`{}`)}, core.Call{RunID: "r", IdempotencyKey: "k1"}, gate)
		if err != nil || out != "outer" || outerRan != 1 {
			t.Fatalf("refuse=%v: outer = %q, %v (ran %d)", refuse, out, err, outerRan)
		}
		if len(seen) != 2 || seen[0].CallID != "in1" || seen[0].Outer != "c1" || seen[0].IdempotencyKey != "" || seen[1].CallID != "c1" {
			t.Fatalf("refuse=%v: gate saw %+v; want the inner call (Outer c1, no key), then c1", refuse, seen)
		}
		if refuse {
			if !errors.Is(inner, core.ErrNotDispatched) || leafRan != 0 {
				t.Fatalf("refused inner call: err %v, ran %d; want ErrNotDispatched, never run", inner, leafRan)
			}
		} else if inner != nil || leafRan != 1 {
			t.Fatalf("allowed inner call: err %v, ran %d; want it run once", inner, leafRan)
		}
	}
}

// ServeCallGated leaves the deadline to its caller: a handler slower than
// its tool's Timeout is not abandoned there, and its answer comes back
// (ServeCallAs answers the same call as of unknown outcome at the
// Timeout).
//
// ServeCallAs's answer at the Timeout depends on whether the handler was
// entered by then, and a loaded runner can hold the call's goroutine
// past a 1ms Timeout before it gets there: the handler then never runs
// and the plain timeout is the true answer. Each attempt checks the
// answer its own order calls for, and the Timeout doubles until the
// handler is entered before it passes.
func TestServeCallGatedLeavesTheDeadlineToTheCaller(t *testing.T) {
	ctx := context.Background()
	call := core.ToolCallPart{ID: "c1", Name: "slow", Args: json.RawMessage(`{}`)}
	slowAgent := func(timeout time.Duration, entered chan<- struct{}) *core.Agent {
		slow := core.Tool("slow", "", func(context.Context, struct{}) (string, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			time.Sleep(20 * timeout) // twenty times its Timeout
			return "done late", nil
		}, core.Timeout(timeout), core.NoApproval())
		return core.New(wefttest.Script(), slow)
	}
	timeout := time.Millisecond
	for ; ; timeout *= 2 {
		if timeout > time.Second {
			t.Fatal("ServeCallAs never entered the handler before its Timeout passed")
		}
		entered := make(chan struct{}, 1)
		_, err := seam.ServeCallAs(ctx, slowAgent(timeout, entered), call, core.Call{})
		if errors.Is(err, core.ErrOutcomeUnknown) {
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("an unknown outcome for a handler that never ran")
			}
			break
		}
		// Not entered by the Timeout: a plain timeout, and the handler
		// never runs (enter refuses it once the call is settled).
		if err == nil || !strings.Contains(err.Error(), "timed out after") {
			t.Fatalf("ServeCallAs past the Timeout = %v, want an unknown outcome or, never entered, a timeout", err)
		}
		select {
		case <-entered:
			t.Fatalf("ServeCallAs answered a plain timeout (%v) for a handler that ran", err)
		default:
		}
	}
	a := slowAgent(timeout, make(chan struct{}, 1))
	set, err := seam.ReadTools(a)
	if err != nil {
		t.Fatal(err)
	}
	if out, err := seam.ServeCallGated(ctx, a, set, call, core.Call{}, nil); err != nil || out != "done late" {
		t.Fatalf("ServeCallGated = %q, %v; want the handler's answer", out, err)
	}
}

// A served call's handler runs for the agent: AgentFromContext reports
// it, and a Subagent the handler runs refuses a delegation back to it
// (SUBAGENT_CYCLE), as in a run.
func TestServeCallHandlerSeesItsAgent(t *testing.T) {
	ctx := context.Background()
	var a *core.Agent
	var seen *core.Agent
	b := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "back"}), wefttest.Say("b done")),
		core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{core.Subagent("back", "", a, core.NoApproval())} }))
	a = core.New(wefttest.Script(), core.Tool("outer", "", func(ctx context.Context, _ struct{}) (string, error) {
		seen = core.AgentFromContext(ctx)
		return seam.CallTool(ctx, seen, core.ToolCallPart{ID: "i1", Name: "to_b", Args: json.RawMessage(`{"prompt":"go"}`)})
	}, core.NoApproval()), core.Subagent("to_b", "", b, core.NoApproval()))
	out, err := seam.ServeCallAs(ctx, a, core.ToolCallPart{ID: "o1", Name: "outer", Args: json.RawMessage(`{}`)}, core.Call{})
	if err != nil || out != "b done" {
		t.Fatalf("ServeCall = %q, %v", out, err)
	}
	if seen != a {
		t.Errorf("AgentFromContext in the handler = %p, want the serving agent %p", seen, a)
	}
}
