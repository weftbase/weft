package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// Every executed call carries an IdempotencyKey: the run's own,
// derived from the run id, the step and the call id.
func TestIdempotencyKey(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]string{}
	probe := core.Tool("probe", "Probe.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		mu.Lock()
		seen[c.CallID] = c.IdempotencyKey
		mu.Unlock()
		return "ok", nil
	}, core.NoApproval())
	script := func() core.Model {
		return wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "probe", ID: "c1", Args: `{}`}, wefttest.Call{Name: "probe", ID: "c2", Args: `{}`}),
			wefttest.Say("done"),
		)
	}
	agent := core.New(script(), probe)
	if _, err := agent.Generate(context.Background(), core.Messages(core.User("go")), core.RunID("run-1")); err != nil {
		t.Fatal(err)
	}
	if seen["c1"] != core.DefaultIdempotencyKeyForTest("run-1", 0, "c1") || seen["c1"] == seen["c2"] || len(seen["c1"]) != 32 {
		t.Fatalf("default keys = %v", seen)
	}
}

// A ServeCallGated gate sees each served call about to run, with its
// key, and a refusal stops the call before its handler — the error
// wraps ErrNotDispatched and the gate's error. A call held at the
// approval boundary never reaches the gate, and a Subagent's child run
// does not inherit it.
func TestServeCallGatedGate(t *testing.T) {
	var mu sync.Mutex
	ran := map[string]bool{}
	gated := map[string]string{}
	tool := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.Tool(name, name+".", func(ctx context.Context, _ struct{}) (string, error) {
			mu.Lock()
			ran[name] = true
			mu.Unlock()
			return "ok", nil
		}, core.NoApproval()).With(opts...)
	}
	child := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "inner", ID: "i1", Args: `{}`}),
		wefttest.Say("child done"),
	), tool("inner"))
	agent := core.New(wefttest.Script(), tool("pay"), tool("read"), tool("gated", core.RequireApproval()), core.Subagent("delegate", "Delegate.", child, core.NoApproval()))
	set, err := seam.ReadTools(agent)
	if err != nil {
		t.Fatal(err)
	}
	gate := func(ctx context.Context, c core.Call, def *core.ToolDef) error {
		mu.Lock()
		gated[c.CallID] = c.IdempotencyKey
		mu.Unlock()
		if def.Name == "pay" {
			return errors.New("step not durable")
		}
		return nil
	}
	serve := func(id, name, args string) (string, error) {
		return seam.ServeCallGated(context.Background(), agent, set,
			core.ToolCallPart{ID: id, Name: name, Args: []byte(args)}, core.Call{RunID: "run-g", IdempotencyKey: "k-" + id}, gate)
	}
	_, payErr := serve("c1", "pay", `{}`)
	if _, err := serve("c2", "read", `{}`); err != nil {
		t.Fatal(err)
	}
	_, gatedErr := serve("c3", "gated", `{}`)
	if out, err := serve("c4", "delegate", `{"prompt":"go"}`); err != nil || out != "child done" {
		t.Fatalf("delegate = %q, %v", out, err)
	}
	if ran["pay"] || !ran["read"] || !ran["inner"] {
		t.Fatalf("ran = %v: the refused call must not run, the others and the child's must", ran)
	}
	if gated["c1"] != "k-c1" || gated["c2"] != "k-c2" {
		t.Fatalf("gate saw keys %v", gated)
	}
	if _, ok := gated["c3"]; ok || !errors.Is(gatedErr, core.ErrApprovalRequired) {
		t.Fatalf("a call held at the approval boundary reached the gate (err %v)", gatedErr)
	}
	if _, ok := gated["i1"]; ok {
		t.Fatal("a Subagent's child run inherited the gate")
	}
	if !errors.Is(payErr, core.ErrNotDispatched) || !strings.Contains(payErr.Error(), "step not durable") {
		t.Fatalf("refused call's error = %v", payErr)
	}
}

// A handler's CallTool dispatches under the run's park rule. A
// tool the run's ParkOn names returns ErrApprovalRequired to the
// handler and never runs unasked; a tool the rule does not name runs.
func TestCallToolHonoursTheParkRule(t *testing.T) {
	var refunded, looked int
	var inner error
	refund := core.Tool("refund", "Refund.", func(ctx context.Context, _ struct{}) (string, error) {
		refunded++
		return "refunded", nil
	}, core.NoApproval())
	look := core.Tool("look", "Look.", func(ctx context.Context, _ struct{}) (string, error) {
		looked++
		return "seen", nil
	}, core.NoApproval())
	var agent *core.Agent
	outer := core.Tool("outer", "Dispatch by hand.", func(ctx context.Context, _ struct{}) (string, error) {
		_, inner = seam.CallTool(ctx, agent, core.ToolCallPart{ID: "in1", Name: "refund", Args: []byte(`{}`)})
		_, _ = seam.CallTool(ctx, agent, core.ToolCallPart{ID: "in2", Name: "look", Args: []byte(`{}`)})
		return "done", nil
	}, core.NoApproval())
	agent = core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "outer", ID: "c1", Args: `{}`}),
		wefttest.Say("ok"),
	), refund, look, outer)
	if _, err := agent.Generate(context.Background(), core.Prompt("go"), seam.ParkOn("refund")); err != nil {
		t.Fatal(err)
	}
	if refunded != 0 || !errors.Is(inner, core.ErrApprovalRequired) {
		t.Fatalf("refunded %d times, inner err %v: want 0 and ErrApprovalRequired", refunded, inner)
	}
	if looked != 1 {
		t.Fatalf("looked %d times, want 1", looked)
	}
}

// A call with an effect whose handler outlives its Timeout has
// an unknown outcome: the result says so (OUTCOME_UNKNOWN), never
// "timed out" as if it had not happened — the abandoned handler may
// still complete. An Idempotent tool keeps the timeout text.
func TestTimeoutIsAnUnknownOutcome(t *testing.T) {
	var done atomic.Int32
	slow := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.Tool(name, "Slow.", func(ctx context.Context, _ struct{}) (string, error) {
			time.Sleep(60 * time.Millisecond) // ignores ctx: the effect lands after the deadline
			done.Add(1)
			return "ok", nil
		}, core.NoApproval()).With(append(opts, core.Timeout(10*time.Millisecond))...)
	}
	script := func() core.Model {
		return wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{}`}, wefttest.Call{Name: "read", ID: "c2", Args: `{}`}),
			wefttest.Say("next"),
		)
	}
	agent := core.New(script(), slow("pay"), slow("read", core.Idempotent()))
	res, err := agent.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if r := res.Steps[0].Results[0]; !r.IsError || !strings.HasPrefix(r.Content, core.CodeOutcomeUnknown+`: tool "pay" did not answer within 10ms`) {
		t.Fatalf("risky result = %+v", r)
	}
	if r := res.Steps[0].Results[1]; !strings.Contains(r.Content, "timed out after 10ms") {
		t.Fatalf("safe result = %+v", r)
	}
	time.Sleep(100 * time.Millisecond)
	if done.Load() != 2 {
		t.Fatalf("handlers completed %d times, want 2 (each one, late)", done.Load())
	}
}

// Every call of a run has a key of its own, also when the provider
// repeats its call ids: in a later step, in the first step after a
// resume, in a resume of a resume, and under a Subagent. A payment API
// that deduplicates on the key takes each payment once, and drops none.
func TestCallsNeverShareAKey(t *testing.T) {
	type payIn struct {
		N int `json:"n"`
	}
	pays := func(ns ...int) []wefttest.Step {
		var steps []wefttest.Step
		for _, n := range ns {
			steps = append(steps, wefttest.ToolCalls(wefttest.Call{ID: "call_1", Name: "pay", Args: fmt.Sprintf(`{"n":%d}`, n)}))
		}
		return append(steps, wefttest.Say("done"))
	}
	// setup returns a pay tool that asks a person for an odd amount and
	// records which amounts each key paid.
	setup := func() (*core.ToolDef, map[string][]int) {
		paid := map[string][]int{}
		return core.Tool("pay", "Pay.", func(ctx context.Context, in payIn) (string, error) {
			c, _ := core.CallFromContext(ctx)
			paid[c.IdempotencyKey] = append(paid[c.IdempotencyKey], in.N)
			return "paid", nil
		}, core.ApprovalRule(func(_ context.Context, c core.ToolCallPart) core.Verdict {
			var in payIn
			_ = json.Unmarshal(c.Args, &in)
			if in.N%2 == 1 {
				return core.AskApprover()
			}
			return core.AutoApprove()
		})), paid
	}
	check := func(t *testing.T, paid map[string][]int, want int) {
		t.Helper()
		if len(paid) != want {
			t.Errorf("%d payments went out under %d keys: %v", want, len(paid), paid)
		}
	}
	ctx := context.Background()

	t.Run("steps", func(t *testing.T) {
		pay, paid := setup()
		if _, err := core.New(wefttest.Script(pays(2, 4)...), pay).Generate(ctx, core.Prompt("x")); err != nil {
			t.Fatal(err)
		}
		check(t, paid, 2)
	})
	t.Run("resumes", func(t *testing.T) {
		pay, paid := setup()
		a := core.New(wefttest.Script(pays(1, 2, 3, 4)...), pay)
		res, err := a.Generate(ctx, core.Prompt("x"))
		for err == nil && len(res.ToolApprovals) > 0 {
			res, err = a.Generate(ctx, res.Resume(core.ApproveToolCall("call_1")))
		}
		if err != nil {
			t.Fatal(err)
		}
		check(t, paid, 4)
	})
	delegate := func(n int) wefttest.Step {
		return wefttest.ToolCalls(wefttest.Call{ID: "call_1", Name: "kid", Args: fmt.Sprintf(`{"prompt":"%d"}`, n)})
	}
	t.Run("subagent a rule approves", func(t *testing.T) {
		pay, paid := setup()
		kid := core.New(wefttest.Script(append(pays(2), pays(4)...)...), pay)
		sub := core.Subagent("kid", "Delegate.", kid, core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() }))
		if _, err := core.New(wefttest.Script(delegate(1), delegate(2), wefttest.Say("done")), sub).Generate(ctx, core.Prompt("x")); err != nil {
			t.Fatal(err)
		}
		check(t, paid, 2)
	})
	t.Run("subagents one handler dispatches", func(t *testing.T) {
		pay, paid := setup()
		kid := core.New(wefttest.Script(append(pays(2), pays(4)...)...), pay)
		var agent *core.Agent
		fan := core.Tool("fan", "Delegate twice.", func(ctx context.Context, _ struct{}) (string, error) {
			for range 2 {
				if _, err := seam.CallTool(ctx, agent, core.ToolCallPart{Name: "kid", Args: json.RawMessage(`{"prompt":"x"}`)}); err != nil {
					return "", err
				}
			}
			return "ok", nil
		}, core.NoApproval())
		agent = core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "fan"}), wefttest.Say("done")), fan, core.Subagent("kid", "Delegate.", kid, core.NoApproval()))
		if _, err := agent.Generate(ctx, core.Prompt("x")); err != nil {
			t.Fatal(err)
		}
		check(t, paid, 2)
	})
	t.Run("served calls", func(t *testing.T) {
		pay, paid := setup()
		kid := core.New(wefttest.Script(append(pays(2), pays(4)...)...), pay)
		a := core.New(wefttest.Script(), core.Subagent("kid", "Delegate.", kid, core.NoApproval()))
		for step := range 2 {
			if _, err := seam.ServeCallAs(ctx, a, core.ToolCallPart{ID: "call_1", Name: "kid", Args: json.RawMessage(`{"prompt":"x"}`)},
				core.Call{RunID: "r", Step: step, Approved: true, IdempotencyKey: fmt.Sprint("k", step)}); err != nil {
				t.Fatal(err)
			}
		}
		check(t, paid, 2)
	})
}

// A middleware that runs the handler again serves the same call: the
// key does not change between its tries.
func TestRetriedCallKeepsItsKey(t *testing.T) {
	var keys []string
	flaky := core.Tool("flaky", "Fail once.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		if keys = append(keys, c.IdempotencyKey); len(keys) == 1 {
			return "", errors.New("again")
		}
		return "ok", nil
	}, core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			if out, err := next(ctx, call); err == nil {
				return out, nil
			}
			return next(ctx, call)
		}
	}), core.NoApproval())
	if _, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "flaky"}), wefttest.Say("done")), flaky).Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != keys[1] || keys[0] == "" {
		t.Errorf("keys of one call's two tries = %q", keys)
	}
}
