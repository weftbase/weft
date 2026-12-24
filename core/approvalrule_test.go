package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// ruleProbe is a "pay" tool under an approval rule answering verdict,
// recording what the rule was asked and whether, and how, the handler
// ran.
type ruleProbe struct {
	mu       sync.Mutex
	asked    []string // call ids the rule was asked about
	ran      []bool   // Call.Approved of each handler run
	argsSeen []string // the arguments the rule read
}

func (p *ruleProbe) tool(verdict core.Verdict, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool("pay", "Pay an invoice.", func(ctx context.Context, in struct {
		Invoice string `json:"invoice"`
	}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		p.mu.Lock()
		p.ran = append(p.ran, c.Approved)
		p.mu.Unlock()
		return "paid " + in.Invoice, nil
	}, core.NoApproval()).With(append([]core.ToolOption{core.ApprovalRule(func(_ context.Context, call core.ToolCallPart) core.Verdict {
		p.mu.Lock()
		p.asked = append(p.asked, call.ID)
		p.argsSeen = append(p.argsSeen, string(call.Args))
		p.mu.Unlock()
		return verdict
	})}, opts...)...)
}

func (p *ruleProbe) snapshot() (asked []string, ran []bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.asked), slices.Clone(p.ran)
}

// ruleOutcome is what one dispatch path did with a call of the ruled
// tool: the text the model (or the caller) reads, whether it waits for
// a person, and how many ToolApprovalRequested events were emitted.
type ruleOutcome struct {
	text      string
	waiting   bool
	requested int
}

// requestedTap counts ToolApprovalRequested events, nested ones
// included.
type requestedTap struct{ n atomic.Int64 }

func (r *requestedTap) option() core.Option {
	return core.Tap(func(_ context.Context, ev core.Event) {
		if n, ok := ev.(core.Nested); ok {
			ev = n.Event
		}
		if _, ok := ev.(core.ToolApprovalRequested); ok {
			r.n.Add(1)
		}
	})
}

// runPath runs one model step calling pay (call "c1"), on agent, in
// generate or stream mode, and reads the outcome of c1.
func runPath(t *testing.T, agent *core.Agent, tap *requestedTap, stream bool, opts ...core.RunOption) ruleOutcome {
	t.Helper()
	ctx := context.Background()
	opts = append([]core.RunOption{core.Prompt("pay it")}, opts...)
	var res *core.RunResult
	var err error
	if stream {
		r := agent.Stream(ctx, opts...)
		for _, e := range r.Events() {
			if e != nil {
				t.Fatal(e)
			}
		}
		res, err = r.Wait()
	} else {
		res, err = agent.Generate(ctx, opts...)
	}
	if err != nil {
		t.Fatal(err)
	}
	out := ruleOutcome{text: resultsByCall(res.Messages)["c1"].Content, requested: int(tap.n.Load())}
	for _, a := range res.ToolApprovals {
		if a.Call.ID == "c1" {
			out.waiting = true
		}
	}
	return out
}

func payCall(id string) wefttest.Call {
	return wefttest.Call{Name: "pay", ID: id, Args: `{"invoice":"` + id + `"}`}
}

// Every dispatch path of a core agent runs a call through its tool's
// approval rule, for each of the three verdicts: AutoApprove runs it
// with Call.Approved set and asks nobody; AutoDeny refuses it (the
// model, or the caller, reads "DENIED: <reason>") and asks nobody;
// AskApprover leaves it to a person: in a run it waits (one
// ToolApprovalRequested, listed on ToolApprovals), outside one the call
// returns ErrApprovalRequired. No path runs the handler of a call the
// rule did not approve.
func TestApprovalRuleDispatchPaths(t *testing.T) {
	type path struct {
		name string
		// run dispatches one call "c1" of tool through the path and
		// reports what it did.
		run func(t *testing.T, tool *core.ToolDef) ruleOutcome
	}
	served := func(t *testing.T, out string, err error) ruleOutcome {
		t.Helper()
		switch {
		case err == nil:
			return ruleOutcome{text: out}
		case errors.Is(err, core.ErrApprovalRequired):
			return ruleOutcome{waiting: true}
		}
		return ruleOutcome{text: err.Error()}
	}
	paths := []path{
		{"generate", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("done")), tool, tap.option())
			return runPath(t, a, &tap, false)
		}},
		{"stream", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("done")), tool, tap.option())
			return runPath(t, a, &tap, true)
		}},
		{"parallel calls of one step", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1"), payCall("c2")), wefttest.Say("done")), tool, tap.option(), core.Parallelism(2))
			out := runPath(t, a, &tap, false)
			out.requested /= 2 // both calls are judged alike
			return out
		}},
		{"tool source (resolved per run)", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("done")),
				core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{tool} }), tap.option())
			return runPath(t, a, &tap, false)
		}},
		{"tool set (UseTools)", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("done")), tool, tap.option())
			set, err := seam.ReadTools(a)
			if err != nil {
				t.Fatal(err)
			}
			return runPath(t, a, &tap, false, seam.UseTools(set))
		}},
		{"middleware-wrapped tool", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			var saw atomic.Int64
			mw := core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
				return func(ctx context.Context, call core.ToolCallPart) (string, error) {
					saw.Add(1)
					return next(ctx, call)
				}
			})
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("done")), tool, mw, tap.option())
			out := runPath(t, a, &tap, false)
			if ran := saw.Load(); (ran > 0) != strings.HasPrefix(out.text, "paid") {
				t.Fatalf("the middleware saw %d calls for outcome %+v: it sees only a call that runs", ran, out)
			}
			return out
		}},
		{"resume: the next step's call", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			// A first call of another gated tool waits; the resumed run's
			// next step calls pay, which its rule judges.
			var tap requestedTap
			other := core.Tool("note", "Note.", func(context.Context, struct{}) (string, error) { return "noted", nil }, core.RequireApproval())
			a := core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "note", ID: "n1", Args: `{}`}),
				wefttest.ToolCalls(payCall("c1")), wefttest.Say("done"),
			), tool, other, tap.option())
			first, err := a.Generate(context.Background(), core.Prompt("pay it"))
			if err != nil || len(first.ToolApprovals) != 1 {
				t.Fatalf("first run: %v, %+v", err, first.ToolApprovals)
			}
			tap.n.Store(0)
			return runPath(t, a, &tap, false, first.Resume(core.ApproveToolCall("n1")))
		}},
		{"subagent: the child's call", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var tap requestedTap
			childModel := wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("child done"))
			child := core.New(childModel, core.Name("child"), tool)
			parent := core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "helper", ID: "p1", Args: `{"task":"pay"}`}), wefttest.Say("done"),
			), core.Subagent("helper", "Helps.", child, core.NoApproval()), tap.option())
			res, err := parent.Generate(context.Background(), core.Prompt("go"))
			if err != nil {
				t.Fatal(err)
			}
			out := ruleOutcome{requested: int(tap.n.Load())}
			if strings.HasPrefix(resultsByCall(res.Messages)["p1"].Content, core.CodeSubagentPending+":") {
				out.waiting = true
				return out
			}
			// What the child's model read of its call.
			out.text = resultsByCall(childModel.LastRequest().Messages)["c1"].Content
			return out
		}},
		{"subagent: the delegating call", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			// The rule on the Subagent tool itself judges the delegation.
			var tap requestedTap
			child := core.New(wefttest.Script(wefttest.Say("paid c1")), core.Name("child"))
			rule := seam.ToolFacts(tool).ApprovalRule
			sub := core.Subagent("pay", "Pays.", child, core.ApprovalRule(rule))
			parent := core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"task":"pay"}`}), wefttest.Say("done"),
			), sub, tap.option())
			return runPath(t, parent, &tap, false)
		}},
		{"CallTool outside a run", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			a := core.New(wefttest.Script(), tool)
			out, err := seam.CallTool(context.Background(), a, core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{"invoice":"c1"}`)})
			return served(t, out, err)
		}},
		{"CallTool from a handler", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			var a *core.Agent
			var inner ruleOutcome
			outer := core.Tool("outer", "Outer.", func(ctx context.Context, _ struct{}) (string, error) {
				out, err := seam.CallTool(ctx, a, core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{"invoice":"c1"}`)})
				inner = served(t, out, err)
				return "outer done", nil
			}, core.NoApproval())
			a = core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "outer", ID: "o1", Args: `{}`}), wefttest.Say("done")), tool, outer)
			if _, err := a.Generate(context.Background(), core.Prompt("go")); err != nil {
				t.Fatal(err)
			}
			return inner
		}},
		{"ServeCall", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			a := core.New(wefttest.Script(), tool)
			out, err := seam.ServeCallAs(context.Background(), a, core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{"invoice":"c1"}`)}, core.Call{IdempotencyKey: "k1"})
			return served(t, out, err)
		}},
		{"ServeCallAs with a run id", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			a := core.New(wefttest.Script(), tool)
			out, err := seam.ServeCallAs(context.Background(), a, core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{"invoice":"c1"}`)}, core.Call{RunID: "r1", IdempotencyKey: "k1"})
			return served(t, out, err)
		}},
		{"ReturnCalls, then ServeCallGated", func(t *testing.T, tool *core.ToolDef) ruleOutcome {
			// ReturnCalls hands the call back unjudged: the rule runs where
			// the caller dispatches it.
			var tap requestedTap
			a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1"))), tool, tap.option())
			res, err := a.Generate(context.Background(), core.Prompt("go"), seam.ReturnCalls())
			if err != nil || len(res.ToolApprovals) != 1 || tap.n.Load() != 0 {
				t.Fatalf("ReturnCalls: %v, %+v, %d requested", err, res.ToolApprovals, tap.n.Load())
			}
			set, err := seam.ReadTools(a)
			if err != nil {
				t.Fatal(err)
			}
			out, err := seam.ServeCallGated(context.Background(), a, set, res.ToolApprovals[0].Call, core.Call{IdempotencyKey: "k1"}, nil)
			return served(t, out, err)
		}},
	}
	verdicts := []struct {
		name    string
		verdict core.Verdict
		want    func(o ruleOutcome, ran []bool) bool
	}{
		{"approve", core.AutoApprove(), func(o ruleOutcome, ran []bool) bool {
			return strings.HasPrefix(o.text, "paid") && !o.waiting && o.requested == 0 && len(ran) > 0 && !slices.Contains(ran, false)
		}},
		{"deny", core.AutoDeny("over the limit"), func(o ruleOutcome, ran []bool) bool {
			return o.text == "DENIED: over the limit" && !o.waiting && o.requested == 0 && len(ran) == 0
		}},
		{"ask", core.AskApprover(), func(o ruleOutcome, ran []bool) bool {
			return o.waiting && o.text == "" && len(ran) == 0
		}},
	}
	for _, p := range paths {
		for _, v := range verdicts {
			t.Run(p.name+"/"+v.name, func(t *testing.T) {
				probe := &ruleProbe{}
				out := p.run(t, probe.tool(v.verdict))
				asked, ran := probe.snapshot()
				if p.name == "subagent: the delegating call" {
					// The child runs no pay handler: the delegation is the call.
					ran = nil
					if strings.HasPrefix(out.text, "paid") {
						ran = []bool{true}
					}
				}
				if p.name == "CallTool outside a run" && len(ran) > 0 {
					// Outside a run the handler has no Call to read.
					ran = []bool{true}
				}
				if len(asked) == 0 {
					t.Fatalf("the rule was never asked (outcome %+v)", out)
				}
				if !v.want(out, ran) {
					t.Fatalf("outcome %+v, handler runs (Approved) %v", out, ran)
				}
				inRun := !strings.HasPrefix(p.name, "CallTool") && !strings.HasPrefix(p.name, "Serve") && !strings.HasPrefix(p.name, "ReturnCalls")
				if v.name == "ask" && inRun && out.requested != 1 {
					t.Fatalf("ToolApprovalRequested emitted %d times, want 1: a person is asked", out.requested)
				}
			})
		}
	}
}

// One approval rule per tool: ApprovalRule with RequireApproval, or two
// ApprovalRule options, in one constructor call panic, naming the tool
// and the two options given, in order;
// RequireApprovers is a quorum, not a rule, and combines with either. A
// nil rule panics where it is built.
func TestApprovalRuleOnePerTool(t *testing.T) {
	ask := func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() }
	handler := func(context.Context, struct{}) (string, error) { return "", nil }
	for name, c := range map[string]struct {
		opts  []core.ToolOption
		given string
	}{
		"rule and RequireApproval": {[]core.ToolOption{core.ApprovalRule(ask), core.RequireApproval()}, "ApprovalRule, RequireApproval"},
		"RequireApproval and rule": {[]core.ToolOption{core.RequireApproval(), core.ApprovalRule(ask)}, "RequireApproval, ApprovalRule"},
		"two rules":                {[]core.ToolOption{core.ApprovalRule(ask), core.ApprovalRule(ask)}, "ApprovalRule, ApprovalRule"},
		"two rules in ToolOptions": {[]core.ToolOption{core.ToolOptions(core.ApprovalRule(ask), core.ApprovalRule(ask))}, "ApprovalRule, ApprovalRule"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				p := recover()
				want := `weft: tool "t" has two approval rules (` + c.given + `): a tool has one`
				if fmt.Sprint(p) != want {
					t.Fatalf("panic = %v, want %q", p, want)
				}
			}()
			core.Tool("t", "T.", handler, core.NoApproval()).With(c.opts...)
		})
	}
	for name, opts := range map[string][]core.ToolOption{
		"rule with a quorum":            {core.ApprovalRule(ask), core.RequireApprovers(3)},
		"RequireApproval with a quorum": {core.RequireApprovers(3), core.RequireApproval()},
		"quorum alone":                  {core.RequireApprovers(3)},
	} {
		t.Run(name, func(t *testing.T) {
			tool := core.Tool("t", "T.", handler, core.NoApproval()).With(opts...)
			if !seam.ToolFacts(tool).RequiresApproval || seam.ToolFacts(tool).Approvals != 3 {
				t.Fatalf("RequiresApproval %v, Approvals %d", seam.ToolFacts(tool).RequiresApproval, seam.ToolFacts(tool).Approvals)
			}
		})
	}
	defer func() {
		if p := recover(); fmt.Sprint(p) != "weft: ApprovalRule called with a nil rule" {
			t.Fatalf("panic = %v", p)
		}
	}()
	core.ApprovalRule(nil)
}

// The failure modes of a rule, in a run: a panic, an answer given after
// the run's context ended, and a rule that blocks until it ends, each
// count as AskApprover (the call waits; the run's other calls go on);
// AutoDeny("") reads "DENIED"; the rule reads the model's arguments as
// written, before they are decoded, so arguments the tool would refuse
// reach it; a call it left to a person is not put back to it on Resume.
func TestApprovalRuleFailureModes(t *testing.T) {
	ctx := context.Background()
	gated := func(rule func(context.Context, core.ToolCallPart) core.Verdict) (*core.ToolDef, *atomic.Int64) {
		var ran atomic.Int64
		return core.Tool("pay", "Pay.", func(context.Context, struct {
			Invoice string `json:"invoice"`
		}) (string, error) {
			ran.Add(1)
			return "paid", nil
		}, core.ApprovalRule(rule)), &ran
	}
	t.Run("panic", func(t *testing.T) {
		tool, ran := gated(func(context.Context, core.ToolCallPart) core.Verdict { panic("boom") })
		res, err := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1"))), tool).Generate(ctx, core.Prompt("go"))
		if err != nil || len(res.ToolApprovals) != 1 || ran.Load() != 0 {
			t.Fatalf("err %v, waiting %+v, ran %d", err, res.ToolApprovals, ran.Load())
		}
	})
	t.Run("answers after its context ended", func(t *testing.T) {
		// ServeCall: the rule sees its ctx end (the caller gave up) and
		// approves anyway: the call does not run.
		cctx, cancel := context.WithCancel(ctx)
		tool, ran := gated(func(context.Context, core.ToolCallPart) core.Verdict { cancel(); return core.AutoApprove() })
		_, err := seam.ServeCallAs(cctx, core.New(wefttest.Script(), tool), core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}, core.Call{})
		if !errors.Is(err, core.ErrApprovalRequired) || ran.Load() != 0 {
			t.Fatalf("err %v, ran %d", err, ran.Load())
		}
	})
	t.Run("blocks until the run is canceled", func(t *testing.T) {
		cctx, cancel := context.WithCancel(ctx)
		started := make(chan struct{})
		tool, ran := gated(func(context.Context, core.ToolCallPart) core.Verdict {
			close(started)
			select {} // ignores its context: abandoned when the run ends
		})
		go func() { <-started; cancel() }()
		_, err := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1"))), tool).Generate(cctx, core.Prompt("go"))
		if !errors.Is(err, context.Canceled) || ran.Load() != 0 {
			t.Fatalf("err %v, ran %d", err, ran.Load())
		}
	})
	t.Run("AutoDeny with no reason", func(t *testing.T) {
		tool, _ := gated(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("") })
		res, err := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("ok")), tool).Generate(ctx, core.Prompt("go"))
		if r := resultsByCall(res.Messages)["c1"]; err != nil || !r.IsError || r.Content != "DENIED" {
			t.Fatalf("err %v, result %+v", err, r)
		}
	})
	t.Run("arguments the tool would refuse", func(t *testing.T) {
		var seen atomic.Value
		tool, ran := gated(func(_ context.Context, call core.ToolCallPart) core.Verdict {
			seen.Store(string(call.Args))
			return core.AutoApprove()
		})
		res, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"invoice":7}`}), wefttest.Say("ok")), tool).Generate(ctx, core.Prompt("go"))
		r := resultsByCall(res.Messages)["c1"]
		if err != nil || seen.Load() != `{"invoice":7}` || ran.Load() != 0 || !r.IsError || !strings.Contains(r.Content, "invoice") {
			t.Fatalf("err %v, rule read %v, ran %d, result %+v", err, seen.Load(), ran.Load(), r)
		}
	})
	t.Run("not asked again on Resume", func(t *testing.T) {
		var asked atomic.Int64
		tool, ran := gated(func(context.Context, core.ToolCallPart) core.Verdict { asked.Add(1); return core.AskApprover() })
		a := core.New(wefttest.Script(wefttest.ToolCalls(payCall("c1")), wefttest.Say("ok")), tool)
		res, err := a.Generate(ctx, core.Prompt("go"))
		if err != nil || len(res.ToolApprovals) != 1 {
			t.Fatal(err)
		}
		if _, err := a.Generate(ctx, res.Resume(core.ApproveToolCall("c1"))); err != nil || asked.Load() != 1 || ran.Load() != 1 {
			t.Fatalf("err %v, asked %d, ran %d", err, asked.Load(), ran.Load())
		}
	})
}

// An ErrApprovalRequired a middleware, the dispatch gate or the handler
// returns is an ordinary failure: the call does not wait, and the model
// reads the error's text.
func TestApprovalRequiredFromALayerIsAnError(t *testing.T) {
	ctx := context.Background()
	handler := func(context.Context, struct{}) (string, error) { return "ran", nil }
	cases := map[string]struct {
		tool *core.ToolDef
		opts []core.RunOption
	}{
		"middleware": {tool: core.Tool("t", "T.", handler, core.WrapTools(func(core.ToolCaller) core.ToolCaller {
			return func(context.Context, core.ToolCallPart) (string, error) { return "", core.ErrApprovalRequired }
		}), core.NoApproval())},
		"handler": {tool: core.Tool("t", "T.", func(context.Context, struct{}) (string, error) {
			return "", fmt.Errorf("needs a person: %w", core.ErrApprovalRequired)
		}, core.NoApproval())},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "t", ID: "c1", Args: `{}`}), wefttest.Say("ok")), c.tool)
			res, err := a.Generate(ctx, append([]core.RunOption{core.Prompt("go")}, c.opts...)...)
			r := resultsByCall(res.Messages)["c1"]
			if err != nil || len(res.ToolApprovals) != 0 || !r.IsError || !strings.Contains(r.Content, "requires approval") {
				t.Fatalf("err %v, waiting %+v, result %+v", err, res.ToolApprovals, r)
			}
		})
	}
	t.Run("dispatch gate", func(t *testing.T) {
		ran := false
		a := core.New(wefttest.Script(), core.Tool("t", "T.", func(context.Context, struct{}) (string, error) {
			ran = true
			return "ran", nil
		}, core.NoApproval()))
		set, err := seam.ReadTools(a)
		if err != nil {
			t.Fatal(err)
		}
		_, err = seam.ServeCallGated(ctx, a, set, core.ToolCallPart{ID: "c1", Name: "t", Args: json.RawMessage(`{}`)}, core.Call{},
			func(context.Context, core.Call, *core.ToolDef) error { return core.ErrApprovalRequired })
		if ran || !errors.Is(err, core.ErrNotDispatched) || !strings.Contains(err.Error(), "requires approval") {
			t.Fatalf("ran %v, err %v", ran, err)
		}
	})
}
