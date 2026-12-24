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
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

func declFn(context.Context, struct{}) (string, error) { return "ran", nil }

// panicOf runs f and returns what it panicked with, nil when it did not.
func panicOf(f func()) (p any) {
	defer func() { p = recover() }()
	f()
	return nil
}

// Every way to declare approval on a tool: the gate, the quorum and
// what one model call of the tool does in a run without a session. Each
// row is named by its 0.27 spelling; the facts are what the 0.26
// spelling it replaces declared (RequireApprovers was RequireApprovals;
// the old quorum table), so no row asks less than it did.
// RequireApprovals(0) used to read as one approver; RequireApprovers(0)
// panics instead (fail loud: no n means "no approval").
func TestApprovalDeclarationsKeepTheirGate(t *testing.T) {
	ask := func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() }
	yes := func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() }
	no := func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("no") }
	plain := func() *core.ToolDef { return core.Tool("t", "", declFn, core.NoApproval()) }
	for _, c := range []struct {
		name   string
		tool   func() *core.ToolDef
		gate   bool
		quorum int
		run    string // parks | runs | denied | quorum
	}{
		{"(none)", plain, false, 0, "runs"},
		{"RequireApproval()", func() *core.ToolDef { return core.Tool("t", "", declFn, core.RequireApproval()) }, true, 1, "parks"},
		{"RequireApprovers(1)", func() *core.ToolDef { return core.Tool("t", "", declFn, core.RequireApprovers(1)) }, true, 1, "parks"},
		{"RequireApprovers(2)", func() *core.ToolDef { return core.Tool("t", "", declFn, core.RequireApprovers(2)) }, true, 2, "quorum"},
		{"ApprovalRule(ask)", func() *core.ToolDef { return core.Tool("t", "", declFn, core.ApprovalRule(ask)) }, true, 1, "parks"},
		{"ApprovalRule(approve)", func() *core.ToolDef { return core.Tool("t", "", declFn, core.ApprovalRule(yes)) }, true, 1, "runs"},
		{"ApprovalRule(deny)", func() *core.ToolDef { return core.Tool("t", "", declFn, core.ApprovalRule(no)) }, true, 1, "denied"},
		{"ApprovalRule(ask), RequireApprovers(2)", func() *core.ToolDef {
			return core.Tool("t", "", declFn, core.ApprovalRule(ask), core.RequireApprovers(2))
		}, true, 2, "quorum"},
		{"RequireApprovers(3), RequireApproval()", func() *core.ToolDef {
			return core.Tool("t", "", declFn, core.RequireApprovers(3), core.RequireApproval())
		}, true, 3, "quorum"},
		{"ToolOptions(RequireApproval())", func() *core.ToolDef {
			return core.Tool("t", "", declFn, core.ToolOptions(core.RequireApproval()))
		}, true, 1, "parks"},
		// With (new in 0.27): a copy; it adds a gate, keeps one, and an
		// approval rule given to it replaces the tool's.
		{"(new) With(RequireApproval())", func() *core.ToolDef { return plain().With(core.RequireApproval()) }, true, 1, "parks"},
		{"(new) With(RequireApprovers(2))", func() *core.ToolDef { return plain().With(core.RequireApprovers(2)) }, true, 2, "quorum"},
		{"(new) gated.With()", func() *core.ToolDef { return core.Tool("t", "", declFn, core.RequireApproval()).With() }, true, 1, "parks"},
		{"(new) gated.With(Timeout)", func() *core.ToolDef {
			return core.Tool("t", "", declFn, core.RequireApprovers(2)).With(core.Timeout(time.Second), core.Idempotent())
		}, true, 2, "quorum"},
		{"(new) approving rule.With(RequireApproval())", func() *core.ToolDef {
			return core.Tool("t", "", declFn, core.ApprovalRule(yes)).With(core.RequireApproval())
		}, true, 1, "parks"},
		{"(new) quorum 2.With(ApprovalRule(ask))", func() *core.ToolDef {
			return core.Tool("t", "", declFn, core.RequireApprovers(2)).With(core.ApprovalRule(ask))
		}, true, 2, "quorum"},
	} {
		t.Run(c.name, func(t *testing.T) {
			def := c.tool()
			f := seam.ToolFacts(def)
			if f.RequiresApproval != c.gate || f.Approvals != c.quorum {
				t.Fatalf("RequiresApproval %v, Approvals %d; want %v, %d", f.RequiresApproval, f.Approvals, c.gate, c.quorum)
			}
			res, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "t"}), wefttest.Say("done")), def).
				Generate(context.Background(), core.Prompt("go"))
			var got string
			switch {
			case errors.Is(err, core.ErrQuorumNeedsSession):
				got = "quorum"
			case err != nil:
				t.Fatal(err)
			case len(res.ToolApprovals) == 1:
				got = "parks"
			case strings.HasPrefix(res.Steps[0].Results[0].Content, "DENIED"):
				got = "denied"
			case res.Steps[0].Results[0].Content == "ran":
				got = "runs"
			}
			if got != c.run {
				t.Fatalf("one call %s, want %s", got, c.run)
			}
		})
	}
	if p := panicOf(func() { core.RequireApprovers(0) }); p == nil {
		t.Error("RequireApprovers(0) did not panic (RequireApprovals(0) meant one approver: it must never mean none)")
	}
}

// With returns a copy with more options: the original, and every agent
// it was given to, are unchanged.
func TestWithReturnsACopy(t *testing.T) {
	orig := core.Tool("lookup", "Look up.", declFn, core.Timeout(time.Second), core.NoApproval())
	agt := core.New(wefttest.Script(), orig)
	gated := orig.With(core.RequireApproval(), core.Timeout(2*time.Second), core.Idempotent(), core.Sequential(), core.PromptSnippet("p"))
	if gated == orig {
		t.Fatal("With returned the tool itself")
	}
	of, gf := seam.ToolFacts(orig), seam.ToolFacts(gated)
	if of.RequiresApproval || of.Timeout != time.Second || of.ReplayClass != seam.ClassNever || of.Sequential || of.PromptSnippet != "" {
		t.Errorf("the original changed: %+v", of)
	}
	if !gf.RequiresApproval || gf.Timeout != 2*time.Second || gf.ReplayClass != seam.ClassSafe || !gf.Sequential || gf.PromptSnippet != "p" {
		t.Errorf("the copy: %+v", gf)
	}
	if seam.ToolFacts(agt.Tools()[0]).RequiresApproval {
		t.Error("an agent built with the original gained the copy's gate")
	}
	if gated.Name != orig.Name || gated.InputSchema == orig.InputSchema {
		t.Error("the copy shares the schema tree or lost the name")
	}
	if out, err := gated.Invoke(context.Background(), json.RawMessage(`{}`)); err != nil || out != "ran" {
		t.Errorf("the copy invokes %q, %v", out, err)
	}
	if p := panicOf(func() {
		orig.With(core.RequireApproval(), core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() }))
	}); p == nil ||
		!strings.Contains(fmt.Sprint(p), "two approval rules") {
		t.Errorf("two rules in one With: %v, want a panic", p)
	}
	if p := panicOf(func() { (*core.ToolDef)(nil).With() }); p == nil {
		t.Error("With on a nil tool did not panic")
	}
	if c := orig.With(nil); seam.ToolFacts(c).Timeout != time.Second {
		t.Error("a nil option changed the copy")
	}
}

// Two goroutines deriving from one definition at once: each copy gets
// its own options and the original none (run under -race). With copies
// two slices, the tool's middleware (WrapTools) and the handler's
// (WrapHandler), and two schema trees (InputSchema, OutputSchema, whose
// Required slices and Properties maps cloneSchema copies). The base's
// slices hold three middlewares each, built by append, so they have
// spare capacity: a copy that shared the backing array would write its
// own middleware into the other copy's chain.
func TestWithIsSafeForConcurrentUse(t *testing.T) {
	var mu sync.Mutex
	var trace []string
	mark := func(name string) core.ToolMiddleware {
		return func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				mu.Lock()
				trace = append(trace, name)
				mu.Unlock()
				return next(ctx, call)
			}
		}
	}
	type in struct {
		Q string `json:"q"`
	}
	type out struct {
		A string `json:"a"`
	}
	base := core.Tool("lookup", "", func(context.Context, in) (out, error) { return out{"ran"}, nil },
		core.WrapTools(mark("t1")), core.WrapTools(mark("t2")), core.WrapTools(mark("t3")),
		core.WrapHandler(mark("h1")), core.WrapHandler(mark("h2")), core.WrapHandler(mark("h3")), core.NoApproval())
	var wg sync.WaitGroup
	copies := make([]*core.ToolDef, 2)
	for i := range copies {
		wg.Go(func() {
			for range 100 {
				copies[i] = base.With(core.Timeout(time.Duration(i+1)*time.Second), core.PromptSnippet(fmt.Sprint(i)),
					core.WrapTools(mark(fmt.Sprint("t-copy", i))), core.WrapHandler(mark(fmt.Sprint("h-copy", i))))
			}
		})
	}
	wg.Wait()
	chain := func(def *core.ToolDef) string {
		t.Helper()
		mu.Lock()
		trace = nil
		mu.Unlock()
		model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", Args: `{"q":"x"}`}), wefttest.Say("done"))
		if _, err := core.New(model, def).Generate(context.Background(), core.Prompt("go")); err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return strings.Join(trace, " ")
	}
	for i, c := range copies {
		if f := seam.ToolFacts(c); f.Timeout != time.Duration(i+1)*time.Second || f.PromptSnippet != fmt.Sprint(i) {
			t.Errorf("copy %d: %+v", i, f)
		}
		want := fmt.Sprintf("t1 t2 t3 t-copy%d h1 h2 h3 h-copy%d", i, i)
		if got := chain(c); got != want {
			t.Errorf("copy %d runs %q, want %q", i, got, want)
		}
		if c.InputSchema == base.InputSchema || c.OutputSchema == base.OutputSchema {
			t.Errorf("copy %d shares a schema tree with the original", i)
		}
	}
	if f := seam.ToolFacts(base); f.HasTimeout || f.PromptSnippet != "" {
		t.Errorf("the original changed: %+v", f)
	}
	if got := chain(base); got != "t1 t2 t3 h1 h2 h3" {
		t.Errorf("the original runs %q, want its own three of each", got)
	}
	// A copy's schema trees are its own: changing one leaves the
	// original's (Required slice, Properties map) alone.
	c := base.With()
	c.InputSchema.Required = append(c.InputSchema.Required, "extra")
	c.InputSchema.Properties["extra"] = &core.Schema{Type: "string"}
	c.OutputSchema.Properties["extra"] = &core.Schema{Type: "string"}
	if slices.Contains(base.InputSchema.Required, "extra") || base.InputSchema.Properties["extra"] != nil || base.OutputSchema.Properties["extra"] != nil {
		t.Error("a change to a copy's schema reached the original")
	}
}

// With on a Subagent tool checks the class as Subagent does.
func TestWithChecksASubagentsClass(t *testing.T) {
	child := core.New(wefttest.Script(), core.Tool("refund", "", declFn, core.NoApproval()))
	sub := core.Subagent("delegate", "Delegate.", child, core.NoApproval())
	if p := panicOf(func() { sub.With(core.IdempotentByKey()) }); p == nil || !strings.Contains(fmt.Sprint(p), "IdempotentByKey") {
		t.Errorf("With(IdempotentByKey) on a Subagent: %v, want a panic", p)
	}
	p := panicOf(func() { sub.With(core.Idempotent()) })
	if err, ok := p.(error); !ok || !errors.Is(err, core.ErrUnsafeSubagent) {
		t.Errorf("With(Idempotent) over a child that is not: %v, want ErrUnsafeSubagent", p)
	}
	safe := core.Subagent("delegate", "Delegate.", core.New(wefttest.Script(), core.Tool("read", "", declFn, core.Idempotent(), core.NoApproval())), core.NoApproval())
	if seam.ToolFacts(safe.With(core.Idempotent())).ReplayClass != seam.ClassSafe {
		t.Error("an idempotent copy over an idempotent child")
	}
}

// Tools passes a slice as one option; New's checks hold for it.
func TestToolsOption(t *testing.T) {
	a, b := core.Tool("a", "", declFn, core.NoApproval()), core.Tool("b", "", declFn, core.NoApproval())
	agt := core.New(wefttest.Script(), core.Tools(a, b), core.Tools())
	if got := agt.Tools(); len(got) != 2 || got[0].Name != "a" || got[1].Name != "b" {
		t.Fatalf("Tools = %v", got)
	}
	if p := panicOf(func() { core.New(wefttest.Script(), a, core.Tools(a)) }); p == nil || !strings.Contains(fmt.Sprint(p), `duplicate tool name "a"`) {
		t.Errorf("a duplicate through Tools: %v, want a panic", p)
	}
	if p := panicOf(func() { core.New(wefttest.Script(), core.Tools(a, nil)) }); p == nil || !strings.Contains(fmt.Sprint(p), "nil *ToolDef") {
		t.Errorf("a nil tool through Tools: %v, want a panic", p)
	}
}

// Parallelism(1) runs a step's calls one at a time and asks the provider
// for no parallel batches; Sequential on one tool makes it a barrier
// among parallel calls; Parallelism(n) bounds the width; n below 1 is
// ignored (core's rule for counts: MaxSteps and MaxModelRetries alike).
func TestParallelismAndSequential(t *testing.T) {
	width := func(opts ...core.Option) (maxActive int, seqHint bool, order []string) {
		var mu sync.Mutex
		var active atomic.Int32
		tool := func(name string, topts ...core.ToolOption) *core.ToolDef {
			return core.Tool(name, "", func(context.Context, struct{}) (string, error) {
				n := int(active.Add(1))
				mu.Lock()
				maxActive = max(maxActive, n)
				order = append(order, "start "+name)
				mu.Unlock()
				time.Sleep(20 * time.Millisecond)
				mu.Lock()
				order = append(order, "end "+name)
				mu.Unlock()
				active.Add(-1)
				return "ok", nil
			}, core.NoApproval()).With(topts...)
		}
		model := wefttest.Script(wefttest.ToolCalls(
			wefttest.Call{Name: "a"}, wefttest.Call{Name: "b"}, wefttest.Call{Name: "bar"}, wefttest.Call{Name: "c"}, wefttest.Call{Name: "d"}),
			wefttest.Say("done"))
		all := append([]core.Option{tool("a"), tool("b"), tool("bar", core.Sequential()), tool("c"), tool("d")}, opts...)
		if _, err := core.New(model, all...).Generate(context.Background(), core.Prompt("go")); err != nil {
			t.Fatal(err)
		}
		return maxActive, model.Requests()[0].SequentialTools, order
	}
	if n, hint, _ := width(core.Parallelism(1)); n != 1 || !hint {
		t.Errorf("Parallelism(1): %d at once, SequentialTools %v; want 1, true", n, hint)
	}
	if n, hint, order := width(); n != 2 || hint || !barrier(order) {
		t.Errorf("default: %d at once, SequentialTools %v, order %v; want 2 (a barrier between pairs), false, bar alone", n, hint, order)
	}
	if n, _, order := width(core.Parallelism(2)); n != 2 || !barrier(order) {
		t.Errorf("Parallelism(2): %d at once, order %v", n, order)
	}
	// Parallelism(3) over four plain calls that wait for each other: three
	// run at once, never four (the fourth starts only when one ends).
	peak := func(opts ...core.Option) int {
		var active, top atomic.Int32
		var tools []core.Option
		var calls []wefttest.Call
		for _, name := range []string{"a", "b", "c", "d"} {
			calls = append(calls, wefttest.Call{Name: name})
			tools = append(tools, core.Tool(name, "", func(context.Context, struct{}) (string, error) {
				n := active.Add(1)
				for {
					if o := top.Load(); n <= o || top.CompareAndSwap(o, n) {
						break
					}
				}
				deadline := time.Now().Add(300 * time.Millisecond)
				for active.Load() < 4 && time.Now().Before(deadline) {
					time.Sleep(time.Millisecond)
				}
				active.Add(-1)
				return "ok", nil
			}, core.NoApproval()))
		}
		model := wefttest.Script(wefttest.ToolCalls(calls...), wefttest.Say("done"))
		if _, err := core.New(model, append(tools, opts...)...).Generate(context.Background(), core.Prompt("go")); err != nil {
			t.Fatal(err)
		}
		return int(top.Load())
	}
	if n := peak(core.Parallelism(3)); n != 3 {
		t.Errorf("Parallelism(3): %d at once, want exactly 3", n)
	}
	if n := peak(); n != 4 {
		t.Errorf("default (4): %d at once, want 4", n)
	}
	if got := core.New(wefttest.Script(), core.Parallelism(0)).Parallelism(); got != 4 {
		t.Errorf("Parallelism(0) = %d, want the default 4", got)
	}
}

// barrier reports whether bar ran alone: every call before it ended
// before it started, and the next event after its start is its end.
func barrier(order []string) bool {
	starts, ends := 0, 0
	for i, e := range order {
		if e == "start bar" {
			return starts == ends && i+1 < len(order) && order[i+1] == "end bar"
		}
		if strings.HasPrefix(e, "start ") {
			starts++
		} else {
			ends++
		}
	}
	return false
}
