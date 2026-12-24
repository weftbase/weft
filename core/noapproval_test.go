package core_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// forgotten is a tool whose author did not say if it needs approval; it
// counts its calls in ran.
func forgotten(name string, ran *int, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, "", func(context.Context, struct{}) (string, error) {
		*ran++
		return "ran", nil
	}, opts...)
}

// refusalNames fails the test unless err is the refusal, names each of
// names, and each option to choose from.
func refusalNames(t *testing.T, err error, names ...string) {
	t.Helper()
	if !errors.Is(err, core.ErrNoApprovalChoice) {
		t.Fatalf("err = %v, want ErrNoApprovalChoice", err)
	}
	for _, n := range append(names, "RequireApproval()", "ApprovalRule(fn)", "RequireApprovers(n)", "NoApproval()") {
		if !strings.Contains(err.Error(), n) {
			t.Errorf("the refusal does not name %s: %v", n, err)
		}
	}
}

// New refuses a tool without a choice, whatever built it, and names all
// of them at once and none that chose.
func TestNewRefusesAToolWithoutAnApprovalChoice(t *testing.T) {
	var ran int
	raw := core.RawTool("raw", "", nil, func(context.Context, json.RawMessage) (string, error) { return "", nil })
	sub := core.Subagent("sub", "", core.New(wefttest.Script()))
	p := panicOf(func() {
		core.New(wefttest.Script(), forgotten("refund", &ran), forgotten("chosen", &ran, core.NoApproval()), core.Tools(raw, sub), core.Output[struct{ A int }]())
	})
	err, _ := p.(error)
	refusalNames(t, err, `"refund"`, `"raw"`, `"sub"`)
	want := `weft: every tool must say if it needs approval; missing on "refund", "raw", "sub": add weft.RequireApproval() (a person approves each call), ` +
		`weft.ApprovalRule(fn) (your function decides or asks a person), weft.RequireApprovers(n) (n people approve each call) or weft.NoApproval() (calls run without asking)`
	if err.Error() != want {
		t.Errorf("the refusal reads\n%s\nwant\n%s", err, want)
	}
}

// A tool that chose is taken, whatever the choice; weft's own Output tool
// needs none.
func TestNewTakesEveryApprovalChoice(t *testing.T) {
	var ran int
	rule := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() })
	for name, opt := range map[string]core.ToolOption{
		"NoApproval": core.NoApproval(), "RequireApproval": core.RequireApproval(), "ApprovalRule": rule,
		"RequireApprovers": core.RequireApprovers(2), "ToolOptions": core.ToolOptions(core.NoApproval()),
	} {
		if p := panicOf(func() { core.New(wefttest.Script(), forgotten("t", &ran, opt), core.Output[struct{ A int }]()) }); p != nil {
			t.Errorf("%s: %v", name, p)
		}
	}
}

// A tool that reaches a run after New (a ToolSource, PrepareStep, a set a
// host adds to) and does not choose fails the run before the model sees
// it, and never runs.
func TestARunRefusesAToolWithoutAnApprovalChoice(t *testing.T) {
	var ran int
	bad := forgotten("refund", &ran)
	source := core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{bad, forgotten("wire", &ran)} })
	prepare := core.PrepareStep(func(_ context.Context, _ int, req core.ModelRequest) (core.ModelRequest, error) {
		req.Tools = append(req.Tools, bad)
		return req, nil
	})
	for name, c := range map[string]struct {
		opt   core.Option
		names []string
	}{"ToolSource": {source, []string{`"refund"`, `"wire"`}}, "PrepareStep": {prepare, []string{`"refund"`}}} {
		t.Run(name, func(t *testing.T) {
			model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "refund", Args: `{}`}), wefttest.Say("done"))
			tp := newRecProvider()
			_, err := core.New(model, c.opt, core.TracerProvider(tp)).Generate(t.Context(), core.Prompt("go"))
			refusalNames(t, err, c.names...)
			if got := tp.find(t, "invoke_agent").attrsMap()["error.type"]; got != "no_approval_choice" {
				t.Errorf("error.type = %q, want no_approval_choice", got)
			}
			if ran != 0 || len(model.Requests()) != 0 {
				t.Errorf("the tool ran %d times after %d model calls, want none", ran, len(model.Requests()))
			}
		})
	}
	agt := core.New(wefttest.Script(), source)
	_, err := seam.CallTool(t.Context(), agt, core.ToolCallPart{ID: "c", Name: "refund", Args: json.RawMessage(`{}`)})
	refusalNames(t, err, `"refund"`)
	_, err = seam.ReadTools(agt)
	refusalNames(t, err, `"refund"`)
	set, err := seam.ReadTools(core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = seam.WithTools(set, bad)
	refusalNames(t, err, `"refund"`)
	if _, err := seam.WithTools(set, forgotten("own", &ran, seam.OwnTool())); err != nil {
		t.Errorf("weft's own tool is refused: %v", err)
	}
	if ran != 0 {
		t.Errorf("the tool ran %d times", ran)
	}
}

// A Subagent child refused for such a tool ends as a tool result the
// parent's model reads, so its logger warns the operator once.
func TestASubagentRefusedForItsToolsWarns(t *testing.T) {
	var ran int
	var logged bytes.Buffer
	child := func(opts ...core.Option) *core.Agent {
		return core.New(wefttest.Script(wefttest.Fail(errors.New("down"))), append(opts, core.Name("bookkeeper"),
			core.Logger(slog.New(slog.NewTextHandler(&logged, nil))))...)
	}
	run := func(c *core.Agent) string {
		t.Helper()
		res, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "books", Args: `{"prompt":"go"}`}), wefttest.Say("done")),
			core.Subagent("books", "", c, core.NoApproval())).Generate(t.Context(), core.Prompt("go"))
		if err != nil {
			t.Fatal(err)
		}
		return res.Steps[0].Results[0].Content
	}
	bad := core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{forgotten("refund", &ran)} })
	if got := run(child(bad)); !strings.Contains(got, "SUBAGENT_FAILED") || ran != 0 {
		t.Errorf("result %q, the tool ran %d times", got, ran)
	}
	if got := logged.String(); strings.Count(got, "level=WARN") != 1 || !strings.Contains(got, `\"refund\"`) || !strings.Contains(got, "agent=bookkeeper") {
		t.Errorf("logged %q, want one warning naming the agent and the tool", got)
	}
	logged.Reset()
	if run(child()); logged.Len() != 0 {
		t.Errorf("another failure logged %q", logged.String())
	}
}

// NoApproval beside an option that asks is refused where the tool is
// built, in any order; in With the later choice replaces the earlier.
func TestNoApprovalContradictsTheOptionsThatAsk(t *testing.T) {
	var ran int
	rule := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() })
	for name, ask := range map[string]core.ToolOption{"RequireApproval": core.RequireApproval(), "ApprovalRule": rule, "RequireApprovers": core.RequireApprovers(1)} {
		want := `weft: tool "t" has NoApproval and ` + name + `: choose one, they contradict each other`
		for _, opts := range [][]core.ToolOption{{core.NoApproval(), ask}, {ask, core.NoApproval()}} {
			if p := panicOf(func() { forgotten("t", &ran, opts...) }); p != want {
				t.Errorf("Tool: %v, want %s", p, want)
			}
			if p := panicOf(func() { forgotten("t", &ran).With(opts...) }); p != want {
				t.Errorf("With: %v, want %s", p, want)
			}
			if p := panicOf(func() {
				core.RawTool("t", "", nil, func(context.Context, json.RawMessage) (string, error) { return "", nil }, opts...)
			}); p != want {
				t.Errorf("RawTool: %v, want %s", p, want)
			}
		}
		asks := func(d *core.ToolDef) bool { return seam.ToolFacts(d).RequiresApproval }
		open := forgotten("t", &ran, core.NoApproval())
		if gated := open.With(ask); !asks(gated) || asks(open) || panicOf(func() { core.New(wefttest.Script(), gated) }) != nil {
			t.Errorf("With(%s) did not replace NoApproval", name)
		}
		gated := forgotten("t", &ran, ask)
		if f := seam.ToolFacts(gated.With(core.NoApproval())); f.RequiresApproval || f.Approvals != 0 || f.ApprovalRule != nil || seam.CheckApprovalChoice(gated.With(core.NoApproval())) != nil {
			t.Errorf("With(NoApproval()) over %s left %+v", name, f)
		}
		if same := gated.With(core.Idempotent()); !asks(same) {
			t.Errorf("With(Idempotent()) took %s away", name)
		}
	}
	if f := seam.ToolFacts(forgotten("t", &ran, rule).With(core.RequireApprovers(2))); f.ApprovalRule == nil || f.Approvals != 2 {
		t.Errorf("With(RequireApprovers(2)) over a rule left %+v, want the rule and a quorum of 2", f)
	}
	if err := seam.CheckApprovalChoice(forgotten("t", &ran, core.NoApproval()).With(core.Idempotent())); err != nil {
		t.Errorf("With(Idempotent()) took NoApproval away: %v", err)
	}
	if f := seam.ToolFacts(forgotten("t", &ran, core.RequireApproval(), core.AllowAlways()).With(core.NoApproval())); f.AllowAlways {
		t.Error("With(NoApproval()) kept AllowAlways")
	}
	if p := panicOf(func() { forgotten("t", &ran, core.NoApproval(), core.AllowAlways()) }); p == nil {
		t.Error("NoApproval with AllowAlways was taken")
	}
}

// The call of a NoApproval tool runs without a person, and with no
// approval on it.
func TestNoApprovalRunsUnasked(t *testing.T) {
	var got core.Call
	tool := core.Tool("t", "", func(ctx context.Context, _ struct{}) (string, error) {
		got, _ = core.CallFromContext(ctx)
		return "ran", nil
	}, core.NoApproval())
	res, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "t", Args: `{}`}), wefttest.Say("done")), tool).Generate(t.Context(), core.Prompt("go"))
	if err != nil || len(res.ToolApprovals) != 0 || got.CallID != "c1" || got.Approved {
		t.Fatalf("res %+v, err %v, call %+v; want one unapproved call that ran", res, err, got)
	}
}

// The manifest shows the choice, and none on weft's own Output tool; the
// tool's schema is the same with and without it.
func TestManifestShowsNoApproval(t *testing.T) {
	var ran int
	open := forgotten("open", &ran, core.NoApproval())
	b, err := core.Manifest(core.New(wefttest.Script(), core.Name("a"), open, forgotten("asks", &ran, core.RequireApproval()), core.Output[struct{ A int }]()))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Agents []struct {
			Tools []struct {
				Name string
				No   *bool `json:"no_approval"`
				Req  *bool `json:"require_approval"`
			}
		}
	}
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	for i, want := range [][2]bool{{true, false}, {false, true}, {false, false}} {
		tl := doc.Agents[0].Tools[i]
		if (tl.No != nil) != want[0] || (tl.Req != nil) != want[1] {
			t.Errorf("tool %s: no_approval %v, require_approval %v, want present %v", tl.Name, tl.No, tl.Req, want)
		}
	}
	plain, _ := json.Marshal(forgotten("open", &ran))
	chosen, _ := json.Marshal(open)
	if string(plain) != string(chosen) {
		t.Errorf("the definition a model and a journal see changed: %s, was %s", chosen, plain)
	}
}
