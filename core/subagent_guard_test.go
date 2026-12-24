package core_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// guardTool is a tool named name with the class options opts (none:
// the default, never run again when in doubt).
func guardTool(name string, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, "Test.", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.NoApproval()).With(opts...)
}

// subagentPanic builds a Subagent over child with opts and returns what it
// panicked with, nil when it did not.
func subagentPanic(child *core.Agent, opts ...core.ToolOption) (p any) {
	defer func() { p = recover() }()
	core.Subagent("delegate", "Delegate.", child, core.NoApproval()).With(opts...)
	return nil
}

// Decision 11: a Subagent is one effect at its parent, so a Safe one runs
// again from the start after a crash, and every call under it with it.
// Marking it Safe is refused when its child tree holds a tool that is not
// Safe, or tools nobody can list at construction (a ToolSource); the
// panic value matches ErrUnsafeSubagent and names the tool.
func TestSubagentSafeGuard(t *testing.T) {
	safe := core.Idempotent()
	model := func() core.Model { return wefttest.Script() }
	safeChild := core.New(model(), guardTool("read", core.Idempotent()))
	cases := []struct {
		name  string
		child *core.Agent
		opts  []core.ToolOption
		want  string // a fragment of the panic; "": no panic
	}{
		{"safe over safe tools", safeChild, []core.ToolOption{safe}, ""},
		{"safe over no tools", core.New(model()), []core.ToolOption{safe}, ""},
		{"safe over a never tool", core.New(model(), guardTool("read", core.Idempotent()), guardTool("refund")), []core.ToolOption{safe}, `tool "refund" is not Idempotent`},
		{"safe over a keyed tool", core.New(model(), guardTool("charge", core.IdempotentByKey())), []core.ToolOption{safe}, `tool "charge" is not Idempotent`},
		{"safe over a tool source", core.New(model(), core.ToolSource(func() []*core.ToolDef { return nil })), []core.ToolOption{safe}, "ToolSource"},
		{"safe over a safe subagent", core.New(model(), core.Subagent("inner", "Inner.", safeChild, safe, core.NoApproval())), []core.ToolOption{safe}, ""},
		{"safe over a default subagent", core.New(model(), core.Subagent("inner", "Inner.", safeChild, core.NoApproval())), []core.ToolOption{safe}, `tool "inner" is not Idempotent`},
		{"default over a never tool", core.New(model(), guardTool("refund")), nil, ""},
		{"keyed taken back by a later safe", safeChild, []core.ToolOption{core.IdempotentByKey(), safe}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := subagentPanic(c.child, c.opts...)
			if c.want == "" {
				if p != nil {
					t.Fatalf("Subagent panicked: %v", p)
				}
				return
			}
			err, ok := p.(error)
			if !ok || !errors.Is(err, core.ErrUnsafeSubagent) {
				t.Fatalf("panic = %v, want an error matching ErrUnsafeSubagent", p)
			}
			if msg := err.Error(); !strings.Contains(msg, c.want) || !strings.Contains(msg, `Subagent "delegate"`) {
				t.Fatalf("panic = %q, want it to name the subagent and %s", msg, c.want)
			}
			if strings.Count(fmt.Sprint(err), "weft:") != 1 {
				t.Fatalf("panic = %q, want \"weft:\" once", err)
			}
		})
	}
}

// SubagentFailed is Subagent's SUBAGENT_FAILED wording, for runtimes that
// run the child elsewhere (thread's child sessions): the step and cause of
// a *RunError, step 0 and the error itself for any other, the error kept.
func TestSubagentFailedText(t *testing.T) {
	cause := errors.New("model stream: connection reset")
	for _, c := range []struct {
		err  error
		want string
	}{
		{&core.RunError{Step: 2, Err: cause}, `SUBAGENT_FAILED: agent "research" failed at step 2: model stream: connection reset`},
		{cause, `SUBAGENT_FAILED: agent "research" failed at step 0: model stream: connection reset`},
	} {
		te := core.SubagentFailed("research", c.err)
		if te.Error() != c.want || te.Code != core.CodeSubagentFailed || !errors.Is(te, cause) {
			t.Errorf("SubagentFailed(%v) = %q (code %s), want %q wrapping the cause", c.err, te.Error(), te.Code, c.want)
		}
	}
}
