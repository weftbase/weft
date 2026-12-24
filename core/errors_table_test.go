package core_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// coreErrRow is one public error of core: its value, what else it
// matches, its text, and a real call that returns it, or the test that
// makes one (elsewhere).
type coreErrRow struct {
	name      string
	err       error
	matches   []error
	text      string
	call      func(t *testing.T) error
	elsewhere string
}

// failingRun is the error of a run whose model fails with err.
func failingRun(err error) error {
	_, rerr := core.New(wefttest.Script(wefttest.Fail(err))).Generate(context.Background(), core.Prompt("x"))
	return rerr
}

func coreErrorRows() []coreErrRow {
	ctx := context.Background()
	count := core.Tool("count", "", func(_ context.Context, in struct {
		Q string `json:"q"`
	}) (int, error) {
		return len(in.Q), nil
	}, core.NoApproval())
	return []coreErrRow{
		{name: "ErrUndecided", err: core.ErrUndecided, text: "weft: a waiting tool call has no decision", elsewhere: "TestResumeRefusesBadDecisions"},
		{name: "ErrInvalidDecision", err: core.ErrInvalidDecision, text: "weft: invalid decision", elsewhere: "TestResumeRefusesBadDecisions"},
		{name: "ErrQuorumNeedsSession", err: core.ErrQuorumNeedsSession, text: "weft: a quorum of approvers needs a session", elsewhere: "TestQuorumNeedsSession"},
		{name: "ErrNoOutput", err: core.ErrNoOutput, text: "weft: run ended without a structured output", call: func(t *testing.T) error {
			agt := core.New(wefttest.Script(wefttest.Say("no output")), core.Output[struct{ V int }]())
			_, _, err := core.GenerateAs[struct{ V int }](ctx, agt, core.Prompt("x"))
			return err
		}},
		{name: "ErrMaxSteps", err: core.ErrMaxSteps, text: "weft: run exceeded the maximum number of steps", call: func(t *testing.T) error {
			agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "count", Args: `{"q":"a"}`}), wefttest.Say("done")), count, core.MaxSteps(1))
			_, err := agt.Generate(ctx, core.Prompt("x"))
			return err
		}},
		{name: "ErrUsageLimit", err: core.ErrUsageLimit, text: "weft: run exceeded its usage limit", elsewhere: "TestUsageLimitFailsBeforeTheNextCall"},
		{name: "ErrModelRetriesExceeded", err: core.ErrModelRetriesExceeded, text: "weft: a tool asked the model to retry too many times", elsewhere: "TestModelRetryCountsPerTool"},
		{name: "ErrLoopDetected", err: core.ErrLoopDetected, text: "weft: the model repeated the same tool calls too many times", elsewhere: "TestDetectLoopsTripsOnIdenticalSteps"},
		{name: "ErrNoSuchTool", err: core.ErrNoSuchTool, text: "weft: no tool with that name", call: func(t *testing.T) error {
			_, err := seam.CallTool(ctx, core.New(wefttest.Script(), count), core.ToolCallPart{Name: "nope"})
			return err
		}},
		{name: "ErrInvalidToolInput", err: core.ErrInvalidToolInput, text: "weft: tool input is not valid for its schema", call: func(t *testing.T) error {
			_, err := seam.CallTool(ctx, core.New(wefttest.Script(), count), core.ToolCallPart{Name: "count", Args: json.RawMessage(`{"q":1}`)})
			return err
		}},
		{name: "ErrRunConsumed", err: core.ErrRunConsumed, text: "weft: run events already consumed", elsewhere: "TestRunEventsIsSingleUse"},
		{name: "ErrModelContract", err: core.ErrModelContract, text: "weft: model violated the stream contract", elsewhere: "TestModelStreamContractViolations"},
		{name: "ErrUnsupported", err: core.ErrUnsupported, text: "weft: request uses a feature the model does not support", call: func(t *testing.T) error {
			return failingRun(fmt.Errorf("adapter: %w", core.ErrUnsupported))
		}},
		{name: "ErrStreamIdle", err: core.ErrStreamIdle, text: "weft: model stream idle timeout", elsewhere: "TestErrStreamIdleIsARunError"},
		{name: "ErrModelRequestsDenied", err: core.ErrModelRequestsDenied, text: "weft: model requests denied by WEFT_MODEL_REQUESTS", elsewhere: "TestModelRequestsDeniedErrorType"},
		{name: "ErrApprovalRequired", err: core.ErrApprovalRequired, text: "weft: tool call requires approval", call: func(t *testing.T) error {
			agt := core.New(wefttest.Script(), core.Tool("pay", "", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval()))
			_, err := seam.CallTool(ctx, agt, core.ToolCallPart{Name: "pay", Args: json.RawMessage(`{}`)})
			return err
		}},
		{name: "ErrNotDispatched", err: core.ErrNotDispatched, text: "weft: tool call not dispatched", elsewhere: "TestCallToolFromAMiddleware"},
		{name: "ErrApprovalDenied", err: core.ErrApprovalDenied, text: "weft: tool call denied", call: func(t *testing.T) error {
			deny := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoDeny("no") })
			agt := core.New(wefttest.Script(), core.Tool("pay", "", func(context.Context, struct{}) (string, error) { return "paid", nil }, deny))
			_, err := seam.CallTool(ctx, agt, core.ToolCallPart{Name: "pay", Args: json.RawMessage(`{}`)})
			return err
		}},
		{name: "ErrDuplicateTool", err: core.ErrDuplicateTool, text: "weft: duplicate tool name from tool source", elsewhere: "TestToolSourceDuplicateFailsRun"},
		{name: "ErrNilTool", err: core.ErrNilTool, text: "weft: nil tool in tool source snapshot", elsewhere: "TestToolSourceNilEntryFailsRun"},
		{name: "ErrNoApprovalChoice", err: core.ErrNoApprovalChoice, text: "weft: every tool must say if it needs approval", elsewhere: "TestARunRefusesAToolWithoutAnApprovalChoice"},
		{name: "ErrInvalidSteer", err: core.ErrInvalidSteer, text: "weft: steering delivered a message with a role other than user", elsewhere: "TestSteeringNonUserRoleFails"},
		{name: "ErrContextOverflow", err: core.ErrContextOverflow, text: "weft: request exceeds the model's context window", call: func(t *testing.T) error {
			return failingRun(fmt.Errorf("adapter: %w", core.ErrContextOverflow))
		}},
		{name: "ErrRunPanicked", err: core.ErrRunPanicked, text: "weft: run panicked", elsewhere: "TestSpansRunSpanEndsOnPanic"},
		{name: "PanicError", err: &core.PanicError{Value: "boom"}, matches: []error{core.ErrRunPanicked}, text: "weft: run panicked: boom", elsewhere: "TestUserErrorPanicsAreNotProviderPanics"},
		{name: "ErrInvalidRunOption", err: core.ErrInvalidRunOption, text: "weft: invalid run option", call: func(t *testing.T) error {
			_, err := core.New(wefttest.Script(wefttest.Say("x")), core.MaxSteps(2)).Generate(ctx, core.Prompt("x"), core.MaxSteps(5))
			return err
		}},
		{name: "ErrUnsafeSubagent", err: core.ErrUnsafeSubagent, text: "weft: an Idempotent Subagent's child holds a tool that is not Idempotent", elsewhere: "TestSubagentSafeRefusedOverUnsafeTools"},
		{name: "ToolError", err: &core.ToolError{Code: "X", Message: "m"}, text: "X: m", elsewhere: "TestSubagentFailureIsData"},
		{name: "RunError", err: &core.RunError{Err: core.ErrMaxSteps}, matches: []error{core.ErrMaxSteps}, text: (&core.RunError{Err: core.ErrMaxSteps}).Error(),
			call: func(t *testing.T) error { return failingRun(errors.New("boom")) }},
		{name: "ErrOutcomeUnknown", err: core.ErrOutcomeUnknown, text: "weft: the call's outcome is unknown", elsewhere: "TestCallToolCutOffIsUnknown"},
	}
}

// coreIsType reports whether err stands for an error type, matched with
// errors.As.
func coreIsType(err error) bool {
	switch err.(type) {
	case *core.PanicError, *core.ToolError, *core.RunError:
		return true
	}
	return false
}

// coreMatches reports whether err is target's: errors.Is for a value,
// errors.As for an error type.
func coreMatches(err, target error) bool {
	switch target.(type) {
	case *core.PanicError:
		var e *core.PanicError
		return errors.As(err, &e)
	case *core.ToolError:
		var e *core.ToolError
		return errors.As(err, &e)
	case *core.RunError:
		var e *core.RunError
		return errors.As(err, &e)
	}
	return errors.Is(err, target)
}

// Every public error of core is named, reads its text, matches what its
// row lists and no other error of the table, and a real call (or the
// named test) returns it; a row exists for every exported error value
// and error type of the package.
func TestErrorsTable(t *testing.T) {
	rows := coreErrorRows()
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.name] = true
	}
	for _, n := range coreExportedErrors(t) {
		if !seen[n] {
			t.Errorf("core.%s has no row in the errors table", n)
		}
		delete(seen, n)
	}
	for n := range seen {
		t.Errorf("the errors table has a row for %s, which core does not export", n)
	}
	src := coreTestSources(t)
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if got := r.err.Error(); got != r.text {
				t.Errorf("reads %q, want %q", got, r.text)
			}
			for _, o := range rows {
				if coreIsType(o.err) || o.err == r.err {
					continue
				}
				listed := false
				for _, m := range r.matches {
					listed = listed || m == o.err
				}
				if got := errors.Is(r.err, o.err); got != listed {
					t.Errorf("errors.Is(%s, %s) = %v, the table says %v", r.name, o.name, got, listed)
				}
			}
			if r.call == nil {
				if r.elsewhere == "" || !strings.Contains(src, "func "+r.elsewhere+"(t *testing.T)") {
					t.Fatalf("no call and no test %q that makes one", r.elsewhere)
				}
				return
			}
			if err := r.call(t); !coreMatches(err, r.err) {
				t.Fatalf("the call returned %v, want an error matching %s", err, r.name)
			}
		})
	}
}

// coreTestSources is the package's test source, for the rows that name
// the test making their call.
func coreTestSources(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(src)
	}
	return b.String()
}

// coreExportedErrors returns the exported package-level error names
// core's non-test source declares: every var starting with "Err" and
// every type whose name ends in "Error".
func coreExportedErrors(t *testing.T) []string {
	t.Helper()
	ents, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), e.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, s := range g.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					for _, n := range s.Names {
						if g.Tok == token.VAR && strings.HasPrefix(n.Name, "Err") {
							out = append(out, n.Name)
						}
					}
				case *ast.TypeSpec:
					if s.Name.IsExported() && strings.HasSuffix(s.Name.Name, "Error") {
						out = append(out, s.Name.Name)
					}
				}
			}
		}
	}
	return out
}
