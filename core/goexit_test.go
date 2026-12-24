package core_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// A handler that ends its goroutine (runtime.Goexit, which a test's
// t.Fatal calls) gives no answer: the model reads an error result, at
// once and not at the call's deadline, and one of unknown outcome when
// the tool may have acted.
func TestGoexitInAToolIsAnErrorResult(t *testing.T) {
	exit := func(context.Context, struct{}) (string, error) { runtime.Goexit(); return "", nil }
	exitLayer := func(core.ToolCaller) core.ToolCaller {
		return func(context.Context, core.ToolCallPart) (string, error) { runtime.Goexit(); return "", nil }
	}
	ok := func(context.Context, struct{}) (string, error) { return "ok", nil }
	const unknown = `OUTCOME_UNKNOWN: tool "x" ended its goroutine before it answered (runtime.Goexit); outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen`
	const plain = `tool "x" ended its goroutine before it answered (runtime.Goexit)`
	for name, tc := range map[string]struct {
		tool *core.ToolDef
		want string
	}{
		"handler":              {core.Tool("x", "", exit, core.NoApproval()), unknown},
		"handler with Timeout": {core.Tool("x", "", exit, core.Timeout(time.Hour), core.NoApproval()), unknown},
		"Idempotent handler":   {core.Tool("x", "", exit, core.Idempotent(), core.NoApproval()), plain},
		"middleware":           {core.Tool("x", "", ok, core.WrapTools(exitLayer), core.NoApproval()), plain},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "x"}), wefttest.Say("done")), tc.tool)
			res, err := agent.Generate(ctx, core.Prompt("go"))
			if err != nil {
				t.Fatal(err)
			}
			if r := res.Steps[0].Results[0]; !r.IsError || r.Content != tc.want {
				t.Errorf("the model reads (error %v) %q, want %q", r.IsError, r.Content, tc.want)
			}
			// A host that serves the call itself keeps its goroutine.
			served := make(chan error, 1)
			go func() {
				err := errors.New("the serving goroutine ended")
				defer func() { served <- err }()
				_, err = seam.ServeCallAs(ctx, agent, core.ToolCallPart{ID: "c", Name: "x"}, core.Call{})
			}()
			if err := <-served; err == nil || err.Error() != tc.want {
				t.Errorf("ServeCall: %v, want %q", err, tc.want)
			}
		})
	}
}

// A run whose own goroutine a hook ends is a failed run, not one with
// neither a result nor an error.
func TestGoexitInAHookFailsAStreamedRun(t *testing.T) {
	run := core.New(wefttest.Script(wefttest.Say("x")), core.PrepareStep(func(context.Context, int, core.ModelRequest) (core.ModelRequest, error) {
		runtime.Goexit()
		return core.ModelRequest{}, nil
	})).Stream(context.Background(), core.Prompt("go"))
	var last error
	for _, err := range run.Events() {
		last = err
	}
	_, err := run.Wait()
	var re *core.RunError
	if !errors.As(err, &re) || re.Result == nil || !strings.Contains(err.Error(), "runtime.Goexit") || last == nil {
		t.Errorf("Wait: %v, last event error %v; want a *RunError", err, last)
	}
}
