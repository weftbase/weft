package thread_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// ServeCallAs inside a plain run's handler, Subagent called through it: the child's events reach the
// run's stream.
func TestServeInsideRun(t *testing.T) {
	kid := core.New(wefttest.Script(wefttest.Say("found")), core.Name("kid"))
	host := core.New(wefttest.Script(), core.Subagent("ask", "a", kid, core.NoApproval()))
	relay := core.Tool("relay", "r", func(ctx context.Context, _ struct{}) (string, error) {
		return seam.ServeCallAs(ctx, host, core.ToolCallPart{ID: "i1", Name: "ask", Args: []byte(`{"prompt":"x"}`)}, core.Call{RunID: "r1"})
	}, core.NoApproval())
	run := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "relay", ID: "c"}), wefttest.Say("x")), relay).Stream(context.Background(), core.Messages(core.User("x")))
	n := 0
	for ev, err := range run.Events() {
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := ev.(core.Nested); ok {
			n++
		}
	}
	if n != 5 {
		t.Errorf("%d events of the child in the run's stream, want 5", n)
	}
}
