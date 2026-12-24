package thread_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// A served call inside a run of the same agent: how often do its taps see one event of the child?
func TestTapsSeeAChildEventOnce(t *testing.T) {
	kid := core.New(wefttest.Script(wefttest.Say("found")), core.Name("kid"))
	seen := map[string]int{}
	var self *core.Agent
	self = core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "relay", ID: "c"}), wefttest.Say("x")), core.Subagent("ask", "a", kid, core.NoApproval()),
		core.Tool("relay", "r", func(ctx context.Context, _ struct{}) (string, error) {
			return seam.ServeCallAs(ctx, self, core.ToolCallPart{ID: "i1", Name: "ask", Args: []byte(`{"prompt":"x"}`)}, core.Call{RunID: "r1"})
		}, core.NoApproval()),
		core.Tap(func(_ context.Context, ev core.Event) {
			if n, ok := ev.(core.Nested); ok {
				seen[fmt.Sprintf("%T", n.Event)]++
			}
		}))
	if _, err := self.Generate(t.Context(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	for k, n := range seen {
		if n != 1 {
			t.Errorf("%s seen %d times", k, n)
		}
	}
}
