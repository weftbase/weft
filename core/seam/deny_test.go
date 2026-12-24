package seam_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// What a served call starts obeys the refusals on its context, in a run and
// in a CallTool; a nil one takes them away.
func TestWithDeny(t *testing.T) {
	ran := 0
	pay := core.Tool("pay", "pays", func(context.Context, struct{}) (string, error) { ran++; return "paid", nil }, core.NoApproval())
	agent := func() *core.Agent {
		return core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", Args: `{}`}), wefttest.Say("done")), core.Tools(pay))
	}
	denied := seam.WithDeny(t.Context(), func(def *core.ToolDef, args json.RawMessage) (string, bool) {
		return "no payments " + string(args), def.Name == "pay"
	})
	res, err := agent().Generate(denied, core.Prompt("pay"))
	if err != nil {
		t.Fatal(err)
	}
	if got := res.Steps[0].Results[0].Content; ran != 0 || got != "DENIED: no payments {}" {
		t.Errorf("in a run: ran %d times, the model read %q", ran, got)
	}
	_, err = seam.CallTool(denied, agent(), core.ToolCallPart{ID: "c", Name: "pay", Args: json.RawMessage(`{}`)})
	if te := (*core.ToolError)(nil); ran != 0 || !errors.As(err, &te) || te.Code != core.CodeDenied {
		t.Errorf("CallTool: ran %d times, %v", ran, err)
	}
	if _, err := agent().Generate(seam.WithDeny(denied, nil), core.Prompt("pay")); err != nil || ran != 1 {
		t.Errorf("refusals taken away: ran %d times, %v; want 1", ran, err)
	}
}
