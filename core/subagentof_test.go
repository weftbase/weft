package core_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// A Subagent tool names its child agent through every copy an agent
// hands out (CurrentTools clones) and through With: two tools of the
// same name, description and schema around different agents stay apart
// (a host reads them from the tool, never by matching names).
func TestSubagentOfSurvivesClones(t *testing.T) {
	childA := core.New(wefttest.Script(), core.Name("worker"))
	childB := core.New(wefttest.Script(), core.Name("worker"))
	a := core.Subagent("research", "delegates", childA, core.NoApproval())
	b := core.Subagent("research", "delegates", childB, core.NoApproval()).With(core.PromptSnippet("B"))
	for _, c := range []struct {
		def   *core.ToolDef
		child *core.Agent
		name  string
	}{{a, childA, "A"}, {b, childB, "B"}} {
		got, err := currentTools(core.New(wefttest.Script(), c.def))
		if err != nil || len(got) != 1 {
			t.Fatalf("CurrentTools = %v, %v", got, err)
		}
		if got[0] == c.def {
			t.Fatal("CurrentTools handed out the tool itself, not a copy")
		}
		if seam.ToolFacts(got[0]).SubagentOf != c.child {
			t.Errorf("%s: SubagentOf = %p, want %p", c.name, seam.ToolFacts(got[0]).SubagentOf, c.child)
		}
	}
	plain := core.Tool("plain", "", func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval())
	if seam.ToolFacts(plain).SubagentOf != nil {
		t.Error("an ordinary tool reports a child agent")
	}
}
