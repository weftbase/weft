package core_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// A cut result keeps its bytes up to the cap, less the part of one rune:
// bytes that are no text are cut at the cap, not dropped whole.
func TestCutOfAResultThatIsNoText(t *testing.T) {
	for in, want := range map[string]string{
		strings.Repeat("\x80", 100):    strings.Repeat("\x80", 10),
		strings.Repeat("a", 100):       strings.Repeat("a", 10),
		strings.Repeat("é", 100):       strings.Repeat("é", 5),
		"a" + strings.Repeat("é", 100): "a" + strings.Repeat("é", 4),
		"aaaaaaa" + "🙂🙂":               "aaaaaaa",
	} {
		m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "x", Args: `{}`}), wefttest.Say("ok"))
		x := core.RawTool("x", "X.", nil, func(context.Context, json.RawMessage) (string, error) { return in, nil }, core.MaxResultBytes(10), core.NoApproval())
		res, err := core.New(m, x).Generate(t.Context(), core.Prompt("x"))
		if err != nil {
			t.Fatal(err)
		}
		got, _, cut := strings.Cut(res.Messages[2].Content[0].(core.ToolResultPart).Content, "\n…[truncated")
		if !cut || got != want {
			t.Errorf("%q cut to %q, want %q", in[:12], got, want)
		}
	}
}

// An Agent that New did not build says so.
func TestZeroAgentNamesNew(t *testing.T) {
	var zero core.Agent
	if _, err := zero.Generate(t.Context(), core.Prompt("x")); err == nil || !strings.Contains(err.Error(), "build it with New") {
		t.Errorf("a run of the zero Agent: %v", err)
	}
	if _, err := zero.Stream(t.Context(), core.Prompt("x")).Wait(); err == nil || !strings.Contains(err.Error(), "build it with New") {
		t.Errorf("a stream of the zero Agent: %v", err)
	}
}
