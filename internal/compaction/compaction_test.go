package compaction

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
)

func golden(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// The model-visible bytes are pinned by goldens (ADR 0020 §2): the
// marker, the skeleton prompt and the cleared-result stub.
func TestGoldens(t *testing.T) {
	marker, err := json.Marshal(SummaryMessage("SUMMARY TEXT"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(marker)+"\n", golden(t, "summary-marker.txt"); got != want {
		t.Errorf("marker %q, want %q", got, want)
	}
	if got, want := SystemPrompt("", "", ""), golden(t, "summary-prompt.txt"); got != want {
		t.Errorf("prompt %q, want %q", got, want)
	}
	if got, want := ClearedStub("c1", "read")+"\n", golden(t, "cleared-stub.txt"); got != want {
		t.Errorf("stub %q, want %q", got, want)
	}
	if got := SystemPrompt("P", "F", "I"); got != "P\n\nF\n\nI" {
		t.Errorf("prompt with parts %q", got)
	}
}

// Cut keeps the smallest valid tail past keepRecent and never splits a
// call from its result.
func TestCut(t *testing.T) {
	msg := Item{Weight: 10, Cuttable: true}
	calls := Item{Weight: 10, Cuttable: true, Calls: true}
	result := Item{Weight: 10}
	for _, c := range []struct {
		name  string
		items []Item
		keep  int64
		want  int
	}{
		{"fits", []Item{msg, msg}, 100, -1},
		{"plain", []Item{msg, msg, msg, msg}, 15, 3},
		{"past a call", []Item{msg, calls, result, msg}, 25, 3},
		{"tail of results", []Item{msg, msg, calls, result}, 5, 2},
	} {
		if got := Cut(c.items, c.keep); got != c.want {
			t.Errorf("%s: cut %d, want %d", c.name, got, c.want)
		}
	}
}

// Diff records a tool result's content replaced in place and refuses
// any other change.
func TestDiffAndApply(t *testing.T) {
	before := []core.Message{core.User("hi"), {Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c1", Name: "read", Content: "long"}}}}
	trimmed := ClearResults(before, 0)
	ch, err := Diff(before, trimmed, func(int) bool { return true })
	if err != nil || len(ch) != 1 || ch[0].Msg != 1 || ch[0].Content != ClearedStub("c1", "read") {
		t.Fatalf("diff %+v, %v", ch, err)
	}
	if before[1].Content[0].(core.ToolResultPart).Content != "long" {
		t.Fatal("ClearResults changed its input")
	}
	if got := ApplyStubs(before[1], []Stub{ch[0].Stub}); got.Content[0].(core.ToolResultPart).Content != ch[0].Content {
		t.Fatalf("applied %+v", got)
	}
	var bad *Unrepresentable
	if _, err := Diff(before, before[:1], func(int) bool { return true }); !errors.As(err, &bad) {
		t.Fatalf("dropped message: %v", err)
	}
	if _, err := Diff(before, trimmed, func(int) bool { return false }); !errors.As(err, &bad) {
		t.Fatalf("unstubbable message: %v", err)
	}
	signed := core.Message{Role: core.RoleAssistant, Content: []core.Part{core.ReasoningPart{Text: "r", Signature: "s"}, core.TextPart{Text: "t"}}}
	if got := StripSigned(signed); len(got.Content) != 1 || len(signed.Content) != 2 {
		t.Fatalf("stripped %+v", got)
	}
}

// TestViewCapsAResult: a result over the cap is cut at the same rune, and
// reads the same, as a conversion of the whole text gives.
func TestViewCapsAResult(t *testing.T) {
	for _, unit := range []string{"a", "é", "🙂", "\xff", "\xe2\x82", "a\xf0"} {
		for _, n := range []int{0, 1, ToolResultCap/2 - 1, ToolResultCap / 2, ToolResultCap - 1, ToolResultCap, ToolResultCap + 1, 3 * ToolResultCap} {
			text := strings.Repeat(unit, n)
			want := text
			if r := []rune(text); len(r) > ToolResultCap {
				want = string(r[:ToolResultCap]) + "…[truncated]"
			}
			msgs, _ := View([]core.Message{{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c", Content: text}}}})
			if got := msgs[0].Content[0].(core.ToolResultPart).Content; got != want {
				t.Errorf("%d times %q: %d bytes, want %d", n, unit, len(got), len(want))
			}
		}
	}
}
