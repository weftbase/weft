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
// marker, the skeleton prompt, the ask that ends a summary request and the cleared-result stub.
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
	if got, want := Ask+"\n", golden(t, "summary-ask.txt"); got != want {
		t.Errorf("ask %q, want %q", got, want)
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

// What weft's own summary request says, text by text: the model's words
// beside a tool call, before it and after it, stay; a blank line parts a
// call, a result or the next message from the text before it, since an
// adapter may join a message's texts with nothing between; a result that is
// an error says so; and thinking stays with the text it came with.
func TestSummaryInputTexts(t *testing.T) {
	got := SummaryInput("", []core.Message{
		core.User("q"),
		{Role: core.RoleAssistant, Content: []core.Part{core.ReasoningPart{Text: "hm"}, core.TextPart{Text: "I "}, core.TextPart{Text: "look."},
			core.ToolCallPart{ID: "c1", Name: "read", Args: []byte(`{"p":1}`)}, core.ToolCallPart{ID: "c2", Name: "read", Args: []byte(`{}`)}, core.TextPart{Text: "Both."}}},
		{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c1", Name: "read", Content: "one"},
			core.ToolResultPart{CallID: "c2", Name: "read", Content: "no file", IsError: true}}},
		core.User("q2"),
		core.Assistant("a"),
		{Role: core.RoleAssistant, Content: []core.Part{core.ReasoningPart{Text: "hm"}, core.TextPart{Text: "b"}}},
	})
	want := []string{
		"user: q",
		"assistant: <hm>I look.\n\n[tool call read c1]\n{\"p\":1}\n\n[tool call read c2]\n{}\n\nBoth.",
		"user: [tool result read c1]\none\n\n[tool result, an error, read c2]\nno file\n\nq2",
		"assistant: a<hm>\n\nb",
		"user: " + Ask,
	}
	if len(got) != len(want) {
		t.Fatalf("%d messages, want %d: %+v", len(got), len(want), got)
	}
	for i, m := range got {
		text := string(m.Role) + ": "
		for _, p := range m.Content {
			switch p := p.(type) {
			case core.TextPart:
				text += p.Text
			case core.ReasoningPart:
				text += "<" + p.Text + ">"
			default:
				t.Errorf("message %d has a %T", i, p)
			}
		}
		if text != want[i] {
			t.Errorf("message %d:\n%q, want\n%q", i, text, want[i])
		}
	}
}
