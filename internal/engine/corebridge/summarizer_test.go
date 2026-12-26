package corebridge_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/compaction"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/wefttest"
)

// Summarizer makes one text step under the prompt with the output cap;
// a max_tokens finish is ErrSummaryTruncated.
func TestSummarizer(t *testing.T) {
	in := engine.SummaryInput{Messages: []core.Message{core.User("long talk")}, PrevSummary: "before", SystemPrompt: "SYS", MaxTokens: 100}
	m := wefttest.Script(wefttest.Say("  the summary  "))
	sum, err := corebridge.Summarizer{Model: m}.Summarize(ctx, in)
	if err != nil || sum.Text != "the summary" {
		t.Fatalf("summary %+v, %v", sum, err)
	}
	req := m.Requests()[0]
	if req.System != "SYS" || *req.Params.MaxTokens != 100 || len(req.Messages) != 1 || !strings.Contains(req.Messages[0].Text(), "before") || !strings.Contains(req.Messages[0].Text(), "long talk") || len(req.Tools) != 0 {
		t.Fatalf("request %+v", req)
	}
	if _, err := (corebridge.Summarizer{Model: wefttest.Script(wefttest.Truncated("half"))}).Summarize(ctx, in); !errors.Is(err, engine.ErrSummaryTruncated) {
		t.Fatalf("truncated: %v", err)
	}
}

// The request ends with one user message that asks for the summary,
// whatever the range ends with, never holds two messages of one role in a
// row, and carries tool calls and results as text: it declares no tools.
// The input is the caller's and stays as it was.
func TestSummarizerRequestShape(t *testing.T) {
	call := core.Message{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "I look."},
		core.ToolCallPart{ID: "c1", Name: "read", Args: []byte(`{"path":"a.go"}`)}, core.ToolCallPart{ID: "c2", Name: "read"}}}
	results := core.Message{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c1", Name: "read", Content: "package a"},
		core.ToolResultPart{CallID: "c2", Name: "read", Content: "no such file", IsError: true}}}
	for _, c := range []struct {
		name, prev string
		in         []core.Message
		roles      string
	}{
		{"an answer", "", []core.Message{core.User("q"), core.Assistant("a")}, "user assistant user"},
		{"a question", "", []core.Message{core.User("q"), core.Assistant("a"), core.User("q2")}, "user assistant user"},
		{"tool results", "", []core.Message{core.User("q"), call, results}, "user assistant user"},
		{"an answer after tool results", "before", []core.Message{call, results, core.Assistant("a")}, "user assistant user assistant user"},
		{"nothing but a previous summary", "before", nil, "user"},
		{"tool results, then a question", "", []core.Message{core.User("q"), call, results, core.User("q2"), core.Assistant("a")}, "user assistant user assistant user"},
		{"a previous summary, then questions", "before", []core.Message{core.User("q"), core.User("q2"), core.Assistant("a")}, "user assistant user"},
		{"an answer of thinking alone", "", []core.Message{core.User("q"), {Role: core.RoleAssistant, Content: []core.Part{core.ReasoningPart{Text: "hm"}}}, core.User("q2"), core.Assistant("a")}, "user assistant user"},
		{"an answer with no text", "", []core.Message{core.User("q"), core.Assistant(""), core.User("q2"), core.Assistant("a")}, "user assistant user"},
		{"a question with no text", "", []core.Message{core.User("q"), core.Assistant("a"), core.User(""), core.Assistant("b")}, "user assistant user"},
	} {
		t.Run(c.name, func(t *testing.T) {
			was, _ := json.Marshal(c.in)
			m := wefttest.Script(wefttest.Say("the summary"))
			if _, err := (corebridge.Summarizer{Model: m}).Summarize(ctx, engine.SummaryInput{Messages: c.in, PrevSummary: c.prev, MaxTokens: 9}); err != nil {
				t.Fatal(err)
			}
			got := m.Requests()[0].Messages
			var roles []string
			var text strings.Builder
			for _, msg := range got {
				roles = append(roles, string(msg.Role))
				for _, p := range msg.Content {
					tp, ok := p.(core.TextPart)
					if !ok {
						t.Errorf("a %T in the request", p)
					}
					text.WriteString(tp.Text)
				}
			}
			if r := strings.Join(roles, " "); r != c.roles {
				t.Errorf("roles %q, want %q", r, c.roles)
			}
			last := got[len(got)-1].Content
			if end, _ := last[len(last)-1].(core.TextPart); strings.TrimSpace(end.Text) != compaction.Ask {
				t.Errorf("the request ends with %q", end.Text)
			}
			if strings.Contains(c.name, "tool results") {
				for _, want := range []string{"read", "c1", `{"path":"a.go"}`, "package a", "no such file"} {
					if !strings.Contains(text.String(), want) {
						t.Errorf("no %q in %q", want, text.String())
					}
				}
			}
			if now, _ := json.Marshal(c.in); string(now) != string(was) {
				t.Errorf("the input was changed:\n%s\n%s", was, now)
			}
		})
	}
}
