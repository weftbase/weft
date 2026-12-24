package openai

import (
	"encoding/json"
	"testing"

	"github.com/openai/openai-go"
	"github.com/weftbase/weft/core"
)

// assistantFields are the request's assistant messages as JSON objects.
func assistantFields(t *testing.T, m core.Model, req core.ModelRequest) []map[string]any {
	t.Helper()
	p, err := m.(*model).params(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var body struct{ Messages []map[string]any }
	if err := json.Unmarshal(b, &body); err != nil {
		t.Fatal(err)
	}
	var out []map[string]any
	for _, msg := range body.Messages {
		if msg["role"] == "assistant" {
			out = append(out, msg)
		}
	}
	return out
}

// DeepSeek and Kimi refuse a tool conversation without the reasoning of
// its earlier answers, and GLM documents that it wants it: it goes back
// there, as reasoning_content, and nowhere else.
func TestReasoningGoesBackWhereItIsAsked(t *testing.T) {
	t.Setenv("OPENAI_BASE_URL", "")
	req := core.ModelRequest{Messages: []core.Message{
		core.User("q"),
		{Role: core.RoleAssistant, Content: []core.Part{
			core.ReasoningPart{Text: "I should <look>."},
			core.ToolCallPart{ID: "c1", Name: "look", Args: json.RawMessage(`{}`)},
		}},
		{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: "c1", Name: "look", Content: "x"}}},
		// Another vendor's signed thinking is its own.
		{Role: core.RoleAssistant, Content: []core.Part{
			core.ReasoningPart{Text: "secret", Signature: "sig", Provider: "anthropic"},
			core.TextPart{Text: "a"},
		}},
		core.User("q"),
	}}
	for _, tc := range []struct {
		name string
		opts []Option
		back bool
	}{
		{"deepseek", []Option{BaseURL("https://api.deepseek.com")}, true},
		{"kimi", []Option{BaseURL("https://api.moonshot.ai/v1")}, true},
		{"kimi code", []Option{BaseURL("https://api.kimi.com/coding/v1")}, true},
		{"kimi code overseas", []Option{BaseURL("https://api.kimi.ai/coding/v1")}, true},
		{"an injected client with the dialect pinned", []Option{Client(new(openai.Client)), Dialect(DialectObject)}, true},
		{"z.ai", []Option{BaseURL("https://api.z.ai/api/paas/v4")}, true},
		{"z.ai with another thinking form", []Option{BaseURL("https://api.z.ai/api/paas/v4"), Dialect(DialectEffort)}, true},
		{"a gateway in front of one", []Option{BaseURL("https://gateway.example/v1"), Dialect(DialectObject)}, true},
		{"openai", nil, false},
		{"another server", []Option{BaseURL("http://localhost:8080/v1")}, false},
		{"a strict server", []Option{BaseURL("https://api.z.ai/api/paas/v4"), Dialect(DialectNone)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := assistantFields(t, Model("m", append(tc.opts, APIKey("test"))...), req)
			if len(got) != 2 {
				t.Fatalf("%d assistant messages, want 2", len(got))
			}
			if !tc.back {
				for _, msg := range got {
					if _, ok := msg["reasoning_content"]; ok {
						t.Errorf("reasoning sent to a server that does not document it: %v", msg)
					}
				}
				return
			}
			// The second answer has none of its own: a space stands for
			// it, for an empty field reads there as a missing one.
			if got[0]["reasoning_content"] != "I should <look>." || got[1]["reasoning_content"] != " " {
				t.Errorf("reasoning_content = %q, %q", got[0]["reasoning_content"], got[1]["reasoning_content"])
			}
		})
	}
}

// vLLM and OpenRouter stream reasoning in a field called reasoning.
func TestReasoningFieldOfOtherServers(t *testing.T) {
	evs, err := collect(sseModel(t, chunk(`{"reasoning":"plan"}`, "")+
		chunk(`{"reasoning":" more","reasoning_content":" more"}`, "")+
		chunk(`{"content":"Hi.","reasoning":null}`, "stop")+doneMark), basicReq)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	for _, ev := range evs {
		if r, ok := ev.(core.ModelReasoningDelta); ok {
			got += r.Text
		}
	}
	if got != "plan more" {
		t.Errorf("reasoning = %q, want %q", got, "plan more")
	}
}
