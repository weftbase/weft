package anthropic

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/weftbase/weft/core"
)

func benchModel(_ testing.TB, body string) core.Model {
	c := anthropic.NewClient(option.WithBaseURL("http://local"), option.WithAPIKey("test"), option.WithHTTPClient(&http.Client{Transport: transport{body}}))
	return Model("m", Client(&c))
}

func answer(deltas int) string {
	return sseMessageStart + "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
		strings.Repeat("event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"word \"}}\n\n", deltas) +
		"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
}

// transport answers every request with body, at once.
type transport struct{ body string }

func (tr transport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		_, _ = io.Copy(io.Discard, r.Body)
		_ = r.Body.Close()
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(tr.body)), Request: r}, nil
}

type benchStreamIn struct {
	Path string `json:"path" jsonschema:"the file to read"`
	Opts struct {
		Limit int      `json:"limit,omitempty" jsonschema:"at most this many lines"`
		Globs []string `json:"globs,omitempty"`
	} `json:"opts,omitzero"`
}

// benchRequest is a conversation of 4*turns messages with 20 tools.
func benchRequest(turns int) core.ModelRequest {
	req := core.ModelRequest{System: strings.Repeat("You are a careful assistant. ", 40)}
	for i := range 20 {
		req.Tools = append(req.Tools, core.Tool(fmt.Sprintf("tool_%d", i), "Reads one of the files of the project.",
			func(context.Context, benchStreamIn) (string, error) { return "", nil }, core.NoApproval()))
	}
	for i := range turns {
		id := fmt.Sprintf("c%d", i)
		req.Messages = append(req.Messages, core.User("What does the next file do, and who calls it?"),
			core.Message{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "I read it first."},
				core.ToolCallPart{ID: id, Name: "tool_1", Args: []byte(`{"path":"src/main.go","opts":{"limit":20}}`)}}},
			core.Message{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: id, Name: "tool_1", Content: strings.Repeat("package main // a \"line\"\n", 40)}}},
			core.Assistant("It parses the flags and starts the server."))
	}
	return req
}

func benchStream(b *testing.B, m core.Model, req core.ModelRequest) {
	b.Helper()
	b.ReportAllocs()
	for b.Loop() {
		for _, err := range m.Stream(context.Background(), req) {
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}

// BenchmarkRequest: a request made, sent and answered with one word.
func BenchmarkRequest(b *testing.B) {
	for _, turns := range []int{1, 100} {
		b.Run(fmt.Sprintf("%dmessages", 4*turns), func(b *testing.B) {
			benchStream(b, benchModel(b, answer(1)), benchRequest(turns))
		})
	}
}

// BenchmarkRead: an answer of 5,000 deltas.
func BenchmarkRead(b *testing.B) {
	benchStream(b, benchModel(b, answer(5000)), core.ModelRequest{Messages: []core.Message{core.User("hi")}})
}
