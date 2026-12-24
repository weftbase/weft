package anthropic

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
)

// sseToolCall is a message holding one save tool call with these
// argument bytes, up to its stop reason.
func sseToolCall(args string) string {
	q, _ := json.Marshal(args)
	return sseMessageStart +
		"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"save\",\"input\":{}}}\n\n" +
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":" + string(q) + "}}\n\n" +
		"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n"
}

func sseStop(reason string) string {
	return "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"" + reason + "\"},\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
}

const sseText = sseMessageStart + "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
	"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"done\"}}\n\n"

// saveRun runs an agent with a save tool against a server that answers
// first once and plain text after it. It reports how often the tool
// ran, the request bodies and the run's outcome.
func saveRun(t *testing.T, first string, opts ...Option) (ran int, bodies []string, res *core.RunResult, err error) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		w.Header().Set("Content-Type", "text/event-stream")
		if len(bodies) == 1 {
			_, _ = fmt.Fprint(w, first)
			return
		}
		_, _ = fmt.Fprint(w, sseText+sseStop("end_turn"))
	}))
	defer srv.Close()
	c := testClient(srv)
	tool := core.Tool("save", "Save.", func(context.Context, struct {
		N int64 `json:"n"`
	}) (string, error) {
		ran++
		return "ok", nil
	}, core.NoApproval())
	res, err = core.New(Model("m", append([]Option{Client(&c)}, opts...)...), tool).Generate(t.Context(), core.Prompt("x"))
	return ran, bodies, res, err
}

// A tool call the token limit cut, or one written as bad JSON, does not
// end the run: the call goes back as {} beside its error result, and
// the model answers.
func TestBrokenToolArgsDoNotEndTheRun(t *testing.T) {
	for name, first := range map[string]string{
		"cut by max_tokens": sseToolCall(`{"n":1`) + sseStop("max_tokens"),
		"bad JSON":          sseToolCall(`{"n":1,}`) + sseStop("tool_use"),
		"not an object":     sseToolCall(`[1]`) + sseStop("tool_use"),
	} {
		t.Run(name, func(t *testing.T) {
			ran, bodies, res, err := saveRun(t, first)
			if err != nil {
				t.Fatalf("%d request(s) sent, the run failed: %v", len(bodies), err)
			}
			if ran != 0 || res.Text() != "done" {
				t.Errorf("tool ran %d time(s), answer %q; want 0 and done", ran, res.Text())
			}
			if !strings.Contains(bodies[1], `"input":{}`) {
				t.Errorf("the call went back as %s, want input {}", bodies[1])
			}
		})
	}
}

// ExtraBody rewrites the body's own fields only: a large integer in a
// tool call's arguments goes back as the model wrote it.
func TestExtraBodyKeepsLargeIntegers(t *testing.T) {
	_, bodies, _, err := saveRun(t, sseToolCall(`{"n":9007199254740993}`)+sseStop("tool_use"), ExtraBody(map[string]any{"x": 1}))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(bodies[1], "9007199254740993") {
		t.Errorf("the arguments were rounded: %s", bodies[1])
	}
}
