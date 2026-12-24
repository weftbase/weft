package openai

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/openai/openai-go"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// A model that takes tools only in the Responses API says so in terms of
// an endpoint the caller never chose: the error says what it means here.
func TestToolsRefusedInChatCompletionsSaysWhatToDo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"Function tools with reasoning_effort are not supported for gpt-5.6-sol in /v1/chat/completions. To use function tools, use /v1/responses or set reasoning_effort to 'none'.","type":"invalid_request_error","code":null}}`))
	}))
	t.Cleanup(srv.Close)
	c := testClient(srv)
	_, err := collect(Model("m", Client(&c)), core.ModelRequest{Messages: basicReq.Messages, Tools: []*core.ToolDef{{Name: "probe"}}})
	var apiErr *openai.Error
	if !errors.As(err, &apiErr) || mw.Retryable(err) {
		t.Fatalf("err = %v, want the SDK's error, not retryable", err)
	}
	for _, want := range []string{"Responses API", "weft/openai", `"reasoning_effort": "none"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %q, want it to say %q", err, want)
		}
	}
}
