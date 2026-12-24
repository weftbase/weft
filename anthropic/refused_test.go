package anthropic

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	antsdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// A combination of knobs the provider refuses (a thinking budget above
// max_tokens, say) is sent as is — weft validates no provider rule —
// and the provider's 400 comes back as the run's error: a *core.RunError
// whose chain carries the SDK's error with HTTP status 400 (mw.HTTPStatus),
// error.type model_error, not retryable (mw.Retryable), never a
// contract violation.
func TestProviderRefusedParamsAre400(t *testing.T) {
	var sent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		sent = string(b)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens must be greater than thinking.budget_tokens"}}`)
	}))
	t.Cleanup(srv.Close)
	c := antsdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
	m := Model("m", Client(&c))
	temp, limit := 0.2, 100
	agt := core.New(m, core.Params(core.RequestParams{Temperature: &temp, MaxTokens: &limit}),
		core.Thinking(core.ThinkingConfig{Level: core.ThinkHigh, Budget: 2048}))
	_, err := agt.Generate(t.Context(), core.Prompt("hi"))
	if err == nil {
		t.Fatal("a provider 400 produced no error")
	}
	for _, want := range []string{`"budget_tokens":2048`, `"max_tokens":100`, `"temperature":0.2`} {
		if !strings.Contains(sent, want) {
			t.Errorf("request body lacks %s: the knobs must be sent as given:\n%s", want, sent)
		}
	}
	var re *core.RunError
	if !errors.As(err, &re) {
		t.Errorf("err = %T, want *core.RunError", err)
	}
	if code, ok := mw.HTTPStatus(err); !ok || code != 400 {
		t.Errorf("mw.HTTPStatus(err) = %d, %v; want 400 (err = %v)", code, ok, err)
	}
	if mw.Retryable(err) || errors.Is(err, core.ErrModelContract) {
		t.Errorf("err = %v: a provider refusal is neither retryable nor a contract violation", err)
	}
}
