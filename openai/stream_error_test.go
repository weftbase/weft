package openai

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// An overload the provider reports inside a 200 stream, before any
// output, is retried like the same failure sent as an HTTP status.
func TestErrorInsideTheStreamIsRetried(t *testing.T) {
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked++
		w.Header().Set("Content-Type", "text/event-stream")
		if asked == 1 {
			_, _ = fmt.Fprint(w, "data: {\"error\":{\"type\":\"server_error\",\"code\":null,\"message\":\"The server had an error\"}}\n\n")
			return
		}
		_, _ = fmt.Fprint(w, `data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"done"},"finish_reason":"stop"}]}`+"\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(srv.Close)
	c := testClient(srv)
	res, err := core.New(Model("m", Client(&c)), core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "done" || asked != 2 {
		t.Fatalf("text %q after %d requests, err %v", res.Text(), asked, err)
	}
}
