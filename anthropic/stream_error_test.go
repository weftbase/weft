package anthropic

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
			_, _ = fmt.Fprint(w, sseMessageStart+"event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n")
			return
		}
		_, _ = fmt.Fprint(w, sseMessageStart+
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"+
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"done\"}}\n\n"+
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	t.Cleanup(srv.Close)
	c := testClient(srv)
	res, err := core.New(Model("m", Client(&c)), core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "done" || asked != 2 {
		t.Fatalf("text %q after %d requests, err %v", res.Text(), asked, err)
	}
}
