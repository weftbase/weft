package openai

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	oaisdk "github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/weftbase/weft/core"
)

// usageOf streams an answer and then chunks, each a usage object, and
// returns the usage the adapter reports.
func usageOf(t *testing.T, chunks ...string) core.Usage {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, `data: {"id":"x","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}`, "\n\n")
		for _, u := range chunks {
			_, _ = fmt.Fprintf(w, "data: {\"id\":\"x\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":%s}\n\n", u)
		}
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()
	c := oaisdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("k"), option.WithMaxRetries(0))
	evs, err := collect(Model("m", Client(&c)), basicReq)
	if err != nil {
		t.Fatal(err)
	}
	fin, ok := evs[len(evs)-1].(core.ModelFinish)
	if !ok {
		t.Fatalf("the stream ends with %T", evs[len(evs)-1])
	}
	return fin.Usage
}

// The prompt tokens a server says it wrote to its cache are
// Usage.CacheWriteTokens, a part of the input. What is no count of them
// reads as none, or as the whole input when it is more, and never fails
// the run.
func TestCacheWriteTokens(t *testing.T) {
	for _, c := range []struct {
		sent string
		want int64
	}{
		{`700`, 700},
		{`0`, 0},
		{`900`, 900},
		{`901`, 900},
		{`-5`, 0},
		{`null`, 0},
		{`"700"`, 0},
		{`1.5`, 0},
		{`99999999999999999999`, 0},
		{`{"ttl_30m_tokens":700}`, 0},
	} {
		t.Run(c.sent, func(t *testing.T) {
			u := usageOf(t, `{"prompt_tokens":900,"completion_tokens":5,"prompt_tokens_details":{"cached_tokens":100,"cache_write_tokens":`+c.sent+`}}`)
			if want := (core.Usage{InputTokens: 900, OutputTokens: 5, CachedInputTokens: 100, CacheWriteTokens: c.want}); u != want {
				t.Errorf("usage %+v, want %+v", u, want)
			}
		})
	}
	t.Run("usage on every chunk: the last counts", func(t *testing.T) {
		u := usageOf(t, `{"prompt_tokens":900,"completion_tokens":1,"prompt_tokens_details":{"cache_write_tokens":300}}`,
			`{"prompt_tokens":900,"completion_tokens":5,"prompt_tokens_details":{"cache_write_tokens":700}}`)
		if u.CacheWriteTokens != 700 || u.InputTokens != 900 || u.OutputTokens != 5 {
			t.Errorf("usage %+v", u)
		}
	})
	t.Run("no details", func(t *testing.T) {
		if u := usageOf(t, `{"prompt_tokens":900,"completion_tokens":5}`); u.CacheWriteTokens != 0 || u.InputTokens != 900 {
			t.Errorf("usage %+v", u)
		}
	})
}
