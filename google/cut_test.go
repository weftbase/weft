package google

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/weftbase/weft/core/mw"
	"google.golang.org/genai"
)

// A stream that ends inside an event or before the answer does, or a
// proxy's page in its place, is an error wrapping io.ErrUnexpectedEOF,
// which mw.Retry asks again; an answer that arrived whole and is malformed,
// and the provider's own error, are not. Not covered: an HTTP/2 stream
// reset between two events, whose error is not retryable. The SDK reads all of them as the same kind of error, told apart by
// its texts.
func TestCutStreamIsRetryable(t *testing.T) {
	const event = `data: {"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"hello"}]}}]}` + "\n\n"
	const last = `data: {"candidates":[{"index":0,"finishReason":"STOP"}]}` + "\n\n"
	type stream struct {
		body   string
		broken bool // the connection breaks after body
		cut    bool
	}
	cases := map[string]stream{
		"nothing":                       {body: "", cut: true},
		"a page":                        {body: "<html><body>502 Bad Gateway</body></html>\n", cut: true},
		"a page in two parts":           {body: "<html>\n\n<body>502 Bad Gateway</body></html>", cut: true},
		"a page after an event":         {body: event + "<html>bad gateway</html>", cut: true},
		"a line of text":                {body: "upstream connect error", cut: true},
		"the provider's error, cut":     {body: `{"error":{"code":500,"mess`, cut: true},
		"the connection breaks":         {body: event + event[:60], broken: true, cut: true},
		"malformed":                     {body: `data: {"candidates":[}` + "\n\n"},
		"malformed, no blank line":      {body: `data: {"candidates":nope}`},
		"breaks off, more events come":  {body: event[:60] + "\n\n" + event + last},
		"breaks off, a bad one follows": {body: event[:60] + "\n\n" + "data: nope\n\n"},
		"another shape":                 {body: `data: [1]` + "\n\n"},
		"JSON that is no event":         {body: `{"message":"no such route"}`},
		"malformed JSON, no event":      {body: `{"message":nope}`},
		"a comment":                     {body: ": keep-alive\n\n" + event + last},
	}
	for i := range len(event) - 1 {
		cases["cut at byte "+strconv.Itoa(i)] = stream{body: event + event[:i], cut: true}
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, c.body)
				if c.broken {
					_ = http.NewResponseController(w).Flush()
					panic(http.ErrAbortHandler)
				}
			}))
			defer srv.Close()
			_, err := collect(atModel(t, srv), basicReq)
			if err == nil || errors.Is(err, io.ErrUnexpectedEOF) != c.cut || mw.Retryable(err) != c.cut {
				t.Errorf("a cut: %v, mw.Retryable: %v, want both %v: %v", errors.Is(err, io.ErrUnexpectedEOF), mw.Retryable(err), c.cut, err)
			}
		})
	}
	t.Run("the provider's error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, event+`{"error":{"code":400,"message":"no","status":"INVALID_ARGUMENT"}}`)
		}))
		defer srv.Close()
		_, err := collect(atModel(t, srv), basicReq)
		if _, ok := errors.AsType[genai.APIError](err); !ok || errors.Is(err, io.ErrUnexpectedEOF) || mw.Retryable(err) {
			t.Errorf("err = %v (%T), want the provider's own error, not retryable", err, err)
		}
	})
}
