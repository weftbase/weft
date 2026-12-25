package google

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
	// What a cut event may go on with, at once: a proxy's page, or a
	// connection that ends later. nginx writes its pages with CRLF.
	const (
		nginx = "<html>\r\n<head><title>502 Bad Gateway</title></head>\r\n<body>\r\n<center><h1>502 Bad Gateway</h1></center>\r\n</body>\r\n</html>\r\n"
		front = "<!DOCTYPE html>\n<html lang=\"en\">\n  <style>*{margin:0}</style>\n\n  <p><b>502.</b> That's an error.\n\n</html>\n"
	)
	const refusal = `{"error":{"code":400,"message":"no","status":"INVALID_ARGUMENT"}}`
	const blocked = `data: {"candidates":[{"index":0,"finishReason":"SAFETY"}]}` + "\n\n"
	const calls = `data: {"candidates":[{"index":0,"content":{"role":"model","parts":[{"functionCall":{"name":"t","args":{}}}]},"finishReason":"STOP"}]}` + "\n\n"
	for i := range len(event) - 2 {
		// A page right at the start of a string value may be the model's
		// own text.
		sure := !strings.HasSuffix(event[:i], `:"`)
		cases["a page at byte "+strconv.Itoa(i)] = stream{body: event + event[:i] + nginx, cut: sure}
		cases["a page in parts at byte "+strconv.Itoa(i)] = stream{body: event + event[:i] + front, cut: sure}
	}
	for name, body := range map[string]string{
		"malformed, a page in its text":       `data: {"candidates":[{"content":{"parts":[{"text":"` + nginx + `"}]}}]}` + "\n\n",
		"malformed text in two parts":         `data: {"candidates":[{"content":{"parts":[{"text":"one` + "\n\n" + `two"}]}}]}` + "\n\n",
		"malformed text in parts":             `data: {"candidates":[{"content":{"parts":[{"text":"one` + "\n\ntwo\n\n" + `three"}]}}]}` + "\n\n",
		"malformed text, more events come":    `data: {"candidates":[{"content":{"parts":[{"text":"one` + "\n\ntwo\n\n" + `three"}]}}]}` + "\n\n" + event + last,
		"malformed, no brace, events come":    `data: {"candidates":nope` + "\n\n" + event + last,
		"whole, with words behind it":         `data: {"candidates":[]} nope` + "\n\n",
		"no object":                           "data: nope\n\n",
		"malformed, not closed":               `data: {"candidates":nope` + "\n\n",
		"whole, a comma behind it":            `data: {"candidates":[]},` + "\n\n",
		"malformed, text, an error":           `data: {"cand:x` + "\n\nfoo\n\n" + refusal,
		"a page, more of it, an error":        `data: {"cand<html>` + "\r\n\n\n</html>\n\n" + refusal,
		"finished, a page behind one newline": last[:len(last)-1] + nginx,
		"blocked, a page behind one newline":  blocked[:len(blocked)-1] + nginx,
		"calls, a page behind one newline":    calls[:len(calls)-1] + front,
		"finished, then a page":               last + `data: {"x<html>` + "\n\n</html>\n",
		"finished, then a page at once":       last + `data: {"x` + nginx,
		"calls, then a page":                  calls + `data: {"x` + nginx,
		"an error of the provider, a page's":  `data: {"candidates":nope}` + "\n\n" + `{"error":{"code":400,"message":"<html>","status":"INVALID_ARGUMENT"}}`,
	} {
		cases[name] = stream{body: body}
	}
	cases["a page behind a whole event"] = stream{body: event[:len(event)-2] + nginx, cut: true}
	// Behind a finish reason all is as in 0.29.0, which these were run on.
	cases["finished, then cut"] = stream{body: last + `data: {"x`, cut: true}
	cases["finished, then a page for an event"] = stream{body: last + nginx, cut: true}
	cases["calls, then a page for an event"] = stream{body: calls + front, cut: true}
	cases["blocked, then a page"] = stream{body: blocked + `data: {"x<html>`, cut: true}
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
