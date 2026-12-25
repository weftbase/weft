package openai

import (
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/weftbase/weft/core/mw"
)

// A stream cut inside an event, by a proxy's page or by the end, is an error
// wrapping io.ErrUnexpectedEOF, which mw.Retry asks again; an event that
// arrived whole and is malformed is not. A page right at the start of a
// string value may be the model's own text and is not taken for one.
func TestCutStreamIsRetryable(t *testing.T) {
	const (
		event = `data: {"id":"c1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"hi"},"finish_reason":null}]}` + "\n\n"
		nginx = "<html>\r\n<head><title>502 Bad Gateway</title></head>\r\n<body>\r\n<center><h1>502 Bad Gateway</h1></center>\r\n</body>\r\n</html>\r\n"
		front = "<!DOCTYPE html>\n<html lang=\"en\">\n  <style>*{margin:0}</style>\n\n  <p><b>502.</b> That's an error.\n\n</html>\n"
	)
	const stop = `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}` + "\n\n"
	type stream struct {
		body string
		cut  bool
	}
	cases := map[string]stream{
		"malformed":                     {body: `data: {"choices":[}` + "\n\n"},
		"malformed, [DONE] follows":     {body: `data: {"choices":[}` + "\n\ndata: [DONE]\n\n"},
		"malformed, more events follow": {body: `data: {"choices":nope` + "\n\n" + event + "data: [DONE]\n\n"},
		"malformed, a page in its text": {body: `data: {"choices":[{"delta":{"content":"<html>` + "\t" + `</html>"}}]}` + "\n\n"},
		"no object":                     {body: "data: nope\n\n"},

		"malformed, not closed":               {body: `data: {"choices":nope` + "\n\n"},
		"malformed, a line of the next":       {body: `data: {"choices":[}` + "\n\nevent: x\n"},
		"malformed, a line behind its data":   {body: `data: {"choices":[}` + "\nevent: x\n\n"},
		"malformed, a page is next":           {body: `data: {"choices":[}` + "\n\n" + `data: {"id<html>` + "\n\n"},
		"whole, a comma behind it":            {body: `data: {"choices":[]},` + "\n\n"},
		"whole, a semicolon behind it":        {body: `data: {"choices":[]};` + "\n\n"},
		"malformed in two lines":              {body: "data: {\"choices\":\ndata: }\n\n"},
		"malformed, a page's text before it":  {body: `data: {"id":"an <html> page","choices":nope` + "\n\n"},
		"the error, with text behind it":      {body: `data: {"error":{"message":"no <html>","type":"invalid_request_error"}} request-id: 7` + "\n\n"},
		"a comment":                           {body: ": ping\n\n" + `dat<html>` + "\n\n"},
		"finished, then a page":               {body: stop + `data: {"id<html>` + "\n\n</html>\n"},
		"finished, a page on the same line":   {body: stop[:len(stop)-2] + front},
		"finished, a page on the next line":   {body: stop[:len(stop)-1] + "data: " + front},
		"finished in the event's second line": {body: event[:len(event)-1] + stop[:len(stop)-2] + front},
		"the finish event is cut":             {body: stop[:len(stop)-4] + front, cut: true},
		"not finished, a page on the line":    {body: event[:len(event)-2] + front, cut: true},
		"finished, then garbage":              {body: stop + `data: {"usage":x` + "\n\n"},
	}
	for i := range len(event) - 2 {
		sure := !strings.HasSuffix(event[:i], `:"`)
		cases["cut at byte "+strconv.Itoa(i)] = stream{body: event + event[:i], cut: true}
		cases["a page at byte "+strconv.Itoa(i)] = stream{body: event + event[:i] + nginx, cut: true}
		cases["a page and a blank line at byte "+strconv.Itoa(i)] = stream{body: event + event[:i] + nginx + "\r\n", cut: sure}
		cases["a page in parts at byte "+strconv.Itoa(i)] = stream{body: event + event[:i] + front, cut: sure}
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := collect(sseModel(t, c.body), basicReq)
			if err == nil || errors.Is(err, io.ErrUnexpectedEOF) != c.cut || mw.Retryable(err) != c.cut {
				t.Errorf("a cut: %v, mw.Retryable: %v, want both %v: %v", errors.Is(err, io.ErrUnexpectedEOF), mw.Retryable(err), c.cut, err)
			}
		})
	}
}
