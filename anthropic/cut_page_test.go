package anthropic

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
		event = "event: content_block_delta\n" + `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}` + "\n\n"
		nginx = "<html>\r\n<head><title>502 Bad Gateway</title></head>\r\n<body>\r\n<center><h1>502 Bad Gateway</h1></center>\r\n</body>\r\n</html>\r\n"
		front = "<!DOCTYPE html>\n<html lang=\"en\">\n  <style>*{margin:0}</style>\n\n  <p><b>502.</b> That's an error.\n\n</html>\n"
	)
	const refused = sseMessageStart + "event: message_delta\n" + `data: {"type":"message_delta","delta":{"stop_reason":"refusal"},"usage":{"output_tokens":4}}` + "\n\n"
	type stream struct {
		body string
		cut  bool
	}
	cases := map[string]stream{
		"malformed":                     {body: "event: content_block_delta\n" + `data: {"index":[}` + "\n\n"},
		"malformed, more events follow": {body: "event: content_block_delta\n" + `data: {"index":nope` + "\n\n" + event},
		"malformed, a page in its text": {body: "event: content_block_delta\n" + `data: {"delta":{"text":"<html>` + "\t" + `</html>"}}` + "\n\n"},
		"no object":                     {body: "event: content_block_delta\ndata: nope\n\n"},

		"malformed, not closed":         {body: "event: content_block_delta\n" + `data: {"index":nope` + "\n\n"},
		"malformed, the next's line":    {body: "event: message_start\n" + `data: {"message":}` + "\n\nevent: content_block_start\n"},
		"malformed, a page is next":     {body: "event: message_start\n" + `data: {"message":}` + "\n\nevent: message_stop\n" + `data: {"ty<html>` + "\n\n"},
		"whole, a comma behind it":      {body: "event: message_delta\n" + `data: {"type":"message_delta"},` + "\n\n"},
		"the error, malformed":          {body: "event: error\n" + `data: {"type":}` + "\n\n"},
		"the error, with text behind":   {body: "event: error\n" + `data: {"type":"error","error":{"type":"invalid_request_error","message":"<html>"}} id 7` + "\n\n"},
		"refused, a page on the line":   {body: refused[:len(refused)-2] + front},
		"the refusal is cut":            {body: refused[:len(refused)-4] + front, cut: true},
		"the end, a page on the line":   {body: sseMessageStart + "event: message_stop\n" + `data: {"type":"message_stop"}` + front},
		"not ended, a page on the line": {body: event[:len(event)-2] + front, cut: true},
		"refused, then a page":          {body: refused + "event: message_stop\n" + `data: {"type":<html>` + "\n\n</html>\n"},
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
