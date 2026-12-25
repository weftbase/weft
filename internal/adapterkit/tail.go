package adapterkit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
)

// StreamTail watches the body of an event stream, a line at a time, for two
// things the SDKs' decoders do not say: that the end mark, a line
// `data: [DONE]`, arrived, and what an event was that they could not read.
// One goroutine reads the body; Done and Err may be asked once it is through.
type StreamTail struct {
	body io.ReadCloser
	head [len("data: [DONE]")]byte // the start of the current line
	n    int                       // the bytes of it that are there
	done bool

	line  []byte // the current line, when it came in more than one read
	data  []byte // the current event's data, as the SDKs join it
	stray bool   // the event has a line that is no field but holds a page's start
	big   bool   // the event is over maxWatched and not judged
	page  []byte // the data of the first event a page came in the middle of
	seen  bool   // there is such an event
	void  bool   // an event before it had no data, which some decoders refuse with the same error
}

// maxWatched is the most of one event StreamTail keeps to judge it.
const maxWatched = 1 << 20

// Watch returns body, watched; what was seen of an earlier body is
// forgotten (the SDK asked again).
func (t *StreamTail) Watch(body io.ReadCloser) io.ReadCloser {
	*t = StreamTail{body: body}
	return t
}

// Done reports whether the end mark arrived.
func (t *StreamTail) Done() bool { return t.done }

// Err is err, the SDK's, with io.ErrUnexpectedEOF added when it is about an
// event that a proxy's page cut (CutByPage). The body is read ahead of the
// SDK, so the event is known by its error, which must be err's: another
// event's page says nothing about the one that failed.
func (t *StreamTail) Err(adapter string, err error) error {
	got, ok := errors.AsType[*json.SyntaxError](err)
	if !ok || !t.seen {
		return err
	}
	want, ok := errors.AsType[*json.SyntaxError](json.Unmarshal(t.page, new(any)))
	if !ok || got.Offset != want.Offset || got.Error() != want.Error() {
		return err
	}
	return fmt.Errorf("%s: a page came in the middle of the stream: %w: %w", adapter, io.ErrUnexpectedEOF, err)
}

func (t *StreamTail) Read(p []byte) (int, error) {
	n, err := t.body.Read(p)
	for b := p[:n]; len(b) > 0; {
		line, rest, ended := bytes.Cut(b, []byte{'\n'})
		t.mark(line)
		if !ended || len(t.line) > 0 {
			if len(t.line)+len(line) > maxWatched {
				t.big = true
			} else {
				t.line = append(t.line, line...)
			}
			line = t.line
		}
		if ended {
			t.lineEnd(bytes.TrimSuffix(line, []byte{'\r'}))
			t.n, t.line = 0, t.line[:0]
		}
		b = rest
	}
	return n, err
}

// mark looks for the end mark in the next bytes of a line. Here, and not for
// the SDKs' decoders, a carriage return ends a line too.
func (t *StreamTail) mark(b []byte) {
	for ended := true; ended; {
		var part []byte
		part, b, ended = bytes.Cut(b, []byte{'\r'})
		if t.n < len(t.head) {
			t.n += copy(t.head[t.n:], part)
			head := t.head[:t.n]
			t.done = t.done || string(head) == "data: [DONE]" || bytes.HasPrefix(head, []byte("data:[DONE]"))
		}
		if ended {
			t.n = 0
		}
	}
}

// lineEnd takes one line as the SDKs' decoders do: a blank one ends the
// event, and the lines of its data are joined.
func (t *StreamTail) lineEnd(line []byte) {
	if len(line) == 0 {
		switch {
		case t.seen || t.big:
		case len(t.data) > 0:
			t.seen = CutByPage(t.data)
		case t.stray:
			t.seen = !t.void
		default:
			t.void = true
		}
		if t.seen && t.page == nil {
			t.page = append([]byte{}, t.data...)
		}
		t.data, t.stray, t.big = t.data[:0], false, false
		return
	}
	name, value, _ := bytes.Cut(line, []byte{':'})
	if string(name) != "data" {
		i := pageAt(line, 0)
		t.stray = t.stray || i >= 0 && !bytes.Contains(line[:i], []byte{'"'}) // behind a quote it is the model's text
		return
	}
	value = bytes.TrimPrefix(value, []byte{' '})
	if len(t.data)+len(value) >= maxWatched {
		t.big = true
		return
	}
	t.data = append(append(t.data, value...), '\n')
}

func (t *StreamTail) Close() error { return t.body.Close() }

// CutByPage reports whether data, an event's, is the start of a JSON object,
// or nothing, that goes on with an HTML page: a proxy's error page came in
// the middle of the event. Data that ends with a brace is an event that
// arrived whole, malformed, whatever is in its text; and a page right at the
// start of a string value may be the model's own text. In doubt it is not
// cut: a request that is sent again is paid again.
// Nor is it cut when all of the event that ends the answer is ahead of the
// page.
// An event over maxWatched is not judged.
func CutByPage(data []byte) bool {
	data = bytes.TrimSpace(data)
	if len(data) > maxWatched || bytes.HasSuffix(data, []byte{'}'}) {
		return false
	}
	syntax, ok := errors.AsType[*json.SyntaxError](json.Unmarshal(data, new(any)))
	if !ok || endsAnswer(data) {
		return false // whole
	}
	bad := min(int(syntax.Offset), len(data)) // the byte behind the one that is wrong, or the end
	next := 0                                 // the first quote or backslash behind i, kept from one page to the next: the text may be full of them
	for i := pageAt(data, 0); i >= 0 && i <= bad; i = pageAt(data, i+1) {
		before := bytes.TrimSpace(data[:i])
		if value, ok := bytes.CutSuffix(before, []byte{'"'}); ok && bytes.HasSuffix(bytes.TrimSpace(value), []byte{':'}) {
			return false
		}
		for next < bad && (next <= i || data[next] != '"' && data[next] != '\\') {
			next++
		}
		// The string's closing quote, not a page's attribute, or JSON's
		// escape: the page is in the model's text.
		text := next < bad && (data[next] == '\\' || data[next-1] != '=')
		if len(before) == 0 || before[0] == '{' && !text {
			return true
		}
	}
	return false
}

// endsAnswer reports whether data starts with whole JSON objects one of which
// ends an answer: with a finish reason of OpenAI's, Anthropic's or Gemini's,
// with Gemini's block reason, or as Anthropic's last event.
func endsAnswer(data []byte) bool {
	for dec := json.NewDecoder(bytes.NewReader(data)); ; {
		var event struct {
			Type    any
			Choices []struct {
				Reason any `json:"finish_reason"`
			}
			Delta struct {
				Reason any `json:"stop_reason"`
			}
			Candidates []struct {
				Reason any `json:"finishReason"`
			}
			PromptFeedback struct {
				Reason any `json:"blockReason"`
			}
		}
		err := dec.Decode(&event)
		if _, odd := errors.AsType[*json.UnmarshalTypeError](err); err != nil && !odd {
			return false // the page, or an object it cut
		}
		reasons := []any{event.Delta.Reason, event.PromptFeedback.Reason}
		for _, c := range event.Choices {
			reasons = append(reasons, c.Reason)
		}
		for _, c := range event.Candidates {
			reasons = append(reasons, c.Reason)
		}
		if event.Type == "message_stop" || slices.ContainsFunc(reasons, func(r any) bool { return r != nil && r != "" }) {
			return true
		}
	}
}

// pageAt is where a page starts in b, at from or behind it; -1 if none does.
func pageAt(b []byte, from int) int {
	for i := from; ; i++ {
		n := bytes.IndexByte(b[min(i, len(b)):], '<')
		if n < 0 {
			return -1
		}
		i += n
		for _, start := range []string{"<html", "<!doctype html"} {
			if len(b)-i >= len(start) && strings.EqualFold(string(b[i:i+len(start)]), start) {
				return i
			}
		}
	}
}
