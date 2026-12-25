package adapterkit

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// TestStreamTail: what the tail says does not depend on how the body's
// bytes come, and a second body starts afresh. failed is the data of the
// event the SDK's error is about.
func TestStreamTail(t *testing.T) {
	const page = "data: {\"a\":<html>\r\n</html>\r\n\r\n"
	for body, want := range map[string]struct {
		done, cut bool
		failed    string
	}{
		"":                                    {},
		"data: {\"a\":1}\n\ndata: [DONE]\n\n": {done: true},
		"data:[DONE] \r\n":                    {done: true},
		": x\rdata: [DONE]\r\r":               {done: true},
		"data: [DONE]":                        {done: true},
		"data: {\"a\":\"data: [DONE]\"}\n":    {},
		page:                                  {cut: true, failed: "{\"a\":<html>\n"},
		"data: {}\n\n" + page + "data: {\n\n": {cut: true, failed: "{\"a\":<html>\n"},
		"data: {\"a\":[}\n\n" + page:          {failed: "{\"a\":[}\n"},
		"data: {\"a\":\ndata: \"b<html>\n\n":  {cut: true, failed: "{\"a\":\n\"b<html>\n"},
		"event: x\n<!DocType HTML>\n\n":       {cut: true, failed: ""},
		"ata: {\"a\":\"b <html>\"}\n\n":       {failed: ""},
		"event: x\n\nevent: x\n<html>\n\n":    {failed: ""},
		"event: x\n\n":                        {failed: ""},
		"data: {\"a\":\n\n: ping\nid: 7\n\n":  {failed: "{\"a\":\n"},
		"data: {\"a\":[}\nevent: <html>\n\n":  {failed: "{\"a\":[}\n"},
		"data: {\"a\":[}" + strings.Repeat(" ", maxWatched) + "\n\n" + page: {cut: true, failed: "{\"a\":<html>\n"},
		"data: {\"a" + strings.Repeat(" ", maxWatched) + "<html>\n\n":       {failed: "{\"a" + strings.Repeat(" ", maxWatched) + "<html>\n"},
	} {
		err := json.Unmarshal([]byte(want.failed), new(any))
		for _, r := range []io.Reader{strings.NewReader(body), iotest.OneByteReader(strings.NewReader(body)), iotest.HalfReader(strings.NewReader(body))} {
			var tail StreamTail
			_, _ = io.ReadAll(tail.Watch(io.NopCloser(strings.NewReader("data: [DONE]\ndata: {<html>\n\n"))))
			got, rerr := io.ReadAll(tail.Watch(io.NopCloser(r)))
			if rerr != nil || string(got) != body {
				t.Fatalf("read %q (%v), want %q", got, rerr, body)
			}
			if tail.Done() != want.done || errors.Is(tail.Err("x", err), io.ErrUnexpectedEOF) != want.cut {
				t.Errorf("%.99q: done %v, %v; want done %v, cut %v", body, tail.Done(), tail.Err("x", err), want.done, want.cut)
			}
			if other := errors.New("other"); tail.Err("x", other) != other {
				t.Errorf("%.99q: an error about no JSON was changed", body)
			}
		}
	}
}

// TestCutByPage: a page in the middle of an event, told from a malformed
// event that has a page's words in its text.
func TestCutByPage(t *testing.T) {
	for data, want := range map[string]bool{
		"<html>\r\n<body>": true, `{"a<HTML>`: true, `{"a":"b <!doctype html>`: true, `{"a":"b <html lang="en">`: true,
		`{"a":[1,<html>`: true, `{"a":1}<html>`: true, "{\"a\":\"b <html>\n</html>\n": true, `{"a":"an \"<html> x","b":"c<html>`: true,
		"": false, `{"a":nope`: false, `{"a":"b <html> c",nope`: false, `{"a":"b <html>\" c","d":x`: false, `{"a":"b <html>` + "\n" + `c"}`: false,
		`{"a":"<html>`: false, `{"a": "<!doctype html><html>`: false, `{"a":x <html>`: false, `nope <html>`: false, `[1,<html>`: false,
		`{"a":"b <html lang=\"en\"> x<h1>` + "\n": false, `{"a":"b <!doctype html>\n x` + "\n": false, `{"a":"b <html lang=\"en\"> x<html>` + "\n": true,
		`{"a":"<html"}`: false, `{"a":"b <htm`: false, `{"a":"b`: false,
	} {
		if got := CutByPage([]byte(data)); got != want {
			t.Errorf("%q: %v, want %v", data, got, want)
		}
	}
}

// TestCutByPageGrowth: the time to judge an event grows with its size, not
// with its square, whatever it repeats: 16 events of 4 KiB take about as long
// as one of 64 KiB, not a 16th of it. The two are as long and take turns at
// being first, so that a busy machine interrupts both alike, and their sums
// are compared for as long as they are apart, up to a second.
func TestCutByPageGrowth(t *testing.T) {
	const small, large, limit = 4 << 10, 64 << 10, 6
	for name, c := range map[string]struct{ start, again, end string }{
		"pages in a text":       {`{"a":"x`, "<html>", `",nope`},
		"pages in many texts":   {`{"a":"x`, `<html>","b":"x`, `",nope`},
		"pages, spaces between": {`{"a":"x`, "   <html>", `",nope`},
		"pages behind a list":   {`[`, `"<html>",`, `nope`},
		"starts of a page":      {`{"a":"x`, "<", `",nope`},
		"whole objects":         {``, `{"a":1}`, `nope`},
		"objects, odd reasons":  {``, `{"choices":7}`, `nope`},
		"one long text":         {`{"a":"`, `x`, `",nope`},
		"many choices":          {`{"choices":[{}`, `,{}`, `]}<html>`},
		"nested":                {``, `{"a":`, `nope`},
	} {
		event := func(size int) []byte {
			return []byte(c.start + strings.Repeat(c.again, (size-len(c.start)-len(c.end))/len(c.again)) + c.end)
		}
		took := func(data []byte, times int) time.Duration {
			begin := time.Now()
			for range times {
				CutByPage(data)
			}
			return time.Since(begin)
		}
		short, long := event(small), event(large)
		var many, one time.Duration
		for round := 0; round == 0 || one >= limit*many && many+one < time.Second; round++ {
			if round%2 == 0 {
				many += took(short, large/small)
				one += took(long, 1)
			} else {
				one += took(long, 1)
				many += took(short, large/small)
			}
		}
		t.Logf("%s: %v, %v", name, many, one)
		if one >= limit*many {
			t.Errorf("%s: 16 events of 4 KiB took %v, one of 64 KiB %v", name, many, one)
		}
	}
	if big := `{"a` + strings.Repeat(" ", maxWatched) + "<html>"; CutByPage([]byte(big)) {
		t.Error("an event over the bound was judged")
	}
}
