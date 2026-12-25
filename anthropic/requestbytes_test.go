package anthropic

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/weftbase/weft/core"
)

// bodies keeps every request's body and answers with an empty stream's.
type bodiesSeen struct {
	mu   sync.Mutex
	seen [][]byte
}

func (c *bodiesSeen) RoundTrip(r *http.Request) (*http.Response, error) {
	b, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seen = append(c.seen, b)
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(answer(1))), Request: r}, nil
}

// TestRequestBytes pins the request of a conversation with 20 tools, byte
// for byte (changed bytes end the provider's prompt caching): the golden is
// 0.29.0's (which wrote the two extra keywords of the foreign tool's schema
// in either order). The second request of a Model, and requests in parallel, are the
// first one's equal; one with other tools between them changes nothing.
func TestRequestBytes(t *testing.T) {
	c := &bodiesSeen{}
	client := anthropic.NewClient(option.WithBaseURL("http://local"), option.WithAPIKey("test"), option.WithHTTPClient(&http.Client{Transport: c}))
	m := Model("m", Client(&client))
	send := func(req core.ModelRequest) {
		for _, err := range m.Stream(context.Background(), req) {
			if err != nil {
				t.Error(err)
			}
		}
	}
	req := benchRequest(2)
	raw, err := core.ParseSchema([]byte(`{"type":"object","$defs":{"z":{"enum":["b","<a>",1.50]}},"properties":{"b":{"$ref":"#/$defs/z"},"a":{"type":"string","format":"date"}},"required":["b"],"additionalProperties":false}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Tools = append(req.Tools, &core.ToolDef{Name: "foreign", InputSchema: raw}, &core.ToolDef{Name: "bare", Description: "Takes nothing."})
	send(req)
	other := req
	other.Tools = req.Tools[19:20]
	send(other)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { send(req) })
	}
	wg.Wait()
	golden := filepath.Join("testdata", "request.golden.json")
	if os.Getenv("WEFT_UPDATE_REQUEST_GOLDEN") != "" {
		if err := os.WriteFile(golden, c.seen[0], 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	for i, got := range c.seen {
		if i != 1 && !bytes.Equal(got, want) {
			t.Fatalf("request %d is not the golden's:\n%s", i, got)
		}
	}
}

// TestExtraKeywordBytes: keywords with characters JSON encoders escape are
// written as 0.29.0 wrote them, which had one of the six orders by chance.
// One with an HTML character in its name is left to the SDK, order and all.
func TestExtraKeywordBytes(t *testing.T) {
	raw, err := core.ParseSchema([]byte(`{"type":"object","x-a":"<b>","é":1.50,"$id":["&"]}`))
	if err != nil {
		t.Fatal(err)
	}
	const want = `"input_schema":{"type":"object","$id":["\u0026"],"x-a":"\u003cb\u003e","é":1.5}`
	c := &bodiesSeen{}
	client := anthropic.NewClient(option.WithBaseURL("http://local"), option.WithAPIKey("test"), option.WithHTTPClient(&http.Client{Transport: c}))
	for range 200 {
		for _, err := range Model("m", Client(&client)).Stream(context.Background(), core.ModelRequest{Messages: []core.Message{core.User("hi")}, Tools: []*core.ToolDef{{Name: "t", InputSchema: raw}}}) {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	n := 0
	for _, b := range c.seen {
		if bytes.Contains(b, []byte(want)) {
			n++
		}
	}
	if n != len(c.seen) {
		t.Errorf("%d of %d requests have\n%s\nthe first is\n%s", n, len(c.seen), want, c.seen[0])
	}
	odd, err := core.ParseSchema([]byte(`{"type":"object","x-<a>&":1,"b":2}`))
	if err != nil {
		t.Fatal(err)
	}
	c.seen = nil
	for _, err := range Model("m", Client(&client)).Stream(context.Background(), core.ModelRequest{Messages: []core.Message{core.User("hi")}, Tools: []*core.ToolDef{{Name: "t", InputSchema: odd}}}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Contains(c.seen[0], []byte(`"x-<a>&":1`)) {
		t.Errorf("sent %s", c.seen[0])
	}
}
