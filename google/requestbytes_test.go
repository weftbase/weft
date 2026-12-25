package google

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

	"github.com/weftbase/weft/core"
	"google.golang.org/genai"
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
// 0.29.0's. The second request of a Model, and requests in parallel, are the
// first one's equal; one with other tools between them changes nothing.
func TestRequestBytes(t *testing.T) {
	c := &bodiesSeen{}
	client, err := genai.NewClient(context.Background(), &genai.ClientConfig{APIKey: "test", Backend: genai.BackendGeminiAPI,
		HTTPClient: &http.Client{Transport: c}, HTTPOptions: genai.HTTPOptions{BaseURL: "http://local"}})
	if err != nil {
		t.Fatal(err)
	}
	m := Model("m", Client(client))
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
