package anthropic_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	antsdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/weftbase/weft/anthropic"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest/conformance"
)

// fixtureFile maps each conformance case to its recorded SSE file;
// cases that share behaviour share a recording.
func fixtureFile(name string) string {
	switch name {
	case "usage_nonzero", "tool_args_delta":
		return "tool_roundtrip_struct.sse"
	case "never_contract_violation":
		return "text_only.sse"
	default:
		return name + ".sse"
	}
}

const stallChunk = `event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"one"}}

`

// newModel wires each case to its fixture. Every case but kill_switch
// drives its fixture through an injected SDK client — a test double, so
// the suite runs under WEFT_MODEL_REQUESTS=deny — while kill_switch
// keeps a self-built client: it is the one case that must prove the
// switch fires before I/O.
func newModel(t *testing.T, name string) core.Model {
	t.Helper()
	at := func(srv *httptest.Server, opts ...anthropic.Option) core.Model {
		c := antsdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
		return anthropic.Model("m", append([]anthropic.Option{anthropic.Client(&c)}, opts...)...)
	}
	switch name {
	case "kill_switch":
		// Any request reaching the server fails the test: the switch
		// must be honoured before I/O, not after.
		return anthropic.Model("m", anthropic.BaseURL(conformance.NoRequestServer(t).URL), anthropic.APIKey("test"))
	case "cancel_mid_stream":
		return at(conformance.StallServer(t, stallChunk))
	case "idle_timeout":
		return at(conformance.StallServer(t, stallChunk), anthropic.IdleTimeout(200*time.Millisecond))
	case "idle_timeout_before_headers":
		return at(conformance.SilentServer(t), anthropic.IdleTimeout(200*time.Millisecond))
	case "empty_stream":
		return at(conformance.EmptyStreamServer(t))
	case "provider_error":
		// The SDK's own transport retries are off: the case wants the
		// one 429 back as the SDK's error type, retry-after header and
		// all, not two silent sleeps first.
		srv := conformance.ErrorServer(t, 429, http.Header{"Retry-After": {"7"}},
			`{"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}`)
		c := antsdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"), option.WithMaxRetries(0))
		return anthropic.Model("m", anthropic.Client(&c))
	case "slow_stream":
		done := `event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}

event: message_stop
data: {"type":"message_stop"}

`
		// Drips every 40ms for 160ms under a 120ms idle timeout: the
		// total exceeds the timeout, each gap does not.
		return at(conformance.SlowServer(t, stallChunk, done, 40*time.Millisecond, 4), anthropic.IdleTimeout(120*time.Millisecond))
	case "tool_choice_forcing":
		// The case asserts on the request bytes: a recording fixture,
		// wrapped so the suite can read the bodies back.
		srv, bodies := conformance.RecordingFixtureServer(t, filepath.Join("testdata", fixtureFile(name)))
		return conformance.RecordingModel{Model: at(srv), Bodies: bodies}
	}
	if strings.HasPrefix(name, "delivery_") {
		// The delivery rows check the request the adapter built: one
		// text answer recorded, the body read back, a golden per row.
		srv, bodies := conformance.RecordingFixtureServer(t, filepath.Join("testdata", "text_only.sse"))
		return conformance.WireModel{Model: at(srv), Bodies: bodies, Read: readWire, Golden: filepath.Join("testdata", "delivery")}
	}
	return at(conformance.FixtureServer(t, filepath.Join("testdata", fixtureFile(name))))
}

// The adapter's offline conformance run: reasoning
// round-trips with signatures, images and PDFs are accepted, the
// sequential hint maps to disable_parallel_tool_use, tool choice is
// forwarded, usage is reported.
func TestConformance(t *testing.T) {
	conformance.Run(t, conformance.Caps{
		Reasoning:     true,
		Files:         true,
		Sequential:    true,
		ToolArgDeltas: true,
		ToolChoice:    true,
		Usage:         true,
		ErrorHeaders:  true,
		Wire:          true,
	}, newModel)
}

// readWire reads a Messages request body into the suite's neutral form:
// tool_result blocks travel in user messages, so their message reads
// "user"; thinking and file blocks are left out.
func readWire(body string) (conformance.WireRequest, error) {
	var req struct {
		System []struct {
			Text string `json:"text"`
		} `json:"system"`
		Messages []struct {
			Role    string `json:"role"`
			Content []struct {
				Type      string          `json:"type"`
				Text      string          `json:"text"`
				ID        string          `json:"id"`
				ToolUseID string          `json:"tool_use_id"`
				Content   json.RawMessage `json:"content"`
			} `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return conformance.WireRequest{}, err
	}
	var out conformance.WireRequest
	for _, s := range req.System {
		out.System += s.Text
	}
	for _, m := range req.Messages {
		wm := conformance.WireMessage{Role: m.Role}
		for _, b := range m.Content {
			switch b.Type {
			case "text":
				wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireText, Text: b.Text})
			case "tool_use":
				wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireCall, ID: b.ID})
			case "tool_result":
				// content is a string or a list of text blocks.
				var text string
				if json.Unmarshal(b.Content, &text) != nil {
					var blocks []struct {
						Text string `json:"text"`
					}
					if err := json.Unmarshal(b.Content, &blocks); err != nil {
						return out, err
					}
					for _, x := range blocks {
						text += x.Text
					}
				}
				wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireResult, ID: b.ToolUseID, Text: text})
			}
		}
		out.Messages = append(out.Messages, wm)
	}
	return out, nil
}
