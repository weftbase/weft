package openai_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	openaisdk "github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest/conformance"
	"github.com/weftbase/weft/openai"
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

const stallChunk = `data: {"id":"c1","object":"chat.completion.chunk","created":1700000000,"model":"m","choices":[{"index":0,"delta":{"content":"one"},"finish_reason":null}]}` + "\n\n"

// newModel wires each case to its fixture: FixtureServer for recorded
// exchanges, StallServer for the never-finishing stream, and the
// token-limit option only for max_tokens. Every case but kill_switch
// drives its fixture through an injected SDK client — a test double, so
// the suite runs under WEFT_MODEL_REQUESTS=deny — while kill_switch
// keeps a self-built client: it is the one case that must prove the
// switch fires before I/O.
func newModel(t *testing.T, name string) core.Model {
	t.Helper()
	at := func(srv *httptest.Server, opts ...openai.Option) core.Model {
		c := openaisdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
		return openai.Model("m", append([]openai.Option{openai.Client(&c)}, opts...)...)
	}
	switch name {
	case "kill_switch":
		// Any request reaching the server fails the test: the switch
		// must be honoured before I/O, not after.
		return openai.Model("m", openai.BaseURL(conformance.NoRequestServer(t).URL), openai.APIKey("test"))
	case "cancel_mid_stream":
		return at(conformance.StallServer(t, stallChunk))
	case "idle_timeout":
		return at(conformance.StallServer(t, stallChunk), openai.IdleTimeout(200*time.Millisecond))
	case "idle_timeout_before_headers":
		return at(conformance.SilentServer(t), openai.IdleTimeout(200*time.Millisecond))
	case "empty_stream":
		return at(conformance.EmptyStreamServer(t))
	case "provider_error":
		// The SDK's own transport retries are off: the case wants the
		// one 429 back as the SDK's error type, retry-after header and
		// all, not two silent sleeps first.
		srv := conformance.ErrorServer(t, 429, http.Header{"Retry-After": {"7"}},
			`{"error":{"message":"slow down","type":"rate_limit_error","param":null,"code":"rate_limit_exceeded"}}`)
		c := openaisdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"), option.WithMaxRetries(0))
		return openai.Model("m", openai.Client(&c))
	case "slow_stream":
		done := `data: {"id":"c1","object":"chat.completion.chunk","created":1700000000,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: [DONE]

`
		// Drips every 40ms for 160ms under a 120ms idle timeout: the
		// total exceeds the timeout, each gap does not.
		return at(conformance.SlowServer(t, stallChunk, done, 40*time.Millisecond, 4), openai.IdleTimeout(120*time.Millisecond))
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

// The adapter's offline conformance run. Reasoning is off:
// reasoning_content is a compatible-server extension, not an OpenAI
// field — a compatible-server user can turn the cap on.
func TestConformance(t *testing.T) {
	conformance.Run(t, conformance.Caps{Files: true, Sequential: true, ToolArgDeltas: true, ToolChoice: true, Usage: true, ErrorHeaders: true, Wire: true}, newModel)
}

// readWire reads a Chat Completions request body into the suite's
// neutral form: the system message is the system text, each tool
// message one result; image parts are left out.
func readWire(body string) (conformance.WireRequest, error) {
	var req struct {
		Messages []struct {
			Role       string          `json:"role"`
			Content    json.RawMessage `json:"content"`
			ToolCallID string          `json:"tool_call_id"`
			ToolCalls  []struct {
				ID string `json:"id"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return conformance.WireRequest{}, err
	}
	var out conformance.WireRequest
	for _, m := range req.Messages {
		// content is absent, a string, or a list of typed parts.
		var texts []string
		var text string
		switch {
		case len(m.Content) == 0 || string(m.Content) == "null":
		case json.Unmarshal(m.Content, &text) == nil:
			texts = append(texts, text)
		default:
			var parts []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			}
			if err := json.Unmarshal(m.Content, &parts); err != nil {
				return out, err
			}
			for _, p := range parts {
				if p.Type == "text" {
					texts = append(texts, p.Text)
				}
			}
		}
		if m.Role == "system" {
			out.System += strings.Join(texts, "")
			continue
		}
		wm := conformance.WireMessage{Role: m.Role}
		if m.Role == "tool" {
			wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireResult, ID: m.ToolCallID, Text: strings.Join(texts, "")})
			out.Messages = append(out.Messages, wm)
			continue
		}
		for _, t := range texts {
			wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireText, Text: t})
		}
		for _, c := range m.ToolCalls {
			wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireCall, ID: c.ID})
		}
		out.Messages = append(out.Messages, wm)
	}
	return out, nil
}
