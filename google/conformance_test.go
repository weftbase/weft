package google_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest/conformance"
	"github.com/weftbase/weft/google"
	"google.golang.org/genai"
)

// fixtureFile maps each conformance case to its recorded SSE file;
// cases that share behaviour share a recording.
func fixtureFile(name string) string {
	switch name {
	case "usage_nonzero":
		return "tool_roundtrip_struct.sse"
	case "never_contract_violation":
		return "text_only.sse"
	default:
		return name + ".sse"
	}
}

const stallChunk = `data: {"candidates":[{"content":{"role":"model","parts":[{"text":"one"}]}}]}` + "\n\n"

// finishChunk is the last chunk of an answer: Gemini names the finish
// reason there.
const finishChunk = `data: {"candidates":[{"content":{"role":"model","parts":[]},"finishReason":"STOP"}]}` + "\n\n"

// newModel wires each case to its fixture. Every case but kill_switch
// drives its fixture through an injected SDK client — a test double, so
// the suite runs under WEFT_MODEL_REQUESTS=deny — while kill_switch
// keeps a self-built client: it is the one case that must prove the
// switch fires before I/O.
func newModel(t *testing.T, name string) core.Model {
	t.Helper()
	at := func(srv *httptest.Server, opts ...google.Option) core.Model {
		c, err := genai.NewClient(context.Background(), &genai.ClientConfig{
			APIKey:      "test",
			HTTPOptions: genai.HTTPOptions{BaseURL: srv.URL},
		})
		if err != nil {
			t.Fatalf("genai.NewClient: %v", err)
		}
		return google.Model("m", append([]google.Option{google.Client(c)}, opts...)...)
	}
	switch name {
	case "kill_switch":
		// Any request reaching the server fails the test: the switch
		// must be honoured before I/O, not after.
		return google.Model("m", google.BaseURL(conformance.NoRequestServer(t).URL), google.APIKey("test"))
	case "cancel_mid_stream":
		return at(conformance.StallServer(t, stallChunk))
	case "idle_timeout":
		return at(conformance.StallServer(t, stallChunk), google.IdleTimeout(200*time.Millisecond))
	case "idle_timeout_before_headers":
		return at(conformance.SilentServer(t), google.IdleTimeout(200*time.Millisecond))
	case "empty_stream":
		return at(conformance.EmptyStreamServer(t))
	case "provider_error":
		return at(conformance.ErrorServer(t, 429, http.Header{"Retry-After": {"7"}},
			`{"error":{"code":429,"message":"slow down","status":"RESOURCE_EXHAUSTED"}}`))
	case "slow_stream":
		// Drips every 40ms for 160ms under a 120ms idle timeout: the
		// total exceeds the timeout, each gap does not.
		return at(conformance.SlowServer(t, stallChunk, finishChunk, 40*time.Millisecond, 4), google.IdleTimeout(120*time.Millisecond))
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

// The adapter's offline conformance run. Sequential is off:
// Gemini has no parallel-tool-calls switch — a documented gap in
// ADR 0013, declared rather than silently skipped. Tool choice (ANY /
// allowedFunctionNames / NONE) is a different knob and is forwarded.
func TestConformance(t *testing.T) {
	conformance.Run(t, conformance.Caps{
		Reasoning:  true,
		Files:      true,
		ToolChoice: true,
		Usage:      true,
		// ErrorHeaders stays false: genai's APIError carries the status
		// code and message only, never the response headers, so
		// mw.RetryAfter has nothing to read on a Gemini 429 and mw.Retry
		// backs off instead — a declared gap.
		Wire: true,
	}, newModel)
}

// readWire reads a generateContent request body into the suite's
// neutral form: "model" is the assistant, functionResponse parts travel
// in user contents; thought and file parts are left out.
func readWire(body string) (conformance.WireRequest, error) {
	type part struct {
		Text         *string `json:"text"`
		Thought      bool    `json:"thought"`
		FunctionCall *struct {
			ID string `json:"id"`
		} `json:"functionCall"`
		FunctionResponse *struct {
			ID       string          `json:"id"`
			Response json.RawMessage `json:"response"`
		} `json:"functionResponse"`
	}
	var req struct {
		Contents []struct {
			Role  string `json:"role"`
			Parts []part `json:"parts"`
		} `json:"contents"`
		SystemInstruction *struct {
			Parts []part `json:"parts"`
		} `json:"systemInstruction"`
	}
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		return conformance.WireRequest{}, err
	}
	var out conformance.WireRequest
	if si := req.SystemInstruction; si != nil {
		for _, p := range si.Parts {
			if p.Text != nil {
				out.System += *p.Text
			}
		}
	}
	for _, c := range req.Contents {
		wm := conformance.WireMessage{Role: c.Role}
		if c.Role == "model" {
			wm.Role = "assistant"
		}
		for _, p := range c.Parts {
			switch {
			case p.FunctionCall != nil:
				wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireCall, ID: p.FunctionCall.ID})
			case p.FunctionResponse != nil:
				wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireResult, ID: p.FunctionResponse.ID, Text: string(p.FunctionResponse.Response)})
			case p.Thought:
			case p.Text != nil:
				wm.Parts = append(wm.Parts, conformance.WirePart{Kind: conformance.WireText, Text: *p.Text})
			}
		}
		out.Messages = append(out.Messages, wm)
	}
	return out, nil
}
