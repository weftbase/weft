package anthropic

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
)

// boundServer plays a Claude model that ties each thinking block to the
// system prompt before it: the signature is the system text it was made
// under. A block under another system text is the documented 400, unless
// the request asks to drop such blocks (platform.claude.com,
// preserved-thinking/prefix-checks, read 2026-12-23).
type boundServer struct {
	*httptest.Server
	// noSetting refuses the drop setting, as a proxy that strips the
	// beta header makes the API do.
	noSetting bool
	refusal   string // the 400's message, "" for the prefix check's
	// settingRefusal is the 400 to the drop setting, "" for the one a
	// stripped header gets; bareRefusal is the 400 to a request without
	// thinking, "" for none.
	settingRefusal string
	bareRefusal    string
	// bareFault answers a request without thinking, for a fault that passes.
	bareFault http.HandlerFunc
	mu        sync.Mutex
	bodies    []map[string]any
	betas     []string
}

func newBoundServer(t *testing.T) *boundServer {
	t.Helper()
	s := &boundServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		s.mu.Lock()
		s.bodies = append(s.bodies, body)
		// The first line only, as Google Cloud reads it.
		beta := r.Header.Get("Anthropic-Beta")
		s.betas = append(s.betas, beta)
		s.mu.Unlock()
		refuse := func(msg string) {
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Should-Retry", "false")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = fmt.Fprintf(w, `{"type":"error","error":{"type":"invalid_request_error","message":%q}}`, msg)
		}
		thinking, _ := body["thinking"].(map[string]any)
		binding, _ := thinking["block_binding"].(map[string]any)
		if binding != nil && (s.noSetting || thinking["type"] != "adaptive" || !strings.Contains(beta, "thinking-binding-controls-2026-08-01")) {
			msg := s.settingRefusal
			if msg == "" {
				msg = "thinking.adaptive.block_binding: Extra inputs are not permitted"
			}
			refuse(msg)
			return
		}
		system := ""
		if blocks, _ := body["system"].([]any); len(blocks) > 0 {
			system, _ = blocks[0].(map[string]any)["text"].(string)
		}
		if binding["prefix_mismatch_behavior"] != "drop_block" {
			for _, sig := range signatures(body) {
				if sig != system {
					msg := s.refusal
					if msg == "" {
						msg = "messages.1.content.0: Invalid `signature` in `thinking` block. The block is bound to a different conversation."
					}
					refuse(msg)
					return
				}
			}
		}
		if s.bareFault != nil && len(signatures(body)) == 0 {
			s.bareFault(w, r)
			return
		}
		if s.bareRefusal != "" && len(signatures(body)) == 0 {
			refuse(s.bareRefusal)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, sseMessageStart+
			"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n"+
			"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n"+
			"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n"+
			"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	t.Cleanup(s.Close)
	return s
}

// signatures lists the signatures of the request's thinking blocks.
func signatures(body map[string]any) []string {
	var out []string
	msgs, _ := body["messages"].([]any)
	for _, m := range msgs {
		blocks, _ := m.(map[string]any)["content"].([]any)
		for _, b := range blocks {
			if b := b.(map[string]any); b["type"] == "thinking" {
				out = append(out, b["signature"].(string))
			}
		}
	}
	return out
}

func (s *boundServer) model(opts ...Option) core.Model {
	c := testClient(s.Server)
	return Model("claude-opus-5-6", append([]Option{Client(&c)}, opts...)...)
}

// history is a conversation with one thinking block made under each of
// the systems, asked again under system.
func history(system string, madeUnder ...string) core.ModelRequest {
	req := core.ModelRequest{System: system, Messages: []core.Message{core.User("q")}}
	for _, sig := range madeUnder {
		req.Messages = append(req.Messages,
			core.Message{Role: core.RoleAssistant, Content: []core.Part{
				core.ReasoningPart{Text: "hm", Signature: sig, Provider: "anthropic"},
				core.TextPart{Text: "a"},
			}},
			core.User("q"))
	}
	return req
}

// A conversation whose prompt changed goes on: the API is asked to drop
// the thinking it can no longer use. The Model learns it from the first
// refusal, so later calls are not refused first.
func TestThinkingUnderAnotherPromptIsDropped(t *testing.T) {
	s := newBoundServer(t)
	m := s.model()
	for range 2 {
		if _, err := collect(m, history("new", "old", "new")); err != nil {
			t.Fatal(err)
		}
	}
	if len(s.bodies) != 3 {
		t.Fatalf("%d requests for two calls, want 3: one refusal, then none", len(s.bodies))
	}
	if s.betas[0] != "" {
		t.Errorf("the first request already carries the beta %q", s.betas[0])
	}
	for _, body := range s.bodies[1:] {
		if got := signatures(body); !slices.Equal(got, []string{"old", "new"}) {
			t.Errorf("signatures = %q, want all of them: the API chooses what to drop", got)
		}
	}
}

// A conversation nobody changed sends its thinking and nothing else.
func TestThinkingUnderTheSamePromptIsSentPlain(t *testing.T) {
	s := newBoundServer(t)
	if _, err := collect(s.model(), history("same", "same")); err != nil {
		t.Fatal(err)
	}
	if len(s.bodies) != 1 || s.bodies[0]["thinking"] != nil || s.betas[0] != "" {
		t.Fatalf("requests %v, betas %q: want one plain request", s.bodies, s.betas)
	}
}

// Where the drop setting cannot be sent, the thinking is left out.
func TestThinkingIsLeftOutWhereTheSettingIsRefused(t *testing.T) {
	off := history("new", "old")
	off.Thinking = core.ThinkingConfig{Level: core.ThinkOff}
	for name, tc := range map[string]struct {
		req      core.ModelRequest
		opts     []Option
		setup    func(*boundServer)
		requests int
	}{
		"a proxy strips the header": {req: history("new", "old"), setup: func(s *boundServer) { s.noSetting = true }, requests: 3},
		"the platform does not take the beta": {req: history("new", "old"), setup: func(s *boundServer) {
			s.noSetting = true
			s.settingRefusal = "Unexpected value(s) `thinking-binding-controls-2026-08-01` for the `anthropic-beta` header. Please consult our documentation at platform.claude.com/docs or try again without the header."
		}, requests: 3},
		"thinking is off":         {req: off, requests: 2},
		"thinking is off by body": {req: history("new", "old"), opts: []Option{ExtraBody(map[string]any{"thinking": map[string]any{"type": "between_tools"}})}, requests: 2},
		"a block of the run is lost": {req: history("new", "old"), setup: func(s *boundServer) {
			s.refusal = "messages.1.content.0: `thinking` or `redacted_thinking` blocks in the latest assistant message cannot be modified."
		}, requests: 2},
	} {
		t.Run(name, func(t *testing.T) {
			s := newBoundServer(t)
			if tc.setup != nil {
				tc.setup(s)
			}
			if _, err := collect(s.model(tc.opts...), tc.req); err != nil {
				t.Fatal(err)
			}
			if len(s.bodies) != tc.requests {
				t.Errorf("%d requests, want %d", len(s.bodies), tc.requests)
			}
			last := s.bodies[len(s.bodies)-1]
			if got := signatures(last); len(got) != 0 {
				t.Errorf("the last request still has thinking %q", got)
			}
			if n := len(last["messages"].([]any)); n != 3 {
				t.Errorf("%d messages, want all 3", n)
			}
		})
	}
}

// A caller who chose the behaviour by ExtraBody gets the API's answer.
func TestThinkingMismatchIsAnErrorWhenTheCallerAsksForIt(t *testing.T) {
	s := newBoundServer(t)
	m := s.model(
		ExtraHeaders(http.Header{"Anthropic-Beta": {"thinking-binding-controls-2026-08-01"}}),
		ExtraBody(map[string]any{"thinking": map[string]any{"type": "adaptive", "block_binding": map[string]any{"prefix_mismatch_behavior": "error"}}}))
	_, err := collect(m, history("new", "old"))
	var apiErr *anthropic.Error
	if !errors.As(err, &apiErr) || len(s.bodies) != 1 {
		t.Fatalf("err = %v after %d requests, want the API's 400 after one", err, len(s.bodies))
	}
}

// The caller's own beta headers stay beside the adapter's.
func TestDroppingThinkingKeepsTheCallersBetas(t *testing.T) {
	s := newBoundServer(t)
	if _, err := collect(s.model(ExtraHeaders(http.Header{"Anthropic-Beta": {"mine-2026"}})), history("new", "old")); err != nil {
		t.Fatal(err)
	}
	if got := s.betas[len(s.betas)-1]; got != "mine-2026,thinking-binding-controls-2026-08-01" {
		t.Errorf("betas = %q, want both in one header line", got)
	}
}

// Amazon Bedrock's InvokeModel takes the betas from the body, one
// element for each: its SDK client moves the header's values there.
func TestDroppingThinkingGivesBedrockOneBetaPerElement(t *testing.T) {
	s := newBoundServer(t)
	var moved [][]string
	c := anthropic.NewClient(option.WithAPIKey("test"), option.WithBaseURL(s.URL), option.WithMaxRetries(0),
		option.WithMiddleware(func(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
			moved = append(moved, r.Header.Values("Anthropic-Beta"))
			return next(r)
		}))
	m := Model("m", Client(&c), ExtraHeaders(http.Header{"Anthropic-Beta": {"mine-2026"}}))
	if _, err := collect(m, history("new", "old")); err != nil {
		t.Fatal(err)
	}
	if got := moved[len(moved)-1]; !slices.Equal(got, []string{"mine-2026", "thinking-binding-controls-2026-08-01"}) {
		t.Errorf("betas = %q, want one element for each", got)
	}
}

// What a refusal taught is kept: a conversation that goes on is not
// refused again, and one that did not change keeps its thinking.
func TestRefusedThinkingIsRemembered(t *testing.T) {
	off := core.ThinkingConfig{Level: core.ThinkOff}
	for name, tc := range map[string]struct {
		thinking  core.ThinkingConfig
		noSetting bool
		requests  int // for five calls
		second    int // for another changed conversation
	}{
		"thinking is off":        {thinking: off, requests: 6, second: 2},
		"the setting is refused": {noSetting: true, requests: 7, second: 2},
	} {
		t.Run(name, func(t *testing.T) {
			s := newBoundServer(t)
			s.noSetting = tc.noSetting
			m := s.model()
			call := func(system string, madeUnder ...string) {
				t.Helper()
				req := history(system, madeUnder...)
				req.Thinking = tc.thinking
				if _, err := collect(m, req); err != nil {
					t.Fatal(err)
				}
			}
			for range 4 {
				call("new", "old")
			}
			call("new", "old", "new") // thinking made since is good
			if len(s.bodies) != tc.requests {
				t.Errorf("%d requests for five calls, want %d", len(s.bodies), tc.requests)
			}
			if got := signatures(s.bodies[len(s.bodies)-1]); !slices.Equal(got, []string{"new"}) {
				t.Errorf("signatures = %q, want the thinking made since the change", got)
			}
			n := len(s.bodies)
			call("same", "same")
			if got := signatures(s.bodies[n]); len(s.bodies) != n+1 || len(got) != 1 {
				t.Errorf("an unchanged conversation: %d requests, signatures %q; want one, with its thinking", len(s.bodies)-n, got)
			}
			n = len(s.bodies)
			call("newer", "same")
			if got := len(s.bodies) - n; got != tc.second {
				t.Errorf("%d requests for another changed conversation, want %d", got, tc.second)
			}
		})
	}
}

// When the request is refused without its thinking too, the error still
// says what the first refusal was.
func TestRefusalWithoutThinkingKeepsTheFirstOne(t *testing.T) {
	s := newBoundServer(t)
	s.noSetting, s.bareRefusal = true, "something else"
	_, err := collect(s.model(), history("new", "old"))
	if err == nil || !strings.Contains(err.Error(), "something else") || !strings.Contains(err.Error(), "bound to a different conversation") {
		t.Errorf("err = %v, want both refusals", err)
	}
}

// A passing fault of the request without thinking is retried: the refusal
// before it does not count.
func TestPassingFaultWithoutThinkingIsRetryable(t *testing.T) {
	for name, fault := range map[string]http.HandlerFunc{
		"overloaded": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(529)
			_, _ = fmt.Fprint(w, `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`)
		},
		"connection lost": func(w http.ResponseWriter, _ *http.Request) {
			c, _, _ := w.(http.Hijacker).Hijack()
			_ = c.Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newBoundServer(t)
			s.bareFault = fault
			req := history("new", "old")
			req.Thinking = core.ThinkingConfig{Level: core.ThinkOff}
			_, err := collect(s.model(), req)
			if !mw.Retryable(err) || !strings.Contains(err.Error(), "bound to a different conversation") {
				t.Errorf("err = %v, want a retryable one that names the refusal", err)
			}
		})
	}
}

// Going on without old thinking is a loss worth one line in the log: one
// per Model, with nothing of the conversation.
func TestDroppedThinkingIsLoggedOnce(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)
	s := newBoundServer(t)
	m := s.model()
	for _, system := range []string{"secret-a", "secret-b"} {
		if _, err := collect(m, history(system, "old")); err != nil {
			t.Fatal(err)
		}
	}
	if got := logs.String(); strings.Count(got, "level=WARN") != 1 || strings.Contains(got, "secret") || !strings.Contains(got, "claude-opus-5-6") {
		t.Errorf("log = %q, want one warning that names the model only", got)
	}
}

// A Model serves many runs at once.
func TestThinkingMemoryIsSafeForConcurrentCalls(t *testing.T) {
	s := newBoundServer(t)
	s.noSetting = true
	m := s.model()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for range 5 {
				if _, err := collect(m, history("new", fmt.Sprint("old", i))); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	// Each conversation: five calls, one refusal, and at most one try of
	// the setting.
	if n := len(s.bodies); n > 8*7 {
		t.Errorf("%d requests, want at most 56", n)
	}
}
