package openai

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"

	"github.com/openai/openai-go/option"
	"github.com/openai/openai-go/shared"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
)

// ThinkingDialect selects how weft's ThinkingConfig reaches an
// OpenAI-compatible server: the official API takes reasoning_effort,
// while gateways such as z.ai and Moonshot take a thinking object the
// SDK's typed params have no field for. DialectAuto (the default)
// detects from the base URL; the explicit dialects override detection.
type ThinkingDialect int

const (
	DialectAuto ThinkingDialect = iota
	// DialectEffort sends reasoning_effort ("low"|"medium"|"high") —
	// the official Chat Completions knob.
	DialectEffort
	// DialectObject injects thinking:{"type":"enabled"|"disabled"}
	// into the request body — the z.ai and Moonshot shape. It also
	// sends an assistant message's reasoning back as reasoning_content,
	// which those servers and DeepSeek ask for: pin it for a gateway in
	// front of one of them.
	DialectObject
	// DialectNone never sends thinking parameters or earlier reasoning,
	// for strict compatible servers that reject unknown fields.
	DialectNone
)

// Dialect pins the thinking wire form instead of detecting it from the
// base URL. It matters for custom gateways behind hosts the adapter
// does not recognize, and for a client of your own (Client): the adapter
// cannot read its base URL, so for Kimi, GLM or DeepSeek pin
// DialectObject with it.
func Dialect(d ThinkingDialect) Option {
	return optionFunc(func(c *config) { c.dialect = d })
}

// objectHosts take the thinking object: GLM (z.ai, bigmodel.cn) and Kimi
// on the Moonshot platform. effortHosts ask for reasoning back as they do,
// but take reasoning_effort: DeepSeek and Kimi Code
// (kimi.com/code/docs/en/kimi-code/models.html, read 2026-12-23).
var (
	objectHosts = []string{".z.ai", ".bigmodel.cn", ".moonshot.ai", ".moonshot.cn"}
	effortHosts = []string{".deepseek.com", ".kimi.com", ".kimi.ai"}
)

// maxTokensHosts document the output limit as max_tokens only: GLM (z.ai,
// bigmodel.cn) and DeepSeek. OpenAI and Kimi deprecate that name for
// max_completion_tokens, which every other server gets (docs of all read
// 2026-12-24).
var maxTokensHosts = []string{".z.ai", ".bigmodel.cn", ".deepseek.com"}

// resolveDialect maps DialectAuto onto a concrete dialect from the
// endpoint host: the known gateway hosts (objectHosts) send the thinking
// object; everything else — api.openai.com and unrecognized hosts
// alike — sends reasoning_effort, the OpenAI-compatible contract's own param. An endpoint supplied via
// Client cannot be inspected; DialectAuto still consults
// $OPENAI_BASE_URL there (unset means the SDK default endpoint, i.e.
// effort) — Dialect is the override when the guess misses.
func resolveDialect(d ThinkingDialect, baseURL string) ThinkingDialect {
	if d != DialectAuto {
		return d
	}
	if hostIn(baseURL, objectHosts...) {
		return DialectObject
	}
	return DialectEffort
}

// sendsReasoningBack reports whether an assistant message's reasoning
// goes back to the server: to the hosts that document reasoning_content
// as an input (GLM, Kimi and DeepSeek; the last two answer 400 to a tool
// conversation without it), and wherever the caller pinned those
// servers' dialect.
func sendsReasoningBack(d ThinkingDialect, baseURL string) bool {
	return d != DialectNone && (resolveDialect(d, baseURL) == DialectObject ||
		hostIn(baseURL, objectHosts...) || hostIn(baseURL, effortHosts...))
}

// hostIn reports whether the endpoint's host (baseURL's, else
// $OPENAI_BASE_URL's) ends in one of the suffixes.
func hostIn(baseURL string, suffixes ...string) bool {
	u := baseURL
	if u == "" {
		u = os.Getenv("OPENAI_BASE_URL")
	}
	host := u
	if parsed, err := url.Parse(u); err == nil && parsed.Host != "" {
		host = parsed.Hostname()
	}
	host = strings.ToLower(host)
	return slices.ContainsFunc(suffixes, func(s string) bool { return strings.HasSuffix(host, s) })
}

// reasoningEffort maps the level to Chat Completions' effort strings.
// ThinkOff maps to nothing — the API has no off switch, so the provider
// default stands (a documented gap, not a silent guess); a Budget has
// no effort equivalent and is likewise dropped.
func reasoningEffort(t core.ThinkingConfig) shared.ReasoningEffort {
	switch t.Level {
	case core.ThinkLow:
		return shared.ReasoningEffortLow
	case core.ThinkMedium:
		return shared.ReasoningEffortMedium
	case core.ThinkHigh:
		return shared.ReasoningEffortHigh
	default:
		return ""
	}
}

// thinkingObj is the gateway wire shape: nil when nothing should be
// sent. A Budget has no representation here yet — Kimi k3's advertised
// think_efforts low/high/max is the future knob.
func thinkingObj(t core.ThinkingConfig) map[string]any {
	switch t.Level {
	case core.ThinkOff:
		return map[string]any{"type": "disabled"}
	case core.ThinkLow, core.ThinkMedium, core.ThinkHigh:
		return map[string]any{"type": "enabled"}
	default:
		return nil
	}
}

// injectThinking returns a request middleware that adds the thinking
// object to the JSON body. This is the §5.14 escape hatch for gateways
// whose param the SDK's typed request cannot carry: the body is
// rewritten in the open, never absorbed into a fake SDK field.
func injectThinking(thinking map[string]any) option.Middleware {
	return func(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		b, err := adapterkit.MergeBody(body, map[string]any{"thinking": thinking})
		if err != nil {
			return nil, fmt.Errorf("openai adapter: thinking: %w", err)
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		r.ContentLength = int64(len(b))
		return next(r)
	}
}

// ThinkingWire names how a thinking level leaves this adapter — the
// request record's thinking.wire (docs/record-contract.md §4),
// read by the loop through the optional method convention (ADR 0013):
// "reasoning_effort" (the effort dialect), "thinking" (the gateway
// object the object dialect injects), or "none" when the level maps to
// nothing on this dialect (ThinkOff and a Budget under effort, every
// level under DialectNone). A field name, never a value.
func (m *model) ThinkingWire(t core.ThinkingConfig) string {
	switch {
	case m.dialect == DialectEffort && reasoningEffort(t) != "":
		return "reasoning_effort"
	case m.dialect == DialectObject && thinkingObj(t) != nil:
		return "thinking"
	}
	return "none"
}
