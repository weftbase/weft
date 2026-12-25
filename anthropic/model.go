package anthropic

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
)

// Option configures the adapter at construction, the same functional
// style as the core: transport and provider options only. Request
// parameters — temperature, top_p, max tokens, stop sequences, thinking
// — are set in one place, on the agent or the run (weft.Params,
// weft.Thinking); without them max_tokens is 4096 and nothing else is
// sent. The zero configuration reads $ANTHROPIC_API_KEY; the SDK's
// transport default applies (2 retries on 429/5xx/connection errors).
type Option interface{ apply(*config) }

type config struct {
	client        *anthropic.Client
	baseURL       string
	apiKey        string
	extraBody     map[string]any
	extraHeaders  http.Header
	idle          time.Duration
	idleSet       bool
	maxRetries    int
	maxRetriesSet bool
	promptCache   bool
}

type optionFunc func(*config)

func (f optionFunc) apply(c *config) { f(c) }

// BaseURL points the adapter at a custom endpoint (a gateway, a
// proxy). Also read from $ANTHROPIC_BASE_URL when the option is not
// given.
func BaseURL(u string) Option { return optionFunc(func(c *config) { c.baseURL = u }) }

// APIKey sets the API key. Default: $ANTHROPIC_API_KEY.
func APIKey(k string) Option { return optionFunc(func(c *config) { c.apiKey = k }) }

// Client uses an already-configured SDK client (Vertex AI and Bedrock
// clients, test doubles); it overrides BaseURL, APIKey, and MaxRetries.
// The WEFT_MODEL_REQUESTS kill switch guards egress from clients the
// adapter builds from credentials; an injected client's destinations
// are the caller's responsibility — which is why it stays reachable
// under deny (ADR 0013's kill-switch clause).
func Client(c *anthropic.Client) Option {
	return optionFunc(func(cfg *config) { cfg.client = c })
}

// IdleTimeout is the maximum gap between two stream events before the
// call fails wrapping core.ErrStreamIdle (default 60s; zero disables
// it). The wait for response headers is the first gap: it covers the
// SDK's transport retries and their sleeps too (a 429 whose retry-after
// the SDK honours sleeps inside it), so a retry sequence longer than
// the timeout fails ErrStreamIdle with the provider's error discarded —
// hand retries to mw.Retry with MaxRetries(0), or raise the timeout.
// The ctx deadline stays the hard limit on the whole call — a slow but
// actively streaming response is never killed. A negative duration
// panics.
func IdleTimeout(d time.Duration) Option {
	if d < 0 {
		panic(fmt.Sprintf("weft: anthropic.IdleTimeout(%v): a timeout cannot be negative; 0 disables it", d))
	}
	return optionFunc(func(c *config) { c.idle = d; c.idleSet = true })
}

// MaxRetries sets the SDK's transport retry count (429/5xx/connection
// errors only; the SDK's own default is 2 when the option is absent).
// MaxRetries(0) switches the SDK's retries off — the pairing for
// mw.Retry, which then owns every retry and reads the provider's
// retry-after itself instead of the SDK sleeping on it under the idle
// timer (see IdleTimeout). A negative n is 0. The weft loop never
// retries a model call; logic retries are model-seam middleware.
func MaxRetries(n int) Option {
	return optionFunc(func(c *config) { c.maxRetries = max(n, 0); c.maxRetriesSet = true })
}

// PromptCache marks the request's stable prefix edges as cacheable:
// cache_control:{"type":"ephemeral"} on the system text block, the
// final tool definition, and the final content block of the final
// message — three of Anthropic's four breakpoint budget, placed where
// the transcript grows (Crush's placement; the fourth stays unspent
// for a compaction summary block). Opt-in: without the option no
// cache_control appears anywhere, and the request bytes are exactly
// v0.2.0's.
//
// Economics: cache writes bill 1.25× and cache reads 0.1× the base
// input-token price, so a long transcript whose prefix repeats across
// steps saves from the second step on — watch Usage's
// CachedInputTokens and CacheWriteTokens to see it measured. Prefix
// discipline is the caller's: a PrepareStep function that trims
// messages invalidates the trailing breakpoint on purpose (the option
// composes with deliberate trimming, it does not forbid it), and
// core.ToolChoiceNone is the way to stop tool calls without dropping
// the tool definitions — and the cache prefix they anchor — from the
// request. No TTL or position options in v0.3.0: one good default,
// revisit when a consumer asks.
func PromptCache() Option { return optionFunc(func(c *config) { c.promptCache = true }) }

// ExtraBody adds fields to every request's JSON body — the generic
// valve for vendor knobs weft has no option for. Deep-merged into the
// body weft built: nested maps merge recursively, every other value
// replaces, and **your key wins on conflict** — the escape hatch is
// you taking responsibility for bytes weft did not choose, and the
// default-bytes tests do not cover what it sends. Construction-time
// only, and a snapshot: the values are deep-copied when the option
// applies, so mutating the map you passed afterwards never reaches the
// Model (safe for concurrent runs). It applies to the requests the
// adapter makes, including through an injected Client(c).
func ExtraBody(fields map[string]any) Option {
	return optionFunc(func(c *config) {
		if c.extraBody == nil {
			c.extraBody = map[string]any{}
		}
		for k, v := range fields {
			c.extraBody[k] = adapterkit.CloneJSON(v)
		}
	})
}

// ExtraHeaders adds HTTP headers to every request, verbatim. A header
// the SDK itself sets (Authorization, Content-Type) is yours not to
// clobber — the option does not check. Construction-time only, and a
// snapshot: the slices are copied when the option applies, so mutating
// the header values you passed afterwards never reaches the Model.
func ExtraHeaders(h http.Header) Option {
	return optionFunc(func(c *config) {
		if c.extraHeaders == nil {
			c.extraHeaders = http.Header{}
		}
		for k, vs := range h {
			c.extraHeaders[k] = slices.Clone(vs)
		}
	})
}

const (
	defaultIdleTimeout = 60 * time.Second
	defaultMaxTokens   = 4096
	provider           = "anthropic"
)

// Model returns a core.Model backed by the Anthropic Messages API. A
// Model is immutable and safe for concurrent runs; tool definitions
// are converted once for the requests that carry them (ADR 0013).
func Model(name string, opts ...Option) core.Model {
	var cfg config
	for _, o := range opts {
		if o != nil {
			o.apply(&cfg)
		}
	}
	m := &model{
		name:         name,
		extraBody:    cfg.extraBody,
		extraHeaders: cfg.extraHeaders,
		promptCache:  cfg.promptCache,
		idle:         defaultIdleTimeout,
	}
	if cfg.idleSet {
		m.idle = cfg.idle
	}
	if cfg.client != nil {
		m.client = *cfg.client
		m.injected = true
		return m
	}
	m.server = adapterkit.Endpoint(cfg.baseURL, os.Getenv("ANTHROPIC_BASE_URL"), "api.anthropic.com")
	var sdkOpts []option.RequestOption
	if cfg.baseURL != "" {
		sdkOpts = append(sdkOpts, option.WithBaseURL(cfg.baseURL))
	} else if u := os.Getenv("ANTHROPIC_BASE_URL"); u != "" {
		sdkOpts = append(sdkOpts, option.WithBaseURL(u))
	}
	if cfg.apiKey != "" {
		sdkOpts = append(sdkOpts, option.WithAPIKey(cfg.apiKey))
	}
	if cfg.maxRetriesSet {
		sdkOpts = append(sdkOpts, option.WithMaxRetries(cfg.maxRetries))
	}
	m.client = anthropic.NewClient(sdkOpts...)
	return m
}

type model struct {
	client       anthropic.Client
	injected     bool // client came from Client(c): a test double, exempt from the kill switch
	name         string
	extraBody    map[string]any
	extraHeaders http.Header
	// server is the endpoint the request goes to, for the request
	// record's wire facts (WireFacts); "" for an injected client.
	server      string
	promptCache bool
	idle        time.Duration
	thinking    thinkingMemory // what refused thinking has taught (open)
	tools       adapterkit.ToolCache[anthropic.ToolParam]
}

// requestOptions builds the per-request options: the wire capture (raw
// records, ADR 0028 §12) and those the escape hatch adds:
// a middleware deep-merging ExtraBody's fields into the JSON body
// (adapterkit.MergeBody, caller wins) and one header option per
// ExtraHeaders entry (ADR 0013's 2026-09-22 amendment). more go after
// the caller's and before the capture.
func (m *model) requestOptions(more ...option.RequestOption) []option.RequestOption {
	var opts []option.RequestOption
	if len(m.extraBody) > 0 {
		extra := m.extraBody
		opts = append(opts, option.WithMiddleware(func(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			merged, err := adapterkit.MergeBody(body, extra)
			if err != nil {
				return nil, fmt.Errorf("anthropic adapter: ExtraBody: %w", err)
			}
			r.Body = io.NopCloser(bytes.NewReader(merged))
			r.ContentLength = int64(len(merged))
			return next(r)
		}))
	}
	for k, vs := range m.extraHeaders {
		// WithHeader has Set semantics — looping it over one key's
		// values would keep only the last. The first value sets, the
		// rest add, so a multi-valued header (X-Multi: a, b) reaches
		// the wire whole, verbatim as documented.
		for i, v := range vs {
			if i == 0 {
				opts = append(opts, option.WithHeader(k, v))
			} else {
				opts = append(opts, option.WithHeaderAdd(k, v))
			}
		}
	}
	opts = append(opts, more...)
	// The wire capture (ADR 0028 §12), last so it is innermost: it sees
	// the bytes ExtraBody merged and the headers the SDK set, once per
	// HTTP attempt, and buffers nothing unless a destination asks
	// (otel/platform.RawBodies, dev only).
	opts = append(opts, option.WithMiddleware(func(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
		return adapterkit.CaptureRaw(r, next, sensitiveHeaders)
	}))
	return opts
}

// sensitiveHeaders is anthropic-sdk-go's own redaction list
// (option/middleware.go's sensitiveLogHeaders, v1.72.0): the headers a
// raw record never carries. The core strips its floor again.
var sensitiveHeaders = []string{"authorization", "api-key", "x-api-key", "cookie", "set-cookie"}

// Info identifies the model for RunStart and the manifest.
func (m *model) Info() core.ModelInfo {
	return core.ModelInfo{Provider: provider, Name: m.name}
}

// WireFacts reports the endpoint and the escape hatches' names for the
// request record's wire (core's optional WireFacts convention): ExtraBody's keys and ExtraHeaders' names, never a value.
func (m *model) WireFacts() (string, []string, []string) {
	return adapterkit.WireFacts(m.server, m.extraBody, m.extraHeaders)
}
