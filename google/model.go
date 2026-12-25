package google

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/adapterkit"
	"google.golang.org/genai"
)

// Option configures the adapter at construction, the same functional
// style as the core: transport and provider options only. Request
// parameters — temperature, top_p, max output tokens, stop sequences,
// seed, thinking — are set in one place, on the agent or the run
// (weft.Params, weft.Thinking); without them none is sent. The zero
// configuration discovers credentials the
// SDK's way ($GOOGLE_API_KEY / $GEMINI_API_KEY, then application
// default) and does not set a base URL.
type Option interface{ apply(*config) }

type config struct {
	client       *genai.Client
	baseURL      string
	apiKey       string
	extraBody    map[string]any
	extraHeaders http.Header
	idle         time.Duration
	idleSet      bool
	maxRetries   int
}

type optionFunc func(*config)

func (f optionFunc) apply(c *config) { f(c) }

// BaseURL points the adapter at a custom endpoint (a gateway, a
// proxy). When the option is not given the SDK applies its own
// $GOOGLE_GEMINI_BASE_URL.
func BaseURL(u string) Option { return optionFunc(func(c *config) { c.baseURL = u }) }

// APIKey sets the API key. Default: the SDK's own discovery
// ($GOOGLE_API_KEY / $GEMINI_API_KEY, then application default
// credentials).
func APIKey(k string) Option { return optionFunc(func(c *config) { c.apiKey = k }) }

// Client uses an already-configured SDK client (Vertex AI projects
// and regions, test doubles); it overrides BaseURL, APIKey, and
// MaxRetries. The WEFT_MODEL_REQUESTS kill switch guards egress from
// clients the adapter builds from credentials; an injected client's
// destinations are the caller's responsibility — which is why it
// stays reachable under deny (ADR 0013's kill-switch clause).
func Client(c *genai.Client) Option {
	return optionFunc(func(cfg *config) { cfg.client = c })
}

// ExtraBody adds fields to every request's JSON body — the generic
// valve for vendor knobs weft has no option for. Merged by the SDK
// into the body weft built (recursiveMapMerge): nested maps merge
// recursively, every other value replaces, and **your key wins on
// conflict** — the escape hatch is you taking responsibility for bytes
// weft did not choose, and the default-bytes tests do not cover what
// it sends. Construction-time only, and a snapshot: the values are
// deep-copied when the option applies, so mutating the map you passed
// afterwards never reaches the Model (safe for concurrent runs). It
// applies to the requests the adapter makes, including through an
// injected Client(c).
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

// IdleTimeout is the maximum gap between two stream chunks before the
// call fails wrapping core.ErrStreamIdle (default 60s; zero disables
// it). The wait for response headers is the first gap — it covers the
// SDK's transport retries when MaxRetries asked for any. The ctx
// deadline stays the hard limit on the whole call — a slow but
// actively streaming response is never killed. A negative duration
// panics.
func IdleTimeout(d time.Duration) Option {
	if d < 0 {
		panic(fmt.Sprintf("weft: google.IdleTimeout(%v): a timeout cannot be negative; 0 disables it", d))
	}
	return optionFunc(func(c *config) { c.idle = d; c.idleSet = true })
}

// MaxRetries forwards to the SDK's transport retry configuration
// (429/5xx/connection errors only; the SDK retries nothing unless
// asked). The weft loop never retries a model call; logic retries are
// model-seam middleware.
func MaxRetries(n int) Option { return optionFunc(func(c *config) { c.maxRetries = n }) }

const (
	defaultIdleTimeout = 60 * time.Second
	provider           = "google"
)

// Model returns a core.Model backed by the Gemini API. The SDK client
// is created lazily on the first run (its constructor wants a context
// for credential discovery), so constructing a Model performs no I/O.
// A Model is immutable and safe for concurrent runs.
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
		idle:         defaultIdleTimeout,
	}
	if cfg.idleSet {
		m.idle = cfg.idle
	}
	if cfg.client != nil {
		m.client = cfg.client
		m.ready = true
		m.injected = true
	} else {
		m.baseURL = cfg.baseURL
		m.server = cfg.baseURL
		m.apiKey = cfg.apiKey
		m.maxRetries = cfg.maxRetries
	}
	return m
}

type model struct {
	// client is created on first use: genai.NewClient wants a context
	// for credential discovery, and Model itself performs no I/O.
	// initMu guards the lazy init; a failed attempt is not cached —
	// credential discovery can be transient (metadata-server hiccup,
	// an already-canceled first ctx), and caching it would brick the
	// Model value forever.
	client *genai.Client
	ready  bool
	// injected: the client came from Client(c) — a test double by
	// construction, exempt from the kill switch — so no lazy init.
	injected bool
	initMu   sync.Mutex

	name         string
	baseURL      string
	apiKey       string
	maxRetries   int
	extraBody    map[string]any
	extraHeaders http.Header
	idle         time.Duration
	// server is the endpoint for the request record's wire facts: the
	// BaseURL alone — the SDK picks Gemini or Vertex AI from the
	// environment, so a default would guess.
	server string
	tools  adapterkit.ToolCache[*genai.Tool]
}

// initClient builds the SDK client on the first Stream call.
func (m *model) initClient(ctx context.Context) error {
	m.initMu.Lock()
	defer m.initMu.Unlock()
	if m.ready {
		return nil
	}
	cc := &genai.ClientConfig{APIKey: m.apiKey}
	if m.baseURL != "" {
		cc.HTTPOptions.BaseURL = m.baseURL
	}
	if m.maxRetries > 0 {
		// Attempts counts the original request.
		attempts := int32(m.maxRetries + 1)
		cc.HTTPOptions.RetryOptions = &genai.HTTPRetryOptions{Attempts: &attempts}
	}
	client, err := genai.NewClient(ctx, cc)
	if err != nil {
		return err // not cached: the next call retries
	}
	// The wire capture (raw records, ADR 0028 §12): genai has no
	// per-request middleware, so the transport of the *http.Client
	// NewClient built for this client alone is wrapped — a pass-through
	// unless a destination asks (otel/platform.RawBodies, dev only). An injected
	// Client(c)'s *http.Client is the caller's and is never touched: its
	// runs record no raw pair.
	if hc := client.ClientConfig().HTTPClient; hc != nil {
		hc.Transport = adapterkit.RawTransport(hc.Transport, sensitiveHeaders)
	}
	m.client, m.ready = client, true
	return nil
}

// sensitiveHeaders are the headers a raw record never carries: the ones
// genai's own replay recorder redacts or drops (replay_api_client.go's
// redactRequestHeaders, v1.71.0). The core strips its floor again.
var sensitiveHeaders = []string{"x-goog-api-key", "authorization", "x-goog-user-project"}

// Info identifies the model for RunStart and the manifest.
func (m *model) Info() core.ModelInfo {
	return core.ModelInfo{Provider: provider, Name: m.name}
}

// WireFacts reports the endpoint (a BaseURL alone) and the escape
// hatches' names for the request record's wire (core's optional
// WireFacts convention), never a value.
func (m *model) WireFacts() (string, []string, []string) {
	return adapterkit.WireFacts(m.server, m.extraBody, m.extraHeaders)
}
