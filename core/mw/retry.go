package mw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"math/rand/v2"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
)

// ErrRetryAfterTooLong is wrapped around a provider error whose
// retry-after ask exceeds MaxWait: rather than sleeping silently for
// minutes, Retry fails fast so an outer layer (a queue, a person) can
// decide. errors.Is on it, or on the provider's own error underneath.
var ErrRetryAfterTooLong = errors.New("mw: provider asked to retry after longer than the maximum wait")

const (
	defaultMaxRetries = 3
	defaultBaseDelay  = 500 * time.Millisecond
	defaultMaxDelay   = 8 * time.Second
	defaultMaxWait    = 60 * time.Second
)

// RetryOption configures Retry.
type RetryOption func(*retryConfig)

type retryConfig struct {
	maxRetries int
	baseDelay  time.Duration
	maxDelay   time.Duration
	maxWait    time.Duration
	maxTotal   time.Duration
	classify   func(error) bool
}

// MaxRetries sets how many times a failed call is retried (default 3).
// The core options' rule holds: 0 means the default, and a negative n
// panics.
func MaxRetries(n int) RetryOption {
	if n < 0 {
		panic(fmt.Sprintf("weft: mw.MaxRetries(%d): a retry count cannot be negative; 0 means the default (3)", n))
	}
	return func(c *retryConfig) {
		if n > 0 {
			c.maxRetries = n
		}
	}
}

// BaseDelay sets the first backoff delay (default 500ms). Delays double
// per attempt — 0.5s, 1s, 2s, … — capped at 8s, each with ±25% jitter,
// unless the provider names its own retry-after, which wins.
// BaseDelay(0) means no delay between attempts; a negative d panics.
func BaseDelay(d time.Duration) RetryOption {
	if d < 0 {
		panic(fmt.Sprintf("weft: mw.BaseDelay(%v): a delay cannot be negative; 0 means none", d))
	}
	return func(c *retryConfig) { c.baseDelay = d }
}

// MaxWait bounds a provider's retry-after ask (default 60s): a longer
// ask fails fast wrapping ErrRetryAfterTooLong instead of sleeping.
// MaxWait(0) removes the cap — whatever the provider asks, Retry
// waits; a negative d panics.
func MaxWait(d time.Duration) RetryOption {
	if d < 0 {
		panic(fmt.Sprintf("weft: mw.MaxWait(%v): a cap cannot be negative; 0 removes it", d))
	}
	return func(c *retryConfig) { c.maxWait = d }
}

// MaxTotal bounds the whole call, every try and every wait between
// tries included: Retry starts no retry — and sleeps no wait — that
// would end past d from the first try's start, and returns the last
// error instead, wrapped ("retrying would pass MaxTotal"). A try in
// flight is never cut: d bounds when Retry gives up, not how long a
// reply may stream. Off by default (MaxTotal(0)); a negative d panics.
// Pair it with MaxWait(0) to honour any retry-after the
// provider asks for while keeping the call bounded.
func MaxTotal(d time.Duration) RetryOption {
	if d < 0 {
		panic(fmt.Sprintf("weft: mw.MaxTotal(%v): a bound cannot be negative; 0 means none", d))
	}
	return func(c *retryConfig) { c.maxTotal = d }
}

// Classifier replaces the default retryability test, Retryable. fn is
// not asked, and nothing is retried, once the call's own context has
// ended (the run was canceled, its deadline passed).
func Classifier(fn func(error) bool) RetryOption {
	return func(c *retryConfig) {
		if fn != nil {
			c.classify = fn
		}
	}
}

// Retry retries a model call that fails before yielding any event —
// the request-level failures a provider reports up front: rate limits,
// overload, transport errors, an idle stream. The vendor SDKs already
// retry at the transport layer (their MaxRetries adapter options);
// Retry is the loop-visible logic layer above them, with backoff the
// caller can see in Log and a retry-after the provider sends honoured
// (retry-after-ms, retry-after, and x-should-retry headers). A failure
// after events were yielded is never retried: part of the reply has
// already reached the loop. Exhausted retries return the last error
// wrapped, so errors.As on the SDK's type still works. Pair Retry
// with the adapter's MaxRetries(0): the SDK's retries sleep on the
// provider's retry-after inside the adapter's idle timer (the wait for
// response headers is one gap), so a long ask fails ErrStreamIdle with
// the 429 discarded — here the same ask is honoured, capped by MaxWait,
// and visible in Log. Each try is reported as one attempt on the run's
// record (core.ReportFromContext) — reporting only, a no-op outside a run.
// Each try is handed its own copy of the request's slices and Params
// values, so what a failed try's model (or a middleware inside Retry)
// wrote into its request never reaches the next try.
func Retry(opts ...RetryOption) core.ModelMiddleware {
	cfg := retryConfig{
		maxRetries: defaultMaxRetries,
		baseDelay:  defaultBaseDelay,
		maxDelay:   defaultMaxDelay,
		maxWait:    defaultMaxWait,
		classify:   Retryable,
	}
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	return func(next core.Model) core.Model {
		return &retryModel{next: next, cfg: cfg}
	}
}

type retryModel struct {
	next core.Model
	cfg  retryConfig
}

func (m *retryModel) Info() core.ModelInfo { return core.InfoOf(m.next) }

// Describe names the layer and its settings for the manifest
// (core.MiddlewareInfo): the retry budget, the backoff's base and cap,
// the retry-after bound, and whether a custom Classifier decides.
func (m *retryModel) Describe() core.MiddlewareInfo {
	p := map[string]string{
		"max_retries": strconv.Itoa(m.cfg.maxRetries),
		"base_delay":  m.cfg.baseDelay.String(),
		"max_delay":   m.cfg.maxDelay.String(),
		"max_wait":    m.cfg.maxWait.String(),
	}
	if m.cfg.maxTotal > 0 {
		p["max_total"] = m.cfg.maxTotal.String()
	}
	if reflect.ValueOf(m.cfg.classify).Pointer() != reflect.ValueOf(Retryable).Pointer() {
		p["classifier"] = "custom"
	}
	return core.MiddlewareInfo{Name: "mw.Retry", Params: p}
}

// ReportsAttempts marks Retry as reporting its own attempts (one per
// try), so a Fallback around it stays silent.
func (m *retryModel) ReportsAttempts() bool { return true }

// Unwrap declares the model being retried (the Unwrap convention,
// beside Info).
func (m *retryModel) Unwrap() core.Model { return m.next }

func (m *retryModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		// Slept before this try (AttemptInfo.Wait) and the layer that
		// sent it (retry, after the first). The first try keeps what an
		// enclosing Retry knew of this request — a Retry nested under a
		// Fallback under a Retry must not clear it.
		t := tryOf(ctx)
		start := time.Now()
		for attempt := 0; ; attempt++ {
			// The verdict on a failed try is reached before the try is
			// reported, so its attempt says why Retry stops there
			// (AttemptInfo.GiveUp); the decision itself is unchanged.
			var (
				stop     bool
				delay    time.Duration
				delayErr error
				overTime bool
			)
			verdict := func(yielded bool, failed error) string {
				if yielded || ctx.Err() != nil {
					stop = true
					return ""
				}
				if !m.cfg.classify(failed) {
					stop = true
					return core.AttemptGiveUpNotRetryable
				}
				// The retry-after fail-fast outranks the attempt budget,
				// so even the last allowed try reports ErrRetryAfterTooLong
				// rather than the raw error.
				delay, delayErr = m.cfg.delay(attempt, failed, time.Now())
				if delayErr != nil {
					return core.AttemptGiveUpRetryAfter
				}
				if attempt >= m.cfg.maxRetries {
					return core.AttemptGiveUpBudget
				}
				if m.cfg.maxTotal > 0 && time.Since(start)+delay > m.cfg.maxTotal {
					overTime = true
					return core.AttemptGiveUpBudget
				}
				return ""
			}
			_, failed := replay(withTry(ctx, t), m.next, attemptRequest(req), t, yield, verdict)
			if failed == nil {
				return
			}
			if stop {
				yield(nil, failed)
				return
			}
			if delayErr != nil {
				yield(nil, delayErr)
				return
			}
			if overTime {
				yield(nil, fmt.Errorf("mw: giving up after %d retries: retrying would pass MaxTotal %s: %w", attempt, m.cfg.maxTotal, failed))
				return
			}
			if attempt >= m.cfg.maxRetries {
				if attempt == 0 {
					yield(nil, failed)
				} else {
					yield(nil, fmt.Errorf("mw: giving up after %d retries: %w", attempt, failed))
				}
				return
			}
			if !sleep(ctx, delay) {
				yield(nil, ctx.Err())
				return
			}
			// A retry is marked retry — unless this Retry serves a
			// Fallback's backup: its every request is the backup's, and
			// keeps the fallback mark the fallbacks counter keys on.
			layer := core.AttemptLayerRetry
			if tryOf(ctx).layer == core.AttemptLayerFallback {
				layer = core.AttemptLayerFallback
			}
			t = try{wait: delay, layer: layer}
		}
	}
}

// delay picks the wait before retry number attempt+1: the provider's
// retry-after when it sent one (failing fast past maxWait — 0 meaning
// no cap), otherwise exponential backoff with jitter.
func (c *retryConfig) delay(attempt int, err error, now time.Time) (time.Duration, error) {
	if ask, ok := RetryAfter(err, now); ok && ask >= 0 {
		if c.maxWait > 0 && ask > c.maxWait {
			return 0, fmt.Errorf("%w: asked %s, maximum %s: %w", ErrRetryAfterTooLong, ask, c.maxWait, err)
		}
		return ask, nil
	}
	// No usable ask — none sent, or one RetryAfter rejected as
	// unconvertible (a parse that would wrap negative; see
	// fitsDuration). The defensive ask >= 0 above keeps even a future
	// parse path from sleeping zero on a wrapped value.
	return c.backoff(attempt), nil
}

func (c *retryConfig) backoff(attempt int) time.Duration {
	d := c.baseDelay
	for i := 0; i < attempt && d < c.maxDelay; i++ {
		d *= 2
	}
	d = min(d, c.maxDelay)
	if d <= 0 {
		return 0
	}
	// ±25% jitter, so a fleet of clients does not retry in lockstep. A
	// delay below 2ns has no jitter range (rand.Int64N(0) panics).
	if d/2 <= 0 {
		return d
	}
	jitter := time.Duration(rand.Int64N(int64(d)/2)) - d/4
	return d + jitter
}

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Retryable is Retry's default classifier. It is true for
// core.ErrStreamIdle, a stream cut before its end (io.ErrUnexpectedEOF),
// net.Error values, and HTTP 408, 409, 429 and 5xx statuses found on
// the error (see HTTPStatus). An error the provider sent inside a
// response that had started well (status 2xx, or none on the error) is
// judged by the type in its body: an overload, a rate limit, a timeout
// or a server error is retryable. With neither a status nor a type weft
// knows, a text that names a throttle ("rate limit", "please wait", …) is
// retryable. It is false for the kill switch,
// core.ErrUnsupported, core.ErrModelContract, every other 4xx, a 429
// whose code says that quota or credit is used up (OpenAI's
// insufficient_quota, z.ai's 1113: waiting seconds does not help), and a context-window overflow (core.ErrContextOverflow, what
// the first-party adapters wrap, or IsContextOverflow), which must route
// to compaction, not to the same request again. An x-should-retry
// header, when the provider sends one, overrides the status rule.
//
// It does not say whether the caller ended the call: a timeout of the
// provider's http.Client matches context.DeadlineExceeded too, and is
// retryable. Ask the call's context for that, as Retry does.
func Retryable(err error) bool {
	switch {
	case err == nil,
		errors.Is(err, core.ErrModelRequestsDenied),
		errors.Is(err, core.ErrUnsupported),
		errors.Is(err, core.ErrModelContract),
		errors.Is(err, core.ErrContextOverflow):
		return false
	case errors.Is(err, core.ErrStreamIdle):
		return true
	case IsContextOverflow(err):
		return false
	}
	if v := headerValue(err, "x-should-retry"); v != "" {
		return strings.EqualFold(v, "true")
	}
	if slices.ContainsFunc(bodyCodes(err), func(code string) bool { return usedUp[code] }) {
		return false
	}
	if status, ok := failedStatus(err); ok {
		return status == 408 || status == 409 || status == 429 || status >= 500
	}
	var netErr net.Error
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.As(err, &netErr) || containsAny(strings.ToLower(err.Error()), throttleWords)
}

// failedStatus is the HTTP status that says what went wrong: the
// error's own (HTTPStatus), or, when that is a 2xx or absent, the one
// the type or code in the provider's error body stands for. ok is false
// when neither says.
func failedStatus(err error) (int, bool) {
	if status, ok := HTTPStatus(err); ok && (status < 200 || status > 299) {
		return status, true
	}
	for _, code := range bodyCodes(err) {
		if status, ok := errorTypeStatus[code]; ok {
			return status, true
		}
		// OpenAI-compatible routers put the status here.
		if status, err := strconv.Atoi(code); err == nil && status >= 400 && status < 600 {
			return status, true
		}
	}
	return 0, false
}

// bodyCodes is the code, then the type, of each provider error body on
// the chain, a number as its digits.
func bodyCodes(err error) []string {
	var out []string
	for _, e := range chain(err) {
		var body []byte
		if r, ok := e.(interface{ RawJSON() string }); ok { // anthropic-sdk-go, openai-go
			body = []byte(r.RawJSON())
		} else if text, ok := strings.CutPrefix(e.Error(), sdkStreamError); ok {
			body = []byte(text)
		} else {
			continue
		}
		type fields struct {
			Type any `json:"type"`
			Code any `json:"code"`
		}
		var b struct {
			fields
			Error *fields `json:"error"` // anthropic's envelope
		}
		if json.Unmarshal(body, &b) != nil {
			continue
		}
		if b.Error != nil {
			b.fields = *b.Error
		}
		for _, v := range []any{b.Code, b.Type} {
			switch v := v.(type) {
			case string:
				out = append(out, v)
			case float64:
				out = append(out, strconv.FormatFloat(v, 'f', -1, 64))
			}
		}
	}
	return out
}

// usedUp are the codes providers send with a 429 for a quota, a balance
// or a plan that is used up, not for a rate: sending again in a moment
// gets the same answer. The numbers are z.ai's (docs.z.ai, API error
// codes, read 2026-12-23).
var usedUp = map[string]bool{
	"insufficient_quota": true,               // openai
	"1113":               true,               // no balance
	"1308":               true, "1310": true, // the plan's window or week is used up
	"1309": true, "1311": true, "1314": true, "1315": true, // the plan ended, or lacks the model
	"1316": true, "1317": true, "1318": true, "1319": true, "1320": true, "1321": true, // no extra usage left
}

// sdkStreamError starts the text of the untyped error openai-go returns
// for an error event inside a stream; the provider's JSON follows it.
const sdkStreamError = "received error while streaming: "

// errorTypeStatus gives the providers' names for a failure the HTTP
// status each has when it is sent as one: 429 and 5xx pass, the others are
// permanent, whatever their text echoes. A name that is not here says
// nothing (failedStatus): the text is then asked for a throttle.
var errorTypeStatus = map[string]int{
	// anthropic
	"rate_limit_error":     429,
	"api_error":            500,
	"timeout_error":        504,
	"overloaded_error":     529,
	"authentication_error": 401,
	"billing_error":        402,
	"permission_error":     403,
	"not_found_error":      404,
	"request_too_large":    413,
	// openai
	"rate_limit_exceeded":  429,
	"server_error":         500,
	"server_is_overloaded": 503,
	"slow_down":            503,
	"insufficient_quota":   402,
	// both
	"invalid_request_error": 400,
}

// The overflow marker table lives below (overflowMarkers) — one table
// for this classifier and the adapters' mapping, which delegates to
// IsContextOverflow (the drift rule).

// RetryAfter extracts the provider's retry-after ask from the error's
// HTTP response headers: retry-after-ms (milliseconds), then
// retry-after (seconds, or an HTTP date relative to now). ok is false
// when the error carries no such header, or carries one whose value
// cannot become a duration — unparseable, negative, or too large to
// convert (ParseFloat accepts 1e19 and Infinity; the int64 conversion
// of those wraps negative, which would slip past the maxWait cap and
// sleep zero, turning a misbehaving gateway's ask into up to
// MaxRetries+1 back-to-back requests).
func RetryAfter(err error, now time.Time) (time.Duration, bool) {
	if v := headerValue(err, "retry-after-ms"); v != "" {
		if ms, perr := strconv.ParseFloat(v, 64); perr == nil && fitsDuration(ms, float64(time.Millisecond)) {
			return time.Duration(ms * float64(time.Millisecond)), true
		}
	}
	v := headerValue(err, "retry-after")
	if v == "" {
		return 0, false
	}
	if secs, perr := strconv.ParseFloat(v, 64); perr == nil && fitsDuration(secs, float64(time.Second)) {
		return time.Duration(secs * float64(time.Second)), true
	}
	for _, layout := range []string{time.RFC1123, time.RFC1123Z, time.RFC850, time.ANSIC} {
		if t, perr := time.Parse(layout, v); perr == nil {
			return max(t.Sub(now), 0), true
		}
	}
	return 0, false
}

// fitsDuration reports whether f scaled by the unit converts to a
// time.Duration without wrapping: f must be finite, non-negative, and
// within int64 range once scaled. NaN fails every comparison, +Inf
// exceeds the bound, negatives are not waits. The bound is strict:
// float64(math.MaxInt64) rounds up to 2^63, so a value that lands
// exactly on it scales to a float the int64 conversion cannot hold
// (overflow is implementation-defined in Go, MinInt64 on amd64).
func fitsDuration(f, unit float64) bool {
	return f >= 0 && f < math.MaxInt64/unit
}

// HTTPStatus finds an HTTP status code on the error chain: the vendor
// SDKs' error types carry it as an exported StatusCode (openai-go,
// anthropic-sdk-go) or Code (google genai) integer field. The lookup is
// structural — mw imports no vendor SDK — and reports ok=false when no
// error on the chain has such a field.
func HTTPStatus(err error) (int, bool) {
	for _, e := range chain(err) {
		v := structOf(e)
		if !v.IsValid() {
			continue
		}
		for _, name := range []string{"StatusCode", "Code"} {
			f := v.FieldByName(name)
			if f.IsValid() && f.Kind() == reflect.Int && f.Int() >= 100 && f.Int() < 600 {
				return int(f.Int()), true
			}
		}
	}
	return 0, false
}

// headerValue finds a response header on the error chain: a Response
// field pointing at a struct with a Header that has a Get method
// (net/http's *Response, without importing net/http here).
func headerValue(err error, key string) string {
	for _, e := range chain(err) {
		v := structOf(e)
		if !v.IsValid() {
			continue
		}
		resp := v.FieldByName("Response")
		if !resp.IsValid() {
			continue
		}
		resp = structOf(resp.Interface())
		if !resp.IsValid() {
			continue
		}
		h := resp.FieldByName("Header")
		if !h.IsValid() || !h.CanInterface() {
			continue
		}
		if g, ok := h.Interface().(interface{ Get(string) string }); ok {
			if val := g.Get(key); val != "" {
				return val
			}
		}
	}
	return ""
}

func structOf(x any) reflect.Value {
	if x == nil {
		return reflect.Value{}
	}
	v := reflect.ValueOf(x)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return reflect.Value{}
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return reflect.Value{}
	}
	return v
}

// chain flattens err and everything it wraps, Join-style trees included.
func chain(err error) []error {
	var out []error
	var walk func(error)
	walk = func(e error) {
		if e == nil {
			return
		}
		out = append(out, e)
		switch u := e.(type) {
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		case interface{ Unwrap() []error }:
			for _, w := range u.Unwrap() {
				walk(w)
			}
		}
	}
	walk(err)
	return out
}

// overflowMarkers are substrings the providers use for a request that
// exceeds the model's context window. Overflow is a request-shape
// problem: retrying the same bytes cannot succeed. One table: the
// adapters' mapping (internal/adapterkit.TerminalErr) delegates here,
// so there is no second copy to drift.
var overflowMarkers = []string{
	"context_length_exceeded",
	"context length",
	"context limit", // anthropic's second shape: "input length and `max_tokens` exceed context limit"
	"context window",
	"prompt is too long",
	"too many tokens",
	"maximum context",
	"input token count",
}

// throttleWords mark a text that names a rate limit, not a context
// window: Bedrock's throttle reads "Too many tokens, please wait before
// trying again".
var throttleWords = []string{"throttl", "rate limit", "rate_limit", "resource_exhausted", "please wait"}

// IsContextOverflow reports whether the error chain's text names a
// context-window overflow. Retry treats such an error as terminal;
// an adapter maps it to core.ErrContextOverflow. The vendor SDKs carry the provider's
// message on the error's own Error() — typed enough for the mapping,
// string-matched because mw imports no vendor SDK (ADR 0013's
// structural-lookup rule). A rate limit is never an overflow, whatever
// tokens or windows its text counts: a 429, an error whose body has a
// rate limit's or an overload's type, or, when neither a status nor a
// type says, a text that names a throttle.
func IsContextOverflow(err error) bool {
	msg := strings.ToLower(err.Error())
	if !containsAny(msg, overflowMarkers) {
		return false
	}
	if status, ok := failedStatus(err); ok {
		return status != 429 && status != 529
	}
	return !containsAny(msg, throttleWords)
}

func containsAny(s string, subs []string) bool {
	return slices.ContainsFunc(subs, func(sub string) bool { return strings.Contains(s, sub) })
}
