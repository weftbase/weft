package mw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
)

// apiError has the shape of the vendor SDKs' error types: a status code
// and the *http.Response the headers ride on.
type apiError struct {
	StatusCode int
	Response   *http.Response
	Message    string
}

func (e *apiError) Error() string { return fmt.Sprintf("%d: %s", e.StatusCode, e.Message) }

func status(code int, hdr map[string]string) error {
	h := http.Header{}
	for k, v := range hdr {
		h.Set(k, v)
	}
	return &apiError{StatusCode: code, Response: &http.Response{Header: h}, Message: "boom"}
}

func TestRetryTransientThenSuccess(t *testing.T) {
	model := wefttest.Script(
		wefttest.Fail(status(429, nil)),
		wefttest.Fail(status(503, nil)),
		wefttest.Say("ok"),
	)
	agt := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0))))
	res, err := agt.Generate(context.Background(), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Text() != "ok" || len(model.Requests()) != 3 {
		t.Errorf("text=%q calls=%d", res.Text(), len(model.Requests()))
	}
}

func TestRetryGivesUpAndKeepsTheSDKError(t *testing.T) {
	model := wefttest.Script(
		wefttest.Fail(status(500, nil)),
		wefttest.Fail(status(500, nil)),
		wefttest.Fail(status(500, nil)),
		wefttest.Say("never"),
	)
	agt := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0), mw.MaxRetries(2))))
	_, err := agt.Generate(context.Background(), core.Prompt("x"))
	var ae *apiError
	if !errors.As(err, &ae) || ae.StatusCode != 500 {
		t.Fatalf("err = %v, want the SDK error reachable through errors.As", err)
	}
	if !strings.Contains(err.Error(), "giving up after 2 retries") || len(model.Requests()) != 3 {
		t.Errorf("err = %v, calls = %d", err, len(model.Requests()))
	}
}

// MaxTotal bounds the whole call, waits included: a retry whose
// wait would end past it is not started — the last error is returned,
// wrapped, reachable through errors.As — and MaxWait(0)'s unbounded
// retry-after is bounded by it.
func TestRetryMaxTotalBoundsTheCall(t *testing.T) {
	model := wefttest.Script(
		wefttest.Fail(status(429, map[string]string{"Retry-After": "3600"})),
		wefttest.Say("never"),
	)
	agt := core.New(model, core.WrapModel(mw.Retry(mw.MaxWait(0), mw.MaxTotal(50*time.Millisecond))))
	began := time.Now()
	_, err := agt.Generate(context.Background(), core.Prompt("x"))
	var ae *apiError
	if !errors.As(err, &ae) || ae.StatusCode != 429 || !strings.Contains(err.Error(), "retrying would pass MaxTotal 50ms") {
		t.Fatalf("err = %v, want the 429 wrapped by the MaxTotal give-up", err)
	}
	if took := time.Since(began); took > 5*time.Second || len(model.Requests()) != 1 {
		t.Errorf("took %s, %d requests; want one try and no hour-long sleep", took, len(model.Requests()))
	}
	// Under the bound, retries go on as before.
	model = wefttest.Script(wefttest.Fail(status(503, nil)), wefttest.Say("ok"))
	res, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0), mw.MaxTotal(time.Minute)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "ok" {
		t.Fatalf("under MaxTotal: %v, %v", res, err)
	}
}

func TestRetryNotForClientErrorsOverflowOrMidStream(t *testing.T) {
	cases := map[string]error{
		"400":             status(400, nil),
		"401":             status(401, nil),
		"402 quota":       status(402, nil),
		"overflow":        &apiError{StatusCode: 500, Message: "context_length_exceeded: prompt is too long"},
		"mapped sentinel": fmt.Errorf("%w: 400 this model's maximum context length is 65536 tokens", core.ErrContextOverflow),
		"unsupported":     fmt.Errorf("%w: pdf", core.ErrUnsupported),
		"contract":        fmt.Errorf("%w: stream bent", core.ErrModelContract),
		"denied":          core.ErrModelRequestsDenied,
		"no-retry header": status(503, map[string]string{"x-should-retry": "false"}),
	}
	for name, ferr := range cases {
		t.Run(name, func(t *testing.T) {
			model := wefttest.Script(wefttest.Fail(ferr), wefttest.Say("never"))
			_, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
			if err == nil || len(model.Requests()) != 1 {
				t.Errorf("err=%v calls=%d; want one call, no retry", err, len(model.Requests()))
			}
		})
	}
	// Mid-stream failure: events already reached the loop.
	mid := &midFailModel{}
	_, err := core.New(mid, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if err == nil || mid.calls != 1 {
		t.Errorf("mid-stream: err=%v calls=%d", err, mid.calls)
	}
	// x-should-retry: true makes a 400 retryable.
	model := wefttest.Script(wefttest.Fail(status(400, map[string]string{"x-should-retry": "true"})), wefttest.Say("ok"))
	if _, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Errorf("x-should-retry: true not honoured: %v", err)
	}
	// Bare transport errors are retried.
	model = wefttest.Script(wefttest.Fail(&net.OpError{Op: "dial", Err: errors.New("connection refused")}), wefttest.Say("ok"))
	if _, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Errorf("net.Error not retried: %v", err)
	}
}

// Whether the caller ended a call is its own context's word, never the
// error's: an http.Client's Timeout matches context.DeadlineExceeded
// while the run goes on, so it is retried, and the backup is asked.
func TestClientTimeoutIsAProviderFailure(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer hung.Close()
	_, timedOut := (&http.Client{Timeout: time.Millisecond}).Get(hung.URL)
	if !errors.Is(timedOut, context.DeadlineExceeded) {
		t.Fatalf("the client's timeout is %v", timedOut)
	}
	for name, ferr := range map[string]error{
		"client timeout":           timedOut,
		"a layer's own deadline":   context.DeadlineExceeded,
		"a stream cut at its head": io.ErrUnexpectedEOF,
	} {
		t.Run(name, func(t *testing.T) {
			model := wefttest.Script(wefttest.Fail(ferr), wefttest.Fail(ferr))
			res, err := core.New(model, core.WrapModel(mw.Fallback(wefttest.Script(wefttest.Say("backup"))), mw.Retry(mw.MaxRetries(1), mw.BaseDelay(0)))).
				Generate(context.Background(), core.Prompt("x"))
			if err != nil || res.Text() != "backup" || len(model.Requests()) != 2 {
				t.Errorf("text %q, err %v, %d calls; want 2 calls, then the backup", res.Text(), err, len(model.Requests()))
			}
		})
	}
}

// Once the run's context ended nothing more is asked, whatever the
// error is and whatever the caller's own test says of it.
func TestNoRetryOrFallbackOnAnEndedContext(t *testing.T) {
	yes := func(error) bool { return true }
	for name, layer := range map[string]func(core.Model) core.ModelMiddleware{
		"Retry":        func(core.Model) core.ModelMiddleware { return mw.Retry(mw.BaseDelay(0), mw.Classifier(yes)) },
		"Fallback":     func(b core.Model) core.ModelMiddleware { return mw.Fallback(b) },
		"FallbackWhen": func(b core.Model) core.ModelMiddleware { return mw.FallbackWhen(yes, b) },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			primary, backup := &cancelingModel{cancel: cancel}, wefttest.Script(wefttest.Say("never"))
			_, err := core.New(primary, core.WrapModel(layer(backup))).Generate(ctx, core.Prompt("x"))
			if err == nil || primary.calls != 1 || len(backup.Requests()) != 0 {
				t.Errorf("err %v, primary asked %d times, backup %d; want 1 and 0", err, primary.calls, len(backup.Requests()))
			}
		})
	}
}

// cancelingModel's run is canceled while the call is in flight; the
// error it fails with does not say so.
type cancelingModel struct {
	cancel func()
	calls  int
}

func (m *cancelingModel) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		m.calls++
		m.cancel()
		yield(nil, status(503, nil))
	}
}

// bodyError has the shape of anthropic-sdk-go's error: the response's
// status, and the error's JSON.
type bodyError struct {
	StatusCode int
	body       string
}

func (e *bodyError) Error() string   { return fmt.Sprintf("%d %s", e.StatusCode, e.body) }
func (e *bodyError) RawJSON() string { return e.body }

// An error a provider sends inside a 200 stream is judged by the type in
// its body, and every 429 by its status: neither is a context overflow,
// whatever words the text uses for its limit.
func TestRetryableReadsTheProvidersError(t *testing.T) {
	anthropicError := func(status int, typ, msg string) error {
		return &bodyError{status, fmt.Sprintf(`{"type":"error","error":{"type":%q,"message":%q}}`, typ, msg)}
	}
	openaiError := func(body string) error { return fmt.Errorf("received error while streaming: %s", body) }
	for _, tc := range []struct {
		name            string
		err             error
		retry, overflow bool
	}{
		{"anthropic overloaded", anthropicError(200, "overloaded_error", "Overloaded"), true, false},
		{"anthropic api error", anthropicError(200, "api_error", "Internal server error"), true, false},
		{"anthropic rate limit", anthropicError(200, "rate_limit_error", "too many tokens"), true, false},
		{"anthropic timeout", anthropicError(200, "timeout_error", "timed out"), true, false},
		{"anthropic bad request", anthropicError(200, "invalid_request_error", "messages: roles must alternate"), false, false},
		{"anthropic overflow", anthropicError(200, "invalid_request_error", "prompt is too long: 210000 tokens > 200000 maximum"), false, true},
		{"openai server error", openaiError(`{"type":"server_error","code":null,"message":"The server had an error"}`), true, false},
		{"openai rate limit", openaiError(`{"type":"tokens","code":"rate_limit_exceeded","message":"Rate limit reached"}`), true, false},
		{"openai compatible, numeric code", openaiError(`{"code":502,"message":"Provider returned error"}`), true, false},
		{"openai quota", openaiError(`{"type":"insufficient_quota","code":"insufficient_quota","message":"You exceeded your current quota"}`), false, false},
		{"openai overflow", openaiError(`{"type":"invalid_request_error","code":"context_length_exceeded","message":"This model's maximum context length is 8192 tokens"}`), false, true},
		{"openai text", openaiError(`upstream broke`), false, false},
		{"429 too many tokens", &apiError{StatusCode: 429, Message: `{"message":"Too many tokens, please wait before trying again."}`}, true, false},
		{"429 context window", &apiError{StatusCode: 429, Message: "requests with a context window above 200000 tokens are limited"}, true, false},
		{"400 too many tokens", &apiError{StatusCode: 400, Message: "too many tokens: the prompt cannot exceed 4081"}, false, true},
		{"throttled, no status", errors.New("ThrottlingException: Too many tokens, please wait before trying again."), true, false},
		{"resource exhausted, no status", errors.New("RESOURCE_EXHAUSTED: Too many tokens per minute"), true, false},
		{"openai compatible, code as a string", openaiError(`{"code":"429","message":"too many tokens"}`), true, false},
		{"overflow, no status", errors.New("too many tokens: the prompt cannot exceed 4081"), false, true},
	} {
		if got := mw.Retryable(tc.err); got != tc.retry {
			t.Errorf("%s: Retryable = %v, want %v", tc.name, got, tc.retry)
		}
		if got := mw.IsContextOverflow(tc.err); got != tc.overflow {
			t.Errorf("%s: IsContextOverflow = %v, want %v", tc.name, got, tc.overflow)
		}
	}
}

type midFailModel struct{ calls int }

func (m *midFailModel) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.calls++
	return func(yield func(core.ModelEvent, error) bool) {
		if !yield(core.ModelTextDelta{Text: "partial"}, nil) {
			return
		}
		yield(nil, status(503, nil))
	}
}

func TestRetryHonoursRetryAfterAndFailsFastPastMaxWait(t *testing.T) {
	model := wefttest.Script(wefttest.Fail(status(429, map[string]string{"retry-after-ms": "60"})), wefttest.Say("ok"))
	start := time.Now()
	if _, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 60*time.Millisecond {
		t.Errorf("retried after %s; retry-after-ms: 60 was not honoured", d)
	}
	model = wefttest.Script(wefttest.Fail(status(429, map[string]string{"retry-after": "120"})), wefttest.Say("never"))
	start = time.Now()
	_, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if !errors.Is(err, mw.ErrRetryAfterTooLong) {
		t.Errorf("120s ask: err = %v, want ErrRetryAfterTooLong", err)
	}
	var ae *apiError
	if !errors.As(err, &ae) {
		t.Error("the provider error is not reachable under ErrRetryAfterTooLong")
	}
	if time.Since(start) > time.Second || len(model.Requests()) != 1 {
		t.Error("did not fail fast")
	}
	// The MaxWait boundary is real on both sides: an ask inside it is
	// honoured (slept, then retried); an ask beyond it fails fast.
	model = wefttest.Script(wefttest.Fail(status(429, map[string]string{"retry-after-ms": "100"})), wefttest.Say("ok"))
	start = time.Now()
	if _, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0), mw.MaxWait(5*time.Second)))).Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 100*time.Millisecond {
		t.Errorf("retried after %s; retry-after-ms: 100 was not honoured", d)
	}
	model = wefttest.Script(wefttest.Fail(status(429, map[string]string{"retry-after-ms": "100"})), wefttest.Say("never"))
	if _, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0), mw.MaxWait(50*time.Millisecond)))).Generate(context.Background(), core.Prompt("x")); !errors.Is(err, mw.ErrRetryAfterTooLong) {
		t.Errorf("ask past a lowered MaxWait: err = %v, want ErrRetryAfterTooLong", err)
	}
}

// The core options' rule for Retry's options: 0 means the default
// (MaxRetries(0) retries 3 times), and a negative value panics at the
// constructor — never silently ignored.
func TestRetryOptionValues(t *testing.T) {
	model := wefttest.Script(wefttest.Fail(status(503, nil)), wefttest.Fail(status(503, nil)), wefttest.Fail(status(503, nil)), wefttest.Say("ok"))
	res, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0), mw.MaxRetries(0)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "ok" || len(model.Requests()) != 4 {
		t.Errorf("MaxRetries(0): %v calls=%d, want ok after the default 3 retries", err, len(model.Requests()))
	}
	for name, build := range map[string]func(){
		"MaxRetries(-1)": func() { mw.MaxRetries(-1) },
		"BaseDelay(-1)":  func() { mw.BaseDelay(-1) },
		"MaxWait(-1)":    func() { mw.MaxWait(-time.Second) },
		"MaxTotal(-1)":   func() { mw.MaxTotal(-time.Second) },
	} {
		func() {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("%s did not panic", name)
				} else if s, _ := r.(string); !strings.HasPrefix(s, "weft: mw.") {
					t.Errorf("%s panic %v: want a weft: mw. message", name, r)
				}
			}()
			build()
		}()
	}
}

// A BaseDelay below 2ns has no jitter range; the backoff must return it
// unchanged rather than panicking inside rand.Int64N.
func TestRetryBaseDelayNanosecond(t *testing.T) {
	model := wefttest.Script(wefttest.Fail(status(503, nil)), wefttest.Say("ok"))
	res, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(time.Nanosecond)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "ok" {
		t.Errorf("BaseDelay(1ns): res=%v err=%v, want the retry to succeed", res, err)
	}
}

// core.ErrStreamIdle is retried like any transient failure.
func TestRetryRetriesIdleStreams(t *testing.T) {
	model := wefttest.Script(
		wefttest.Fail(fmt.Errorf("%w after 60s", core.ErrStreamIdle)),
		wefttest.Say("ok"),
	)
	res, err := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "ok" {
		t.Errorf("idle retry: res=%v err=%v", res, err)
	}
}

// The canonical composition, as mw/doc.go shows it: Fallback outside
// Retry retries the primary to exhaustion before switching models.
func TestRetryThenFallback(t *testing.T) {
	// Primary recovers on the third call: Retry saves the run, the
	// backup is never consulted.
	backup := wefttest.Script(wefttest.Say("never"))
	primary := wefttest.Script(wefttest.Fail(status(503, nil)), wefttest.Fail(status(503, nil)), wefttest.Say("from primary"))
	res, err := core.New(primary, core.WrapModel(mw.Fallback(backup), mw.Retry(mw.BaseDelay(0)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "from primary" || len(primary.Requests()) != 3 || len(backup.Requests()) != 0 {
		t.Errorf("retry-then-failover: text=%q err=%v primary=%d backup=%d",
			res.Text(), err, len(primary.Requests()), len(backup.Requests()))
	}
	// Primary stays down: every retry happens on the primary, then the
	// backup answers.
	backup = wefttest.Script(wefttest.Say("from backup"))
	primary = wefttest.Script(wefttest.Fail(status(503, nil)), wefttest.Fail(status(503, nil)), wefttest.Fail(status(503, nil)))
	res, err = core.New(primary, core.WrapModel(mw.Fallback(backup), mw.Retry(mw.BaseDelay(0), mw.MaxRetries(2)))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "from backup" || len(primary.Requests()) != 3 || len(backup.Requests()) != 1 {
		t.Errorf("failover after retries: text=%q err=%v primary=%d backup=%d",
			res.Text(), err, len(primary.Requests()), len(backup.Requests()))
	}
}

func TestRetryAfterParsing(t *testing.T) {
	now := time.Date(2026, 9, 14, 12, 0, 0, 0, time.UTC)
	if d, ok := mw.RetryAfter(status(429, map[string]string{"retry-after": "2.5"}), now); !ok || d != 2500*time.Millisecond {
		t.Errorf("seconds: %s %v", d, ok)
	}
	if d, ok := mw.RetryAfter(status(429, map[string]string{"retry-after-ms": "250", "retry-after": "9"}), now); !ok || d != 250*time.Millisecond {
		t.Errorf("ms wins: %s %v", d, ok)
	}
	date := now.Add(30 * time.Second).Format(http.TimeFormat)
	if d, ok := mw.RetryAfter(status(429, map[string]string{"retry-after": date}), now); !ok || d != 30*time.Second {
		t.Errorf("http date: %s %v", d, ok)
	}
	if _, ok := mw.RetryAfter(errors.New("plain"), now); ok {
		t.Error("plain error reported a retry-after")
	}
	// Review 2026-09-24 §3: ParseFloat accepts these, and the int64
	// conversion of the scaled value wraps negative — which used to
	// slip past the maxWait cap and sleep zero. They now report no
	// ask, so Retry falls back to backoff.
	// The bound itself is out too: float64(MaxInt64) rounds up to 2^63,
	// so a value landing exactly on MaxInt64/unit scales past int64.
	edge := strconv.FormatFloat(math.MaxInt64/float64(time.Second), 'f', -1, 64)
	for _, v := range []string{"1e19", "Infinity", "NaN", "-1", edge} {
		if d, ok := mw.RetryAfter(status(429, map[string]string{"retry-after": v}), now); ok {
			t.Errorf("retry-after %q reported %s; want no ask", v, d)
		}
	}
	if d, ok := mw.RetryAfter(status(429, map[string]string{"retry-after-ms": "1e16"}), now); ok {
		t.Errorf("retry-after-ms 1e16 reported %s; want no ask", d)
	}
	if code, ok := mw.HTTPStatus(fmt.Errorf("wrapped: %w", status(418, nil))); !ok || code != 418 {
		t.Errorf("HTTPStatus through wrapping = %d %v", code, ok)
	}
	if code, ok := mw.HTTPStatus(&genaiErr{Code: 503}); !ok || code != 503 {
		t.Errorf("Code field = %d %v", code, ok)
	}
}

type genaiErr struct{ Code int }

func (e *genaiErr) Error() string { return "genai" }

func TestRetryClassifierOverrideAndCancellation(t *testing.T) {
	model := wefttest.Script(wefttest.Fail(errors.New("custom")), wefttest.Say("ok"))
	agt := core.New(model, core.WrapModel(mw.Retry(mw.BaseDelay(0), mw.Classifier(func(err error) bool { return err.Error() == "custom" }))))
	if _, err := agt.Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Error(err)
	}
	// A canceled context ends the retry sleep with the ctx error.
	ctx, cancel := context.WithCancel(context.Background())
	model = wefttest.Script(wefttest.Fail(status(429, map[string]string{"retry-after": "30"})), wefttest.Say("never"))
	agt = core.New(model, core.WrapModel(mw.Retry()))
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	if _, err := agt.Generate(ctx, core.Prompt("x")); !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
}

func TestFallbackSwitchesOnErrorNotOnMaxTokens(t *testing.T) {
	backup := wefttest.Script(wefttest.Say("from backup"))
	primary := wefttest.Script(wefttest.Fail(fmt.Errorf("%w: image", core.ErrUnsupported)))
	agt := core.New(primary, core.WrapModel(mw.Fallback(backup)))
	res, err := agt.Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "from backup" {
		t.Errorf("text=%q err=%v", res.Text(), err)
	}
	// max_tokens is a finish, not a failure.
	backup = wefttest.Script(wefttest.Say("from backup"))
	primary = wefttest.Script(wefttest.Truncated("cut"))
	res, err = core.New(primary, core.WrapModel(mw.Fallback(backup))).Generate(context.Background(), core.Prompt("x"))
	if err != nil || res.Text() != "cut" || res.StopReason != core.StopMaxTokens || len(backup.Requests()) != 0 {
		t.Errorf("max_tokens: text=%q stop=%s backup calls=%d err=%v", res.Text(), res.StopReason, len(backup.Requests()), err)
	}
	// The kill switch and cancellation never fall through; the last
	// model's error surfaces when all fail.
	backup = wefttest.Script(wefttest.Say("never"))
	_, err = core.New(wefttest.Script(wefttest.Fail(core.ErrModelRequestsDenied)), core.WrapModel(mw.Fallback(backup))).Generate(context.Background(), core.Prompt("x"))
	if !errors.Is(err, core.ErrModelRequestsDenied) || len(backup.Requests()) != 0 {
		t.Errorf("kill switch fell through: %v", err)
	}
	last := errors.New("last")
	_, err = core.New(wefttest.Script(wefttest.Fail(errors.New("first"))),
		core.WrapModel(mw.Fallback(wefttest.Script(wefttest.Fail(last))))).Generate(context.Background(), core.Prompt("x"))
	if !errors.Is(err, last) {
		t.Errorf("all failed: err = %v, want the last", err)
	}
	// FallbackWhen with a predicate; identity is the primary's.
	backup = wefttest.Script(wefttest.Say("never"))
	m := mw.FallbackWhen(func(error) bool { return false }, backup)(wefttest.Script(wefttest.Fail(errors.New("x"))))
	if _, err := core.New(m).Generate(context.Background(), core.Prompt("x")); err == nil || len(backup.Requests()) != 0 {
		t.Error("predicate ignored")
	}
	if core.InfoOf(m) != (core.ModelInfo{Provider: "wefttest", Name: "script"}) {
		t.Errorf("Info = %+v", core.InfoOf(m))
	}
}

func TestLogRecordsRequestAndFinish(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	echo := core.Tool("echo", "", func(_ context.Context, _ struct{}) (string, error) { return "e", nil }, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "echo"}), wefttest.Fail(errors.New("down")))
	_, err := core.New(model, echo, core.WrapModel(mw.Log(logger))).Generate(context.Background(), core.Prompt("x"))
	if err == nil {
		t.Fatal("expected the scripted failure")
	}
	out := buf.String()
	for _, want := range []string{`msg="model request"`, `provider=wefttest`, `model=script`, `tools=1`,
		`msg="model finish"`, `reason=tool_calls`, `tool_calls=1`, `input_tokens=10`, `msg="model error"`, `err=down`} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %s:\n%s", want, out)
		}
	}
}

func TestRepairJSON(t *testing.T) {
	cases := map[string]string{
		`{"city":"Paris"}`:              `{"city":"Paris"}`,
		`{"city":"Par`:                  `{"city":"Par"}`,
		`{"a":1,`:                       `{"a":1}`,
		`{"a":{"b":[1,2`:                `{"a":{"b":[1,2]}}`,
		`{"a":`:                         `{"a":null}`,
		"```json\n{\"a\":1}\n```":       `{"a":1}`,
		"```JSON\n{\"a\":1}\n```":       `{"a":1}`, // case-insensitive tag
		"```javascript\n{\"a\":1}\n```": `{"a":1}`, // any language tag, not just json
		"```\n{\"a\":1}\n```":           `{"a":1}`,
		`{"s":"say \"hi\`:               `{"s":"say \"hi\\"}`,
		``:                              `{}`,
		// A raw NBSP / U+2028 / U+3000 ending a cut string is payload:
		// the tool gets it byte-for-byte (0.18.0 trimmed it away).
		"{\"s\":\"prix\u00a0": "{\"s\":\"prix\u00a0\"}",
		"{\"s\":\"a\u2028":    "{\"s\":\"a\u2028\"}",
		"{\"s\":\"b\u3000":    "{\"s\":\"b\u3000\"}",
		// ASCII whitespace around the document is still trimmed.
		" \n{\"a\":1\t\n ": `{"a":1}`,
	}
	for in, want := range cases {
		model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "t", Args: in}), wefttest.Say("ok"))
		var got json.RawMessage
		tool := core.RawTool("t", "", nil, func(_ context.Context, args json.RawMessage) (string, error) {
			got = args
			return "ok", nil
		}, core.Idempotent(), core.NoApproval())
		if _, err := core.New(model, tool, core.WrapModel(mw.RepairJSON())).Generate(context.Background(), core.Prompt("x")); err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Errorf("repair(%q) = %q, want %q", in, got, want)
		}
	}
	// A tool that is not Idempotent never runs on guessed
	// arguments — a cut is not closed, the model reads INVALID_INPUT —
	// while a fence is still stripped and whitespace trimmed (lossless).
	for in, want := range map[string]string{
		`{"to":"ali`:                 "",
		`{"a":1,`:                    "",
		"```json\n{\"a\":1}\n```":    `{"to":"","a":1}`,
		"```json\n{\"a\":1}\n``` \n": `{"to":"","a":1}`,
		"```json\n{\"a\":1":          "",
	} {
		for _, class := range []core.ToolOption{nil, core.IdempotentByKey()} { // nil: no class
			var got string
			ran := false
			send := core.Tool("send", "", func(_ context.Context, v struct {
				To string `json:"to"`
				A  int    `json:"a"`
			}) (string, error) {
				b, _ := json.Marshal(v)
				got, ran = string(b), true
				return "sent", nil
			}, core.NoApproval()).With(class)
			model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "send", Args: in}), wefttest.Say("ok"))
			res, err := core.New(model, send, core.WrapModel(mw.RepairJSON())).Generate(context.Background(), core.Prompt("x"))
			if err != nil {
				t.Fatal(err)
			}
			if want == "" {
				if r := res.Steps[0].Results[0]; ran || !r.IsError || !strings.HasPrefix(r.Content, "INVALID_INPUT") {
					t.Errorf("%v tool, cut %q: ran=%v result %+v; want INVALID_INPUT, never run", class, in, ran, r)
				}
				continue
			}
			if !ran || got != want {
				t.Errorf("%v tool, lossless %q: ran=%v got %q, want %q", class, in, ran, got, want)
			}
		}
	}
	// Unrepairable arguments pass through and fail decoding as before.
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "s", Args: `not json at all`}), wefttest.Say("ok"))
	s := core.Tool("s", "", func(_ context.Context, _ struct{}) (string, error) { return "", nil }, core.NoApproval())
	res, err := core.New(model, s, core.WrapModel(mw.RepairJSON())).Generate(context.Background(), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	if r := res.Steps[0].Results[0]; !r.IsError || !strings.HasPrefix(r.Content, "INVALID_INPUT") {
		t.Errorf("unrepairable = %+v", r)
	}
	// A stream error passes through unchanged: repair only touches tool
	// calls, never the terminal error.
	boom := errors.New("provider exploded")
	_, ferr := core.New(wefttest.Script(wefttest.Fail(boom)),
		core.WrapModel(mw.RepairJSON())).Generate(context.Background(), core.Prompt("x"))
	if !errors.Is(ferr, boom) {
		t.Errorf("stream error through RepairJSON = %v, want %v", ferr, boom)
	}
}

// --- tool middleware ---

func TestAuditLogsCause(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	cause := errors.New("pg: down")
	db := core.Tool("db", "", func(_ context.Context, _ struct{}) (string, error) {
		return "", &core.ToolError{Code: "DB", Message: "database unavailable", Err: cause}
	}, core.NoApproval())
	ok := core.Tool("ok", "", func(_ context.Context, _ struct{}) (string, error) { return "fine", nil }, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "db"}, wefttest.Call{Name: "ok"}), wefttest.Say("ok"))
	if _, err := core.New(model, db, ok, core.WrapTools(mw.Audit(logger))).Generate(context.Background(), core.RunID("run-1"), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{`msg="tool call"`, `run=run-1`, `step=0`, `tool=db`, `err="DB: database unavailable"`, `cause="pg: down"`, `tool=ok`, `result_bytes=4`} {
		if !strings.Contains(out, want) {
			t.Errorf("audit lacks %s:\n%s", want, out)
		}
	}
}

// Under the agent's Content(false) Audit's line carries neither the
// error text (model-visible content) nor the cause — a bridged line
// would store them on a content-on destination — only err_bytes and
// the code; a child agent without Content(false) logs them again.
func TestAuditContentOff(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	db := core.Tool("db", "", func(_ context.Context, _ struct{}) (string, error) {
		return "", &core.ToolError{Code: "DB", Message: "secret row 42", Err: errors.New("pg: secret")}
	}, core.NoApproval())
	child := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "db"}), wefttest.Say("ok")), db, core.WrapTools(mw.Audit(logger)))
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "db"}), wefttest.ToolCalls(wefttest.Call{Name: "kid"}), wefttest.Say("ok"))
	parent := core.New(model, db, core.Subagent("kid", "", child, core.NoApproval()), core.Content(false), core.WrapTools(mw.Audit(logger)))
	if _, err := parent.Generate(context.Background(), core.RunID("run-1"), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	var parentDB, childDB string
	for _, l := range lines {
		switch {
		case strings.Contains(l, "run=run-1 ") && strings.Contains(l, "tool=db"):
			parentDB = l
		case strings.Contains(l, "run=run-1/") && strings.Contains(l, "tool=db"):
			childDB = l
		}
	}
	if parentDB == "" || childDB == "" {
		t.Fatalf("missing lines:\n%s", buf.String())
	}
	if strings.Contains(parentDB, "secret") || !strings.Contains(parentDB, "err_bytes=17") || !strings.Contains(parentDB, "code=DB") {
		t.Errorf("content-off line = %s", parentDB)
	}
	if !strings.Contains(childDB, `err="DB: secret row 42"`) || !strings.Contains(childDB, `cause="pg: secret"`) {
		t.Errorf("child (content as the logger says) line = %s", childDB)
	}
}

func TestMapErrors(t *testing.T) {
	plain := core.Tool("plain", "", func(_ context.Context, _ struct{}) (string, error) {
		return "", errors.New("pq: duplicate key value violates unique constraint")
	}, core.NoApproval())
	coded := core.Tool("coded", "", func(_ context.Context, _ struct{}) (string, error) {
		return "", core.Errorf("NOT_FOUND", "no such order")
	}, core.NoApproval())
	custom := core.Tool("custom", "", func(_ context.Context, _ struct{}) (string, error) {
		return "", errors.New("timeout talking to billing")
	}, core.NoApproval())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "plain"}, wefttest.Call{Name: "coded"}, wefttest.Call{Name: "custom"}, wefttest.Call{Name: "nope"}, wefttest.Call{Name: "plain", Args: `[]`}),
		wefttest.Say("ok"),
	)
	var seen error
	audit := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			out, err := next(ctx, call)
			if call.Name == "plain" && call.Args != nil && string(call.Args) == "{}" {
				seen = err
			}
			return out, err
		}
	}
	mapper := mw.MapErrors(func(err error) error {
		if strings.Contains(err.Error(), "billing") {
			return core.Errorf("BILLING_UNAVAILABLE", "billing is unreachable, try later")
		}
		return nil // nil keeps the error
	})
	agt := core.New(model, plain, coded, custom, core.WrapTools(audit, mw.MapErrors(nil), mapper))
	res, err := agt.Generate(context.Background(), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	r := res.Steps[0].Results
	want := []string{
		`INTERNAL: tool "plain" failed`,
		`NOT_FOUND: no such order`,
		`BILLING_UNAVAILABLE: billing is unreachable, try later`,
		`NO_SUCH_TOOL: no tool named "nope"`,
		`INVALID_INPUT: tool "plain": expected object at the top level, got array`,
	}
	for i, w := range want {
		if !r[i].IsError || r[i].Content != w {
			t.Errorf("result %d = %q, want %q", i, r[i].Content, w)
		}
	}
	var te *core.ToolError
	if !errors.As(seen, &te) || te.Err == nil || !strings.Contains(te.Err.Error(), "duplicate key") {
		t.Errorf("the original error is not the INTERNAL cause: %v", seen)
	}
}

// The model reads none of a wrapper's words around a ToolError, and none
// of an error's that only looks like a cancellation; everything else
// still reads the whole error through the chain.
func TestMapErrorsHidesWhatWrapsTheAnswer(t *testing.T) {
	hung := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer hung.Close()
	cause := errors.New("no rows")
	inner := &core.ToolError{Code: "NOT_FOUND", Message: "no such row", Err: cause}
	fails := map[string]func(context.Context) error{
		"fetch": func(ctx context.Context) error {
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, hung.URL+"/v1?api_key=SECRET", nil)
			_, err := (&http.Client{Timeout: time.Millisecond}).Do(req)
			return err
		},
		"wrap":  func(context.Context) error { return fmt.Errorf("pq: password=SECRET: %w", inner) },
		"join":  func(context.Context) error { return errors.Join(errors.New("password=SECRET"), inner) },
		"retry": func(context.Context) error { return fmt.Errorf("SECRET: %w", core.ModelRetry("use ISO dates")) },
	}
	want := map[string]string{
		"fetch": `INTERNAL: tool "fetch" failed`,
		"wrap":  "NOT_FOUND: no such row",
		"join":  "NOT_FOUND: no such row",
		"retry": "RETRY: use ISO dates",
	}
	names := []string{"fetch", "wrap", "join", "retry"}
	for _, fn := range []func(error) error{nil, func(error) error { return core.Errorf("INTERNAL", "tool %q failed", "fetch") }} {
		opts := []core.Option{core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				out, err := next(ctx, call)
				if call.Name == "wrap" && !errors.Is(err, cause) {
					t.Errorf("the cause is lost: %v", err)
				}
				return out, err
			}
		}, mw.MapErrors(fn))}
		var calls []wefttest.Call
		for _, name := range names {
			opts = append(opts, core.Tool(name, "", func(ctx context.Context, _ struct{}) (string, error) { return "", fails[name](ctx) }, core.NoApproval()))
			calls = append(calls, wefttest.Call{Name: name})
		}
		res, err := core.New(wefttest.Script(wefttest.ToolCalls(calls...), wefttest.Say("ok")), opts...).Generate(context.Background(), core.Prompt("x"))
		if err != nil {
			t.Fatal(err)
		}
		for i, name := range names {
			if got := res.Steps[0].Results[i].Content; got != want[name] {
				t.Errorf("%s: the model reads %q, want %q", name, got, want[name])
			}
		}
	}
}

// A run canceled under a tool leaves the cancellation in its transcript,
// which a later run may send to a model, never the words around it.
func TestMapErrorsHidesWhatWrapsACancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	tool := core.Tool("fetch", "", func(ctx context.Context, _ struct{}) (string, error) {
		cancel()
		return "", fmt.Errorf("Get https://internal/?key=SECRET: %w", ctx.Err())
	}, core.Idempotent(), core.NoApproval())
	_, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "fetch"})), tool, core.WrapTools(mw.MapErrors(nil))).Generate(ctx, core.Prompt("x"))
	var re *core.RunError
	if !errors.As(err, &re) || !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want a canceled run", err)
	}
	if got := re.Result.Steps[0].Results[0].Content; got != "context canceled" {
		t.Errorf("the transcript holds %q", got)
	}
}

func TestMapErrorsPassesLoopErrorsThrough(t *testing.T) {
	slow := core.Tool("slow", "", func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}, core.Timeout(20*time.Millisecond), core.NoApproval())
	gated := core.Tool("gated", "", func(_ context.Context, _ struct{}) (string, error) { return "", nil }, core.RequireApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "slow"}, wefttest.Call{Name: "gated"}), wefttest.Say("ok"))
	res, err := core.New(model, slow, gated, core.WrapTools(mw.MapErrors(nil))).Generate(context.Background(), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	if r := res.Steps[0].Results[0]; !strings.Contains(r.Content, "did not answer within 20ms") {
		t.Errorf("timeout through MapErrors = %+v", r)
	}
	if len(res.ToolApprovals) != 1 {
		t.Errorf("approval through MapErrors: pending = %v", res.ToolApprovals)
	}
}

// Every model middleware in the reference set forwards the inner
// model's identity (the Info convention, checked).
func TestMiddlewaresForwardInfo(t *testing.T) {
	for _, m := range []core.ModelMiddleware{
		mw.Retry(mw.MaxRetries(2)),
		mw.Fallback(wefttest.Script()),
		mw.FallbackWhen(func(error) bool { return true }, wefttest.Script()),
		mw.Log(slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))),
		mw.RepairJSON(),
	} {
		wefttest.CheckMiddleware(t, m)
	}
}

// The Unwrap convention (step 1.1, ADR 0006 note): every model
// middleware in this package declares the model it wraps, so callers
// walk a chain without knowing the wrapper types. Fallback names the
// primary — the chain's first model, the same one its Info reports.
func TestUnwrapConvention(t *testing.T) {
	base := wefttest.Script(wefttest.Say("x"))
	backup := wefttest.Script(wefttest.Say("y"))
	wrappers := map[string]core.Model{
		"retry":      mw.Retry()(base),
		"fallback":   mw.Fallback(backup)(base),
		"log":        mw.Log(slog.New(slog.NewTextHandler(io.Discard, nil)))(base),
		"repairjson": mw.RepairJSON()(base),
	}
	for name, m := range wrappers {
		if got := core.Unwrap(m); got != core.Model(base) {
			t.Errorf("%s: Unwrap = %#v, want the wrapped primary", name, got)
		}
	}
	if got := core.Unwrap(base); got != nil {
		t.Errorf("Unwrap on a non-wrapper = %#v, want nil", got)
	}
}

// mutatingModel checks every request it is handed against the
// original, then writes into every field the request's godoc lets a
// model reassign — a knob's value, a Stop element, a message, a part,
// a tool — and fails its first fails calls with a retryable error.
type mutatingModel struct {
	t     *testing.T
	name  string
	fails int
	calls int
}

func (m *mutatingModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.calls++
	if got := describeRequest(req); got != originalRequestDesc {
		m.t.Errorf("%s call %d was handed a request an earlier attempt wrote into:\n got %s\nwant %s", m.name, m.calls, got, originalRequestDesc)
	}
	*req.Params.Temperature = 0.9
	*req.Params.MaxTokens = 1
	req.Params.Stop[0] = "WROTE"
	req.Messages[0].Content[0] = core.TextPart{Text: "ATTEMPT"}
	req.Messages[1] = core.User("REPLACED")
	req.Tools[0] = nil
	if m.calls <= m.fails {
		return func(yield func(core.ModelEvent, error) bool) { yield(nil, core.ErrStreamIdle) }
	}
	return wefttest.Script(wefttest.Say("ok")).Stream(ctx, req)
}

const originalRequestDesc = "temp=0.2 max=64 stop=END msg0=first msg1=second tool0=lookup"

func describeRequest(req core.ModelRequest) string {
	s := "temp=?"
	if p := req.Params.Temperature; p != nil {
		s = "temp=" + strconv.FormatFloat(*p, 'g', -1, 64)
	}
	if p := req.Params.MaxTokens; p != nil {
		s += " max=" + strconv.Itoa(*p)
	}
	s += " stop=" + strings.Join(req.Params.Stop, ",")
	for i, msg := range req.Messages {
		s += fmt.Sprintf(" msg%d=%s", i, msg.Text())
	}
	if len(req.Tools) > 0 {
		if req.Tools[0] == nil {
			s += " tool0=nil"
		} else {
			s += " tool0=" + req.Tools[0].Name
		}
	}
	return s
}

func originalRequest() (core.ModelRequest, *float64) {
	temp, maxTok := 0.2, 64
	lookup := core.Tool("lookup", "Look something up.", func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval())
	return core.ModelRequest{
		Messages: []core.Message{core.User("first"), core.User("second")},
		Tools:    []*core.ToolDef{lookup},
		Params:   core.RequestParams{Temperature: &temp, MaxTokens: &maxTok, Stop: []string{"END"}},
	}, &temp
}

// mw.Retry and mw.Fallback hand each attempt its own copy of the
// request's slices and Params (0.18.1): what a failed attempt's model
// — or a middleware inside the layer — wrote into its request never
// reaches the next attempt, nor the caller's request and variables.
func TestRetryAndFallbackAttemptsGetTheirOwnRequest(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T) (core.Model, []*mutatingModel)
	}{
		{"Retry", func(t *testing.T) (core.Model, []*mutatingModel) {
			x := &mutatingModel{t: t, name: "x", fails: 2}
			return mw.Retry(mw.BaseDelay(0))(x), []*mutatingModel{x}
		}},
		{"Fallback", func(t *testing.T) (core.Model, []*mutatingModel) {
			p := &mutatingModel{t: t, name: "primary", fails: 1}
			b1 := &mutatingModel{t: t, name: "backup1", fails: 1}
			b2 := &mutatingModel{t: t, name: "backup2"}
			return mw.Fallback(b1, b2)(p), []*mutatingModel{p, b1, b2}
		}},
		{"Retry(Fallback(Retry))", func(t *testing.T) (core.Model, []*mutatingModel) {
			x := &mutatingModel{t: t, name: "x", fails: 100}
			y := &mutatingModel{t: t, name: "y", fails: 1}
			inner := mw.Retry(mw.BaseDelay(0), mw.MaxRetries(1))(x)
			return mw.Retry(mw.BaseDelay(0), mw.MaxRetries(1))(mw.Fallback(y)(inner)), []*mutatingModel{x, y}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			model, inner := tc.build(t)
			req, temp := originalRequest()
			var text string
			for ev, err := range model.Stream(context.Background(), req) {
				if err != nil {
					t.Fatal(err)
				}
				if d, ok := ev.(core.ModelTextDelta); ok {
					text += d.Text
				}
			}
			if text != "ok" {
				t.Errorf("text = %q", text)
			}
			calls := 0
			for _, m := range inner {
				calls += m.calls
			}
			if calls < 3 {
				t.Fatalf("only %d attempts ran", calls)
			}
			if got := describeRequest(req); got != originalRequestDesc || *temp != 0.2 {
				t.Errorf("the caller's request was written into: %s (temp %v)", got, *temp)
			}
		})
	}
}

// RepairJSON closes truncated submit_output arguments: the Output tool
// has no effect beyond the transcript, so it is Idempotent and its cut
// arguments are repaired like a lookup's.
func TestRepairJSONClosesSubmitOutput(t *testing.T) {
	type V struct {
		City string `json:"city"`
	}
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "submit_output", Args: `{"city":"Par`}))
	v, _, err := core.GenerateAs[V](context.Background(),
		core.New(model, core.Output[V](), core.WrapModel(mw.RepairJSON())), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	if v.City != "Par" {
		t.Errorf("submitted %+v, want the cut arguments closed", v)
	}
}
