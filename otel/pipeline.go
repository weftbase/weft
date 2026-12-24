package otel

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/weftbase/weft/version"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otlploghttp "go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	otlptracehttp "go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/semconv/v1.41.0"
)

// envGetenv is the one environment seam (tests swap it); the core reads
// no environment variable — this module does, here only.
var envGetenv = os.Getenv

// Instrumentation names, shared with the core's.
const (
	instrumentationName = "github.com/weftbase/weft/core"
	eventHeartbeat      = "weft.heartbeat"
)

// Pipeline is the running fan-out: one TracerProvider and one
// LoggerProvider, one processor chain per destination, one run tracker.
// Create it with Start (or Install, which never fails).
type Pipeline struct {
	tp *sdktrace.TracerProvider
	lp *LoggerProvider

	dests []*destRuntime

	tracker  *runTracker
	bridge   bridgeState // the slog bridge (slog.go)
	beatMu   sync.Mutex
	beatStop chan struct{}
	beatDone chan struct{}
	beatCfg  time.Duration

	// Shutdown's once: the first call runs it and closes closed; every
	// other call waits for that (or its own context) and returns
	// closeErr, written before closed closes.
	closing  atomic.Bool
	closed   chan struct{}
	closeErr error
}

// TracerProvider returns the pipeline's tracer provider.
func (p *Pipeline) TracerProvider() *sdktrace.TracerProvider { return p.tp }

// LoggerProvider returns the pipeline's logger provider: the SDK's,
// carrying the raw-record marker (RawBodies).
func (p *Pipeline) LoggerProvider() *LoggerProvider { return p.lp }

// LoggerProvider is the pipeline's OpenTelemetry logger provider: the
// SDK provider every method of which it forwards. Unwrap hands the core
// the same provider carrying the pipeline's development markers (raw
// wire bodies, the dev detail level; read them with
// platform.RawBodiesOn and platform.DevDetailOn); a stock SDK provider
// has none, so an agent handed one never records wire bodies or layer
// spans, whatever its processors answer Enabled.
type LoggerProvider struct {
	*sdklog.LoggerProvider
	marked *markedProvider
}

// Unwrap returns the provider the core asks for the development
// markers: the same SDK provider, with the markers this pipeline was
// started with (the Unwrap chain the core walks for its markers).
func (p *LoggerProvider) Unwrap() log.LoggerProvider { return p.marked }

// markedProvider is the SDK provider plus the duck-typed markers the
// core asks before it builds a raw record (RawBodies, ADR 0028 §12) or
// starts a layer span (DevDetail, ADR 0016's 2026-10-26 amendment);
// the destinations still decide (first-party ones with content on
// only).
type markedProvider struct {
	*sdklog.LoggerProvider
	raw    bool
	detail bool
}

// RawBodies is the marker core.Reporter.WantsRaw asks for:
// platform.RawBodies(true) and the dev gate at Start.
func (p *markedProvider) RawBodies() bool { return p != nil && p.raw }

// DevDetail is the marker the core asks before it starts a layer span
// or keeps a repair's original arguments: platform.DevDetail() and the
// dev gate at Start.
func (p *markedProvider) DevDetail() bool { return p != nil && p.detail }

// Destinations names the destinations the pipeline built, in order —
// each one's label (Name, or the kind's: "otlp", "otlp(env)",
// "datadog", …). A destination Install skipped is not among them.
func (p *Pipeline) Destinations() []string {
	out := make([]string, len(p.dests))
	for i, rt := range p.dests {
		out[i] = rt.name
	}
	return out
}

// ForceFlush flushes every destination, all at once: each
// destination's span and log chains flush on their own goroutines
// under ctx, so a slow or hung destination costs only its own data,
// never the budget of the one behind it (flushed through the providers
// they go one after another).
func (p *Pipeline) ForceFlush(ctx context.Context) error {
	var flushes []func(context.Context) error
	for _, rt := range p.dests {
		if rt.spanProc != nil {
			flushes = append(flushes, rt.spanProc.ForceFlush)
		}
		if rt.logProc != nil {
			flushes = append(flushes, rt.logProc.ForceFlush)
		}
	}
	errs := make(chan error, len(flushes))
	for _, flush := range flushes {
		go func() { errs <- flush(ctx) }()
	}
	var err error
	for range flushes {
		select {
		case e := <-errs:
			err = errors.Join(err, e)
		case <-ctx.Done():
			// A flush that ignores its context is not waited for.
			return errors.Join(err, ctx.Err())
		}
	}
	return err
}

// Shutdown runs S2.4's order: stop heartbeats → flush every destination
// in parallel → shut down the providers → shut every Sink's exporters
// down last. Every wait in it is bounded by ctx: a destination stuck in
// a write (a Sink behind another process's lock, a hung exporter) costs
// the caller its context, never more. The flush takes at most half of
// what ctx has left (5 s at most), so the providers' own shutdown — the
// batch processors' last export — always gets a slice of its own.
//
// Loss is reported, never silent: Shutdown returns the flush's
// and every provider's and Sink's shutdown errors joined, and, when any
// record was lost during the pipeline's life or its shutdown — a failed
// or abandoned export, a full queue's refusal, a record a destination
// could not shape safely — a *LossError matching ErrRecordsLost that
// counts them per destination. Records a destination's policy filtered
// by design (deltas under NoDeltas, raw bodies a third party never
// takes) are not losses. Shutdown runs once; a concurrent or later call
// returns the first's result, or its own ctx's error should that come
// first.
func (p *Pipeline) Shutdown(ctx context.Context) error {
	if !p.closing.CompareAndSwap(false, true) {
		select {
		case <-p.closed:
			return p.closeErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer close(p.closed)
	// The default logger first (Slog): the program's lines go back to
	// where they went before, while every destination is still open.
	if p.bridge.restore != nil {
		p.bridge.restore()
	}
	// Installed stops handing this pipeline out first: a wrapper's
	// accessor never hands out a Sink being closed.
	installedMu.Lock()
	if installedPipeline == p {
		installedPipeline = nil
	}
	installedMu.Unlock()
	p.stopHeartbeat(ctx)
	flushCtx, cancel := context.WithTimeout(ctx, flushBudget(ctx))
	err := p.ForceFlush(flushCtx)
	cancel()
	if err != nil {
		err = fmt.Errorf("otel: flush: %w", err)
	}
	if p.lp != nil {
		if e := p.lp.Shutdown(ctx); e != nil {
			err = errors.Join(err, fmt.Errorf("otel: logger provider shutdown: %w", e))
		}
	}
	if p.tp != nil {
		if e := p.tp.Shutdown(ctx); e != nil {
			err = errors.Join(err, fmt.Errorf("otel: tracer provider shutdown: %w", e))
		}
	}
	for _, rt := range p.dests {
		err = errors.Join(err, rt.closeSink(ctx))
	}
	if lost := p.lossError(); lost != nil {
		err = errors.Join(lost, err)
	}
	p.closeErr = err
	return p.closeErr
}

// flushBudget is the share of ctx Shutdown's flush may spend: half of
// what is left, at most 5 s (5 s without a deadline).
func flushBudget(ctx context.Context) time.Duration {
	const most = 5 * time.Second
	dl, ok := ctx.Deadline()
	if !ok {
		return most
	}
	return min(most, time.Until(dl)/2)
}

// ErrRecordsLost is what Pipeline.Shutdown's error matches when any
// record was lost during the pipeline's life: errors.Is(err,
// otel.ErrRecordsLost); errors.As a *LossError for the counts.
var ErrRecordsLost = errors.New("otel: records lost")

// LossError counts the records a pipeline lost, per destination name:
// failed or abandoned exports, a full queue's refusals, records a
// destination could not shape safely — not those a destination's policy
// filters by design. It matches ErrRecordsLost.
type LossError struct {
	Lost          int64            // the total
	ByDestination map[string]int64 // destination name → records lost
}

func (e *LossError) Error() string {
	names := make([]string, 0, len(e.ByDestination))
	for n := range e.ByDestination {
		names = append(names, n)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = fmt.Sprintf("%s=%d", n, e.ByDestination[n])
	}
	return fmt.Sprintf("otel: %d records lost (%s)", e.Lost, strings.Join(parts, ", "))
}

// Is matches ErrRecordsLost.
func (e *LossError) Is(target error) bool { return target == ErrRecordsLost }

// lossError is the pipeline's losses so far, nil when none.
func (p *Pipeline) lossError() *LossError {
	var e *LossError
	for _, rt := range p.dests {
		if rt.drops == nil {
			continue
		}
		if n := rt.drops.lost(); n > 0 {
			if e == nil {
				e = &LossError{ByDestination: map[string]int64{}}
			}
			e.Lost += n
			e.ByDestination[rt.name] += n
		}
	}
	return e
}

// stopHeartbeat stops the heartbeat goroutine and waits for it under
// ctx. The goroutine checks stop between records, so the wait is at
// most the one emit in flight — and no longer than ctx even when that
// emit is stuck in a destination: an emit is a provider operation,
// which the provider's own Shutdown bounds by the same ctx.
func (p *Pipeline) stopHeartbeat(ctx context.Context) {
	p.beatMu.Lock()
	stop, done := p.beatStop, p.beatDone
	p.beatStop, p.beatDone = nil, nil
	p.beatMu.Unlock()
	if stop == nil {
		return
	}
	close(stop)
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// Start builds and starts the pipeline: one provider pair, the run
// tracker, one processor chain per destination (explicit options and
// environment combined, de-duplicated with the explicit destination
// winning). It fails on a negative number or duration in any option (0
// is each one's default), and if any destination fails to build — what was
// already built is shut down again, exporters handed to Exporters
// included; NoGlobal leaves the OTel globals alone (tests).
func Start(ctx context.Context, opts ...Option) (*Pipeline, error) {
	var cfg config
	for _, o := range opts {
		o.apply(&cfg)
	}
	if err := cfg.invalidValue(); err != nil {
		return nil, err
	}
	if cfg.heartbeat == 0 {
		cfg.heartbeat = defaultHeartbeat
	}
	dests := append([]dest{}, cfg.dests...)
	if !cfg.noEnv {
		env := append(append([]dest{}, cfg.env...), envDestinations(envGetenv)...)
		dests = append(dests, dedupe(cfg.dests, env)...)
	}
	if len(dests) == 0 {
		if len(cfg.fallback) == 0 {
			return nil, ErrNoDestinations
		}
		dests = append(dests, cfg.fallback...)
	}
	// RawBodies is a development switch (ADR 0028 §12): kept only when
	// the dev gate holds (devGate: WEFT_ENV=dev read from the
	// environment, or DevMode under NoEnv or with WEFT_ENV unset; an
	// explicit WEFT_ENV other than dev wins over DevMode). A refusal is
	// one WARN naming its cause, and DevMode opening the gate one INFO,
	// after a successful build (Install may call Start more than once).
	dev, byDevMode, refusal := devGate(cfg)
	rawRefused := cfg.rawBodies && !dev
	if rawRefused {
		cfg.rawBodies = false
	}
	detailRefused := cfg.devDetail && !dev
	if detailRefused {
		cfg.devDetail = false
	}
	// Blocking is the same kind of switch: a destination that waits
	// for queue room slows the app, which only development may ask for.
	blockingRefused := false
	if !dev {
		for i := range dests {
			if dests[i].blocking {
				// A Sink has no queue and ignores Blocking: nothing to
				// refuse, so nothing to warn about.
				dests[i].blocking = false
				blockingRefused = blockingRefused || dests[i].kind != destSink
			}
		}
	}
	res, resErr := buildResource(cfg)
	p, failed := build(ctx, cfg, dests, res)
	if failed != nil {
		return nil, failed
	}
	if resErr != nil {
		// After a successful build, so an Install that tries again warns
		// once.
		slog.Warn("weft/otel: part of the resource was left out; recording goes on with the rest", "err", resErr.Error())
	}
	switch {
	case refusal.devMode && (rawRefused || blockingRefused || detailRefused):
		// One line for every switch: DevMode itself was overruled.
		slog.Warn("otel: DevMode ignored: "+refusal.reason,
			"hint", refusal.hint+"; RawBodies, DevDetail and Blocking stay off")
	default:
		if rawRefused {
			slog.Warn("otel: RawBodies ignored: "+refusal.reason,
				"hint", "to record provider wire bodies, "+refusal.hint)
		}
		if detailRefused {
			slog.Warn("otel: DevDetail ignored: "+refusal.reason,
				"hint", "to record one span per middleware layer, "+refusal.hint)
		}
		if blockingRefused {
			slog.Warn("otel: Blocking ignored: "+refusal.reason,
				"hint", "a full queue refuses records (counted, warned); to wait instead, "+refusal.hint+"; or raise otel.QueueSize")
		}
	}
	// DevMode opening the gate is never silent: a binary that ships it
	// says so at Start.
	if byDevMode && cfg.rawBodies {
		slog.Info("otel: raw bodies on by otel.DevMode()",
			"hint", "every model call's provider request and response is recorded (first-party destinations); a production binary never sets DevMode")
	}
	if byDevMode && cfg.devDetail {
		slog.Info("otel: dev detail on by platform.DevDetail() under otel.DevMode()",
			"hint", "every model and tool call records one span per middleware layer (first-party destinations); a production binary never sets DevMode")
	}
	if byDevMode && hasBlocking(dests) {
		slog.Info("otel: Blocking on by otel.DevMode()",
			"hint", "a full queue waits up to 5 s for room; a production binary never sets DevMode")
	}
	if !cfg.noGlobal {
		registerGlobals(p)
		if cfg.slog {
			p.installSlog()
		}
	}
	return p, nil
}

// ErrNoDestinations is Start's answer when nothing is configured: no
// destination option, no environment destination and no Fallback.
// Install answers it with one INFO line and a no-op.
var ErrNoDestinations = errors.New("otel: no destinations configured")

// errAllFailed is Install's WARN-and-skip mode ending with nothing
// built. Not ErrNoDestinations: a program that named its destinations
// does not get a Fallback destination behind its back (Install falls
// back only when every failed destination came from the environment).
var errAllFailed = errors.New("otel: every destination failed to build")

// Install starts the pipeline and registers it globally. It never
// fails the program over its environment: a destination that cannot be
// built is logged (slog, WARN) and skipped. It panics on a negative
// number or duration in an option (0 is each one's default) — a bug in
// the program, refused where Start would return it. With nothing configured —
// no destination option, no OTEL_EXPORTER_OTLP_ENDPOINT, no Fallback —
// it records nothing: one INFO line says how to configure a
// destination, and the returned function is a no-op. When no
// destination option was passed and every environment destination
// failed to build, it uses the Fallback destinations with one WARN, if
// there are any; a program that passed its own destinations gets no
// destination it did not name. The returned function flushes and shuts
// everything down; call it on exit.
func Install(opts ...Option) func() {
	// NoGlobal is Start's test escape hatch; Install always registers.
	// dropFailed from the first attempt: each destination is built
	// once (a failed Start shuts down what it built, which a retry over
	// the same Exporters would then be handed dead).
	opts = append(append([]Option{}, opts...), forceGlobal{}, dropFailed{})
	p, err := Start(context.Background(), opts...)
	switch {
	case errors.Is(err, errInvalidValue):
		// A bug in the program, not in its environment: Install has no
		// error to return it in.
		panic(err)
	case errors.Is(err, ErrNoDestinations):
		slog.Info("weft/otel: no destination configured; recording nothing",
			"hint", "set OTEL_EXPORTER_OTLP_ENDPOINT, or pass a destination to otel.Install (otel.OTLP, otel.Exporters, otel.Sink)")
		return func() {}
	case errors.Is(err, errAllFailed) && !explicitDestinations(opts) && hasFallback(opts):
		// Only environment destinations were configured and none built:
		// the fallback rather than recording nothing. A program that
		// named its own destinations is never handed one.
		slog.Warn("weft/otel: every environment destination failed to build; using the fallback destination")
		p, err = Start(context.Background(), append(opts, NoEnv())...)
	}
	if err != nil {
		slog.Warn("weft/otel: install failed", "err", err.Error())
		return func() {}
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			// Loss at exit is said, never silent.
			slog.Warn("weft/otel: shutdown", "err", err.Error())
		}
	}
}

// explicitDestinations reports whether opts name any destination
// (Sink, Datadog, Langfuse, OTLP, Exporters), Fallback's aside.
func explicitDestinations(opts []Option) bool { return len(configOf(opts).dests) > 0 }

// hasFallback reports whether opts carry Fallback destinations.
func hasFallback(opts []Option) bool { return len(configOf(opts).fallback) > 0 }

func configOf(opts []Option) config {
	var c config
	for _, o := range opts {
		o.apply(&c)
	}
	return c
}

// forceGlobal clears the NoGlobal flag (Install always registers).
type forceGlobal struct{}

func (forceGlobal) apply(c *config) { c.noGlobal = false }

// dropFailed makes Start skip destinations that fail to build instead
// of failing (Install's WARN-and-skip).
type dropFailed struct{}

func (dropFailed) apply(c *config) { c.dropFailed = true }

const defaultHeartbeat = 10 * time.Second

// rawBatchSize is a raw-taking batch destination's log batch size under
// RawBodies (ADR 0028 §12): 16 ordinary raw records (≈ 650 KiB each)
// stay under Studio's 16 MiB ingest body limit in one export.
const rawBatchSize = 16

// rawExportBytes bounds one log export of a raw-taking batch
// destination by bytes (ADR 0028 §12): a raw record's worst case is
// ≈ 3 MiB (two 256 KiB bodies of control bytes, each escaped to six
// bytes in JSON), so 16 of them would be ≈ 48 MiB and Studio's ingest
// (weftbase's studio/ingest.MaxBody, 16 MiB) would refuse the whole batch — every
// record in it lost. A batch whose records sum past this is exported in
// several calls; 4 MiB of margin covers the OTLP envelope. Ordinary
// batches (16 × ≈ 650 KiB) fit in one call, as before.
const rawExportBytes = 12 << 20

// byteSplitLogExporter exports a batch in consecutive chunks of at most
// limit estimated bytes (recordBytes); a record over the limit alone is
// exported alone. Each chunk is its own Export, so a failure loses (and
// the counting exporter beneath counts) only that chunk.
type byteSplitLogExporter struct {
	sdklog.Exporter
	limit int
}

func (e byteSplitLogExporter) Export(ctx context.Context, recs []sdklog.Record) error {
	var errs []error
	start, size := 0, 0
	for i := range recs {
		n := recordBytes(&recs[i])
		if i > start && size+n > e.limit {
			if err := e.Exporter.Export(ctx, recs[start:i]); err != nil {
				errs = append(errs, err)
			}
			start, size = i, 0
		}
		size += n
	}
	if start < len(recs) {
		if err := e.Exporter.Export(ctx, recs[start:]); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// recordBytes estimates a log record's encoded size: its body's and
// attributes' keys and values, plus a fixed allowance for the rest.
func recordBytes(r *sdklog.Record) int {
	n := 64 + len(r.EventName()) + valueBytes(r.Body())
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		n += 8 + len(kv.Key) + valueBytes(kv.Value)
		return true
	})
	return n
}

// valueBytes estimates a value's encoded size.
func valueBytes(v attribute.Value) int {
	switch v.Type() {
	case attribute.STRING:
		return 4 + len(v.AsString())
	case attribute.BYTESLICE:
		return 4 + len(v.AsByteSlice())
	case attribute.STRINGSLICE:
		n := 4
		for _, e := range v.AsStringSlice() {
			n += 4 + len(e)
		}
		return n
	case attribute.SLICE:
		n := 4
		for _, e := range v.AsSlice() {
			n += valueBytes(e)
		}
		return n
	case attribute.MAP:
		n := 4
		for _, kv := range v.AsMap() {
			n += 8 + len(kv.Key) + valueBytes(kv.Value)
		}
		return n
	case attribute.BOOLSLICE:
		return 4 + 2*len(v.AsBoolSlice())
	case attribute.INT64SLICE:
		return 4 + 12*len(v.AsInt64Slice())
	case attribute.FLOAT64SLICE:
		return 4 + 12*len(v.AsFloat64Slice())
	default:
		return 12
	}
}

// build assembles the pipeline from the config and destinations. On
// failure nothing stays behind: every destination already built is
// released (its processors' goroutines, its exporters, its database).
func build(ctx context.Context, cfg config, dests []dest, res *sdkresource.Resource) (p *Pipeline, failed error) {
	p = &Pipeline{tracker: newRunTracker(), closed: make(chan struct{})}
	p.beatCfg = cfg.heartbeat

	var spanProcs []sdktrace.SpanProcessor
	var logProcs []sdklog.Processor
	spanProcs = append(spanProcs, &trackerSpanProc{t: p.tracker}, bridgeSpanProc{p: p})
	logProcs = append(logProcs, p.tracker)

	var built []*destRuntime
	for _, d := range dests {
		rt, err := buildDest(ctx, d, cfg)
		if err != nil {
			if cfg.dropFailed {
				slog.Warn("weft/otel: destination skipped", "dest", d.name, "err", err.Error())
				continue
			}
			for _, b := range built {
				b.release(ctx)
			}
			return nil, fmt.Errorf("otel: destination %s: %w", d.name, err)
		}
		built = append(built, rt)
		p.dests = built
		if rt.spanProc != nil {
			spanProcs = append(spanProcs, rt.spanProc)
		}
		if rt.logProc != nil {
			logProcs = append(logProcs, rt.logProc)
		}
	}
	if len(built) == 0 {
		return nil, errAllFailed
	}
	tpOpts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(runEndSampler{samplerOf(cfg)}),
	}
	for _, sp := range spanProcs {
		tpOpts = append(tpOpts, sdktrace.WithSpanProcessor(sp))
	}
	p.tp = sdktrace.NewTracerProvider(tpOpts...)
	lpOpts := []sdklog.LoggerProviderOption{sdklog.WithResource(res)}
	for _, lp := range logProcs {
		lpOpts = append(lpOpts, sdklog.WithProcessor(lp))
	}
	sdkLP := sdklog.NewLoggerProvider(lpOpts...)
	p.lp = &LoggerProvider{LoggerProvider: sdkLP, marked: &markedProvider{LoggerProvider: sdkLP, raw: cfg.rawBodies, detail: cfg.devDetail}}
	p.bridge.logger = p.lp.Logger(bridgeScope)
	p.startHeartbeat()
	return p, nil
}

// destRuntime is one built destination.
type destRuntime struct {
	name     string
	tags     []any // the destination's Tag tags (platform.Tags)
	drops    *dropCounter
	spanProc sdktrace.SpanProcessor
	logProc  sdklog.Processor
	// sinkSpan and sinkLog are a Sink's exporters, which closeSink shuts
	// down after the providers — whichever signal they serve: one a
	// disabled signal leaves unused is still the Sink's to close.
	sinkSpan sdktrace.SpanExporter
	sinkLog  sdklog.Exporter
	// sinkGates bound the Sink's exports, one per signal it serves;
	// closeSink settles them before the exporters' Shutdown.
	sinkGates []*sinkGate
	// logExp is the exporter the log batch processor exports through
	// (nil for a Sink, whose simple processor exports synchronously) —
	// kept so a test can pin the chain's shape (the raw byte split)
	// without depending on how a batch happens to form.
	logExp sdklog.Exporter
}

// release shuts a built destination down outside a provider — the
// build-failure path, where no provider exists yet to do it: the batch
// processors' goroutines end, the exporters close, a Sink's too.
func (rt *destRuntime) release(ctx context.Context) {
	if rt.spanProc != nil {
		_ = rt.spanProc.Shutdown(ctx)
	}
	if rt.logProc != nil {
		_ = rt.logProc.Shutdown(ctx)
	}
	_ = rt.closeSink(ctx)
}

// closeSink shuts a Sink's exporters down, once each. The simple
// processors' Shutdown reaches only the sinkSpanExporter and
// sinkLogExporter wrappers (a no-op), so the Sink's own exporters close
// here, last: the store outlives every flush. An abandoned export still
// inside Export is waited for first (sinkGate.settle); when it does not
// return in time the exporters are left open — never shut down under a
// running Export — and the error says so.
func (rt *destRuntime) closeSink(ctx context.Context) error {
	if rt.sinkSpan == nil && rt.sinkLog == nil {
		return nil
	}
	for _, g := range rt.sinkGates {
		if e := g.settle(ctx); e != nil {
			rt.sinkSpan, rt.sinkLog = nil, nil
			return fmt.Errorf("otel: sink %q: an abandoned export was still running at shutdown (%w); its exporters were not shut down, never under a running export", rt.name, e)
		}
	}
	var err error
	if rt.sinkSpan != nil {
		err = errors.Join(err, rt.sinkSpan.Shutdown(ctx))
		rt.sinkSpan = nil
	}
	if rt.sinkLog != nil {
		err = errors.Join(err, rt.sinkLog.Shutdown(ctx))
		rt.sinkLog = nil
	}
	return err
}

// buildDest builds one destination's exporters and processor chains.
// A destination that fails partway releases what it had built.
func buildDest(ctx context.Context, d dest, cfg config) (_ *destRuntime, err error) {
	rt := &destRuntime{name: d.name, tags: d.tags}
	defer func() {
		if err != nil {
			rt.release(ctx)
		}
	}()
	content := d.contentOn()
	contentCfg := d.contentConfig(cfg.content)
	// The drop counter's logger is fixed here, at construction, before
	// any goroutine can emit (dropped()'s old lazy assignment raced
	// concurrent runs — the atomics guarded the counters, not the
	// field).
	drops := newDropCounter(d.name)
	rt.drops = drops

	logDelay, spanDelay := d.batchDelays()
	var spanExp sdktrace.SpanExporter
	var logExp sdklog.Exporter
	switch d.kind {
	case destSink:
		if d.open == nil {
			return nil, errors.New("sink: no opener")
		}
		se, le, err := d.open(ctx)
		if err != nil {
			return nil, err
		}
		rt.sinkSpan, rt.sinkLog = se, le
		if d.traces && se != nil {
			g := newSinkGate(d.timeout, drops)
			rt.sinkGates = append(rt.sinkGates, g)
			rt.spanProc = sdktrace.NewSimpleSpanProcessor(detailFor(d, cfg, unmarkUnlessAppLogs(d, sinkSpanExporter{exp: se, gate: g})))
		}
		if d.logs && le != nil {
			g := newSinkGate(d.timeout, drops)
			rt.sinkGates = append(rt.sinkGates, g)
			rt.logProc = &destProc{
				name: d.name, inner: sdklog.NewSimpleProcessor(sinkLogExporter{exp: le, gate: g}),
				content: content, contentC: contentCfg, noDeltas: d.noDeltas, drops: drops,
				raw: cfg.rawBodies && d.rawOn(), appLogs: d.appLogsOn(),
			}
		}
	case destDatadog, destLangfuse, destOTLP:
		endpoint, pathPrefix, headers, insecure, err := transportOf(d)
		if err != nil {
			return nil, err
		}
		if d.traces {
			spanExp, err = traceExporter(ctx, endpoint, pathPrefix+"/v1/traces", headers, insecure, d.timeout)
			if err != nil {
				return nil, err
			}
		}
		if d.logs {
			logExp, err = logExporter(ctx, endpoint, pathPrefix+"/v1/logs", headers, insecure, d.timeout)
			if err != nil {
				if spanExp != nil {
					_ = spanExp.Shutdown(ctx)
				}
				return nil, err
			}
		}
	case destExporters:
		if d.traces {
			spanExp = d.spanExp
		}
		if d.logs {
			logExp = d.logExp
		}
	default:
		return nil, fmt.Errorf("unknown destination kind %d", d.kind)
	}
	// The batch chains (every kind but Sink). The exporters are
	// wrapped to count what a failed export lost — the destination's
	// own drops (S2.4).
	//
	// Each batch chain admits its records ahead of the SDK's queue
	// (admission.go), the SDK queue sized to match (the span queue with
	// room for ForceFlush's markers), so a full queue is weft's counted
	// refusal — never the SDK's silent drop.
	queue := d.queueSizeOf()
	if spanExp != nil {
		var spanOpts []sdktrace.BatchSpanProcessorOption
		if spanDelay > 0 {
			spanOpts = append(spanOpts, sdktrace.WithBatchTimeout(spanDelay))
		}
		rt.spanProc = newAdmittedSpanProc(countingSpanExporter{SpanExporter: detailFor(d, cfg, unmarkUnlessAppLogs(d, spanExp)), drops: drops},
			queue, d.blocking, drops, spanOpts...)
	}
	if logExp != nil {
		var exp sdklog.Exporter = countingLogExporter{Exporter: logExp, drops: drops}
		var batch []sdklog.BatchProcessorOption
		if logDelay > 0 {
			batch = append(batch, sdklog.WithExportInterval(logDelay))
		}
		if cfg.rawBodies && d.rawOn() {
			// A raw record is typically ≈ 650 KiB and at worst ≈ 3 MiB
			// (two 256 KiB bodies of control bytes, JSON-escaped): the
			// SDK's default 512-record batch would far exceed a viewer's
			// 16 MiB ingest limit and be refused whole. rawBatchSize bounds the batch by count, and the
			// byte split each export by size, whatever the records hold.
			batch = append(batch, sdklog.WithExportMaxBatchSize(rawBatchSize))
			exp = byteSplitLogExporter{Exporter: exp, limit: rawExportBytes}
		}
		rt.logExp = exp
		inner, adm := newAdmittedLogBatch(exp, queue, d.blocking, drops, batch...)
		rt.logProc = &destProc{name: d.name, inner: inner,
			content: content, contentC: contentCfg, noDeltas: d.noDeltas, drops: drops,
			raw: cfg.rawBodies && d.rawOn(), adm: adm, appLogs: d.appLogsOn()}
	}
	if rt.spanProc == nil && rt.logProc == nil {
		return nil, errors.New("neither signal enabled")
	}
	return rt, nil
}

// transportOf resolves an OTLP-family destination's endpoint, URL path
// prefix, headers and TLS posture.
func transportOf(d dest) (endpoint, pathPrefix string, headers map[string]string, insecure bool, err error) {
	headers = map[string]string{}
	for k, v := range d.headers {
		headers[k] = v
	}
	var raw string
	switch d.kind {
	case destDatadog:
		raw = d.url
		if raw == "" {
			raw = datadogDefaultURL
		}
	case destLangfuse:
		raw = langfuseURL(d.host)
		headers["Authorization"] = "Basic " + base64.StdEncoding.EncodeToString(
			[]byte(d.publicKey+":"+d.secretKey))
	case destOTLP:
		raw = d.url
	default:
		return "", "", nil, false, fmt.Errorf("not an OTLP destination: %d", d.kind)
	}
	if raw == "" {
		return "", "", nil, false, errors.New("no endpoint URL")
	}
	// A scheme-less URL is https, for every kind (the OTLP convention
	// the env endpoint already follows). The errors below never echo
	// the raw value: a URL may carry credentials.
	u, err := url.Parse(normalizeEnvEndpoint(raw))
	if err != nil {
		return "", "", nil, false, errors.New("bad endpoint URL: it does not parse")
	}
	if u.Host == "" {
		return "", "", nil, false, fmt.Errorf("bad endpoint URL %q: no host", u.Redacted())
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", "", nil, false, fmt.Errorf("endpoint scheme %q: OTLP/HTTP takes http:// or https://", u.Scheme)
	}
	if u.Scheme == "http" {
		host := u.Hostname()
		insecure = d.insecure || host == "localhost" || host == "127.0.0.1" || host == "::1"
		if !insecure {
			return "", "", nil, false, fmt.Errorf("http:// to non-loopback %q needs Insecure()", u.Host)
		}
	}
	return u.Host, strings.TrimSuffix(u.Path, "/"), headers, insecure, nil
}

// endpointURL renders the full URL the exporters are given. Always the
// whole URL, scheme included: the OTLP exporters read
// OTEL_EXPORTER_OTLP_ENDPOINT themselves and take their TLS posture
// from its scheme, and a bare host (WithEndpoint) leaves that posture
// in force — a sidecar collector's http:// variable would send an
// https destination's token and content in cleartext. The URL form
// sets the posture explicitly.
func endpointURL(endpoint, path string, insecure bool) string {
	if insecure {
		return "http://" + endpoint + path
	}
	return "https://" + endpoint + path
}

func traceExporter(ctx context.Context, endpoint, path string, headers map[string]string, insecure bool, timeout time.Duration) (sdktrace.SpanExporter, error) {
	opts := []otlptracehttp.Option{
		otlptracehttp.WithEndpointURL(endpointURL(endpoint, path, insecure)),
		otlptracehttp.WithHeaders(headers),
	}
	if timeout > 0 {
		opts = append(opts, otlptracehttp.WithTimeout(timeout))
	}
	return otlptracehttp.New(ctx, opts...)
}

func logExporter(ctx context.Context, endpoint, path string, headers map[string]string, insecure bool, timeout time.Duration) (sdklog.Exporter, error) {
	opts := []otlploghttp.Option{
		otlploghttp.WithEndpointURL(endpointURL(endpoint, path, insecure)),
		otlploghttp.WithHeaders(headers),
	}
	if timeout > 0 {
		opts = append(opts, otlploghttp.WithTimeout(timeout))
	}
	return otlploghttp.New(ctx, opts...)
}

func samplerOf(cfg config) sdktrace.Sampler {
	if cfg.sampler != nil {
		return cfg.sampler
	}
	return sdktrace.ParentBased(sdktrace.AlwaysSample())
}

// recordContractVersion is the record contract's version
// (docs/record-contract.md §1), the resource's weft.record.v: it moves
// when a record or span changes shape in a way a reader must know —
// never with the framework version alone.
const recordContractVersion = 2

// buildResource assembles the resource in precedence order, lowest
// first: the binary's name, the standard OTEL_SERVICE_NAME /
// OTEL_RESOURCE_ATTRIBUTES, the Service option, and the caller's
// Resource option over everything — the SDK's own WithResource order
// (sdk/trace/provider.go: Merge(resource.Environment(), r)); explicit
// wins over detected, and Merge's second argument wins. weft.version
// rides on the base.
//
// The resource is always usable: an error says what it lacks (Start
// warns and records), never that there is none. A pair with no value in
// OTEL_RESOURCE_ATTRIBUTES is left out and the others are kept; two
// parts with different schema URLs merge into one with no schema URL.
func buildResource(cfg config) (*sdkresource.Resource, error) {
	attrs := append([]attribute.KeyValue{
		semconv.ServiceName(filepath.Base(os.Args[0])),
		attribute.String("weft.version", weftVersion()),
		attribute.Int("weft.record.v", recordContractVersion),
	}, vcsAttrs()...)
	res, err := sdkresource.New(context.Background(),
		sdkresource.WithAttributes(attrs...),
		sdkresource.WithFromEnv(),
	)
	if cfg.service != "" {
		// The explicit name merges over the detected one. It cannot be
		// an attribute of the base itself: inside one New call the later
		// fromEnv detector would overwrite it.
		var mergeErr error
		res, mergeErr = sdkresource.Merge(res, sdkresource.NewSchemaless(semconv.ServiceName(cfg.service)))
		err = errors.Join(err, mergeErr)
	}
	if cfg.resource != nil {
		var mergeErr error
		res, mergeErr = sdkresource.Merge(res, cfg.resource)
		err = errors.Join(err, mergeErr)
	}
	return res, err
}

// vcsAttrs is the build's version-control stamp on the resource
// (record contract §1): weft.build.vcs.revision and
// weft.build.vcs.modified, read from the stamp the go command embeds
// (debug.ReadBuildInfo's vcs.revision and vcs.modified) — no hashing,
// no file read, nothing when the binary was built without one (go
// test, -buildvcs=false, outside a repository). A platform that
// identifies a deployable by its digest stamps that itself
// (otel.Resource or OTEL_RESOURCE_ATTRIBUTES, both of which win).
var vcsAttrs = sync.OnceValue(func() []attribute.KeyValue {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return nil
	}
	return vcsAttrsOf(info.Settings)
})

func vcsAttrsOf(settings []debug.BuildSetting) []attribute.KeyValue {
	var rev string
	modified := false
	for _, kv := range settings {
		switch kv.Key {
		case "vcs.revision":
			rev = kv.Value
		case "vcs.modified":
			modified = kv.Value == "true"
		}
	}
	if rev == "" {
		return nil
	}
	return []attribute.KeyValue{
		attribute.String("weft.build.vcs.revision", rev),
		attribute.Bool("weft.build.vcs.modified", modified),
	}
}

// weftVersion is the framework module's tag, [version.Version] — the
// constant, not version.Runtime, because the core stamps weft.version
// on the same run's spans and records from its own literal, and one run
// must carry one value. TestWeftVersionMatchesRoot pins the two.
func weftVersion() string { return version.Version }

// The installed pipeline, for the package-level accessors.
var (
	installedMu       sync.RWMutex
	installedPipeline *Pipeline
)

func registerGlobals(p *Pipeline) {
	otel.SetTracerProvider(p.tp)
	otel.SetLoggerProvider(p.lp)
	installedMu.Lock()
	installedPipeline = p
	installedMu.Unlock()
}

// installed returns the pipeline Install (or Start without NoGlobal)
// registered globally (platform.Installed).
func installed() *Pipeline {
	installedMu.RLock()
	defer installedMu.RUnlock()
	return installedPipeline
}

// startHeartbeat runs the tracker's ticker: every interval, one
// weft.heartbeat record per open run through the provider's logger.
// Start resolved the interval (positive: 0 took the default, a
// negative one was refused).
func (p *Pipeline) startHeartbeat() {
	p.beatMu.Lock()
	defer p.beatMu.Unlock()
	if p.beatStop != nil {
		return
	}
	stop, done := make(chan struct{}), make(chan struct{})
	p.beatStop, p.beatDone = stop, done
	logger := p.lp.Logger(instrumentationName)
	go func() {
		defer close(done)
		ticker := time.NewTicker(p.beatCfg)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				// A tick and stop both ready: select picks either,
				// so stop is asked again before another pass.
				select {
				case <-stop:
					return
				default:
				}
				heartbeats(context.Background(), logger, p.tracker, stop, p.bridged)
			}
		}
	}()
}

// gateRefusal is why the dev gate refused, and what lifts it: the WARN
// names the real cause (issue 002). devMode marks the refusal of an
// explicit DevMode by the operator's WEFT_ENV, logged once as
// "otel: DevMode ignored: WEFT_ENV=<value>" for both switches.
type gateRefusal struct {
	reason, hint string
	devMode      bool
}

// devGate reports whether the development gate (ADR 0028 §12) holds for
// cfg, whether DevMode is what opened it, and, when it is shut, the
// refusal to log. Under NoEnv only DevMode opens it. Reading the
// environment, WEFT_ENV=dev opens it; an explicit WEFT_ENV other than
// dev shuts it even against DevMode — the operator's environment wins —
// and DevMode opens it only while WEFT_ENV is unset.
func devGate(cfg config) (open, byDevMode bool, r gateRefusal) {
	if cfg.noEnv {
		if cfg.devMode {
			return true, true, gateRefusal{}
		}
		return false, false, gateRefusal{
			reason: "otel.NoEnv reads no WEFT_ENV",
			hint:   "add otel.DevMode(), or drop otel.NoEnv and set WEFT_ENV=dev",
		}
	}
	switch env := envGetenv("WEFT_ENV"); {
	case env == "dev":
		return true, false, gateRefusal{}
	case cfg.devMode && env == "":
		return true, true, gateRefusal{}
	case cfg.devMode:
		return false, false, gateRefusal{
			reason:  "WEFT_ENV=" + env,
			hint:    "the operator's WEFT_ENV wins over otel.DevMode(); unset it or set WEFT_ENV=dev",
			devMode: true,
		}
	default:
		return false, false, gateRefusal{
			reason: "WEFT_ENV is not dev",
			hint:   "set WEFT_ENV=dev, or add otel.DevMode() in a test or harness that controls its own process (with WEFT_ENV unset)",
		}
	}
}

// hasBlocking reports whether any queued destination kept Blocking
// (a Sink has no queue and ignores it).
func hasBlocking(dests []dest) bool {
	for _, d := range dests {
		if d.blocking && d.kind != destSink {
			return true
		}
	}
	return false
}
