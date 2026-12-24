package otel

import (
	"context"
	"math"
	"time"

	"github.com/weftbase/weft/core"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Option configures the pipeline (Install/Start).
type Option interface{ apply(*config) }

type optionFunc func(*config)

func (f optionFunc) apply(c *config) { f(c) }

// flagOption is an option without parameters, a comparable value: a
// package wrapping otel can recognise it among the options it is handed
// (opt == otel.NoEnv()).
type flagOption int

const (
	flagNoEnv flagOption = iota + 1
	flagNoGlobal
)

func (f flagOption) apply(c *config) {
	switch f {
	case flagNoEnv:
		c.noEnv = true
	case flagNoGlobal:
		c.noGlobal = true
	}
}

// Options bundles opts into one Option — for a package that offers a
// preset made of several of otel's own options. The result is a
// pointer, so it is comparable: a wrapper may recognise the presets it
// handed out among the options it is given.
func Options(opts ...Option) Option { return &optionSet{opts: append([]Option(nil), opts...)} }

type optionSet struct{ opts []Option }

func (o *optionSet) apply(c *config) {
	for _, x := range o.opts {
		x.apply(c)
	}
}

// Fallback names destinations used only when the pipeline would
// otherwise have none: no destination option and no environment
// destination (OTEL_EXPORTER_OTLP_ENDPOINT, or one Environment marks)
// — and, under Install, when
// only environment destinations were configured and every one failed to
// build (one WARN). A program that names its own destinations never
// gets a fallback one. Only the destinations among opts count; any
// other option inside it is ignored.
func Fallback(opts ...Option) Option {
	return optionFunc(func(c *config) {
		var fb config
		for _, o := range opts {
			o.apply(&fb)
		}
		c.fallback = append(c.fallback, fb.dests...)
	})
}

// ContentConfig carries the caps and redaction that live in the
// pipeline, not in the core ([D2]: the core cannot discover them —
// the OTel global never hands out the SDK provider): pipeline-wide
// through ContentLimits, per destination through Content. A zero field
// is the default in ContentLimits and "take ContentLimits' value" in a
// destination's Content.
type ContentConfig struct {
	// MaxBytes caps one event field or delta body, a prompt record's
	// text and a tools record's body (whole tool entries dropped from
	// the end, so the body stays JSON); 0 = 32 KiB (in Content: the
	// ContentLimits value); Unlimited = no cap; a negative value is
	// refused (Start's error, Install's panic). A cut sets
	// weft.content.truncated_bytes. The default
	// applies to tools bodies too: a large catalog (an MCP server's, say)
	// arrives truncated, with truncated_bytes set — raise MaxBytes for
	// the local sink when the full catalog is wanted. Never applied to
	// messages records — a capped transcript is not replay-grade.
	MaxBytes int
	// Redact is applied to a content field before the cap; nil = identity
	// (in Content: the ContentLimits redactor).
	// It sees event and delta bodies and weft.messages transcript
	// records, the latter part by part with the kind the same content
	// has on the event path: text parts (every role) core.ContentText,
	// reasoning core.ContentReasoning, tool-call args core.ContentArgs (an
	// output that is not JSON is carried as a JSON string), tool results
	// core.ContentResult. It also sees a prompt record's text
	// (core.ContentPrompt) and each stop sequence of a request record
	// (core.ContentStop); a tools record is capped, never redacted (ADR
	// 0028 §6), and a bridged app log line's message and string
	// attributes (ContentLog; Slog, SlogHandler — capped too, a panic
	// drops the line). Ids, names, roles, signatures, file parts and hashes are
	// not passed to it; a transcript record is redacted, never capped. It
	// runs on the run's goroutine: a panic in it is contained — the event
	// goes out stripped, the transcript record not at all — and counted
	// as the destination's drop; so is a transcript record that cannot be
	// decoded for redaction. Nothing it was given is ever sent unredacted.
	// An error's text is not content and is not passed to it: a failed
	// run's, model call's or attempt's error message is recorded as the
	// span status and the exception event's exception.message on every
	// destination, content on or off. Nor is a raw body the adapter
	// recorded with an encoding (platform.RawBodies; the dev gate is its
	// only guard).
	// Beside core's kinds it sees the two otel adds, ContentLog and
	// ContentThread.
	Redact func(kind core.ContentKind, s string) string
}

// Unlimited is ContentConfig.MaxBytes' "no cap": every field is sent
// whole (the largest int, so no length reaches it).
const Unlimited = math.MaxInt

// The content kinds otel itself passes to a ContentConfig.Redact,
// beside core's (core.ContentText, core.ContentArgs, …): a redactor
// switches on them like on any core.ContentKind.
const (
	// ContentLog is the kind of a bridged app log line (Slog,
	// SlogHandler): its message and each of its string attributes. It
	// is not a core kind — the core never logs content into a record;
	// the bridge carries what the app logged.
	ContentLog core.ContentKind = "log"
	// ContentThread is the kind of a session record's content fields
	// (record contract §4, kind thread) — weft/thread's, and the
	// journal engine's, which keeps the same shape: who decided, a deny
	// reason, resolved content, a grant's reason, a queued or steered
	// message's text, a branch summary, a delegated task and its answer
	// — each string under the body's "content" object. A content-off
	// destination receives none of them (the object is removed,
	// weft.content = stripped); the record's ids, enums, counts and
	// app-chosen names (a label's name) ride either way.
	ContentThread core.ContentKind = "thread"
)

// ContentLimits sets the caps and redaction for every destination that
// has content on: a Sink, a destination marked FirstParty, one given
// Content, an environment destination that
// OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=true turns content
// on for. It never turns content on: a destination with content off
// (every third party by default, any under NoContent) gets no content
// whatever the limits say. A destination's Content(cfg) takes each
// field cfg leaves zero from these limits. Given more than once, the
// options merge field by field the same way: a later one's set fields
// win, its zero fields keep the earlier values, so an option that
// names no redactor never drops one.
func ContentLimits(cfg ContentConfig) Option {
	return optionFunc(func(c *config) { c.content = overlayContent(c.content, cfg) })
}

// Service sets resource service.name. Else OTEL_SERVICE_NAME, else the
// binary's name.
func Service(name string) Option {
	return optionFunc(func(c *config) { c.service = name })
}

// Resource merges r over the detected resource.
func Resource(r *sdkresource.Resource) Option {
	return optionFunc(func(c *config) {
		if r != nil {
			c.resource = r
		}
	})
}

// Heartbeat sets how often the run tracker emits one weft.heartbeat
// record per open run (0 = the default 10s; a negative interval is
// refused: Start's error, Install's panic). There is no off: three
// missed intervals are what obsdb's InterruptedAfter reads as
// interrupted.
func Heartbeat(every time.Duration) Option {
	return optionFunc(func(c *config) { c.heartbeat = every })
}

// Sampler sets the trace sampler (default ParentBased(AlwaysOn)).
// Records are log records; sampling never applies to them.
func Sampler(s sdktrace.Sampler) Option {
	return optionFunc(func(c *config) {
		if s != nil {
			c.sampler = s
		}
	})
}

// NoEnv ignores the OTEL_* destination variables (envDestinations).
// Explicit options are unaffected. It reads nothing, WEFT_ENV included:
// under NoEnv the development gate platform.RawBodies and Blocking need holds
// only with DevMode (Start's WARN says "otel.NoEnv reads no WEFT_ENV"
// otherwise). The resource still reads OTEL_SERVICE_NAME and
// OTEL_RESOURCE_ATTRIBUTES (the SDK's own detector). The value is
// comparable (opt == otel.NoEnv()), for a wrapper that reads variables
// of its own.
func NoEnv() Option { return flagNoEnv }

// DevMode attests in code that this pipeline runs in development: it
// satisfies the dev gate (ADR 0028 §12) that platform.RawBodies,
// platform.DevDetail and a
// destination's Blocking need, without reading the environment. It is
// the code-side twin of WEFT_ENV=dev, for tests and harnesses that
// control their own process — typically beside NoEnv, which reads no
// WEFT_ENV and so refuses all three on its own. It unlocks those three
// and nothing else: no destination follows from it. The
// gate still applies — a production binary never sets DevMode; the
// attestation has only moved from the process environment into code.
// The operator's environment wins: when the pipeline reads it (no
// NoEnv) and WEFT_ENV is set to anything but "dev", DevMode is refused
// with one WARN ("otel: DevMode ignored: WEFT_ENV=<value>") and the
// switches stay off; it opens the gate under NoEnv or with WEFT_ENV
// unset. Whenever DevMode is what opened it, Start logs one INFO line
// per switch it unlocked ("otel: raw bodies on by otel.DevMode()",
// "otel: dev detail on by platform.DevDetail() under otel.DevMode()",
// "otel: Blocking on by otel.DevMode()"), so a binary that ships it is
// visible.
func DevMode() Option {
	return optionFunc(func(c *config) { c.devMode = true })
}

// rawBodies is platform.RawBodies (the documentation is there): ask
// for the raw records, kept by Start only under the dev gate.
func rawBodies(on bool) Option {
	return optionFunc(func(c *config) { c.rawBodies = on })
}

// devDetail is platform.DevDetail (the documentation is there): ask for
// the development detail level, kept by Start only under the dev gate.
func devDetail() Option {
	return optionFunc(func(c *config) { c.devDetail = true })
}

// NoGlobal leaves the OTel globals alone (Start only; Install always
// registers). For tests and dependency-injected programs. It isolates
// the globals only; NoEnv drops the environment destinations. The value
// is comparable (opt == otel.NoGlobal()).
func NoGlobal() Option { return flagNoGlobal }

// The destinations — any number, all active at once. Each becomes its
// own processor chain with its own queue, drop counters and content
// policy; a slow or failing destination cannot block the others.

// SinkOpener opens a Sink's exporters when the pipeline starts. Either
// may be nil (that signal is not taken); an error fails the
// destination like any other.
type SinkOpener func(ctx context.Context) (sdktrace.SpanExporter, sdklog.Exporter, error)

// Sink is a destination written synchronously: open runs at Start and
// its exporters are driven through simple processors — each record is
// exported before Emit returns, with no queue (a crash loses nothing
// emitted; the export cost rides the run's goroutine). Blocking and
// QueueSize do not apply. Each export is bounded by the destination's
// Timeout (default 2 s): telemetry never blocks control, so a Sink that
// hangs costs the run at most that long — the export is abandoned and
// its records counted dropped, and while it is still stuck every later
// record is dropped at once, until it returns. The deadline is the
// Timeout's alone: a record emitted on a canceled context (a run's tail
// after its cancellation) is still written. A Sink whose export can wait
// longer than 2 s by design — a SQLite store with a long busy_timeout
// behind another writer — should set Timeout to at least that wait, or
// its records are dropped while the store would have taken them. The
// pipeline's Shutdown waits for an abandoned export still running before
// it shuts the exporters down, and leaves them open (an error says so)
// rather than call Shutdown under a running Export. A Sink is first-party (FirstParty): content
// on, raw bodies, the dev detail and app logs eligible. An export error
// is counted as the destination's drop and named by its throttled WARN,
// never handed to OTel's global error handler. A line an exporter logs,
// or a span it opens, under the context it is given is not recorded by
// this pipeline: a Sink never feeds itself. The exporters' Shutdown
// runs at the pipeline's Shutdown (after the flush), or at once when
// the pipeline fails to build. name labels the destination's WARN
// lines and drop counter.
func Sink(name string, open SinkOpener, opts ...DestOption) Option {
	return optionFunc(func(c *config) {
		d := newDest(destSink, name)
		d.open = open
		d.firstParty = true
		d.apply(opts)
		c.dests = append(c.dests, d)
	})
}

// Datadog exports to the local Datadog Agent's OTLP intake
// (http://localhost:4318; the Agent binds the standard OTLP ports when
// its OTLP receiver is enabled). Content off, traces + logs, SDK
// default batching. DatadogEndpoint overrides the URL.
func Datadog(opts ...DestOption) Option {
	return optionFunc(func(c *config) {
		d := newDest(destDatadog, "datadog")
		d.apply(opts)
		c.dests = append(c.dests, d)
	})
}

// Langfuse exports traces to Langfuse's OTLP endpoint
// (<host>/api/public/otel/v1/traces, Basic auth base64(pk:sk); OTLP/HTTP
// only — gRPC is not accepted). A path in host is kept: a Langfuse
// behind https://tools.example.com/langfuse is reached there. Traces
// only: weft's spans carry no content (ADR 0016 O7) and Langfuse
// ingests traces, so it gets timing, usage, tool names and the identity
// chain, and no content.
func Langfuse(host, publicKey, secretKey string, opts ...DestOption) Option {
	return optionFunc(func(c *config) {
		d := newDest(destLangfuse, "langfuse")
		d.host, d.publicKey, d.secretKey = host, publicKey, secretKey
		d.logs = false
		d.apply(opts)
		c.dests = append(c.dests, d)
	})
}

// OTLP exports to any OTLP/HTTP endpoint (http(s)://host:port). Content
// off, traces + logs, SDK default batching; Headers adds request
// headers. FirstParty marks an endpoint you operate yourself (your own
// collector, a local viewer): content on, raw bodies and app logs
// eligible.
func OTLP(endpoint string, opts ...DestOption) Option {
	return optionFunc(func(c *config) {
		d := newDest(destOTLP, "otlp")
		d.url = endpoint
		d.apply(opts)
		c.dests = append(c.dests, d)
	})
}

// Exporters wires your own exporters (vendor-specific, stdout, tests):
// whichever is non-nil gets a chain. Content off, SDK default batching;
// FirstParty marks them as yours (content on, raw bodies and app logs
// eligible). Sink is the synchronous form.
func Exporters(spans sdktrace.SpanExporter, logs sdklog.Exporter, opts ...DestOption) Option {
	return optionFunc(func(c *config) {
		d := newDest(destExporters, "exporters")
		d.spanExp, d.logExp = spans, logs
		if spans == nil {
			d.traces = false
		}
		if logs == nil {
			d.logs = false
		}
		d.apply(opts)
		c.dests = append(c.dests, d)
	})
}

// DestOption configures one destination.
type DestOption interface{ applyDest(*dest) }

type destOptionFunc func(*dest)

func (f destOptionFunc) applyDest(d *dest) { f(d) }

// Content turns content on for this destination — the one option that
// does; Content(ContentConfig{}) is content on with the pipeline's
// limits. A field cfg sets wins over ContentLimits' for this
// destination; a zero field (MaxBytes 0, Redact nil) takes
// ContentLimits' value, so a destination never drops the pipeline's
// redactor. Between Content and NoContent on one destination, the last
// one given wins.
func Content(cfg ContentConfig) DestOption {
	return destOptionFunc(func(d *dest) {
		on := true
		d.content = &on
		d.contentCfg = &cfg
	})
}

// NoContent turns content off: the chain strips event and delta bodies
// (core.StripContent) and drops messages records before its exporter.
func NoContent() DestOption {
	return destOptionFunc(func(d *dest) {
		on := false
		d.content = &on
	})
}

// Signals selects which signals this destination takes. The defaults
// are per destination (Langfuse is traces only; the rest both).
func Signals(traces, logs bool) DestOption {
	return destOptionFunc(func(d *dest) {
		d.traces, d.logs = traces, logs
	})
}

// NoDeltas drops text/reasoning/args deltas before export, to save
// bandwidth when live streaming is not wanted. A store keeps no delta
// either way (record contract §4); the core's durable sequence is
// untouched (deltas number on their own counter).
func NoDeltas() DestOption {
	return destOptionFunc(func(d *dest) { d.noDeltas = true })
}

// BatchDelays sets the destination's log and span batch flush
// intervals (0 = the SDK's default for that signal; a negative one is
// refused: Start's error, Install's panic) — a live viewer wants
// records sooner than spans. BatchDelays(d, d) sets both.
func BatchDelays(logs, spans time.Duration) DestOption {
	return destOptionFunc(func(dd *dest) { dd.logDelay, dd.spanDelay = logs, spans })
}

// FirstParty marks a destination as one the program's operator runs
// (a local store, an in-house viewer): content on by default (NoContent
// still turns it off), and eligible for platform.RawBodies' raw records,
// platform.DevDetail's layer spans and the slog bridge's app logs (AppLogs) —
// what never goes to a third party by default. Every Sink is
// first-party; on OTLP and Exporters it is the opt-in.
func FirstParty() DestOption {
	return destOptionFunc(func(d *dest) { d.firstParty = true })
}

// Name sets the destination's label in its WARN lines and drop counter
// (default: the kind's name — "otlp", "datadog", …).
func Name(name string) DestOption {
	return destOptionFunc(func(d *dest) {
		if name != "" {
			d.name = name
		}
	})
}

// Headers adds HTTP headers to the destination's requests (OTLP-family
// destinations).
func Headers(h map[string]string) DestOption {
	return destOptionFunc(func(d *dest) {
		if d.headers == nil {
			d.headers = map[string]string{}
		}
		for k, v := range h {
			d.headers[k] = v
		}
	})
}

// Timeout sets the destination's export request timeout: an OTLP
// request's (0 = the OTLP exporter's default, 10 s), or a Sink's
// per-export deadline (0 = 2 s; past it the export is abandoned and its
// records counted dropped). A negative timeout is refused (Start's
// error, Install's panic). A Sink backed by
// a store that may wait on a lock — SQLite with a busy_timeout — needs a
// Timeout no shorter than that wait.
func Timeout(d time.Duration) DestOption {
	return destOptionFunc(func(dd *dest) { dd.timeout = d })
}

// Insecure allows http:// to a non-loopback host (OTLP-family
// destinations). Loopback http is always allowed, and so is the
// environment's OTEL_EXPORTER_OTLP_ENDPOINT written with http:// (the
// operator's opt-in; see envDestinations).
func Insecure() DestOption {
	return destOptionFunc(func(d *dest) { d.insecure = true })
}

// DatadogEndpoint overrides the Datadog destination's OTLP intake URL
// (default http://localhost:4318).
func DatadogEndpoint(url string) DestOption {
	return destOptionFunc(func(d *dest) { d.url = url })
}

// QueueSize sets how many records (and, separately, spans) the
// destination holds between emission and export — its batch queue
// (0 = the SDK's 2,048; a negative n is refused: Start's error,
// Install's panic). A full queue never blocks the app: it refuses the
// record, deltas first (at half full), then ordinary records (at seven
// eighths), a run's run_start and run_finish last. Every refusal is
// counted: one WARN per destination ("weft/otel: destination queue
// full"), the count on the heartbeat and every run's run_start and
// run_finish (weft.records.dropped), and the run's gap, which a viewer
// counts against weft.run.events. A Sink has no queue (it writes
// synchronously) and ignores it. The OTEL_BLRP_MAX_QUEUE_SIZE and
// OTEL_BSP_MAX_QUEUE_SIZE variables do not apply to weft's
// destinations.
func QueueSize(n int) DestOption {
	return destOptionFunc(func(d *dest) { d.queueSize = n })
}

// Blocking makes a full queue wait for room instead of refusing a
// durable record — up to 5 s and never past the emitting run's context
// (a span's End, which has none, waits under its own 5 s deadline);
// deltas are still shed. The bound is per stall: once a wait times out
// (the exporter is stuck), every later record is refused at once,
// counted, until an export begins again — a hung exporter costs the app
// one 5 s wait, not one per record. Development only, like
// platform.RawBodies: it takes effect only when the pipeline starts under the
// dev gate (WEFT_ENV=dev read unless NoEnv, or DevMode — which an
// explicit WEFT_ENV other than dev overrules); otherwise
// Start logs one WARN naming the cause ("otel: Blocking ignored:
// WEFT_ENV is not dev", or "… otel.NoEnv reads no WEFT_ENV") and the
// destination refuses as without it — observability never slows a
// production app. A Sink ignores it (no queue).
func Blocking() DestOption {
	return destOptionFunc(func(d *dest) { d.blocking = true })
}

// AppLogs says whether this destination takes the slog bridge's app
// log records (Slog, SlogHandler): on by default for a first-party
// destination (FirstParty, Sink) with content on, off for the rest —
// and for a first-party destination under NoContent — because an app's
// log lines may carry anything it logged, prompts included. AppLogs(true)
// is the opt-in: it admits the lines, never bypasses the destination's
// content policy — an app log line is content like a transcript record,
// so a content-on destination applies ContentConfig's Redact
// (ContentLog) and MaxBytes to its message and string attributes, and a
// content-off one receives it stripped (message and string values
// emptied, weft.content=stripped; severity, span and the other
// attributes kept). AppLogs(false) keeps them from a first-party
// destination. Only a destination that takes the lines carries the
// bridge mark (weft.logs.bridged on its heartbeats and root spans).
// Records the app emits through the OTel Logs API itself are not the
// bridge's and are not governed by it.
func AppLogs(on bool) DestOption {
	return destOptionFunc(func(d *dest) { d.appLogs = &on })
}
