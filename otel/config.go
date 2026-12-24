package otel

import (
	"errors"
	"fmt"
	"time"

	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkresource "go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// config is what the options built. The zero config plus Start's
// defaults is the whole pipeline: default content 32 KiB, default
// heartbeat 10 s, default sampler ParentBased(AlwaysOn).
type config struct {
	dests []dest
	// fallback is Fallback's destinations: used only when the pipeline
	// would otherwise have none (see Fallback).
	fallback []dest
	// env is Environment's destinations: environment destinations a
	// wrapping package read, treated like envDestinations' own.
	env        []dest
	content    ContentConfig
	service    string
	resource   *sdkresource.Resource
	heartbeat  time.Duration // 0: the 10s default (Start); negative: refused (invalidValue)
	sampler    sdktrace.Sampler
	noEnv      bool
	noGlobal   bool
	dropFailed bool // Install's WARN-and-skip mode
	// rawBodies is RawBodies' ask; Start keeps it only when the dev
	// gate holds (devGate), else one WARN and off.
	rawBodies bool
	// devDetail is DevDetail's ask; Start keeps it only when the dev
	// gate holds, like rawBodies.
	devDetail bool
	// devMode is DevMode's attestation: the dev gate holds without
	// WEFT_ENV=dev — under NoEnv, or with WEFT_ENV unset (an explicit
	// other value wins).
	devMode bool
	// slog is Slog's ask: wrap slog.Default with the bridge once the
	// globals are registered (never under NoGlobal).
	slog bool
}

type destKind int

const (
	destSink destKind = iota
	destDatadog
	destLangfuse
	destOTLP
	destExporters
)

// dest is one destination's configuration before Start builds it.
type dest struct {
	kind destKind
	name string // the drop-counter and WARN label

	open                       SinkOpener            // Sink
	url                        string                // OTLP/DatadogEndpoint
	host, publicKey, secretKey string                // Langfuse
	spanExp                    sdktrace.SpanExporter // Exporters
	logExp                     sdklog.Exporter       // Exporters
	content                    *bool                 // nil = the kind's default
	contentCfg                 *ContentConfig
	traces, logs               bool
	noDeltas                   bool
	// firstParty is FirstParty's mark (every Sink carries it): a
	// destination the program's operator runs — content on by default,
	// raw bodies, the dev detail and app logs eligible.
	firstParty bool
	// logDelay and spanDelay are BatchDelays' ask (0: the
	// SDK's defaults).
	logDelay, spanDelay time.Duration
	headers             map[string]string
	timeout             time.Duration
	insecure            bool
	// queueSize is QueueSize's ask (0: the SDK's 2,048);
	// blocking is Blocking's, kept by Start only under the dev gate
	// (devGate: WEFT_ENV=dev read without NoEnv, or DevMode).
	queueSize int
	blocking  bool
	// appLogs is AppLogs' ask (nil: the kind's default, appLogsOn).
	appLogs *bool
	// tags is what Tag wrapped this destination in (innermost first),
	// carried to the built destination (platform.Tags).
	tags []any
}

func newDest(kind destKind, name string) dest {
	return dest{kind: kind, name: name, traces: true, logs: true}
}

func (d *dest) apply(opts []DestOption) {
	for _, o := range opts {
		o.applyDest(d)
	}
}

// contentDefault is S2.2's table: a first-party destination (a Sink, or
// one marked FirstParty) on, everything else off — content never
// reaches a third party by accident.
func (d dest) contentDefault() bool { return d.firstParty }

// rawOn is whether this destination takes raw records (ADR 0028 §12)
// when the pipeline's RawBodies is in force: a first-party destination
// with content on, never a third party whatever its content setting.
func (d dest) rawOn() bool { return d.firstParty && d.contentOn() }

// appLogsOn is whether this destination takes the slog bridge's app
// log records (AppLogs): AppLogs' answer when given, else a first-party
// destination with content on — an app log may carry anything, prompts
// included, so a third party never gets one by default.
func (d dest) appLogsOn() bool {
	if d.appLogs != nil {
		return *d.appLogs
	}
	return d.firstParty && d.contentOn()
}

func (d dest) contentOn() bool {
	if d.content != nil {
		return *d.content
	}
	return d.contentDefault()
}

// contentConfig is the destination's caps and redaction: limits
// (ContentLimits) with each field its Content set laid over — a zero
// field keeps the pipeline's value, so a destination never drops the
// pipeline's redactor. An environment destination has no Content of
// its own: it takes limits whole.
func (d dest) contentConfig(limits ContentConfig) ContentConfig {
	if d.contentCfg == nil {
		return limits
	}
	return overlayContent(limits, *d.contentCfg)
}

// overlayContent lays over's set fields on base: a MaxBytes other than
// 0 and a non-nil Redact win, a zero field keeps base's. The one merge
// rule for a destination's Content over ContentLimits and for a second
// ContentLimits over the first.
func overlayContent(base, over ContentConfig) ContentConfig {
	if over.MaxBytes != 0 {
		base.MaxBytes = over.MaxBytes
	}
	if over.Redact != nil {
		base.Redact = over.Redact
	}
	return base
}

// errInvalidValue marks an option value the rule for numbers refuses:
// 0 is the default, a negative value is an error — Start returns it,
// Install panics with it (it returns no error).
var errInvalidValue = errors.New("invalid option value")

// invalidValue checks every number and duration the options carry, the
// destinations Environment and Fallback name included; nil when all
// are 0 (the default) or positive.
func (c config) invalidValue() error {
	if c.heartbeat < 0 {
		return fmt.Errorf("otel: Heartbeat(%v): negative; 0 is the default (%v): %w", c.heartbeat, defaultHeartbeat, errInvalidValue)
	}
	if err := maxBytesValue(c.content); err != nil {
		return err
	}
	for _, ds := range [][]dest{c.dests, c.env, c.fallback} {
		for _, d := range ds {
			if err := d.invalidValue(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d dest) invalidValue() error {
	switch {
	case d.queueSize < 0:
		return fmt.Errorf("otel: QueueSize(%d) on destination %s: negative; 0 is the default (%d): %w", d.queueSize, d.name, defaultQueueSize, errInvalidValue)
	case d.timeout < 0:
		return fmt.Errorf("otel: Timeout(%v) on destination %s: negative; 0 is the default: %w", d.timeout, d.name, errInvalidValue)
	case d.logDelay < 0 || d.spanDelay < 0:
		return fmt.Errorf("otel: BatchDelays(%v, %v) on destination %s: negative; 0 is the default (the SDK's): %w", d.logDelay, d.spanDelay, d.name, errInvalidValue)
	}
	if d.contentCfg != nil {
		return maxBytesValue(*d.contentCfg)
	}
	return nil
}

func maxBytesValue(c ContentConfig) error {
	if c.MaxBytes < 0 {
		return fmt.Errorf("otel: ContentConfig.MaxBytes %d: negative; 0 is the default (32 KiB), Unlimited lifts the cap: %w", c.MaxBytes, errInvalidValue)
	}
	return nil
}

// batchDelays returns the log and span batch intervals: BatchDelays',
// else zero (the SDK's defaults).
func (d dest) batchDelays() (logs, spans time.Duration) { return d.logDelay, d.spanDelay }

// queueSizeOf is the destination's batch queue size, for its log and
// its span chain each: QueueSize's when given, else the SDK's 2,048. A
// Sink has no queue (written synchronously).
func (d dest) queueSizeOf() int {
	if d.queueSize != 0 {
		return d.queueSize
	}
	return defaultQueueSize
}

// datadogDefaultURL is the Datadog Agent's OTLP/HTTP intake.
const datadogDefaultURL = "http://localhost:4318"
