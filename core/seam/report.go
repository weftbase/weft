package seam

import (
	"context"
	"encoding/json"
	"os"

	"go.opentelemetry.io/otel/trace"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/internal/seamhook"
)

var (
	withCaller     = seamhook.Hooks.WithCaller.(func(context.Context, callerData) context.Context)
	withNested     = seamhook.Hooks.WithNested.(func(context.Context, func(core.Nested)) context.Context)
	withHostSpan   = seamhook.Hooks.WithHostSpan.(func(context.Context, trace.SpanContext) context.Context)
	withUsage      = seamhook.Hooks.WithUsage.(func(context.Context, func(core.Usage)) context.Context)
	withRunning    = seamhook.Hooks.WithRunning.(func(context.Context, func() func()) context.Context)
	running        = seamhook.Hooks.Running.(func(context.Context) func())
	withProgress   = seamhook.Hooks.WithProgress.(func(context.Context, func(core.ToolProgress)) context.Context)
	withDeny       = seamhook.Hooks.WithDeny.(func(context.Context, func(*core.ToolDef, json.RawMessage) (string, bool)) context.Context)
	skippedImports = seamhook.Hooks.SkippedImports.(func(string, ...skippedData) core.Option)
	originDetail   = seamhook.Hooks.OriginDetail.(func(detailData) core.ToolOption)
)

// The shapes core's hooks take (field names and types must stay equal
// to core's: a difference stops the package's initialisation).
type (
	callerData = struct {
		RunID  string
		CallID string
		Span   trace.SpanContext
	}
	skippedData = struct {
		Name   string
		Reason string
	}
	detailData = struct {
		Server     string
		Transport  string
		Prefix     string
		RemoteName string
		Skipped    []skippedData
	}
)

// Caller is a run's caller in another process — an MCP client's tool
// call (weft/mcp reads it from the request's _meta), a queue message,
// an RPC. RunID and CallID are that process's weft run and tool call,
// as it states them; Span is its span (a W3C traceparent), which the
// run's invoke_agent span links to. Either half may be absent.
type Caller struct {
	RunID, CallID string
	Span          trace.SpanContext
}

// WithCaller returns a copy of ctx naming a caller from another
// process. Every run started directly on ctx — not inside a tool call:
// a call on the context wins, and no run started inside such a run (its
// model chain, its tools' handlers) inherits the link — records:
//
//   - weft.caller.run.id / weft.caller.call.id (callID omitted when "")
//     and weft.caller.remote = "true" on its invoke_agent span and
//     run_start record, when c.RunID is set — a link, never parenthood
//     (no weft.parent.*, its usage its own). Readers ignore a remote
//     link for the run's place: the run stays top-level and its
//     session's own turn, so a caller id a client states cannot move or
//     hide runs (record contract §2);
//   - an OpenTelemetry link from its invoke_agent span to c.Span, when
//     c.Span is valid: the run starts its own trace (or under the span
//     ctx already carries — an HTTP handler's), never as the caller's
//     child, so the caller's sampling decision never decides whether
//     this process records the run.
//
// A Caller with neither half returns ctx unchanged. Reporting only:
// nothing the model sees changes.
func WithCaller(ctx context.Context, c Caller) context.Context {
	return withCaller(ctx, callerData(c))
}

// WithHostSpan returns a copy of ctx naming the span of the host that
// works on it, for a host that puts its runs and calls in a trace of its
// own choice (a context with a trace id and no span id; weft/thread, one
// trace per turn): a span weft starts as a root of that trace links to
// host, and when the agent's tracer makes no spans, host stays on the
// context of what runs, so an app that traces without weft keeps its
// tools' spans in its own trace. On any other context it does nothing.
func WithHostSpan(ctx context.Context, host trace.SpanContext) context.Context {
	return withHostSpan(ctx, host)
}

// WithDeny returns a copy of ctx that carries a host's standing refusals
// into what a call served on it starts: deny is asked for every call a
// run started on ctx dispatches, a core.Subagent's at any depth, and for
// every core.CallTool on it, before the tool's own approval rule. A
// call it refuses does not run: the model reads "DENIED: " and the
// reason, CallTool returns a core.ToolError with core.CodeDenied. The call
// served on ctx itself is not asked about: its host judged it before it
// served it. A nil deny takes away the refusals ctx carries. deny runs on
// the goroutine of each call, several at once: it must be safe for that,
// and quick. weft/thread carries a session's deny grants with it.
func WithDeny(ctx context.Context, deny func(def *core.ToolDef, args json.RawMessage) (reason string, denied bool)) context.Context {
	return withDeny(ctx, deny)
}

// WithProgress returns a copy of ctx whose served call reports its
// progress to send: the next call ServeCallAs or
// ServeCallGated serves on ctx hands send each ToolProgress its handler
// reports (core.ReportProgress), with Seq 0, the Call's RunID, the
// call's id and name, until the served call returns; a report after
// that, and one of a call its handler dispatches in turn, is not sent.
// Data past the call's result cap arrives dropped and counted
// (ToolProgress.DroppedBytes). send runs on the reporting goroutine,
// under a lock that orders it before the call's return: it must not
// block (weft/thread's hands the event to its in-process readers and
// returns). A run (Generate, Stream) ignores it: a run's calls report on
// the run's own stream.
func WithProgress(ctx context.Context, send func(core.ToolProgress)) context.Context {
	if send == nil {
		return ctx
	}
	return withProgress(ctx, send)
}

// WithNested returns a copy of ctx whose served call hands send the
// events of the child run its handler starts (core.Subagent), as a run's
// stream carries them: the next call ServeCallAs or ServeCallGated serves
// on ctx under a RunID gives send a core.Nested per event, with Seq 0, the
// Call's RunID and the call's id, until the served call returns. The
// agent's taps get the same events, with or without a sink. send runs on
// the child run's goroutines, one event at a time, before the call's
// return: it must not block. A run (Generate, Stream) ignores it, and so
// does a call with no RunID.
func WithNested(ctx context.Context, send func(core.Nested)) context.Context {
	if send == nil {
		return ctx
	}
	return withNested(ctx, send)
}

// WithUsage returns a copy of ctx whose served call tells spent what the
// child runs its handler or its middleware starts (core.Subagent) use:
// the next call ServeCallAs or ServeCallGated serves on ctx, under a
// RunID or none, calls spent once per child run, when that run returns,
// with its whole usage (the runs under it included, a failed run's
// partial usage too), until the served call returns. Their sum is what
// the call spent. A child that returns later, one the call's Timeout
// abandoned, is not told, as a run does not count it. A call served
// inside a run counts in that run as well. spent runs on the handler's
// goroutines, one call at a time, and must not block. A run (Generate,
// Stream) ignores it: its RunResult.Usage has the usage.
func WithUsage(ctx context.Context, spent func(core.Usage)) context.Context {
	if spent == nil {
		return ctx
	}
	return withUsage(ctx, spent)
}

// SourceDetail is a tool's origin in parts, for the observability
// record only (record contract §4): the tools record's source_detail
// beside its source. weft/mcp's Tools sets it on every tool it imports
// — the server's name, its transport, the prefix the import added and
// the tool's name on the server — and lists the server's tools it could
// not import in Skipped. Names only: none of it reaches the model, and
// none of it is part of the catalog hash.
type SourceDetail struct {
	// Server names the server the tool came from ("billing").
	Server string
	// Transport names how it is reached: "stdio", "http", "sse",
	// "memory", … — the caller's word; empty when unknown.
	Transport string
	// Prefix is what the import prepended to the server's name.
	Prefix string
	// RemoteName is the tool's name on the server (the name without
	// Prefix).
	RemoteName string
	// Skipped are the tools of the same source its importer left out
	// (weft/mcp's ImportError): the tools record lists them once per
	// source in skipped[], whichever of its tools carries them.
	Skipped []SkippedImport
}

// SkippedImport is one tool an importer left out, and why: the tools
// record's skipped[] entry.
type SkippedImport struct {
	// Name is the tool's name on its source; empty when the name
	// itself was the problem.
	Name string
	// Reason is the importer's error text.
	Reason string
}

// SkippedImports records tools an importer left out of a source the
// agent offers no tool of — a server all of whose tools were skipped,
// so no imported tool can carry them (SourceDetail.Skipped) — in the
// tools record's skipped[] beside the ones its tools carry (record
// contract §4). weft/mcp's ImportError.Option builds it. For the
// observability record only; nothing the model sees changes. An empty
// source reads "local", as a tool's skips without an Origin do. A run
// that offers no tool at all records no tools record, and so no
// skipped[] either.
func SkippedImports(source string, skipped ...SkippedImport) core.Option {
	return skippedImports(source, skippedOf(skipped)...)
}

// OriginDetail sets the tool's origin in parts (SourceDetail), recorded
// beside its core.Origin as the tools record's source_detail and
// skipped[] (record contract §4). The value is copied; the last
// OriginDetail wins. It changes nothing the model sees or the loop
// does.
func OriginDetail(d SourceDetail) core.ToolOption {
	return originDetail(detailData{
		Server:     d.Server,
		Transport:  d.Transport,
		Prefix:     d.Prefix,
		RemoteName: d.RemoteName,
		Skipped:    skippedOf(d.Skipped),
	})
}

// skippedOf converts skipped to the hooks' shape (a fresh slice).
func skippedOf(skipped []SkippedImport) []skippedData {
	if skipped == nil {
		return nil
	}
	out := make([]skippedData, len(skipped))
	for i, k := range skipped {
		out[i] = skippedData(k)
	}
	return out
}

// ModelRequestsAllowed reports whether adapters may call a provider. It
// is false when WEFT_MODEL_REQUESTS=deny — the guard for test suites
// that must never reach the network (Pydantic AI's
// ALLOW_MODEL_REQUESTS). First-party adapters check it at the top of
// Stream and yield core.ErrModelRequestsDenied when it is false, before
// any network I/O — but only for a client they built themselves from
// credentials; a client the caller injected through the adapter's
// Client(c) option is a test double by construction and stays reachable
// (ADR 0013's kill-switch clause). An adapter of another module does
// the same. wefttest models ignore the switch entirely.
//
// The environment is read on every call, not cached: a model call is
// network-bound so one getenv is noise, test suites can toggle the
// switch per test with t.Setenv, and package core reads no environment
// variable at all.
func ModelRequestsAllowed() bool {
	return os.Getenv("WEFT_MODEL_REQUESTS") != "deny"
}

// WithRunning returns a copy of ctx under which each goroutine that runs a
// tool's handler, and that a call may leave behind (its Timeout passed, or
// ctx ended, and the handler goes on), is told to the host: start is called
// before it starts, and the done it returns once it has ended. So a host
// can wait for the handlers of its work after the work itself returned.
// Neither may block.
func WithRunning(ctx context.Context, start func() (done func())) context.Context {
	return withRunning(ctx, start)
}

// Running tells the host of ctx (WithRunning) of one more goroutine, which
// calls done when it ends. Without a host it does nothing.
func Running(ctx context.Context) (done func()) { return running(ctx) }
