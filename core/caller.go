package core

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// attrCallerRemote marks a caller link that came from another process
// (WithCaller): readers never treat it as a local link — the run stays
// top-level and its session's own turn (record contract §2).
var attrCallerRemote = attribute.Key("weft.caller.remote")

// caller is a run's caller in another process (core/seam's Caller and
// WithCaller): that process's weft run and tool call, as it states
// them, and its span. Field for field the shape core/seam's WithCaller
// hook passes (seamhook.go).
type caller = struct {
	RunID  string
	CallID string
	Span   trace.SpanContext
}

// remoteCallerKey carries WithCaller's link.
type remoteCallerKey struct{}

// withCaller returns a copy of ctx naming a caller from another process
// (core/seam's WithCaller, whose documentation is the contract). A
// caller with neither half returns ctx unchanged.
func withCaller(ctx context.Context, c caller) context.Context {
	if c.RunID == "" && !c.Span.IsValid() {
		return ctx
	}
	if c.RunID == "" {
		c.CallID = ""
	}
	return context.WithValue(ctx, remoteCallerKey{}, c)
}

// remoteCallerOf is WithCaller's caller on ctx, if any.
func remoteCallerOf(ctx context.Context) (caller, bool) {
	c, ok := ctx.Value(remoteCallerKey{}).(caller)
	return c, ok
}

// remoteCallerAttrs is WithCaller's link as a run's attributes, nil
// when ctx carries none (or only a span).
func remoteCallerAttrs(ctx context.Context) []attribute.KeyValue {
	rc, ok := remoteCallerOf(ctx)
	if !ok || rc.RunID == "" {
		return nil
	}
	attrs := []attribute.KeyValue{attrCallerRunID.String(rc.RunID)}
	if rc.CallID != "" {
		attrs = append(attrs, attrCallerCallID.String(rc.CallID))
	}
	return append(attrs, attrCallerRemote.String("true"))
}

// remoteCallerSpan is the span a run started on ctx links to: WithCaller's
// span when the run takes that caller (runLinkAttrs' rule: no tool call
// of its own on ctx); invalid otherwise.
func remoteCallerSpan(ctx context.Context) trace.SpanContext {
	if c, ok := CallFromContext(ctx); ok && !ownCallOf(ctx, c) {
		return trace.SpanContext{}
	}
	rc, _ := remoteCallerOf(ctx)
	return rc.Span
}

// hostSpanKey carries withHostSpan's span.
type hostSpanKey struct{}

// withHostSpan is seam.WithHostSpan.
func withHostSpan(ctx context.Context, sc trace.SpanContext) context.Context {
	return context.WithValue(ctx, hostSpanKey{}, sc)
}

// hostSpanOf is the host's span for a span started on ctx, when ctx names
// a trace but no span in it; invalid otherwise, and when the span on ctx
// (a tracer's own type) panics.
func hostSpanOf(ctx context.Context) (host trace.SpanContext) {
	sc, _ := ctx.Value(hostSpanKey{}).(trace.SpanContext)
	if !sc.IsValid() {
		return sc
	}
	defer func() {
		if recover() != nil {
			host = trace.SpanContext{}
		}
	}()
	if on := trace.SpanContextFromContext(ctx); !on.HasTraceID() || on.HasSpanID() {
		return trace.SpanContext{}
	}
	return sc
}
