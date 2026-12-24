package thread_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// The app traces itself; the agent has no TracerProvider. A span its tool opens, and the traceparent its tool sends on, stay in the app's trace.
func TestUntracedAgentKeepsTheAppsTrace(t *testing.T) {
	ctx := context.Background()
	ex := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex))
	tracer := tp.Tracer("app")
	header := propagation.MapCarrier{}
	look := core.Tool("look", "l", func(ctx context.Context, _ struct{}) (string, error) {
		propagation.TraceContext{}.Inject(ctx, header)
		_, sp := tracer.Start(ctx, "SELECT orders")
		sp.End()
		return "x", nil
	}, core.NoApproval())
	for name, opt := range map[string]core.Option{"no option": core.Name("a"), "noop": core.TracerProvider(noop.NewTracerProvider())} {
		ex.Reset()
		s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look", ID: "c1"}), wefttest.Say("ok")), look, core.Name("a"), opt))
		if _, err := s.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		hctx, host := tracer.Start(ctx, "POST /wake")
		clear(header)
		if err := wakeOnce(hctx, s); err != nil {
			t.Fatal(err)
		}
		host.End()
		for _, sp := range ex.GetSpans() {
			if sp.Name == "SELECT orders" && sp.SpanContext.TraceID() != host.SpanContext().TraceID() {
				t.Errorf("%s: the tool's span is in trace %s (parent %v, %d links), the app's is %s", name, sp.SpanContext.TraceID(), sp.Parent.IsValid(), len(sp.Links), host.SpanContext().TraceID())
			}
		}
		if header["traceparent"] == "" {
			t.Errorf("%s: the tool sends no traceparent on", name)
		}
	}
}
