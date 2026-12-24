package thread_test

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// The app traces itself; the agent has no TracerProvider. A span the approval rule opens stays in the app's trace.
func TestUntracedRuleKeepsTheAppsTrace(t *testing.T) {
	ctx := context.Background()
	ex := tracetest.NewInMemoryExporter()
	tracer := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex)).Tracer("app")
	mk := func() *core.Agent {
		return core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1"}), wefttest.Say("ok")), core.Name("a"),
			core.Tool("pay", "p", func(ctx context.Context, _ struct{}) (string, error) {
				_, sp := tracer.Start(ctx, "tool")
				sp.End()
				return "x", nil
			}, core.ApprovalRule(func(ctx context.Context, _ core.ToolCallPart) core.Verdict {
				_, sp := tracer.Start(ctx, "rule")
				sp.End()
				return core.AutoApprove()
			})))
	}
	for _, how := range []string{"run", "session"} {
		ex.Reset()
		hctx, host := tracer.Start(ctx, "POST /wake")
		if how == "run" {
			if _, err := mk().Generate(hctx, core.Prompt("go")); err != nil {
				t.Fatal(err)
			}
		} else {
			s := mustCreateManual(t, ctx, thread.Memory(), mk())
			if _, err := s.Send(ctx, core.User("go")); err != nil {
				t.Fatal(err)
			}
			if err := wakeOnce(hctx, s); err != nil {
				t.Fatal(err)
			}
		}
		host.End()
		seen := 0
		for _, sp := range ex.GetSpans() {
			seen++
			if sp.SpanContext.TraceID() != host.SpanContext().TraceID() {
				t.Errorf("%s: the span %q is not in the app's trace", how, sp.Name)
			}
		}
		if seen != 3 {
			t.Errorf("%s: %d spans, want 3", how, seen)
		}
	}
}
