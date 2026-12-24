package thread_test

import (
	"context"
	"testing"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

func attr(s tracetest.SpanStub, k string) string {
	for _, a := range s.Attributes {
		if string(a.Key) == k {
			return a.Value.String()
		}
	}
	return ""
}

func sessionsPerTrace(spans tracetest.SpanStubs) map[trace.TraceID]map[string]bool {
	out := map[trace.TraceID]map[string]bool{}
	for _, s := range spans {
		id := s.SpanContext.TraceID()
		if out[id] == nil {
			out[id] = map[string]bool{}
		}
		out[id][attr(s, "weft.session.namespace")+"/"+attr(s, "weft.session.id")] = true
	}
	return out
}

func oneSessionPerTrace(t *testing.T, spans tracetest.SpanStubs) {
	t.Helper()
	for id, ss := range sessionsPerTrace(spans) {
		if len(ss) > 1 {
			t.Errorf("trace %s holds spans of %d sessions: %v", id, len(ss), ss)
		}
	}
}

// Two customers' sessions, each message numbered per session by the host.
func TestTraceTwoSessionsOneKeyTwoTraces(t *testing.T) {
	ctx := context.Background()
	ex := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex))
	st := thread.Memory()
	for _, ns := range []string{"acme", "globex"} {
		s := mustCreateManualAt(t, ctx, st, thread.SessionKey{Namespace: ns, ID: "chat-" + ns}, core.New(wefttest.Script(wefttest.Say("hi")), core.Name("a"+ns), core.TracerProvider(tp)))
		if _, err := s.Send(ctx, core.User("go"), thread.IdempotencyKey("message-1")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
	}
	oneSessionPerTrace(t, ex.GetSpans())
}

// A fork taken while the turn waits for an approval: both go on.
func TestTraceForkOfOpenTurnTwoTraces(t *testing.T) {
	ctx := context.Background()
	ex := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex))
	st := thread.Memory()
	pay := core.Tool("pay", "Pays.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c2"}), wefttest.Say("done"), wefttest.Say("done2")), pay, core.Name("lead"), core.TracerProvider(tp)))
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	es := mustEntries(t, s)
	f := mustForkManual(t, ctx, s, es[len(es)-1].ID)
	for _, x := range []*thread.Session{s, f} {
		for _, a := range mustPending(t, x) {
			if err := st.ToolApproval(a.ID).Approve(ctx); err != nil {
				t.Log(err)
			}
		}
		wakeOK(t, x)
	}
	oneSessionPerTrace(t, ex.GetSpans())
}

// The host's own caller link with a span around the wake.
func TestTraceHostCallerSurvivesASpan(t *testing.T) {
	for _, withSpan := range []bool{false, true} {
		ctx := context.Background()
		ex := tracetest.NewInMemoryExporter()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex))
		s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hi")), core.Name("a"), core.TracerProvider(tp)))
		if _, err := s.Send(ctx, core.User("go")); err != nil {
			t.Fatal(err)
		}
		if withSpan {
			ctx, _ = tp.Tracer("h").Start(ctx, "queue")
		}
		if err := wakeOnce(seam.WithCaller(ctx, seam.Caller{RunID: "remote-run", CallID: "remote-call"}), s); err != nil {
			t.Fatal(err)
		}
		for _, sp := range ex.GetSpans() {
			if sp.Name == "invoke_agent a" && attr(sp, "weft.caller.run.id") != "remote-run" {
				t.Errorf("host span %v: weft.caller.run.id = %q, want remote-run", withSpan, attr(sp, "weft.caller.run.id"))
			}
		}
	}
}

// A wake made inside a tool of a plain run (its execute_tool span around it).
func TestTraceWakeInsideAToolIsLinked(t *testing.T) {
	ctx := context.Background()
	ex := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex))
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hi")), core.Name("a"), core.TracerProvider(tp)))
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	tool := core.Tool("wake", "w", func(ctx context.Context, _ struct{}) (string, error) { return "ok", wakeOnce(ctx, s) }, core.NoApproval())
	if _, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wake", ID: "c"}), wefttest.Say("x")), tool, core.Name("outer"), core.TracerProvider(tp)).Generate(ctx, core.Messages(core.User("x"))); err != nil {
		t.Fatal(err)
	}
	for _, sp := range ex.GetSpans() {
		if sp.Name == "invoke_agent a" {
			t.Logf("links %d caller %q parent valid %v", len(sp.Links), attr(sp, "weft.caller.run.id"), sp.Parent.IsValid())
			if len(sp.Links) != 1 {
				t.Errorf("no link to the span the wake was made under")
			}
		}
	}
}
