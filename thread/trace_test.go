package thread_test

import (
	"context"
	"slices"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// tracedPay is an agent that looks, pays (which a person approves) and
// answers, traced by tp.
func tracedPay(tp trace.TracerProvider) *core.Agent {
	kid := core.New(wefttest.Script(wefttest.Say("seen")), core.Name("kid"), core.TracerProvider(tp))
	pay := core.Tool("pay", "Pays.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
	return core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "look", ID: "c1", Args: `{"prompt":"x"}`}),
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c2"}),
		wefttest.Say("done")), core.Subagent("look", "Looks.", kid, core.NoApproval()), pay, core.Name("lead"), core.TracerProvider(tp))
}

// payTurn runs the turn of tracedPay under ctx: one wake up to the
// approval, one after it. It returns the turn.
func payTurn(t *testing.T, ctx context.Context, tp trace.TracerProvider) *thread.Turn {
	t.Helper()
	st := thread.Memory()
	s := mustCreateManual(t, ctx, st, tracedPay(tp))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	open, err := s.ToolApprovals(ctx)
	if err != nil || len(open) != 1 {
		t.Fatalf("%d approvals, %v", len(open), err)
	}
	if err := st.ToolApproval(open[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("the turn is %v", stateNow(turn))
	}
	return turn
}

// A turn is one trace, however many wakes ran it: each model step's run
// and what it leads to are in the trace the turn's id gives, the calls of
// a step under its run when one wake made both, and every span has its
// step's place in the turn.
func TestATurnIsOneTrace(t *testing.T) {
	ex := tracetest.NewInMemoryExporter()
	payTurn(t, context.Background(), sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex)))
	spans := ex.GetSpans()
	name := map[trace.SpanID]string{}
	for _, s := range spans {
		name[s.SpanContext.SpanID()] = s.Name
	}
	type place struct {
		name, parent string
		step         int64
	}
	var got []place
	for _, s := range spans {
		if s.SpanContext.TraceID() != spans[0].SpanContext.TraceID() {
			t.Errorf("%s is in another trace", s.Name)
		}
		if s.Parent.IsValid() && name[s.Parent.SpanID()] == "" {
			t.Errorf("%s has a parent nobody made", s.Name)
		}
		step := int64(-1)
		if i := slices.IndexFunc(s.Attributes, func(kv attribute.KeyValue) bool { return kv.Key == "weft.step.index" }); i >= 0 {
			step = s.Attributes[i].Value.AsInt64()
		}
		got = append(got, place{s.Name, name[s.Parent.SpanID()], step})
	}
	want := []place{
		{"chat script", "invoke_agent lead", 0}, {"invoke_agent lead", "", -1},
		{"chat script", "invoke_agent kid", 0}, {"invoke_agent kid", "execute_tool look", -1}, {"execute_tool look", "invoke_agent lead", 0},
		{"chat script", "invoke_agent lead", 1}, {"invoke_agent lead", "", -1},
		{"execute_tool pay", "", 1}, // the wake after the approval
		{"chat script", "invoke_agent lead", 2}, {"invoke_agent lead", "", -1},
	}
	if !slices.Equal(got, want) {
		t.Errorf("spans\n got %v\nwant %v", got, want)
	}
}

// A sampler that judges root spans judges a turn's: whole, by its trace
// id, never overruled by a parent the engine made up.
func TestATurnIsSampledWhole(t *testing.T) {
	kept := 0
	for range 40 {
		ex := tracetest.NewInMemoryExporter()
		payTurn(t, context.Background(), sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex),
			sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0.5)))))
		switch n := len(ex.GetSpans()); n {
		case 0:
		case 10:
			kept++
		default:
			t.Fatalf("%d spans of a turn kept, want all 10 or none", n)
		}
	}
	if kept == 0 || kept == 40 {
		t.Errorf("%d of 40 turns kept at a ratio of one half", kept)
	}
}

// A host's own span around a wake stays in its trace: the turn's runs
// link to it.
func TestTurnRunsLinkToTheHostsSpan(t *testing.T) {
	ex := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(ex))
	ctx := context.Background()
	st := thread.Memory()
	def, err := thread.Define("lead", core.New(lookThenSay(), plainLook(), core.Name("lead"), core.TracerProvider(tp)))
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	hctx, host := tp.Tracer("host").Start(ctx, "invocation")
	if _, err := w.Wake(hctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	host.End()
	runs := 0
	for _, sp := range ex.GetSpans() {
		if sp.Name == "invocation" {
			continue
		}
		if sp.SpanContext.TraceID() == host.SpanContext().TraceID() {
			t.Errorf("%s is in the host's trace", sp.Name)
		}
		if sp.Name == "invoke_agent lead" {
			runs++
			if len(sp.Links) != 1 || sp.Links[0].SpanContext.SpanID() != host.SpanContext().SpanID() {
				t.Errorf("a run's links are %v, want the host's span", sp.Links)
			}
		}
	}
	if runs != 2 {
		t.Errorf("%d runs, want 2", runs)
	}
}
