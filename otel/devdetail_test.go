package otel

// platform.DevDetail (ADR 0016's 2026-10-26 amendment): dev only,
// one WARN and off elsewhere; when on, the core records one span per
// middleware layer and a repair's original arguments, and only
// first-party destinations with content on receive them.

import (
	"context"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
)

const detailWarn = "otel: DevDetail ignored: WEFT_ENV is not dev"

// detailAgent is one tool call through RepairJSON (fenced arguments)
// and MapErrors, under p's providers.
func detailAgent(p *Pipeline) *core.Agent {
	return core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "echo", Args: "```json\n{\"msg\":\"hi\"}\n```"},
			wefttest.Call{ID: "c2", Name: "boom"}),
		wefttest.Say("done")),
		core.Name("detail"),
		core.WrapModel(mw.RepairJSON()), core.WrapTools(mw.MapErrors(nil)),
		core.Tool("echo", "", func(_ context.Context, in struct {
			Msg string `json:"msg"`
		}) (string, error) {
			return in.Msg, nil
		}, core.NoApproval()),
		core.Tool("boom", "", func(context.Context, struct{}) (string, error) { panic("exploded") }, core.NoApproval()),
		core.TracerProvider(p.TracerProvider()), core.LoggerProvider(p.LoggerProvider()))
}

func TestDevDetailDevOnly(t *testing.T) {
	for _, c := range []struct {
		name    string
		env     map[string]string
		noEnv   bool
		devMode bool
		on      bool
	}{
		{"WEFT_ENV unset", nil, false, false, false},
		{"NoEnv with DevMode", nil, true, true, true},
		{"WEFT_ENV=dev", map[string]string{"WEFT_ENV": "dev"}, false, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			devEnv(t, c.env)
			logs := captureSlog(t)
			sink := newMemSink()
			opts := []Option{NoGlobal(), Heartbeat(0), sink.option(), devDetail()}
			if c.noEnv {
				opts = append(opts, NoEnv())
			}
			if c.devMode {
				opts = append(opts, DevMode())
			}
			p, err := Start(testCtx(t), opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			if n := strings.Count(logs.String(), detailWarn); n != map[bool]int{false: 1}[c.on] {
				t.Errorf("%q lines = %d, on=%v\n%s", detailWarn, n, c.on, logs.String())
			}
			if c.devMode && c.on && !strings.Contains(logs.String(), "otel: dev detail on by platform.DevDetail() under otel.DevMode()") {
				t.Errorf("DevMode opened the level without its INFO line:\n%s", logs.String())
			}
			if p.LoggerProvider().marked.DevDetail() != c.on {
				t.Errorf("LoggerProvider.DevDetail = %v, want %v", !c.on, c.on)
			}
			if _, err := detailAgent(p).Generate(context.Background(), core.Prompt("go")); err != nil {
				t.Fatal(err)
			}
			if err := p.ForceFlush(context.Background()); err != nil {
				t.Fatal(err)
			}
			layers := 0
			for _, s := range sink.spanStubs() {
				if strings.HasPrefix(s.Name, "layer ") {
					layers++
				}
			}
			// One RepairJSON layer per model call (2), one MapErrors layer
			// per tool call (2).
			if want := map[bool]int{true: 4}[c.on]; layers != want {
				t.Errorf("layer spans stored = %d, want %d", layers, want)
			}
		})
	}
}

// The detail reaches first-party destinations with content on alone: an Exporters destination (the OTLP presets' shape) gets the run
// without its layer spans and without the repair's original arguments,
// the event itself kept.
func TestDevDetailNeverToThirdParty(t *testing.T) {
	devEnv(t, nil)
	mem := tracetest.NewInMemoryExporter()
	sink := newMemSink()
	p, err := Start(testCtx(t), NoGlobal(), NoEnv(), DevMode(), Heartbeat(0), devDetail(),
		sink.option(), Exporters(mem, nil, Content(ContentConfig{})))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	if _, err := detailAgent(p).Generate(context.Background(), core.Prompt("go")); err != nil {
		t.Fatal(err)
	}
	if err := p.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	repairs := 0
	for _, s := range mem.GetSpans() {
		if strings.HasPrefix(s.Name, "layer ") {
			t.Errorf("the exporters destination received layer span %q", s.Name)
		}
		for _, ev := range s.Events {
			if ev.Name == "weft.panic" {
				t.Error("the exporters destination received a panic stack")
			}
			if ev.Name != "weft.repair" {
				continue
			}
			repairs++
			for _, kv := range ev.Attributes {
				if k := string(kv.Key); k == "weft.repair.original" || k == "weft.repair.original_cut" {
					t.Errorf("the exporters destination received %s", k)
				}
			}
		}
		if s.Name == "execute_tool echo" {
			found := false
			for _, kv := range s.Attributes {
				found = found || (string(kv.Key) == "weft.tool.args_repaired" && kv.Value.AsBool())
			}
			if !found {
				t.Error("the exporters destination lost weft.tool.args_repaired")
			}
		}
	}
	if repairs != 1 {
		t.Errorf("weft.repair events at the exporters destination = %d, want 1 (the event stays, the original goes)", repairs)
	}
	local := sink.spanStubs()
	layers := 0
	for _, s := range local {
		if strings.HasPrefix(s.Name, "layer ") {
			layers++
		}
	}
	if layers != 4 {
		t.Errorf("the Sink received %d layer spans, want 4", layers)
	}
	panics := 0
	for _, s := range local {
		for _, ev := range s.Events {
			if ev.Name != "weft.panic" {
				continue
			}
			for _, kv := range ev.Attributes {
				if string(kv.Key) == "weft.panic.stack" && strings.Contains(kv.Value.String(), "goroutine") {
					panics++
				}
			}
		}
	}
	if panics != 1 {
		t.Errorf("the Sink received %d weft.panic stacks, want 1", panics)
	}
}
