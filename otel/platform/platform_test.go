package platform_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/weftbase/weft/otel"
	"github.com/weftbase/weft/otel/internal/platformhook"
	"github.com/weftbase/weft/otel/platform"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Every hook of the platform table is registered: a field added to
// platformhook.Table and left unset in otel's init fails here.
func TestPlatformHooksAreRegistered(t *testing.T) {
	v := reflect.ValueOf(platformhook.Hooks)
	if v.NumField() == 0 {
		t.Fatal("platformhook.Table has no hook")
	}
	for i := range v.NumField() {
		f := v.Field(i)
		if f.IsNil() {
			t.Errorf("platformhook.Hooks.%s is not registered by otel", v.Type().Field(i).Name)
			continue
		}
		if f.Elem().Kind() != reflect.Func {
			t.Errorf("platformhook.Hooks.%s holds a %s, want a func", v.Type().Field(i).Name, f.Elem().Kind())
		}
	}
}

// The functions reach otel's state: a tagged destination is listed by
// Tags, TagOf recognises the option, Installed is the registered
// pipeline until its Shutdown, and the development markers read what
// Start kept under the dev gate.
func TestPlatformFunctions(t *testing.T) {
	type mark struct{ name string }
	tg := &mark{"viewer"}
	opt := platform.Tag(tg, otel.Exporters(tracetest.NewInMemoryExporter(), nil))
	if platform.TagOf(opt) != tg {
		t.Fatalf("TagOf = %v, want the tag", platform.TagOf(opt))
	}
	if platform.TagOf(otel.NoEnv()) != nil {
		t.Fatal("TagOf of an untagged option is not nil")
	}
	p, err := otel.Start(context.Background(), opt, otel.NoEnv(), otel.Heartbeat(0),
		otel.DevMode(), platform.RawBodies(true), platform.DevDetail())
	if err != nil {
		t.Fatal(err)
	}
	if got := platform.Tags(p); len(got) != 1 || got[0] != tg {
		t.Errorf("Tags = %v, want [the tag]", got)
	}
	if platform.Installed() != p {
		t.Error("Installed is not the pipeline Start registered")
	}
	if !platform.RawBodiesOn(p.LoggerProvider()) || !platform.DevDetailOn(p.LoggerProvider()) {
		t.Error("the dev markers are off under DevMode")
	}
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if platform.Installed() != nil {
		t.Error("Installed after Shutdown is not nil")
	}
	if platform.RawBodiesOn(nil) || platform.DevDetailOn(nil) {
		t.Error("a nil provider reports a marker")
	}

	off, err := otel.Start(context.Background(), otel.Exporters(tracetest.NewInMemoryExporter(), nil),
		otel.NoEnv(), otel.NoGlobal(), otel.Heartbeat(0))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = off.Shutdown(context.Background()) }()
	if platform.RawBodiesOn(off.LoggerProvider()) || platform.DevDetailOn(off.LoggerProvider()) {
		t.Error("the dev markers are on without RawBodies and DevDetail")
	}
}
