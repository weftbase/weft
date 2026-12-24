package otel

import (
	"context"
	"strings"
	"testing"
	"time"
)

// One rule for option values (the core's rule): 0 is the default, a
// negative value is refused where the option is consumed — Start
// returns the error, Install (which returns none) panics — and nothing
// is silently ignored. Every otel option and field that takes a number
// or a duration is a row; mcp has none.
func TestOptionValuesNegativeIsRefused(t *testing.T) {
	exp := func(o ...DestOption) Option { return Exporters(&spanCapture{}, newMemExporter(), o...) }
	for _, c := range []struct {
		name string
		opt  Option
		want string
	}{
		{"Heartbeat", Heartbeat(-time.Second), "otel: Heartbeat(-1s)"},
		{"QueueSize", exp(QueueSize(-1)), "otel: QueueSize(-1)"},
		{"Timeout", exp(Timeout(-time.Second)), "otel: Timeout(-1s)"},
		{"BatchDelays logs", exp(BatchDelays(-time.Second, 0)), "otel: BatchDelays(-1s, 0s)"},
		{"BatchDelays spans", exp(BatchDelays(0, -time.Second)), "otel: BatchDelays(0s, -1s)"},
		{"ContentLimits MaxBytes", ContentLimits(ContentConfig{MaxBytes: -1}), "otel: ContentConfig.MaxBytes -1"},
		{"Content MaxBytes", exp(Content(ContentConfig{MaxBytes: -1})), "otel: ContentConfig.MaxBytes -1"},
		{"Environment destination", Environment(exp(QueueSize(-1))), "otel: QueueSize(-1)"},
		{"Fallback destination", Fallback(exp(QueueSize(-1))), "otel: QueueSize(-1)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := []Option{NoGlobal(), NoEnv(), exp(), c.opt}
			p, err := Start(context.Background(), opts...)
			if err == nil {
				_ = p.Shutdown(context.Background())
				t.Fatal("Start accepted a negative value")
			}
			if !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "0 is the default") {
				t.Errorf("Start err = %q, want it to name %q and the default", err, c.want)
			}
			func() {
				defer func() {
					r := recover()
					if r == nil {
						t.Error("Install did not panic on a negative value")
						return
					}
					if e, ok := r.(error); !ok || !strings.Contains(e.Error(), c.want) {
						t.Errorf("Install panicked with %v, want an error naming %q", r, c.want)
					}
				}()
				Install(NoEnv(), exp(), c.opt)()
			}()
		})
	}
}

// 0 is the default for every row.
func TestOptionValuesZeroIsTheDefault(t *testing.T) {
	p, err := Start(context.Background(), NoGlobal(), NoEnv(), Heartbeat(0), ContentLimits(ContentConfig{MaxBytes: 0}),
		Exporters(&spanCapture{}, newMemExporter(), QueueSize(0), Timeout(0), BatchDelays(0, 0), Content(ContentConfig{})))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	if p.beatCfg != defaultHeartbeat {
		t.Errorf("Heartbeat(0) = %v, want the default %v", p.beatCfg, defaultHeartbeat)
	}
	d := mustDest(t, Exporters(nil, newMemExporter(), QueueSize(0)))
	if d.queueSizeOf() != defaultQueueSize {
		t.Errorf("QueueSize(0) = %d, want the default %d", d.queueSizeOf(), defaultQueueSize)
	}
	if g := newSinkGate(0, nil); g.timeout != defaultSinkTimeout {
		t.Errorf("Timeout(0) on a sink = %v, want the default %v", g.timeout, defaultSinkTimeout)
	}
	long := strings.Repeat("x", 40<<10)
	if s, cut := shapeString(long, ContentLog, nil, (&destProc{}).maxBytes()); cut == 0 || len(s) != 32<<10 {
		t.Errorf("MaxBytes 0: kept %d bytes, cut %d; want the 32 KiB default", len(s), cut)
	}
}

// Unlimited is MaxBytes' documented "no cap": nothing is cut.
func TestContentUnlimited(t *testing.T) {
	long := strings.Repeat("x", 1<<20)
	if s, cut := shapeString(long, ContentLog, nil, (&destProc{contentC: ContentConfig{MaxBytes: Unlimited}}).maxBytes()); cut != 0 || s != long {
		t.Errorf("Unlimited cut %d bytes", cut)
	}
	if b, cut, err := capTools(`{"tools":[]}`+strings.Repeat(" ", 1<<20), Unlimited); err != nil || cut != 0 || b != nil {
		t.Errorf("capTools under Unlimited = %d bytes cut, err %v", cut, err)
	}
}
