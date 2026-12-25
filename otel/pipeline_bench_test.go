package otel

import (
	"context"
	"iter"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// talker calls a tool once, then answers in 2,000 deltas.
type talker struct{}

func (talker) Stream(_ context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		if req.Messages[len(req.Messages)-1].Role != core.RoleTool {
			_ = yield(core.ModelToolCall{ID: "c1", Name: "read", Args: []byte(`{"path":"a.go"}`)}, nil) &&
				yield(core.ModelFinish{Reason: core.StopToolCalls}, nil)
			return
		}
		for range 2000 {
			if !yield(core.ModelTextDelta{Text: "a \"word\" "}, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: core.StopEndTurn}, nil)
	}
}

type dropExporter struct{}

func (dropExporter) Export(context.Context, []sdklog.Record) error { return nil }
func (dropExporter) Shutdown(context.Context) error                { return nil }
func (dropExporter) ForceFlush(context.Context) error              { return nil }

// BenchmarkPipeline: a run of two steps with a 4 KiB tool result and an
// answer of 2,000 deltas, through the pipeline to one destination.
func BenchmarkPipeline(b *testing.B) {
	keep := ContentConfig{Redact: func(_ core.ContentKind, s string) string { return s }}
	for name, dest := range map[string][]DestOption{
		"content":  {Blocking(), Content(ContentConfig{})},
		"redact":   {Blocking(), Content(keep)},
		"stripped": {Blocking(), NoContent()},
		"nodeltas": {Blocking(), NoDeltas(), Content(ContentConfig{})},
	} {
		b.Run(name, func(b *testing.B) {
			p, err := Start(b.Context(), NoGlobal(), DevMode(), Exporters(nil, dropExporter{}, dest...))
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			result := strings.Repeat("a line of the file\n", 215)
			agt := core.New(talker{}, core.TracerProvider(p.TracerProvider()), core.LoggerProvider(p.LoggerProvider()),
				core.Tool("read", "Reads.", func(context.Context, struct {
					Path string `json:"path"`
				}) (string, error) {
					return result, nil
				}, core.NoApproval()))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := agt.Generate(context.Background(), core.Prompt("go")); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
