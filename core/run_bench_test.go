package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"

	"github.com/weftbase/weft/core"
)

// loopModel answers each run with steps tool-calling steps of calls calls
// each, then text in deltas pieces. It keeps no state: the step is read
// from the request, so one agent serves every iteration.
type loopModel struct {
	steps, calls int
	args         json.RawMessage
	deltas       int
	delta        string
}

func (m loopModel) Stream(_ context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		step := 0
		for i := len(req.Messages) - 1; i >= 0 && req.Messages[i].Role != core.RoleUser; i-- {
			if req.Messages[i].Role == core.RoleTool {
				step++
			}
		}
		if step < m.steps {
			for i := range m.calls {
				if !yield(core.ModelToolCall{ID: fmt.Sprintf("c%d_%d", step, i), Name: "work", Args: m.args}, nil) {
					return
				}
			}
			yield(core.ModelFinish{Reason: core.StopToolCalls, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}}, nil)
			return
		}
		for range m.deltas {
			if !yield(core.ModelTextDelta{Text: m.delta}, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 10, OutputTokens: 5}}, nil)
	}
}

type workIn struct {
	Path string   `json:"path" jsonschema:"the file"`
	Tags []string `json:"tags,omitempty"`
	Opts struct {
		Deep  bool `json:"deep,omitempty"`
		Limit int  `json:"limit,omitempty"`
	} `json:"opts,omitzero"`
}

const workArgs = `{"path":"src/main.go","tags":["a","b"],"opts":{"deep":true,"limit":20}}`

func workTool(result string) *core.ToolDef {
	return core.Tool("work", "Do the work.", func(context.Context, workIn) (string, error) {
		return result, nil
	}, core.NoApproval())
}

// sinkLogs is a LoggerProvider that takes every record and drops it, or,
// with content off, refuses the messages kind, as a destination without
// content does.
type sinkLogs struct {
	lognoop.LoggerProvider
	content bool
}

func (s sinkLogs) Logger(string, ...log.LoggerOption) log.Logger { return sinkLogger{s: s} }

type sinkLogger struct {
	lognoop.Logger
	s sinkLogs
}

func (l sinkLogger) Emit(_ context.Context, r log.Record) {
	r.WalkAttributes(func(attribute.KeyValue) bool { return true })
}

func (l sinkLogger) Enabled(_ context.Context, p log.EnabledParameters) bool {
	return l.s.content || p.EventName != "weft.messages"
}

func quietLogger() core.Option {
	return core.Logger(slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func runBench(b *testing.B, agt *core.Agent, opts ...core.RunOption) {
	b.Helper()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := agt.Generate(context.Background(), opts...); err != nil {
			b.Fatal(err)
		}
	}
}

// history is a transcript of n turns: a question, a call with its result,
// an answer.
func history(n int) []core.Message {
	var out []core.Message
	for i := range n {
		id := fmt.Sprintf("h%d", i)
		out = append(out,
			core.User("What does the next file do, and who calls it?"),
			core.Message{Role: core.RoleAssistant, Content: []core.Part{
				core.TextPart{Text: "I read the file first."},
				core.ToolCallPart{ID: id, Name: "work", Args: json.RawMessage(workArgs)}}},
			core.Message{Role: core.RoleTool, Content: []core.Part{
				core.ToolResultPart{CallID: id, Name: "work", Content: strings.Repeat("package main // a line\n", 40)}}},
			core.Assistant(strings.Repeat("It parses the flags and starts the server. ", 8)))
	}
	return out
}

// BenchmarkRunSteps: a run of n tool steps; the history grows by two
// messages a step.
func BenchmarkRunSteps(b *testing.B) {
	for _, n := range []int{1, 10, 50} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			agt := core.New(loopModel{steps: n, calls: 1, args: json.RawMessage(workArgs), deltas: 1, delta: "done"},
				workTool("ok"), core.MaxSteps(n+1), quietLogger())
			runBench(b, agt, core.Prompt("go"))
		})
	}
}

// BenchmarkRunHistory: ten steps after a long conversation.
func BenchmarkRunHistory(b *testing.B) {
	for _, n := range []int{0, 250} {
		b.Run(fmt.Sprintf("%dmessages", 4*n), func(b *testing.B) {
			agt := core.New(loopModel{steps: 10, calls: 1, args: json.RawMessage(workArgs), deltas: 1, delta: "done"},
				workTool("ok"), core.MaxSteps(11), quietLogger())
			runBench(b, agt, core.Messages(history(n)...), core.Prompt("go"))
		})
	}
}

// BenchmarkOneStep: one model step on a transcript that is there already,
// as a session makes it: one run a step.
func BenchmarkOneStep(b *testing.B) {
	for _, n := range []int{10, 250} {
		b.Run(fmt.Sprintf("%dmessages", 4*n), func(b *testing.B) {
			agt := core.New(loopModel{deltas: 1, delta: "done"}, workTool("ok"), quietLogger())
			runBench(b, agt, core.Messages(append(history(n), core.User("go"))...))
		})
	}
}

// BenchmarkParallelCalls: one step with n tool calls at once.
func BenchmarkParallelCalls(b *testing.B) {
	for _, n := range []int{1, 10, 100} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			agt := core.New(loopModel{steps: 1, calls: n, args: json.RawMessage(workArgs), deltas: 1, delta: "done"},
				workTool("ok"), quietLogger())
			runBench(b, agt, core.Prompt("go"))
		})
	}
}

// BenchmarkLongAnswer: 10,000 small deltas, with nobody listening, read
// through Events, and recorded with and without content.
func BenchmarkLongAnswer(b *testing.B) {
	m := loopModel{deltas: 10_000, delta: "word "}
	b.Run("generate", func(b *testing.B) { runBench(b, core.New(m, quietLogger()), core.Prompt("go")) })
	b.Run("events", func(b *testing.B) {
		agt := core.New(m, quietLogger())
		b.ReportAllocs()
		for b.Loop() {
			for _, err := range agt.Stream(context.Background(), core.Prompt("go")).Events() {
				if err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	for _, on := range []bool{false, true} {
		b.Run(fmt.Sprintf("recorded-content=%v", on), func(b *testing.B) {
			runBench(b, core.New(m, quietLogger(), core.LoggerProvider(sinkLogs{content: on}),
				core.Name("bench")), core.Prompt("go"), core.Metadata(map[string]string{"weft.session.id": "s1", "tenant": "acme"}))
		})
	}
}

// BenchmarkLargeResult: results of 60 KiB, just under the cap, and of
// 1 MiB, cut to it.
func BenchmarkLargeResult(b *testing.B) {
	for _, n := range []int{60 << 10, 1 << 20} {
		b.Run(fmt.Sprintf("%dKiB", n>>10), func(b *testing.B) {
			agt := core.New(loopModel{steps: 5, calls: 1, args: json.RawMessage(workArgs), deltas: 1, delta: "done"},
				workTool(strings.Repeat("0123456789abcde\n", n/16)), quietLogger())
			runBench(b, agt, core.Prompt("go"))
		})
	}
}

// BenchmarkRecordedRun: ten steps with every record taken, with and
// without content.
func BenchmarkRecordedRun(b *testing.B) {
	for _, on := range []bool{false, true} {
		b.Run(fmt.Sprintf("content=%v", on), func(b *testing.B) {
			agt := core.New(loopModel{steps: 10, calls: 2, args: json.RawMessage(workArgs), deltas: 1, delta: "done"},
				workTool(strings.Repeat("a line of the result\n", 50)), core.MaxSteps(11), quietLogger(),
				core.LoggerProvider(sinkLogs{content: on}), core.Name("bench"))
			runBench(b, agt, core.Prompt("go"), core.Metadata(map[string]string{"weft.session.id": "s1", "tenant": "acme"}))
		})
	}
}

// BenchmarkGenerateAs: one structured answer, submitted and decoded.
func BenchmarkGenerateAs(b *testing.B) {
	args := json.RawMessage(benchFormArgs())
	agt := core.New(submitModel{args}, core.Output[benchForm](), quietLogger())
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := core.GenerateAs[benchForm](context.Background(), agt, core.Prompt("go")); err != nil {
			b.Fatal(err)
		}
	}
}

type submitModel struct{ args json.RawMessage }

func (m submitModel) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		if yield(core.ModelToolCall{ID: "c1", Name: "submit_output", Args: m.args}, nil) {
			yield(core.ModelFinish{Reason: core.StopToolCalls}, nil)
		}
	}
}
