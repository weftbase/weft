package core_test

import (
	"context"
	"iter"
	"reflect"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// scribble writes over every message of msgs, and over every part.
func scribble(msgs []core.Message) {
	for i := range msgs {
		for j := range msgs[i].Content {
			msgs[i].Content[j] = core.TextPart{Text: "scribbled"}
		}
		msgs[i] = core.User("scribbled")
	}
	_ = append(msgs[:0], core.User("scribbled"))
}

// scribbler hands each request on and writes over it, before and after.
type scribbler struct {
	next core.Model
	seen [][]core.Message
}

func (s *scribbler) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		msgs := make([]core.Message, len(req.Messages))
		for i, m := range req.Messages {
			m.Content = append([]core.Part(nil), m.Content...)
			msgs[i] = m
		}
		s.seen = append(s.seen, msgs)
		inner := req
		inner.Messages = msgs
		scribble(req.Messages)
		for ev, err := range s.next.Stream(ctx, inner) {
			if !yield(ev, err) {
				return
			}
		}
	}
}

// TestTranscriptIsTheRunsOwn: what a model, a middleware, a PrepareStep, an
// OnMessages observer and the reader of a result do to the messages they get
// reaches neither the run's transcript nor the messages the caller gave, for
// a transcript that needs no repair and for one that does.
func TestTranscriptIsTheRunsOwn(t *testing.T) {
	for name, input := range map[string]func() []core.Message{
		"as a run writes it": func() []core.Message { return history(3) },
		"to repair": func() []core.Message {
			return append(history(2), core.Message{Role: core.RoleAssistant, Content: []core.Part{core.ToolCallPart{ID: "lost", Name: "work", Args: []byte("{}")}}})
		},
	} {
		for _, prepare := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				// Room behind the slice: an append must not write there.
				given := append(make([]core.Message, 0, 64), input()...)
				full := given[:cap(given)]
				repaired := core.Repair(input())
				inner := wefttest.Script(
					wefttest.ToolCalls(wefttest.Call{ID: "n0", Name: "work", Args: workArgs}),
					wefttest.ToolCalls(wefttest.Call{ID: "n1", Name: "work", Args: workArgs}),
					wefttest.Say("done"))
				outer := &scribbler{next: inner}
				opts := []core.Option{workTool("ok"), quietLogger(),
					core.WrapModel(func(next core.Model) core.Model { return &scribbler{next: next} })}
				if prepare {
					opts = append(opts, core.PrepareStep(func(_ context.Context, _ int, req core.ModelRequest) (core.ModelRequest, error) {
						kept := core.Repair(req.Messages)
						for i := range kept {
							kept[i].Content = append([]core.Part(nil), kept[i].Content...)
						}
						scribble(req.Messages)
						req.Messages = kept
						return req, nil
					}))
				}
				res, err := core.New(outer, opts...).Generate(context.Background(),
					core.Messages(given...), core.Prompt("go"),
					core.OnMessages(func(_ context.Context, _ int, msgs []core.Message) { scribble(msgs) }))
				if err != nil {
					t.Fatal(err)
				}
				work := func(id string) []core.Message {
					return []core.Message{
						{Role: core.RoleAssistant, Content: []core.Part{core.ToolCallPart{ID: id, Name: "work", Args: []byte(workArgs)}}},
						{Role: core.RoleTool, Content: []core.Part{core.ToolResultPart{CallID: id, Name: "work", Content: "ok"}}},
					}
				}
				want := append(repaired, core.User("go"))
				for i, seen := range outer.seen {
					if !reflect.DeepEqual(seen, want) {
						t.Fatalf("step %d was sent\n%v\nwant\n%v", i, seen, want)
					}
					if i < 2 {
						want = append(want, work([]string{"n0", "n1"}[i])...)
					}
				}
				want = append(want, core.Assistant("done"))
				if !reflect.DeepEqual(res.Messages, want) {
					t.Fatalf("the transcript is\n%v\nwant\n%v", res.Messages, want)
				}
				// The reader of the result owns its list and its tool messages.
				for i := range res.Messages {
					if res.Messages[i].Role == core.RoleTool {
						scribble(res.Messages[i : i+1])
					}
					res.Messages[i] = core.User("scribbled")
				}
				if !reflect.DeepEqual(given, input()) {
					t.Fatalf("the caller's messages are now\n%v", given)
				}
				for _, m := range full[len(given):] {
					if m.Role != "" {
						t.Fatal("the run wrote behind the caller's messages")
					}
				}
			})
		}
	}
	t.Run("Repair", func(t *testing.T) {
		in := history(3)
		out := core.Repair(in)
		for i := range out {
			if out[i].Role == core.RoleTool {
				out[i].Content[0] = core.TextPart{Text: "scribbled"}
			}
			out[i] = core.User("scribbled")
		}
		if !reflect.DeepEqual(in, history(3)) {
			t.Fatal("a write to Repair's result reached its input")
		}
	})
}
