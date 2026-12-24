package core_test

import (
	"context"
	"errors"
	"math"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// A handler that ran and gave a result JSON cannot hold took its effect:
// the model reads an unknown outcome, and an ordinary failure only when
// the tool is Idempotent, whatever a layer around it made of the error.
func TestUnencodableResultIsAnUnknownOutcome(t *testing.T) {
	mask := core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			out, err := next(ctx, call)
			if err != nil {
				err = errors.New("masked")
			}
			return out, err
		}
	})
	const tail = "; outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen"
	for _, tc := range []struct {
		name string
		opts []core.ToolOption
		want string
	}{
		{"effect", nil, `OUTCOME_UNKNOWN: tool "pay" lost its answer (its result could not be encoded: json: unsupported value: NaN)` + tail},
		{"masked", []core.ToolOption{mask}, `OUTCOME_UNKNOWN: tool "pay" lost its answer (masked)` + tail},
		{"idempotent", []core.ToolOption{core.Idempotent()}, `its result could not be encoded: json: unsupported value: NaN`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ran := 0
			a := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay", Args: `{}`}), wefttest.Say("done")),
				core.Tool("pay", "Pay.", func(context.Context, struct{}) (map[string]float64, error) {
					ran++
					return map[string]float64{"rate": math.NaN()}, nil
				}, core.NoApproval()).With(tc.opts...))
			res, err := a.Generate(t.Context(), core.Prompt("go"))
			if err != nil {
				t.Fatal(err)
			}
			var got core.ToolResultPart
			for _, m := range res.Messages {
				for _, p := range m.Content {
					if r, ok := p.(core.ToolResultPart); ok {
						got = r
					}
				}
			}
			if got.Content != tc.want || !got.IsError || ran != 1 {
				t.Errorf("ran %d, the model reads %q\nwant %q", ran, got.Content, tc.want)
			}
		})
	}
}
