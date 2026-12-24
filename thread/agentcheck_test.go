package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// An agent with a PrepareStep function is refused by Start, of a new
// session or a stored one, with ErrUnsupportedAgent: the function would rewrite each request
// after the session recorded what the step is shown.
func TestPrepareStepAgentIsRefused(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		prep := core.PrepareStep(func(_ context.Context, _ int, r core.ModelRequest) (core.ModelRequest, error) {
			r.System = "something else"
			return r, nil
		})
		model := wefttest.Script(wefttest.Say("never"))
		if _, err := startNew(ctx, st, core.New(model, prep, core.Name("test-agent"))); !errors.Is(err, thread.ErrUnsupportedAgent) {
			t.Fatalf("Start = %v, want ErrUnsupportedAgent", err)
		}
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		if _, err := attach(ctx, st, s.Key().ID, core.New(model, prep, core.Name("test-agent"))); !errors.Is(err, thread.ErrUnsupportedAgent) {
			t.Fatalf("Start = %v, want ErrUnsupportedAgent", err)
		}
		if n := len(model.Requests()); n != 0 {
			t.Fatalf("%d model requests", n)
		}
	})
}
