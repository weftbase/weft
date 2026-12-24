package thread_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// overlap logs each handler's start and end and the most that ran at
// once.
type overlap struct {
	mu     sync.Mutex
	log    []string
	active int
	most   int
}

func (o *overlap) tool(name string, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, name, func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		o.mu.Lock()
		o.log = append(o.log, "start "+c.CallID)
		o.active++
		o.most = max(o.most, o.active)
		o.mu.Unlock()
		o.mu.Lock()
		o.active--
		o.log = append(o.log, "end "+c.CallID)
		o.mu.Unlock()
		return "ok", nil
	}, core.NoApproval()).With(opts...)
}

// threeCalls is a step calling a, b and c, then an answer.
func threeCalls() *wefttest.Model {
	return wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "a", ID: "c1"}, wefttest.Call{Name: "b", ID: "c2"}, wefttest.Call{Name: "c", ID: "c3"}),
		wefttest.Say("done"))
}

// A session dispatches a step's calls as the agent's loop would:
// under core.Sequential (Parallelism 1) one at a time in call order, and
// a tool built with core.Sequential never overlapping another call.
func TestSessionHonoursSequential(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		for _, c := range []struct {
			name string
			opts func(o *overlap) []core.Option
		}{
			{"agent", func(o *overlap) []core.Option {
				return []core.Option{o.tool("a"), o.tool("b"), o.tool("c"), core.Parallelism(1)}
			}},
			{"tool", func(o *overlap) []core.Option {
				return []core.Option{o.tool("a"), o.tool("b", core.Sequential()), o.tool("c")}
			}},
		} {
			t.Run(c.name, func(t *testing.T) {
				o := &overlap{}
				s := mustCreate(t, ctx, st, core.New(threeCalls(), append([]core.Option{core.Name("test-agent")}, c.opts(o)...)...))
				tu, err := s.Send(ctx, core.User("go"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wait(t, tu); err != nil {
					t.Fatal(err)
				}
				o.mu.Lock()
				defer o.mu.Unlock()
				want := []string{"start c1", "end c1", "start c2", "end c2", "start c3", "end c3"}
				if !slices.Equal(o.log, want) || o.most != 1 {
					t.Fatalf("log %v (most %d at once), want %v", o.log, o.most, want)
				}
			})
		}
	})
}
