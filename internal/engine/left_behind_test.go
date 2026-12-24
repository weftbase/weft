package engine_test

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
)

// A tool's handler, an approval rule and a Reconcile that a wake gave up on
// at their bound count as its host's work (seam.WithRunning) until they
// return.
func TestAbandonedHandlersCount(t *testing.T) {
	for _, what := range []string{"handler", "rule", "reconcile"} {
		t.Run(what, func(t *testing.T) {
			e := newEnv(t)
			release := make(chan struct{})
			end := sync.OnceFunc(func() { close(release) })
			t.Cleanup(end)
			hang := func() {
				e.clk.Add(2 * time.Second)
				<-release
			}
			var w Worker
			switch what {
			case "handler":
				e.offer("msg1", "refund order 7")
				tools := ScenarioATools(e.world)
				for i := range tools {
					if tools[i].Name == ToolEmail {
						tools[i].Timeout = time.Second
						tools[i].Run = func(context.Context, ToolCall) (json.RawMessage, error) { hang(); return nil, nil }
					}
				}
				w = e.worker(tools, nil)
			case "rule":
				e.offer("msg1", "refund order 7")
				w = e.workerB(nil)
				setRuleTimeout(&w, time.Second)
				setRule(&w, func(context.Context, core.ToolCallPart) (string, string) { hang(); return OutcomeApprove, "" })
			case "reconcile":
				killAtFirstDispatch(t, e)
				tools := reconcileTools(e.world, func(context.Context, ToolCall) (bool, json.RawMessage, error) { hang(); return false, nil, nil })
				tools[2].Timeout = time.Second
				w = e.worker(tools, nil)
			}
			var left atomic.Int64
			gone := make(chan struct{}, 100)
			host := seam.WithRunning(ctx, func() func() {
				left.Add(1)
				return func() { left.Add(-1); gone <- struct{}{} }
			})
			woke := make(chan error, 1)
			go func() { woke <- w.Wake(host, e.k) }()
			if err := recv(t, woke, "the wake"); err != nil {
				t.Fatal(err)
			}
			if n := left.Load(); n < 1 {
				t.Fatalf("%d counted after the wake, want the %s it left", n, what)
			}
			end()
			for left.Load() > 0 {
				recv(t, gone, "the "+what+" to return")
			}
		})
	}
}
