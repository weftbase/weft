package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
)

// admitting is an Admit that answers a call whose input holds "cached"
// itself (a result), refuses one that holds "refused" (an error), and
// admits any other; it counts its calls per call id.
func admitting(counts map[string]int) func(context.Context, ToolCall) (bool, json.RawMessage, error) {
	return func(_ context.Context, c ToolCall) (bool, json.RawMessage, error) {
		counts[c.CallID]++
		switch {
		case strings.Contains(string(c.Args), "cached"):
			out, _ := json.Marshal("from the cache")
			return false, out, nil
		case strings.Contains(string(c.Args), "refused"):
			return false, nil, errors.New("POLICY: off limits")
		}
		return true, nil, nil
	}
}

// A child call its Admit answered itself has a child intent and no
// child: its delegation is ended, as the parent's result tells. A
// result reads done with that result as its stop, an error failed.
func TestAdmitAnsweredCallReadsEnded(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			counts := map[string]int{}
			tool := ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))
			tool.Admit = admitting(counts)
			p.parentTools = []Tool{tool}
			p.parentModel = func(pos, _ int) Response {
				if pos > 0 {
					return Say("done")
				}
				return CallTools(
					Call{ID: "c1", Name: toolResearch, Args: json.RawMessage(`{"task":"cached"}`)},
					Call{ID: "c2", Name: toolResearch, Args: json.RawMessage(`{"task":"refused"}`)})
			}
			p.offer("m1", "delegate it")
			p.drive()
			want := map[string]struct {
				state ChildState
				stop  string
			}{"c1": {ChildDone, "from the cache"}, "c2": {ChildFailed, "POLICY: off limits"}}
			rs := p.receipts()
			if len(rs) != 2 {
				t.Fatalf("receipts %+v, want two", rs)
			}
			for _, r := range rs {
				w := want[r.Call]
				if r.State != w.state || r.Stop != w.stop {
					t.Fatalf("receipt %s = %+v, want %s %q", r.Call, r, w.state, w.stop)
				}
				if p.exists(r.Child) {
					t.Fatalf("call %s has a child", r.Call)
				}
			}
		})
	}
}

// Under MaxSubagents a call that waits for a slot is not admitted on every
// wake: Admit runs once its child can be created.
func TestAdmitRunsOnceASlotIsFree(t *testing.T) {
	p := newDelegEnv(t, "memory")
	counts := map[string]int{}
	tool := ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent), MaxSubagents(2))
	tool.Admit = admitting(counts)
	p.parentTools = []Tool{tool}
	p.parentModel = threeDelegations
	p.offer("m1", "delegate it")
	kids := map[string]string{}
	for range 3 {
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
	}
	for _, ts := range p.fold().Steps {
		kids[ts.Current().Call] = ts.Current().Child
	}
	if counts["r1"] != 1 || counts["r2"] != 1 || counts["r3"] != 0 {
		t.Fatalf("Admit calls %v while r3 waits for a slot, want r1 and r2 once, r3 never", counts)
	}
	p.settle(kids["r1"])
	if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
		t.Fatal(err)
	}
	if !p.exists(kids["r3"]) || counts["r3"] != 1 {
		t.Fatalf("r3 exists %v, Admit calls %v: want created, admitted once", p.exists(kids["r3"]), counts)
	}
}
