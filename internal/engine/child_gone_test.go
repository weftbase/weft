package engine_test

import (
	"errors"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// goldenGone is the model-visible error payload of a child call to
// research whose child session was erased or deleted before it answered
// (ADR 0014 rule 5: pinned).
const goldenGone = `{"error":"SUBAGENT_GONE: agent \"research\" was erased or deleted before it answered"}`

// A sync child step whose child session is erased or deleted
// while the parent waits settles at once, exactly once, with the pinned
// SUBAGENT_GONE text: the erasure or deletion offers the parent an answer
// from the child's reserved sender (the step's holder), which the parent
// applies as the step's `child` result. The child is never created again,
// and erased and deleted read the same to the parent's model.
func TestChildGone(t *testing.T) {
	for _, b := range backends {
		for _, erase := range []bool{true, false} {
			name := b + "/delete"
			if erase {
				name = b + "/erase"
			}
			t.Run(name, func(t *testing.T) {
				c := newChildEnv(t, b)
				c.offer("m1", "delegate it")
				if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
					t.Fatal(err)
				}
				step, ck := c.childOf()
				if erase {
					r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
					if err := errors.Join(Erase(ctx, c.store, ck, r)); err != nil {
						t.Fatal(err)
					}
				} else if err := errors.Join(Delete(ctx, c.store, ck)); err != nil {
					t.Fatal(err)
				}
				c.drive()
				s := c.fold()
				res, ok := s.Steps[step].Settled()
				if !ok || res.Status != journal.ToolError || string(res.Payload) != goldenGone {
					t.Fatalf("child step = %+v %v, want error %s", res, ok, goldenGone)
				}
				n := 0
				for _, r := range c.read() {
					if r.Step == step && r.Phase == journal.PhaseResult {
						n++
					}
				}
				if n != 1 {
					t.Fatalf("%d results for the child step, want one", n)
				}
				if tr := s.Turn(); !tr.Ended || tr.Reason != "" {
					t.Fatalf("parent turn = %+v, want ended on the model's answer", tr)
				}
				if got := shown(t, s, "r1"); got != `SUBAGENT_GONE: agent "research" was erased or deleted before it answered` {
					t.Fatalf("the model read %q", got)
				}
				want := 1 // the parent; an erased child stays listed, erased
				if erase {
					want = 2
				}
				if got := len(c.sessions()); got != want {
					t.Fatalf("%d sessions, want %d: the child was created again", got, want)
				}
			})
		}
	}
}
