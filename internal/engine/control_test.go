package engine_test

import (
	"context"
	"errors"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// A subagent call's child created whose input the parent has not offered
// yet has not started: a control reads it as not created, so a steer is
// not offered to a turn the child does not hold yet.
func TestSubagentChildBeforeItsInput(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), Async(), RunsAgent(testChildAgent))}
			p.parentModel = parentScript
			p.offer("m1", "delegate it")
			w := p.workerFor(p.k)
			w.Store = &inputLostStore{Store: p.store}
			if err := w.Wake(ctx, p.k); err == nil {
				t.Fatalf("the wake = %v, want it dead before the child's input", err)
			}
			_, ck := p.childOf()
			if _, err := p.store.Stat(ctx, ck); err != nil {
				t.Fatalf("the child = %v, want it created", err)
			}
			c, err := p.dlg.SubagentChild(ctx, p.k, toolResearch, ck.ID)
			if err != nil {
				t.Fatal(err)
			}
			if !c.Known || c.Created || c.State != ChildAccepted {
				t.Fatalf("the control reads %+v, want known, not created, accepted", c)
			}
		})
	}
}

// createLostStore fails the Create of a child session: the parent's
// wake dies before its child exists.
type createLostStore struct{ journal.Store }

func (s createLostStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if h.Lineage != nil {
		return journal.Header{}, errors.New("create lost")
	}
	return s.Store.Create(ctx, h)
}

// A session under a subagent call's child id whose lineage does not name
// the parent's call (one created or imported there by someone else) is
// not that call's child: a control reads it as unknown.
func TestSubagentChildNeedsItsLineage(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), Async(), RunsAgent(testChildAgent))}
			p.parentModel = parentScript
			p.offer("m1", "delegate it")
			w := p.workerFor(p.k)
			w.Store = createLostStore{p.store}
			if err := w.Wake(ctx, p.k); err == nil {
				t.Fatal("the wake ran, want it dead before the child")
			}
			step, ck := p.childOf()
			for _, l := range []*journal.Lineage{nil, {ParentSession: "s-other", ParentStep: step, RootSession: "s-other"}, {ParentSession: p.k.ID, ParentStep: "m0.other", RootSession: p.k.ID}} {
				_ = p.store.Delete(ctx, ck)
				ext, err := HeaderExt(testChildAgent, salt, "key1", p.clk.Now(), "")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := p.store.Create(ctx, journal.Header{Format: journal.Format, ID: ck.ID, Namespace: ck.Namespace, IDScheme: journal.IDSchemeI1, KeyRef: "key1", Ext: ext, Lineage: l}); err != nil {
					t.Fatal(err)
				}
				c, err := p.dlg.SubagentChild(ctx, p.k, toolResearch, ck.ID)
				if err != nil {
					t.Fatal(err)
				}
				if c.Known {
					t.Fatalf("lineage %+v: the control reads %+v, want unknown", l, c)
				}
			}
		})
	}
}
