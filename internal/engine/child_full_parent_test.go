package engine_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/journal"
)

// fullParent is a store whose Offer to the parent session is refused as
// a full segment would refuse it (journal.CheckOfferRoom).
type fullParent struct {
	journal.Store
	parent journal.SessionKey
}

func (f fullParent) Offer(c context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if k == f.parent {
		return journal.InboxRow{}, journal.Errorf(journal.CapSegmentRecords.Check(journal.MaxSegmentRecords+1), "offer")
	}
	return f.Store.Offer(c, k, m)
}

// A child whose parent's segment has no room for its answer does not
// fail its wake for ever: the answer is dropped (limits L7), the wake
// ends and releases, and the child is not woken again for it.
func TestChildAnswerToAFullParentIsDropped(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("msg1", "research it")
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			_, ck := c.childOf()
			w := c.workerFor(ck, nil)
			w.Store = fullParent{Store: c.store, parent: c.k}
			for range 3 {
				if err := w.Wake(ctx, ck); err != nil {
					t.Fatalf("child wake with a full parent: %v", err)
				}
			}
			cs := c.foldOf(ck)
			if tr := cs.Turn(); tr == nil || !tr.Ended {
				t.Fatalf("child turn %+v, want ended", tr)
			}
			st, err := c.store.Stat(ctx, ck)
			if err != nil || st.Holder != "" || !st.WakeAt.IsZero() {
				t.Fatalf("child stat %+v %v, want released with no wake", st, err)
			}
			if rows, err := c.store.Inbox(ctx, c.k, 0); err != nil || len(rows) != 0 {
				t.Fatalf("parent inbox %v %v, want no answer", rows, err)
			}
		})
	}
}
