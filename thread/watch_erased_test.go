package thread_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/thread"
)

// erase erases s; a Storage with no KeySource has no key to destroy.
func erase(t *testing.T, ctx context.Context, st *thread.Storage, s *thread.Session) {
	t.Helper()
	if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
		t.Fatal(err)
	}
}

// A Watch of an erased session from any After yields the records after
// it that remain, the erasure last, then ends with ErrErased.
func TestWatchAfterOfAnErasedSession(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := talkedTo(t, ctx, st)
	before, err := ranged(s.Entries(ctx))
	if err != nil {
		t.Fatal(err)
	}
	erase(t, ctx, st, s)
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	n := len(before) + 1 // the erasure record
	for after := range n + 1 {
		got, err := ranged(s.Watch(wctx, thread.After(uint64(after))))
		if !errors.Is(err, thread.ErrErased) || len(got) != n-after {
			t.Fatalf("Watch After(%d) of an erased session = %d entries, %v; want %d, then ErrErased", after, len(got), err, n-after)
		}
		for i, e := range got {
			if e.Seq != uint64(after+i+1) {
				t.Fatalf("Watch After(%d) entry %d has Seq %d", after, i, e.Seq)
			}
		}
	}
}
