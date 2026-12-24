package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// writeCounter is a store that counts its writes (every call that may
// change what it holds) and its Stats, over every session.
type writeCounter struct {
	journal.Store
	mu     sync.Mutex
	writes map[string]int
	stats  int
}

func (w *writeCounter) count(op string, err error) {
	if err != nil {
		return // refused: nothing was written
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.writes == nil {
		w.writes = map[string]int{}
	}
	w.writes[op]++
}

func (w *writeCounter) reset() (writes map[string]int, stats int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	writes, stats = w.writes, w.stats
	w.writes, w.stats = nil, 0
	return writes, stats
}

func (w *writeCounter) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	w.mu.Lock()
	w.stats++
	w.mu.Unlock()
	return w.Store.Stat(ctx, k)
}

func (w *writeCounter) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	out, err := w.Store.Create(ctx, h)
	w.count("Create", err)
	return out, err
}

func (w *writeCounter) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	out, err := w.Store.Import(ctx, x)
	w.count("Import", err)
	return out, err
}

func (w *writeCounter) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	out, err := w.Store.Offer(ctx, k, m)
	w.count("Offer", err)
	return out, err
}

func (w *writeCounter) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	out, err := w.Store.Claim(ctx, k, holder, ttl, r)
	w.count("Claim", err)
	return out, err
}

func (w *writeCounter) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := w.Store.Append(ctx, k, c, b)
	w.count("Append", err)
	return seqs, at, err
}

func (w *writeCounter) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	seq, at, err := w.Store.Erase(ctx, k, r)
	w.count("Erase", err)
	return seq, at, err
}

func (w *writeCounter) Delete(ctx context.Context, k journal.SessionKey) error {
	err := w.Store.Delete(ctx, k)
	w.count("Delete", err)
	return err
}

// Every write verb refuses a session whose min_reader is above this
// build's reader with ErrSessionTooNew, and writes nothing: no row, no
// child session, no record. Start of such a session refuses it too.
// Export, Erase and Delete do not read the records as records, and
// still work.
func TestWritesRefuseASessionTooNew(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		var wc *writeCounter
		r := newParkedRig(t, func(t *testing.T, now func() time.Time) journal.Store {
			wc = &writeCounter{Store: open(t, now)}
			return wc
		}, "own")
		ctx, s := r.ctx, r.front.Session(r.key)
		approvals, err := s.ToolApprovals(ctx)
		if err != nil || len(approvals) != 1 {
			t.Fatalf("approvals = %v, %v", approvals, err)
		}
		a := approvals[0]
		rec := recordID(t, s, thread.KindTurn, thread.PhaseStart, 1)
		ak := thread.ApproverKey{ID: "k1", Secret: []byte("0123456789abcdef0123456789abcdef")}
		sd, err := ak.Sign(a, core.ApproveToolCall(a.Call.ID))
		if err != nil {
			t.Fatal(err)
		}
		ring, err := thread.NewKeyring(ak)
		if err != nil {
			t.Fatal(err)
		}
		signer := over(t, wc, thread.ExternalWorkers(), thread.ApproverKeys(ring))
		grant, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g-before"))
		if err != nil {
			t.Fatal(err)
		}
		r.settle()
		appendRaw(t, r.back, r.key.ID, engine.ReaderProto+1, journal.Record{Kind: "future_note"})
		key := thread.IdempotencyKey
		h := approvalHandle(s, a.ID)
		writes := []struct {
			name string
			call func() error
		}{
			{"Send", func() error { _, err := s.Send(ctx, core.User("x")); return err }},
			{"Send keyed", func() error { _, err := s.Send(ctx, core.User("x"), key("k")); return err }},
			{"Send BusyReject", func() error { _, err := s.Send(ctx, core.User("x"), thread.BusyReject); return err }},
			{"Steer", func() error { return r.parked.Steer(ctx, core.User("x")) }},
			{"Cancel", func() error { return r.parked.Cancel(ctx) }},
			{"SetInfo", func() error { return s.SetInfo(ctx, thread.Title("t")) }},
			{"AddRecord", func() error { return s.AddRecord(ctx, "app/x", json.RawMessage(`{}`)) }},
			{"AddMessage", func() error { return s.AddMessage(ctx, "app/x", core.User("x")) }},
			{"Label", func() error { return s.Label(ctx, rec, "x") }},
			{"Pin", func() error { return s.Pin(ctx, rec) }},
			{"Grant", func() error { _, err := s.Grant(ctx, thread.Grant{Tool: "run"}, key("g")); return err }},
			{"Revoke", func() error { return s.Revoke(ctx, grant) }},
			{"Delegate", func() error { _, err := s.Delegate(ctx, r.def, "x", key("d")); return err }},
			{"Branch", func() error { return s.Branch(ctx, rec) }},
			{"Fork", func() error { _, err := s.Fork(ctx, rec); return err }},
			{"ApplyCompaction", func() error {
				return s.ApplyCompaction(ctx, thread.CompactionPlan{Leaf: rec, Reason: thread.ReasonManual, Summary: "x", FirstKept: rec})
			}},
			{"Uncompact", func() error { return s.Uncompact(ctx) }},
			{"Worker.Compact", func() error { _, err := r.worker.Compact(ctx, r.key); return err }},
			{"Wake", func() error { _, err := r.worker.Wake(ctx, r.key); return err }},
			{"Approve", func() error { return h.Approve(ctx) }},
			{"ApproveAlways", func() error { return h.ApproveAlways(ctx) }},
			{"Deny", func() error { return h.Deny(ctx, "no") }},
			{"Edit", func() error { return h.Edit(ctx, json.RawMessage(`{"command":"pwd"}`)) }},
			{"Resolve", func() error { return h.Resolve(ctx, "done") }},
			{"ResolveError", func() error { return h.ResolveError(ctx, "failed") }},
			{"Submit", func() error { return signer.ToolApproval(a.ID).Submit(ctx, sd) }},
			{"Start", func() error { _, err := s.Start(ctx, r.def); return err }},
		}
		for _, w := range writes {
			wc.reset()
			err := w.call()
			if !errors.Is(err, thread.ErrSessionTooNew) || !errors.Is(err, thread.ErrNotServable) {
				t.Errorf("%s of a session too new = %v, want ErrSessionTooNew (not servable)", w.name, err)
			}
			if got, stats := wc.reset(); len(got) != 0 {
				t.Errorf("%s refused wrote %v (%d Stats)", w.name, got, stats)
			}
		}
		var b bytes.Buffer
		if err := s.Export(ctx, &b); err != nil {
			t.Errorf("Export of a session too new = %v, want it copied", err)
		}
		// Import copies the bytes; the imported session is refused as
		// its origin is.
		other := over(t, open(t, time.Now), thread.ExternalWorkers())
		if k, err := other.Import(ctx, &b); err != nil {
			t.Errorf("Import of a session too new = %v, want it copied", err)
		} else if _, err := other.Session(k).Info(ctx); !errors.Is(err, thread.ErrSessionTooNew) {
			t.Errorf("Info of the imported session = %v, want ErrSessionTooNew", err)
		} else if err := other.Session(k).SetInfo(ctx, thread.Title("t")); !errors.Is(err, thread.ErrSessionTooNew) {
			t.Errorf("SetInfo of the imported session = %v, want ErrSessionTooNew", err)
		}
		if err := s.Erase(ctx, "op"); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Errorf("Erase of a session too new = %v", err)
		}
		if err := s.Delete(ctx); err != nil {
			t.Errorf("Delete of a session too new = %v", err)
		}
	})
}
