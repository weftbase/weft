package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/weftbase/weft/journal"
)

// Internals the external tests (package engine_test) use. The tests are
// external so they can import enginetest, which imports this package.

// DecodeHead is decodeHead.
var DecodeHead = decodeHead

// IntentPayload is intentPayload.
type IntentPayload = intentPayload

// SetValues are the values set for a run that would start now.
func SetValues(s *State) Values { return s.setValues(s.Leaf, nil, nil) }

// SchemaHash is schemaHash.
var SchemaHash = schemaHash

// RecordV is recordV.
const RecordV = recordV

// FirstIntents is firstIntents.
var FirstIntents = firstIntents

// Digest is digest.
var Digest = digest

// EnqueueLabels queues n label records on o, as a wake's commits do.
func (o *Observer) EnqueueLabels(n int) { o.EnqueueLabelsUnder(context.Background(), n) }

// EnqueueLabelsUnder is EnqueueLabels of a wake under ctx.
func (o *Observer) EnqueueLabelsUnder(ctx context.Context, n int) {
	recs := make([]observed, n)
	for i := range recs {
		recs[i] = observed{kind: recLabel}
	}
	o.enqueue(ctx, recs)
}

// LateResult is lateResult over a handler's return.
func LateResult(out []byte, err error) (string, []byte, bool) { return lateResult(answer{out, err}) }

// BatchTime is batchTime.
func (b *PushBudget) BatchTime(specs []IntentSpec) time.Duration { return b.batchTime(specs) }

// OfferUnsigned offers d unsigned from from under key past
// offerDecision's checks, as a row written before them, or by another
// build, would sit in the inbox: for tests of how the worker keeps such a
// row as evidence.
func (in Inbox) OfferUnsigned(ctx context.Context, k journal.SessionKey, from Sender, key string, d Decision) (journal.InboxRow, error) {
	dk, err := digest(RowDecision, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	sd, err := unsigned(ctx, k, d)
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowDecision, dk, sd.Step, 0, sd.head(), sd.Payload)
}

// ReserveOf is reserveOf.
var ReserveOf = reserveOf

// OpenTurnOf is openTurnOf.
var OpenTurnOf = openTurnOf

// SetClock makes v judge idleness by now and arm its idle sweep with
// after, in place of time.AfterFunc.
func (v *Views) SetClock(now func() time.Time, after func(time.Duration, func()) interface{ Stop() bool }) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.now, v.after = now, after
}

// Len is len.
func (v *Views) Len() int { return v.len() }

// EntryOverhead is entryOverhead.
const EntryOverhead = entryOverhead

// MaxBigWarned is the bound of the set of sessions a Views warned of as
// over its whole budget.
const MaxBigWarned = maxBigWarned

// MarkBig marks k as warned of as over the budget, and returns the
// number of sessions the set then holds.
func (v *Views) MarkBig(k journal.SessionKey) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.firstBig(k)
	return len(v.big)
}

// Cached reports whether v holds an entry for k.
func (v *Views) Cached(k journal.SessionKey) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.entries[k] != nil
}

// CachedBytes is the size v counts for k's entry, 0 when it holds none,
// and the size of every entry it holds.
func (v *Views) CachedBytes(k journal.SessionKey) (entry, all int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if e := v.entries[k]; e != nil {
		entry = e.size
	}
	return entry, v.bytes
}

// Corrupt runs fn on the State, header and head hash of k's cached
// entry: a deliberately wrong entry, for the verify check.
func (v *Views) Corrupt(k journal.SessionKey, fn func(s *State, h *journal.Header, hash *string)) {
	v.mu.Lock()
	e := v.entries[k]
	v.mu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	fn(&e.state, &e.header, &e.hash)
}

// Verifies reports whether v folds from seq 0 on every read
// (WEFT_VIEWS_VERIFY): it then reads the store on every read, so tests
// that count store reads count only without it.
func (v *Views) Verifies() bool { return v.verify }

// ReadLockable reports whether k's cached entry can be locked for
// reading now: false while a writer holds or waits for it.
func (v *Views) ReadLockable(k journal.SessionKey) bool {
	v.mu.Lock()
	e := v.entries[k]
	v.mu.Unlock()
	if e == nil || !e.mu.TryRLock() {
		return false
	}
	e.mu.RUnlock()
	return true
}

// Waiting is the number of keys v's waiter table holds.
func (v *Views) Waiting() int { return v.waiting() }

// Notify is notify.
func (v *Views) Notify(k journal.SessionKey) { v.notify(k) }

// ObserveCommitted queues the session records of recs, a batch whose
// fold left st, as the wake that committed it would.
func (o *Observer) ObserveCommitted(h journal.Header, st State, recs []journal.StoredRecord) {
	x := &wake{ctx: context.Background(), w: &Worker{Observe: o}, hdr: h, st: st}
	batch, seqs := make([]journal.Record, len(recs)), make([]uint64, len(recs))
	for i, r := range recs {
		batch[i], seqs[i] = r.Record, r.Seq
	}
	x.observe(batch, seqs, recs[0].At)
}

// WithResultCap is s as a wake that caps results at n bytes holds it.
func WithResultCap(s State, n int) State {
	s.capOf = func(string) int { return n }
	return s
}

// TranscriptOwners is the ids of the records whose messages the
// transcript along the path to leaf holds.
func TranscriptOwners(s State, leaf string) map[string]bool {
	out := map[string]bool{}
	for _, it := range s.items(leaf) {
		if it.id != "" {
			out[it.id] = true
		}
	}
	return out
}

// CompactionOK is compactionOK.
func CompactionOK(s State, c Compaction, leaf string) error { return s.compactionOK(c, leaf) }

// CompactionOK029 is compactionOK as weft 0.29.0 judged a compaction: by
// the whole transcript up to it.
func CompactionOK029(s State, c Compaction, leaf string) error {
	raw := s.items(leaf)
	switch {
	case c.Reason == "":
		return errors.New("compaction with no reason")
	case c.trim():
		if c.Summary != "" || len(c.Stubs) == 0 {
			return errors.New("a trim carries stubs and no summary")
		}
		for _, st := range c.Stubs {
			if st.CallID == "" || indexOf(raw, st.Record) < 0 {
				return fmt.Errorf("trim stub of %q call %q, no message on the path", st.Record, st.CallID)
			}
		}
	default:
		if c.Summary == "" || len(c.Stubs) > 0 {
			return errors.New("a summary compaction carries a summary and no stubs")
		}
		if indexOf(raw, c.FirstKept) < 0 {
			return fmt.Errorf("compaction keeps from %q, no message on the path", c.FirstKept)
		}
	}
	for _, id := range c.Pinned {
		if n, ok := s.nodes[id]; !ok || !n.msg {
			return fmt.Errorf("compaction pins %q, no record that carries a message", id)
		}
	}
	return nil
}

// Owner is owner; OwnerByScan reads the same from every step of the
// session.
func Owner(s State, id string) string { return s.owner(id) }

func OwnerByScan(s State, id string) string {
	n, ok := s.nodes[id]
	if !ok {
		return id
	}
	for _, t := range s.Turns {
		for _, m := range t.Models {
			for _, tid := range m.Tools {
				for _, r := range s.Steps[tid].Results {
					if r.Seq != n.seq {
						continue
					}
					for id, n := range s.nodes {
						if n.seq == m.Seq {
							return id
						}
					}
				}
			}
		}
	}
	return id
}
