package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// checkSplits checks fold equivalence on recs, the records of the
// session whose header is h, a case named name: for every split point i,
// FoldSession of all of them deep-equals FoldSession of recs[:i] with
// ApplyTail of recs[i:], and fails as it fails. A split inside an append (the
// record before it carries no End) may leave the prefix's fold damaged
// (an edit whose new wait is the next record): no reader stops there,
// and the split is skipped.
func checkSplits(t *testing.T, name string, h journal.Header, recs []journal.StoredRecord) {
	t.Helper()
	all, allErr := FoldSession(h, recs)
	for i := 0; i <= len(recs); i++ {
		pre, err := FoldSession(h, recs[:i])
		if err != nil {
			if i == 0 || recs[i-1].End || !errors.Is(err, ErrDamaged) {
				t.Fatalf("%s: fold of the first %d of %d records: %v", name, i, len(recs), err)
			}
			continue
		}
		err = pre.ApplyTail(recs[i:])
		switch {
		case allErr != nil:
			if err == nil || errors.Is(err, ErrDamaged) != errors.Is(allErr, ErrDamaged) || errors.Is(err, ErrUnsupported) != errors.Is(allErr, ErrUnsupported) {
				t.Fatalf("%s: split at %d of %d: tail path error %v, full fold error %v", name, i, len(recs), err, allErr)
			}
		case err != nil:
			t.Fatalf("%s: split at %d of %d: tail path error %v, full fold none", name, i, len(recs), err)
		case !reflect.DeepEqual(pre, all):
			t.Fatalf("%s: split at %d of %d: the tail path differs from the full fold at %s", name, i, len(recs),
				firstDiff(reflect.ValueOf(pre), reflect.ValueOf(all), "State"))
		}
	}
}

// firstDiff names the first path at which a and b, values of one type,
// differ (reflect.DeepEqual's walk, reporting where), unexported fields
// included.
func firstDiff(a, b reflect.Value, path string) string {
	if a.IsValid() != b.IsValid() {
		return path + ": one side invalid"
	}
	if !a.IsValid() {
		return ""
	}
	switch a.Kind() {
	case reflect.Pointer, reflect.Interface:
		if a.IsNil() || b.IsNil() {
			if a.IsNil() != b.IsNil() {
				return fmt.Sprintf("%s: nil %v vs %v", path, a.IsNil(), b.IsNil())
			}
			return ""
		}
		return firstDiff(a.Elem(), b.Elem(), path)
	case reflect.Struct:
		for i := range a.NumField() {
			if d := firstDiff(a.Field(i), b.Field(i), path+"."+a.Type().Field(i).Name); d != "" {
				return d
			}
		}
		return ""
	case reflect.Slice, reflect.Array:
		if a.Kind() == reflect.Slice && a.IsNil() != b.IsNil() {
			return fmt.Sprintf("%s: nil %v vs %v", path, a.IsNil(), b.IsNil())
		}
		if a.Len() != b.Len() {
			return fmt.Sprintf("%s: len %d vs %d", path, a.Len(), b.Len())
		}
		for i := range a.Len() {
			if d := firstDiff(a.Index(i), b.Index(i), fmt.Sprintf("%s[%d]", path, i)); d != "" {
				return d
			}
		}
		return ""
	case reflect.Map:
		if a.IsNil() != b.IsNil() {
			return fmt.Sprintf("%s: nil %v vs %v", path, a.IsNil(), b.IsNil())
		}
		if a.Len() != b.Len() {
			return fmt.Sprintf("%s: len %d vs %d", path, a.Len(), b.Len())
		}
		keys := a.MapKeys()
		slices.SortFunc(keys, func(x, y reflect.Value) int { return strings.Compare(fmt.Sprint(x), fmt.Sprint(y)) })
		for _, k := range keys {
			if d := firstDiff(a.MapIndex(k), b.MapIndex(k), fmt.Sprintf("%s[%v]", path, k)); d != "" {
				return d
			}
		}
		return ""
	}
	if fmt.Sprint(a) != fmt.Sprint(b) {
		return fmt.Sprintf("%s: %v vs %v", path, a, b)
	}
	return ""
}

// checkStored checks fold equivalence on session k as the store holds
// it: its header and its records, read back. Failures name the case.
func checkStored(t *testing.T, name string, st journal.Store, k journal.SessionKey) {
	t.Helper()
	h, err := journal.ReadHeader(ctx, st, k)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	recs, err := st.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	checkSplits(t, name, h, recs)
}

// storable is r's head as a store takes it: a golden's tool intent
// records no deadline (the fold never reads it), which a store refuses,
// so it gets one.
func storable(t *testing.T, r journal.Record) json.RawMessage {
	t.Helper()
	if r.Kind != journal.KindTool || r.Phase != journal.PhaseIntent {
		return r.Head
	}
	var h journal.ToolIntentHead
	if err := DecodeHead(r.Head, &h); err != nil {
		t.Fatal(err)
	}
	if h.TTLMs == 0 {
		h.TTLMs = time.Minute.Milliseconds()
	}
	b, err := journal.CanonicalHead(h)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// storeFixed stores the fixed journal b, named name, as session id on
// a fresh store of backend, every record its own append, and returns
// the store and the session's key.
func storeFixed(t *testing.T, backend, name, id string, b *jb) (journal.Store, journal.SessionKey) {
	t.Helper()
	e := storeEnv(t, backend, pt0, nil)
	rs := make([]journal.Record, len(b.recs))
	for j, r := range b.recs {
		rs[j] = r.Record
		rs[j].End, rs[j].Epoch = true, 1
		rs[j].Head = storable(t, rs[j])
	}
	x, err := journal.Copy(journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1}, 0, rs)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	h, err := e.store.Import(ctx, x)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return e.store, journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

// editedB: parkedB with email's wait closed by an edit and no new wait
// after it, a head the edit rule makes damaged.
func editedB() *jb {
	return parkedB().add(journal.KindDecision, "", "m1.c3", 1, journal.FlagCritical,
		journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeEdit}, `{"to":"x"}`)
}

// checkDamagedHead checks the edit rule on session k, as the store holds
// it, whose head falls after an edit with no new wait: the full fold is
// ErrDamaged, and so is the tail path from every split point whose
// prefix folds. Only a head breaks the rule, not a record, so it holds
// only while the rule runs at every head (finish), the tail path's
// included.
func checkDamagedHead(t *testing.T, st journal.Store, k journal.SessionKey) {
	t.Helper()
	h, err := journal.ReadHeader(ctx, st, k)
	if err != nil {
		t.Fatal(err)
	}
	recs, err := st.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := FoldSession(h, recs); !errors.Is(err, ErrDamaged) {
		t.Fatalf("%s: full fold error %v, want ErrDamaged", k.ID, err)
	}
	for i := range len(recs) {
		pre, err := FoldSession(h, recs[:i])
		if err != nil {
			t.Fatalf("%s: fold of the first %d of %d records: %v", k.ID, i, len(recs), err)
		}
		if err := pre.ApplyTail(recs[i:]); !errors.Is(err, ErrDamaged) {
			t.Fatalf("%s: split at %d of %d: tail path error %v, want ErrDamaged", k.ID, i, len(recs), err)
		}
	}
}

// TestFoldSplitEquivalence checks that on every store, for every split
// point of the random sessions, of forks of them (taken at random append
// ends and at the head, then woken on), of a parent with its child
// sessions, and of every fixed journal of the reserve goldens, the full
// fold equals the fold of the prefix with the tail applied by ApplyTail;
// and that a fixed journal whose head falls after an edit with no new
// wait is ErrDamaged by both.
func TestFoldSplitEquivalence(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend+"/random", func(t *testing.T) {
			t.Parallel()
			for seed := range 4 {
				e := newEnvOn(t, backend)
				r := rand.New(rand.NewPCG(uint64(seed), 11))
				d := newRandomSession(t, e, r, seed)
				d.outcomes = append(d.outcomes, OutcomeEdit)
				for range 30 {
					d.step()
				}
				checkStored(t, fmt.Sprintf("seed %d %s before drain", seed, e.k.ID), e.store, e.k)
				d.drain()
				checkStored(t, fmt.Sprintf("seed %d %s after drain", seed, e.k.ID), e.store, e.k)
				recs := e.read()
				var ends []uint64
				for _, rec := range recs {
					if rec.End {
						ends = append(ends, rec.Seq)
					}
				}
				points := []uint64{ends[len(ends)-1]}
				for range 3 {
					points = append(points, ends[r.IntN(len(ends))])
				}
				for i, at := range points {
					fk := e.fork(at, fmt.Sprintf("f%d-%d", seed, i))
					fs := e.foldOf(fk)
					if st, err := e.store.Stat(ctx, fk); err != nil || st.Reserve != ReserveOf(&fs) || st.OpenTurn != OpenTurnOf(&fs) {
						t.Fatalf("seed %d fork at %d: stored reserve %d and open turn %q (%v), its fold says %d and %q", seed, at, st.Reserve, st.OpenTurn, err, ReserveOf(&fs), OpenTurnOf(&fs))
					}
					checkStored(t, fmt.Sprintf("seed %d fork %s at %d", seed, fk.ID, at), e.store, fk)
					if _, _, err := d.in.Send(ctx, fk, user, d.key("fm"), core.User("on the fork")); err != nil {
						t.Fatal(err)
					}
					if err := forkWorker(d.worker(false)).Wake(ctx, fk); err != nil && !errors.Is(err, ErrKilled) {
						t.Fatalf("seed %d: wake of fork at %d: %v", seed, at, err)
					}
					checkStored(t, fmt.Sprintf("seed %d fork %s at %d after wake", seed, fk.ID, at), e.store, fk)
				}
			}
		})
		t.Run(backend+"/children", func(t *testing.T) {
			t.Parallel()
			c := newChildEnv(t, backend)
			c.offer("m1", "delegate it")
			c.drive()
			es := c.sessions()
			children := 0
			for _, s := range es {
				if s.Header != nil && s.Header.Lineage != nil {
					children++
				}
				checkStored(t, s.Key.ID, c.store, s.Key)
			}
			if children == 0 {
				t.Fatalf("no child session among %d sessions", len(es))
			}
		})
		t.Run(backend+"/goldens", func(t *testing.T) {
			t.Parallel()
			for i, g := range reserveGoldens() {
				st, k := storeFixed(t, backend, g.name, fmt.Sprintf("g%d", i), g.b)
				checkStored(t, g.name, st, k)
			}
		})
		t.Run(backend+"/edit-at-head", func(t *testing.T) {
			t.Parallel()
			st, k := storeFixed(t, backend, "edit at head", "e1", editedB())
			checkDamagedHead(t, st, k)
		})
	}
}

// checkContiguous checks on session k, as the store holds it, that a
// tail that does not continue the head it is applied at is refused: for
// every split point j whose prefix folds, ApplyTail of recs[j+1:] (a
// gap: record j missing) and of recs[j-1:] (a repeat: record j-1 again)
// are ErrDamaged, and so is a fold whose first record is not seq 1.
func checkContiguous(t *testing.T, name string, st journal.Store, k journal.SessionKey) {
	t.Helper()
	h, err := journal.ReadHeader(ctx, st, k)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	recs, err := st.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	if len(recs) > 1 {
		if _, err := FoldSession(h, recs[1:]); !errors.Is(err, ErrDamaged) {
			t.Fatalf("%s: fold from seq %d: error %v, want ErrDamaged", name, recs[1].Seq, err)
		}
	}
	for j := range len(recs) {
		if j+1 < len(recs) {
			pre, err := FoldSession(h, recs[:j])
			if err == nil {
				if err := pre.ApplyTail(recs[j+1:]); !errors.Is(err, ErrDamaged) {
					t.Fatalf("%s: gap at %d of %d: tail error %v, want ErrDamaged", name, j, len(recs), err)
				}
			}
		}
		if j >= 1 {
			pre, err := FoldSession(h, recs[:j])
			if err == nil {
				if err := pre.ApplyTail(recs[j-1:]); !errors.Is(err, ErrDamaged) {
					t.Fatalf("%s: repeat at %d of %d: tail error %v, want ErrDamaged", name, j, len(recs), err)
				}
			}
		}
	}
}

// TestFoldRefusesNonContiguousTail checks, on every store and every
// fixed journal of the reserve goldens, that a fold refuses a record
// that does not follow its head: a gap or a repeat is ErrDamaged at
// every split point.
func TestFoldRefusesNonContiguousTail(t *testing.T) {
	t.Parallel()
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			t.Parallel()
			for i, g := range reserveGoldens() {
				st, k := storeFixed(t, backend, g.name, fmt.Sprintf("g%d", i), g.b)
				checkContiguous(t, g.name, st, k)
			}
		})
	}
}
