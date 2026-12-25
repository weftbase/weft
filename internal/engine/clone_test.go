package engine_test

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// checkClone checks State.Clone on recs, the records of the session
// whose header is h: for every split point whose prefix folds, a clone
// of the prefix's fold equals it; applying the rest of the records to
// the clone, and changing it as a writer does (the At of a wait and
// an intent it just folded in), leaves the prefix's fold equal to a fresh fold of
// the prefix, read by another goroutine while the clone changes (so -race
// sees any memory the two share); the same the other way round, the
// prefix's fold going on while the clone is read, as a session's view goes
// on beside a wake; and the clone ends equal to the full fold.
func checkClone(t *testing.T, name string, h journal.Header, recs []journal.StoredRecord) {
	t.Helper()
	all, allErr := FoldSession(h, recs)
	for i := 0; i <= len(recs); i++ {
		pre, err := FoldSession(h, recs[:i])
		if err != nil {
			if !errors.Is(err, ErrDamaged) {
				t.Fatalf("%s: fold of the first %d records: %v", name, i, err)
			}
			continue
		}
		c := pre.Clone()
		if !reflect.DeepEqual(c, pre) {
			t.Fatalf("%s: clone at %d differs at %s", name, i, firstDiff(reflect.ValueOf(c), reflect.ValueOf(pre), "State"))
		}
		fresh, err := FoldSession(h, recs[:i])
		if err != nil {
			t.Fatal(err)
		}
		// alone folds the rest into one of the two while the other is read, and says where the other changed.
		alone := func(changed, kept *State) {
			t.Helper()
			read := make(chan string)
			go func() {
				read <- firstDiff(reflect.ValueOf(*kept), reflect.ValueOf(fresh), "State")
			}()
			for _, r := range recs[i:] { // the outcome is checked on a clean clone below
				if changed.Apply(r) != nil {
					break
				}
				ts := changed.Steps[r.Step]
				switch {
				case r.Kind == journal.KindWait:
					ts.Wait.At = ts.Wait.At.Add(time.Hour)
				case r.Phase == journal.PhaseIntent && ts != nil:
					in := &ts.Intents[len(ts.Intents)-1]
					in.At = in.At.Add(time.Hour)
				}
			}
			if d := <-read; d != "" {
				t.Fatalf("%s: split at %d: one State changed while the other did, at %s", name, i, d)
			}
			if d := firstDiff(reflect.ValueOf(*kept), reflect.ValueOf(fresh), "State"); d != "" {
				t.Fatalf("%s: split at %d: one State changed with the other, at %s", name, i, d)
			}
		}
		alone(&c, &pre)
		c = pre.Clone()
		alone(&pre, &c)
		pre = c
		c = pre.Clone()
		err = c.ApplyTail(recs[i:])
		switch {
		case allErr != nil || err != nil:
			if !sameOutcome(err, allErr) {
				t.Fatalf("%s: split at %d: clone error %v, full fold error %v", name, i, err, allErr)
			}
		case !reflect.DeepEqual(c, all):
			t.Fatalf("%s: split at %d: the clone with the tail differs from the full fold at %s", name, i,
				firstDiff(reflect.ValueOf(c), reflect.ValueOf(all), "State"))
		}
	}
}

// State.Clone is a private deep copy: on the random sessions and every
// fixed journal of the reserve goldens, changing a clone never changes
// the State it was cloned from (run under -race).
func TestStateClone(t *testing.T) {
	t.Parallel()
	t.Run("random", func(t *testing.T) {
		t.Parallel()
		for seed := range 2 {
			e := newEnvOn(t, "memory")
			d := newRandomSession(t, e, rand.New(rand.NewPCG(uint64(seed), 31)), seed)
			d.outcomes = append(d.outcomes, OutcomeEdit)
			for range 30 {
				d.step()
			}
			h, err := journal.ReadHeader(ctx, e.store, e.k)
			if err != nil {
				t.Fatal(err)
			}
			checkClone(t, fmt.Sprintf("seed %d", seed), h, e.read())
		}
	})
	t.Run("goldens", func(t *testing.T) {
		t.Parallel()
		for i, g := range reserveGoldens() {
			st, k := storeFixed(t, "memory", g.name, fmt.Sprintf("g%d", i), g.b)
			h, err := journal.ReadHeader(ctx, st, k)
			if err != nil {
				t.Fatal(err)
			}
			recs, err := st.Read(ctx, k, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			checkClone(t, g.name, h, recs)
		}
	})
}
