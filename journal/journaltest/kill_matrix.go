package journaltest

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/weftbase/weft/internal/engine"
)

// killAt runs path p on backend b and kills the first worker that passes
// boundary target, then drives the session to its end with new worker
// values.
func killAt(t *testing.T, b backend, p path, target ident, want outcome) *run {
	t.Helper()
	r := newRun(t, b, p)
	killed := false
	r.on = func(_ string, id ident) bool {
		if !killed && id == target {
			killed = true
			return true
		}
		return false
	}
	r.drive(r.ws)
	if !killed {
		t.Fatalf("path %s: boundary %s never reached\n%s", p.name, target, r.trace())
	}
	r.expect("kill at "+target.String(), &want)
	return r
}

// killMatrix, row KillMatrix: for every
// scenario path, count the boundaries of a clean run (N, over all wakes),
// then kill at each one in turn and drive the session to its end with new
// workers; I1–I9 after every run.
func killMatrix(t *testing.T, b backend) {
	for _, p := range []path{pathA, pathBApprove, pathBCancel, pathBLate, pathFaaSA, pathFaaSB,
		pathBDeny, pathBExpire, pathCancel0, pathTwoTurns, pathCancelRun, pathSeq} {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			ids, want := clean(t, b, p)
			t.Logf("%s path %s: N=%d (%s)", b.name, p.name, len(ids), kindsOf(ids))
			for i, id := range ids {
				t.Run(fmt.Sprintf("%02d_%s", i+1, id), func(t *testing.T) {
					t.Parallel()
					killAt(t, b, p, id, want)
				})
			}
		})
	}
}

// doubleKills, row DoubleKill, kills at boundary i, then again at the k-th boundary
// event after it, on pairs sampled with Kill.Seed (logged), on the
// backend. i is drawn up to the last append.before of the clean run: a
// kill once the last append is in the store leaves no boundary after it.
// k is drawn from 1..N-i. Recovery repeats work from the last committed
// record, so the events after the first kill can be fewer than in the
// clean run; when k overshoots them, the run is a kill at i alone (a
// KillMatrix run) and k folds into the events it saw.
func doubleKills(t *testing.T, b backend) {
	const pairs = 24
	for _, p := range []path{pathA, pathBApprove, pathBLate, pathFaaSA, pathSeq} {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			ids, want := clean(t, b, p)
			last := lastIndex(ids, engine.BAppendBefore)
			if last < 0 {
				t.Fatalf("path %s: the clean run has no append", p.name)
			}
			rng := rand.New(rand.NewPCG(b.seed, uint64(len(p.name))))
			t.Logf("%s path %s: Kill.Seed=%d, %d pairs", b.name, p.name, b.seed, pairs)
			for n := 0; n < pairs; n++ {
				i := rng.IntN(last + 1)
				target := ids[i]
				k := 1 + rng.IntN(len(ids)-i)
				t.Run(fmt.Sprintf("%02d_%s_then+%d", n+1, target, k), func(t *testing.T) {
					t.Parallel()
					for folded := false; ; folded = true {
						r, seen := doubleKill(t, b, p, target, k)
						if seen >= k {
							r.expect(fmt.Sprintf("kill at %s then at +%d (seed %d)", target, k, b.seed), &want)
							return
						}
						if seen == 0 || folded {
							t.Fatalf("second kill (+%d after %s) never reached: %d boundary events after the first\n%s", k, target, seen, r.trace())
						}
						k = 1 + (k-1)%seen
					}
				})
			}
		})
	}
}

// doubleKill runs p on b, kills the first worker that passes target and
// then the worker that passes the k-th boundary event after it, and
// drives the session to its end. It returns the run and the number of
// boundary events after the first kill, up to k.
func doubleKill(t *testing.T, b backend, p path, target ident, k int) (*run, int) {
	t.Helper()
	r := newRun(t, b, p)
	first := false
	seen := 0
	r.on = func(_ string, id ident) bool {
		switch {
		case !first && id == target:
			first = true
			return true
		case first && seen < k:
			seen++
			if seen == k {
				t.Logf("second kill at %s", id)
				return true
			}
		}
		return false
	}
	r.drive(r.ws)
	if !first {
		t.Fatalf("boundary %s never reached\n%s", target, r.trace())
	}
	return r, seen
}

// lastIndex is the index of the last boundary of kind in ids, or -1.
func lastIndex(ids []ident, kind string) int {
	for i := len(ids) - 1; i >= 0; i-- {
		if ids[i].Kind == kind {
			return i
		}
	}
	return -1
}
