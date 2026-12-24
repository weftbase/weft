package journaltest

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// rerunBeforeMark, row RerunBeforeMark: on A-sequential, the
// worker is killed after a Safe (lookup) or Keyed (charge) handler ran,
// before its result, and the worker that re-runs it is killed after the
// re-run intents' append, before their started mark. The call's latest
// attempt never started, but an earlier one did, so recovery takes its
// class rules, never the never-started path. The session is then driven
// to its end on the same store, or moved first through Export and Import
// to a fresh backing store of the same kind and woken there (an import
// has no wake: the host wakes it); I1–I9.
func rerunBeforeMark(t *testing.T, b backend) {
	p := pathSeq
	_, want := clean(t, b, p)
	for _, tool := range []string{enginetest.ToolLookup, enginetest.ToolCharge} {
		for _, moved := range []bool{false, true} {
			name := tool + "/same_store"
			if moved {
				name = tool + "/export_import"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				r := newRun(t, b, p)
				first := ident{Kind: engine.BToolAfter, Label: tool, Occ: 1}
				var mu sync.Mutex // boundaries pass on handler goroutines too
				stage := 0
				at := func() int { mu.Lock(); defer mu.Unlock(); return stage }
				r.on = func(_ string, id ident) bool {
					mu.Lock()
					defer mu.Unlock()
					switch {
					case stage == 0 && id == first:
						stage = 1
						return true
					case stage == 1 && id.Kind == engine.BAppendAfter:
						stage = 2
						return true
					}
					return false
				}
				for n := 0; at() < 2; n++ {
					if n > 4 {
						t.Fatalf("the kills never happened (stage %d)\n%s", at(), r.trace())
					}
					if err := r.worker(r.ws, true).Wake(ctx, r.k); err != nil {
						r.clk.Add(ttl + time.Second) // the dead worker's lease runs out
					}
				}
				ts := stepByName(t, r.fold(), tool)
				if cur := ts.Current(); len(ts.Intents) != 2 || !ts.Intents[0].Started || cur.Started {
					t.Fatalf("%s intents %+v: want attempt 1 started and attempt 2 unmarked", tool, ts.Intents)
				}
				if moved {
					r.moveByExport()
					if err := r.worker(r.ws, true).Wake(ctx, r.k); err != nil {
						t.Fatalf("first wake after import: %v\n%s", err, r.trace())
					}
				}
				r.drive(r.ws)
				r.expect(name, &want)
			})
		}
	}
}

// moveByExport exports the run's session and imports it into a fresh
// backing store of the run's backend, which the run uses from then on.
func (r *run) moveByExport() {
	r.t.Helper()
	var buf bytes.Buffer
	if err := journal.Export(ctx, r.store, r.k, &buf); err != nil {
		r.t.Fatal(err)
	}
	x, err := journal.ReadExport(&buf)
	if err != nil {
		r.t.Fatal(err)
	}
	open := r.b.new(r.t, r.clk.Now)
	s := open(r.t)
	if _, err := s.Import(ctx, x); err != nil {
		r.t.Fatal(err)
	}
	r.open, r.store, r.ws = open, s, s
	r.ids = newBoundaryIDs(s, r.k)
}
