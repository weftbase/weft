package engine_test

import (
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// showsSession is a random session of about n records: branches, summaries,
// pins, trims, steers kept for a queued turn, custom messages, late
// answers.
func showsSession(t *testing.T, rnd *rand.Rand, n int) *lateSession {
	r := &lateSession{jb: &jb{}, rnd: rnd}
	for len(r.recs) < n {
		if r.open == "" && r.rnd.IntN(4) == 0 {
			r.add(journal.KindCustomMessage, "", "", 0, journal.FlagCritical, journal.CustomHead{Kind: "app/note"}, Input("note"))
		}
		if r.open == "" && r.rnd.IntN(5) == 0 { // a steer read before its turn starts
			r.turns++
			id := fmt.Sprintf("t%d", r.turns)
			r.queue(id, id, "ask "+id).steer(id, "s"+id, "early "+id)
			if x := r.recs[r.rnd.IntN(len(r.recs))]; r.rnd.IntN(2) == 0 && x.Kind != journal.KindLeaf {
				r.leafTo(x.ID) // off the branch it was read on
			}
			r.startTurn(id, id, "ask "+id, LoopProto)
			r.open = id
		}
		r.step(t)
	}
	return r
}

// compactionOK judges a compaction as weft 0.29.0 did, which read the whole
// transcript: by the same answer and the same words, for every record of
// random sessions at every leaf, and for compactions of any quality (many
// stubs, no reason, unknown and repeated records, pins) at any leaf of
// sessions sound and damaged.
func TestCompactionOKReadsAsTheTranscript(t *testing.T) {
	seeds := 60
	if testing.Short() {
		seeds = 10
	}
	good, bad := 0, 0
	for seed := range seeds {
		rnd := rand.New(rand.NewPCG(uint64(seed), 291))
		recs := showsSession(t, rnd, 60).recs
		for round := range 4 {
			rs := recs
			if round > 0 {
				rs = damaged(rnd, recs)
			}
			s := foldable(rs)
			ids := []string{"", "r0", "zz"}
			for _, rec := range rs {
				ids = append(ids, rec.ID)
			}
			any := func() string { return ids[rnd.IntN(len(ids))] }
			check := func(c Compaction, leaf string) {
				got, want := CompactionOK(s, c, leaf), CompactionOK029(s, c, leaf)
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("seed %d.%d, leaf %q, %+v: %v, want %v", seed, round, leaf, c, got, want)
				}
				if got == nil {
					good++
				} else {
					bad++
				}
			}
			for _, id := range ids {
				if got, want := Owner(s, id), OwnerByScan(s, id); got != want {
					t.Fatalf("seed %d.%d: the message of %q is owned by %q, want %q", seed, round, id, got, want)
				}
			}
			for _, leaf := range ids {
				on := TranscriptOwners(s, leaf)
				for range 20 {
					check(anyCompaction(rnd, any), leaf)
				}
				var all []TrimStub
				for _, id := range ids {
					if on[id] {
						all = append(all, TrimStub{Record: id, CallID: "c"})
					}
				}
				check(Compaction{Reason: journal.CompactTrim, Stubs: all}, leaf)
				check(Compaction{Reason: journal.CompactTrim, Stubs: append(all, TrimStub{Record: any(), CallID: "c"})}, leaf)
				if round > 0 || seed%3 > 0 {
					continue
				}
				for _, id := range ids {
					check(Compaction{Reason: "manual", Summary: "s", FirstKept: id}, leaf)
					check(Compaction{Reason: journal.CompactTrim, Stubs: []TrimStub{{Record: id, CallID: "c"}}}, leaf)
				}
			}
		}
	}
	if good < 1000 || bad < 1000 {
		t.Fatalf("%d compactions taken and %d refused: the sessions test nothing", good, bad)
	}
}

// anyCompaction is a compaction of any quality, its records from id.
func anyCompaction(rnd *rand.Rand, id func() string) Compaction {
	c := Compaction{Reason: []string{"manual", "", journal.CompactTrim, journal.CompactTrim, journal.CompactOverflow}[rnd.IntN(5)], FirstKept: id()}
	for range rnd.IntN(3) {
		c.Pinned = append(c.Pinned, id())
	}
	trim := c.Reason == journal.CompactTrim
	if trim == (rnd.IntN(8) == 0) {
		c.Summary = "sum"
	}
	if trim != (rnd.IntN(8) == 0) {
		for range 1 + rnd.IntN(3) {
			c.Stubs = append(c.Stubs, TrimStub{Record: id(), CallID: []string{"c1", "c2", "c3", ""}[min(3, rnd.IntN(12))]})
		}
	}
	return c
}

// damaged is recs with one to three records lost, moved, repeated or
// mixed up.
func damaged(rnd *rand.Rand, recs []journal.StoredRecord) []journal.StoredRecord {
	rs := slices.Clone(recs)
	for k := range 1 + rnd.IntN(3) {
		i, j := rnd.IntN(len(rs)), rnd.IntN(len(rs))
		switch rnd.IntN(5) {
		case 0:
			rs = slices.Delete(rs, i, i+1)
		case 1:
			rs[i], rs[j] = rs[j], rs[i]
		case 2:
			c := rs[i]
			c.ID = fmt.Sprintf("dup%d", k)
			rs = slices.Insert(rs, j, c)
		case 3:
			rs[i].Head = rs[j].Head
		case 4:
			rs[i].Payload.Inline = rs[j].Payload.Inline
		}
	}
	for i := range rs {
		rs[i].Seq = uint64(i + 1)
	}
	return rs
}

// foldable is the fold of the longest start of rs that folds.
func foldable(rs []journal.StoredRecord) State {
	var s State
	for n := range rs {
		next, err := Fold("s1", rs[:n+1])
		if err != nil {
			break
		}
		s = next
	}
	return s
}

// oneTurn is a session of one turn of n calls, each its own model step, and
// the stubs a trim of their results names.
func oneTurn(n int) (*jb, []TrimStub) {
	b := (&jb{}).startTurn("t1", "1", "go", LoopProto)
	var stubs []TrimStub
	for i := range n {
		m, c := fmt.Sprintf("m%d", i), fmt.Sprintf("c%d", i)
		b.reads(m).model(m, CallTools(Call{ID: c, Name: "look"}))
		stubs = append(stubs, TrimStub{Record: b.last(), CallID: c, Content: "[cleared]"})
		b.intent(m, c, "look", journal.ClassSafe, 1).result(m+"."+c, 1, journal.ToolOK)
	}
	return b, stubs
}

// The work of checking compactions grows with the session and the stubs,
// not with their product: for one trim of n results on a path of n runs
// (a branch after each turn), and for n trims that each name the session's
// first result. A walk of the path keeps what it read, so the bytes count
// it: a walk for each stub, or one record by record for each trim, would
// allocate about 16 times as much for 4 times the size.
func TestCompactionChecksGrowWithTheSession(t *testing.T) {
	turn := func(b *jb, i int) string {
		id, m := fmt.Sprintf("t%d", i), fmt.Sprintf("m%d", i)
		b.startTurn(id, id, "go", LoopProto).reads(m).model(m, CallTools(Call{ID: "c", Name: "look"}))
		rec := b.last()
		b.intent(m, "c", "look", journal.ClassSafe, 1).result(m+".c", 1, journal.ToolOK).reads("e"+m).model("e"+m, Say("done")).end("")
		return rec
	}
	bytes := func(run func()) uint64 {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		run()
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	for name, work := range map[string]func(n int) uint64{
		"one trim of n results": func(n int) uint64 {
			b, stubs := &jb{}, []TrimStub(nil)
			for i := range n {
				stubs = append(stubs, TrimStub{Record: turn(b, i), CallID: "c", Content: "x"})
				b.leafTo(b.last())
			}
			s := b.fold(t)
			return bytes(func() {
				if err := CompactionOK(s, Compaction{Reason: journal.CompactTrim, Stubs: stubs}, s.Leaf); err != nil {
					t.Fatal(err)
				}
			})
		},
		"n trims of one result": func(n int) uint64 {
			b, first := &jb{}, ""
			for i := range n {
				if rec := turn(b, i); i == 0 {
					first = rec
				}
				b.add(journal.KindCompaction, "", "", 0, journal.FlagCritical, journal.CompactionHead{Reason: journal.CompactTrim},
					`{"stubs":[{"record":"`+first+`","call_id":"c","content":"x"}]}`)
			}
			return bytes(func() { b.fold(t) })
		},
	} {
		if n, four := work(300), work(1_200); n == 0 || four > 6*n {
			t.Errorf("%s: %d bytes for 1,200, %d for 300: more than 6 times as much for 4 times the size", name, four, n)
		}
	}
}
