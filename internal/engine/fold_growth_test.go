package engine_test

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// growthShapes are sessions that hold n of one thing.
var growthShapes = []struct {
	name  string
	build func(n int) *jb
}{
	{"calls-in-a-turn", func(n int) *jb { b, _ := oneTurn(n); return b }},
	{"parallel-calls", func(n int) *jb {
		b := (&jb{}).startTurn("t1", "1", "go", LoopProto)
		parallelWaits(b, "m1", n)
		return b
	}},
	{"trims", func(n int) *jb { // each turn's result cleared after it
		b := &jb{}
		for i := range n {
			t, m := fmt.Sprintf("t%d", i), fmt.Sprintf("m%d", i)
			b.startTurn(t, t, "go", LoopProto).reads(m).model(m, CallTools(Call{ID: "c", Name: "look"}))
			id := b.last()
			b.intent(m, "c", "look", journal.ClassSafe, 1).result(m+".c", 1, journal.ToolOK).reads("e"+m).model("e"+m, Say("done")).end("")
			b.add(journal.KindCompaction, "", "", 0, journal.FlagCritical, journal.CompactionHead{Reason: journal.CompactTrim},
				`{"stubs":[{"record":"`+id+`","call_id":"c","content":"[cleared]"}]}`)
		}
		return b
	}},
	{"trim-of-parallel-calls", func(n int) *jb {
		b := (&jb{}).startTurn("t1", "1", "go", LoopProto)
		parallelWaits(b, "m1", n)
		var rec string
		for _, r := range b.recs {
			if r.Kind == journal.KindModel && r.Phase == journal.PhaseResult {
				rec = r.ID
			}
		}
		b.reads("e").model("e", Say("done")).end("")
		stubs := make([]string, n)
		for i := range stubs {
			stubs[i] = fmt.Sprintf(`{"record":%q,"call_id":"c%d","content":"[cleared]"}`, rec, i)
		}
		return b.add(journal.KindCompaction, "", "", 0, journal.FlagCritical, journal.CompactionHead{Reason: journal.CompactTrim}, `{"stubs":[`+strings.Join(stubs, ",")+`]}`)
	}},
	{"summary-with-pins", func(n int) *jb {
		b := &jb{}
		pins := make([]string, n)
		for i := range n {
			id := fmt.Sprintf("t%d", i)
			b.startTurn(id, id, "hello", LoopProto)
			pins[i] = b.last()
			b.reads("m"+id).model("m"+id, Say("done")).end("")
		}
		b.say("kept", "hello")
		return b.summary(fmt.Sprintf("r%d", len(b.recs)-3), pins...)
	}},
	{"summaries", func(n int) *jb {
		b := &jb{}
		for i := range n {
			b.say(fmt.Sprintf("t%d", i), "hello")
			b.summary(fmt.Sprintf("r%d", len(b.recs)-3))
		}
		return b
	}},
	{"turns", func(n int) *jb {
		b := &jb{}
		for i := range n {
			b.say(fmt.Sprintf("t%d", i), "hello")
		}
		return b
	}},
	{"pins", func(n int) *jb {
		b := &jb{}
		for i := range n {
			m := fmt.Sprintf("m%d", i)
			b.startTurn("t"+m, "t"+m, "go", LoopProto).reads(m).model(m, CallTools(Call{ID: "c", Name: "look"}))
			b.intent(m, "c", "look", journal.ClassSafe, 1).result(m+".c", 1, journal.ToolOK)
			id := b.last()
			b.reads("e"+m).model("e"+m, Say("done")).end("")
			b.add(journal.KindPin, "", "", 0, journal.FlagCritical, journal.PinHead{Target: id}, `{}`)
		}
		return b
	}},
	{"waiting", func(n int) *jb {
		b := &jb{}
		for i := range n {
			id := fmt.Sprintf("t%d", i)
			b.queue(id, id, "hello")
		}
		for i := range n {
			id := fmt.Sprintf("t%d", i)
			b.say(id, "hello")
		}
		return b
	}},
	{"grants", func(n int) *jb {
		b := &jb{}
		for i := range n {
			b.add(journal.KindGrant, "", "", 0, journal.FlagCritical, journal.GrantHead{Tool: "look"}, `{}`)
			id := b.last()
			if i%2 == 0 {
				b.add(journal.KindGrantRevoked, "", "", 0, journal.FlagCritical, journal.GrantRevokedHead{Grant: id}, `{}`)
			}
		}
		return b
	}},
	{"grants-and-calls", func(n int) *jb { // four grants of the tool before each call
		b := (&jb{}).startTurn("t1", "1", "go", LoopProto)
		for i := range n {
			for range 4 {
				b.add(journal.KindGrant, "", "", 0, journal.FlagCritical, journal.GrantHead{Tool: "look", Schema: "s1"}, `{}`)
			}
			m := fmt.Sprintf("m%d", i)
			b.reads(m).model(m, CallTools(Call{ID: "c", Name: "look"})).intent(m, "c", "look", journal.ClassSafe, 1).result(m+".c", 1, journal.ToolOK)
		}
		return b
	}},
	{"steers", func(n int) *jb {
		b := (&jb{}).startTurn("t1", "1", "go", LoopProto)
		for i := range n {
			b.steer("t1", fmt.Sprintf("s%d", i), "more")
		}
		return b
	}},
	{"branches", func(n int) *jb {
		b := (&jb{}).say("t", "hello")
		at := b.last()
		for i := range n {
			b.say(fmt.Sprintf("t%d", i), "hello")
			b.leafTo(at).branchSummary("", "left")
		}
		return b
	}},
}

// parallelWaits adds a model step m of n calls that each waited, ran and
// answered.
func parallelWaits(b *jb, m string, n int) {
	var cs []Call
	for i := range n {
		cs = append(cs, Call{ID: fmt.Sprintf("c%d", i), Name: "email"})
	}
	b.reads(m).model(m, CallTools(cs...))
	for _, c := range cs {
		b.wait(m, c.ID, "email", 60_000)
	}
	for _, c := range cs {
		b.intent(m, c.ID, "email", journal.ClassNever, 1).result(m+"."+c.ID, 1, journal.ToolOK)
	}
}

// A session's queue is read in the order it was written: each start takes
// the oldest and copies no other, so the bytes of a fold grow with the
// messages, not with their square; a start out of order takes its own.
func TestQueuedStartsCopyNoQueue(t *testing.T) {
	work := func(n int) uint64 {
		b := &jb{}
		for i := range n {
			b.queue(fmt.Sprintf("t%d", i), fmt.Sprintf("t%d", i), "hello")
		}
		for i := range n {
			b.say(fmt.Sprintf("t%d", i), "hello")
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		b.fold(t)
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	if n, four := work(500), work(2_000); four > 6*n {
		t.Errorf("a fold of 2,000 queued messages allocates %d bytes, one of 500 %d: more than 6 times as much for 4 times the messages", four, n)
	}
	b := &jb{}
	for _, id := range []string{"a", "b", "c", "d"} {
		b.queue(id, id, id)
	}
	left := []string{"a", "b", "c", "d"}
	for _, id := range []string{"c", "a", "d", "b"} {
		b.say(id, id)
		left = slices.DeleteFunc(left, func(x string) bool { return x == id })
		var got []string
		for _, q := range b.fold(t).Queued {
			got = append(got, q.TurnID)
		}
		if !slices.Equal(got, left) {
			t.Fatalf("after the start of %s the queue holds %v, want %v", id, got, left)
		}
	}
}

// BenchmarkFoldGrowth is the fold of a session that holds n of one thing,
// and the reads of its approvals and its transcript.
func BenchmarkFoldGrowth(b *testing.B) {
	h := journal.Header{ID: "s1", Namespace: "ns"}
	for _, sh := range growthShapes {
		for _, n := range []int{500, 1_000, 2_000} {
			j := sh.build(n)
			s := foldOf(b, j)
			v := &View{Header: h, State: &s, Records: j.recs, Head: uint64(len(j.recs))}
			for _, op := range []struct {
				name string
				run  func()
			}{
				{"fold", func() { foldOf(b, j) }},
				{"context", func() { Transcript(s) }},
				{"audit", func() {
					if _, err := Audit("s1", 0, j.recs); err != nil {
						b.Fatal(err)
					}
					ApprovalsOf(h, j.recs)
				}},
				{"changes", func() { ApprovalChanges(v, 0, v.Head) }},
				{"children", func() { CallChildrenOf(v) }},
			} {
				b.Run(fmt.Sprintf("%s/%s/n=%d", op.name, sh.name, n), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						op.run()
					}
				})
			}
		}
	}
}
