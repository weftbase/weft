package engine_test

import (
	"fmt"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// BenchmarkCompactionCheck is the check of one compaction record: a trim
// with few and many stubs, summaries that keep much and little, and a trim
// whose stubs all name the first message of a long session.
func BenchmarkCompactionCheck(b *testing.B) {
	run := func(name string, s State, c Compaction) {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := CompactionOK(s, c, s.Leaf); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
	trim := func(stubs []TrimStub) Compaction { return Compaction{Reason: journal.CompactTrim, Stubs: stubs} }
	keep := func(id string) Compaction { return Compaction{Reason: "manual", Summary: "s", FirstKept: id} }
	same := func(id string, n int) []TrimStub {
		out := make([]TrimStub, n)
		for i := range out {
			out[i] = TrimStub{Record: id, CallID: "c"}
		}
		return out
	}
	for _, calls := range []int{3, 50, 1_000, 5_000} {
		j, stubs := oneTurn(calls)
		s, name := foldOf(b, j), fmt.Sprintf("one-turn=%d/", calls)
		run(name+"trim-all", s, trim(stubs))
		run(name+"trim-first", s, trim(stubs[:1]))
		run(name+"trim-last-3", s, trim(stubs[len(stubs)-3:]))
		run(name+"trim-first-1000-times", s, trim(same("r1", 1_000)))
		run(name+"keep-first", s, keep("r1"))
		run(name+"keep-last", s, keep(stubs[len(stubs)-1].Record))
	}
	for _, turns := range []int{1_000, 6_000} {
		j := &jb{}
		var stubs []TrimStub
		for i := range turns {
			j.say(fmt.Sprintf("t%d", i), "hello")
			stubs = append(stubs, TrimStub{Record: j.last(), CallID: "c"})
		}
		for i := range stubs { // the answer, not the turn's end
			stubs[i].Record = "r" + fmt.Sprint(int(mustSeq(b, stubs[i].Record))-1)
		}
		s, name := foldOf(b, j), fmt.Sprintf("turns=%d/", turns)
		run(name+"trim-all", s, trim(stubs))
		run(name+"trim-last-3", s, trim(stubs[len(stubs)-3:]))
		run(name+"trim-first-1000-times", s, trim(same("r1", 1_000)))
		run(name+"keep-first", s, keep("r1"))
		run(name+"keep-last", s, keep(stubs[len(stubs)-1].Record))
	}
	// a queued turn with many steers read before it starts, and many in it
	j := (&jb{}).startTurn("t0", "0", "go", LoopProto).queue("t1", "1", "next")
	for i := range 1_000 {
		j.steer("t1", fmt.Sprintf("a%d", i), "early")
	}
	j.end("").startTurn("t1", "1", "next", LoopProto)
	var steers []TrimStub
	for i := range 1_000 {
		j.steer("t1", fmt.Sprintf("b%d", i), "more")
		steers = append(steers, TrimStub{Record: j.last(), CallID: "c"})
	}
	run("steers=1000/trim-all", foldOf(b, j), trim(steers))
}

func mustSeq(tb testing.TB, id string) (n uint64) {
	if _, err := fmt.Sscanf(id, "r%d", &n); err != nil {
		tb.Fatal(err)
	}
	return n
}

func foldOf(tb testing.TB, j *jb) State {
	s, err := Fold("s1", j.recs)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// BenchmarkApprovalReads are the reads of approvals over n waits: each in a
// turn of its own, all of one model step, and one alone at the start or the
// end of a session of 20,000 records.
func BenchmarkApprovalReads(b *testing.B) {
	h := journal.Header{ID: "s1", Namespace: "ns"}
	turn := func(j *jb, id string, calls int) {
		j.startTurn(id, id, "go", LoopProto)
		parallelWaits(j, "m"+id, calls)
		j.reads("e"+id).model("e"+id, Say("done")).end("")
	}
	talk := func(j *jb, n int) {
		for i := 0; len(j.recs) < n; i++ {
			j.say(fmt.Sprintf("s%d", i), "hello")
		}
	}
	for _, sh := range []struct {
		name  string
		build func(j *jb)
	}{
		{"none", func(j *jb) { talk(j, 20_000) }},
		{"one-first", func(j *jb) { turn(j, "a", 1); talk(j, 20_000) }},
		{"one-last", func(j *jb) { talk(j, 20_000); turn(j, "a", 1) }},
		{"turns=100", func(j *jb) {
			for i := range 100 {
				turn(j, fmt.Sprintf("a%d", i), 1)
			}
		}},
		{"one-step=100", func(j *jb) { turn(j, "a", 100) }},
		{"one-step=1000", func(j *jb) { turn(j, "a", 1_000) }},
	} {
		j := &jb{}
		sh.build(j)
		s := foldOf(b, j)
		v := &View{Header: h, State: &s, Records: j.recs, Head: uint64(len(j.recs))}
		all := ApprovalsOf(h, j.recs)
		b.Run(sh.name+"/all", func(b *testing.B) {
			for b.Loop() {
				ApprovalsOf(h, j.recs)
			}
		})
		b.Run(sh.name+"/changes-of-all", func(b *testing.B) {
			for b.Loop() {
				ApprovalChanges(v, 0, v.Head)
			}
		})
		b.Run(sh.name+"/changes-at-end", func(b *testing.B) {
			for b.Loop() {
				ApprovalChanges(v, v.Head-min(v.Head, 9), v.Head)
			}
		})
		var last ApprovalInfo
		for _, a := range all {
			if a.Wait.Seq > last.Wait.Seq {
				last = a
			}
		}
		if last.Wait.Seq == 0 {
			continue
		}
		b.Run(sh.name+"/last-one", func(b *testing.B) {
			for b.Loop() {
				if _, ok := ApprovalOf(v, last.Ref); !ok {
					b.Fatal("no approval")
				}
			}
		})
	}
}
