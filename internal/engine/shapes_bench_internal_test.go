package engine

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// shapeRecords are the records of a session made of n of one thing.
type shapeRecords struct {
	recs []journal.StoredRecord
	n    int
}

func (g *shapeRecords) add(kind, phase, step string, head, payload any) string {
	h, _ := json.Marshal(head)
	p, _ := json.Marshal(payload)
	g.n++
	r := journal.Record{ID: fmt.Sprint("r", g.n), Seq: uint64(g.n), At: time.Unix(int64(g.n), 0).UTC(), Kind: kind, V: 1, Phase: phase, Step: step, Head: h, Attempt: 1,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(p)), Inline: p}}
	g.recs = append(g.recs, journal.StoredRecord{Record: r})
	return r.ID
}

func (g *shapeRecords) start() string {
	return g.add(journal.KindTurn, journal.PhaseStart, "", journal.TurnStartHead{TurnID: fmt.Sprint("t", g.n)}, core.User("ask"))
}
func (g *shapeRecords) end() {
	g.add(journal.KindTurn, journal.PhaseEnd, "", journal.TurnEndHead{}, struct{}{})
}

// step is a model step with calls, each answered with status; it returns its record's id and its calls' steps.
func (g *shapeRecords) step(calls int, status string) (id string, steps []string) {
	step := fmt.Sprint("m", g.n)
	msg := core.Message{Role: core.RoleAssistant, Content: []core.Part{core.TextPart{Text: "say"}}}
	for i := range calls {
		msg.Content = append(msg.Content, core.ToolCallPart{ID: fmt.Sprint("c", i), Name: "look", Args: json.RawMessage(`{}`)})
	}
	g.add(journal.KindModel, journal.PhaseIntent, step, struct{}{}, struct{}{})
	id = g.add(journal.KindModel, journal.PhaseResult, step, journal.ModelResultHead{}, Response{Message: msg, Usage: core.Usage{InputTokens: 9}})
	for i := range calls {
		s := fmt.Sprint(step, ".c", i)
		steps = append(steps, s)
		g.add(journal.KindTool, journal.PhaseIntent, s, journal.ToolIntentHead{TTLMs: 1000}, intentPayload{Model: step, Call: fmt.Sprint("c", i), Name: "look", Args: json.RawMessage(`{}`)})
	}
	for _, s := range steps {
		g.add(journal.KindTool, journal.PhaseResult, s, journal.ToolResultHead{Status: status}, "shipped")
	}
	return id, steps
}

func (g *shapeRecords) late(step string) {
	g.add(journal.KindTool, journal.PhaseResult, step, journal.ToolResultHead{Status: journal.ToolOK, Late: true}, "at last")
}

func (g *shapeRecords) compact(h journal.CompactionHead, c Compaction) {
	g.add(journal.KindCompaction, "", "", h, c)
}

var shapes = []struct {
	name string
	make func(g *shapeRecords, n int)
}{
	{"plain", func(g *shapeRecords, n int) {
		for range n {
			g.start()
			g.step(1, journal.ToolOK)
			g.end()
		}
	}},
	{"compacted", func(g *shapeRecords, n int) {
		for i := range n {
			id := g.start()
			g.step(1, journal.ToolOK)
			g.end()
			if i%20 == 19 {
				g.compact(journal.CompactionHead{Reason: journal.CompactManual, FirstKept: id}, Compaction{Summary: "sum"})
			}
		}
	}},
	{"calls", func(g *shapeRecords, n int) { g.start(); g.step(n, journal.ToolOK) }},
	{"steers", func(g *shapeRecords, n int) {
		g.start()
		for range n {
			g.add(journal.KindSteer, "", "", journal.SteerHead{TurnID: "t0"}, core.User("and"))
		}
		g.step(1, journal.ToolOK)
	}},
	{"branches", func(g *shapeRecords, n int) {
		g.start()
		root, _ := g.step(1, journal.ToolOK)
		g.end()
		for i := range n {
			g.start()
			g.step(1, journal.ToolOK)
			g.end()
			if i%2 == 0 {
				g.add(journal.KindLeaf, "", "", journal.LeafHead{Target: root}, nil)
				g.add(journal.KindBranchSummary, "", "", journal.BranchSummaryHead{From: root}, "branch")
			}
		}
	}},
	{"pins", func(g *shapeRecords, n int) {
		var ids []string
		for range n {
			ids = append(ids, g.start())
			g.step(1, journal.ToolOK)
			g.end()
		}
		for _, id := range ids {
			g.add(journal.KindPin, "", "", journal.PinHead{Target: id}, nil)
		}
		g.compact(journal.CompactionHead{Reason: journal.CompactManual, FirstKept: ids[n-1], Pinned: ids[:n-1]}, Compaction{Summary: "sum"})
	}},
	{"stubs", func(g *shapeRecords, n int) {
		var stubs []TrimStub
		for range n {
			g.start()
			id, _ := g.step(1, journal.ToolOK)
			g.end()
			stubs = append(stubs, TrimStub{Record: id, CallID: "c0", Content: "[cleared]"})
		}
		g.compact(journal.CompactionHead{Reason: journal.CompactTrim}, Compaction{Stubs: stubs})
	}},
	{"late", func(g *shapeRecords, n int) {
		var all []string
		last := ""
		for range n {
			last = g.start()
			_, steps := g.step(1, journal.ToolUnknown)
			all = append(all, steps...)
			g.end()
		}
		for _, s := range all {
			g.late(s)
		}
		g.compact(journal.CompactionHead{Reason: journal.CompactManual, FirstKept: last}, Compaction{Summary: "sum"})
	}},
	{"late-one", func(g *shapeRecords, n int) {
		g.start()
		_, steps := g.step(1, journal.ToolUnknown)
		g.end()
		for range n {
			g.late(steps[0])
		}
	}},
}

// BenchmarkShapes is the fold of a session with n of one thing, a State's
// copy, the transcript and the trigger's signal: four times n is to cost
// about four times as much.
func BenchmarkShapes(b *testing.B) {
	for _, sh := range shapes {
		for _, n := range []int{250, 1000, 4000} {
			g := &shapeRecords{}
			sh.make(g, n)
			h := journal.Header{ID: "s"}
			s, err := FoldSession(h, g.recs)
			if err != nil {
				b.Fatalf("%s: %v", sh.name, err)
			}
			for _, op := range []struct {
				name string
				run  func()
			}{
				{"fold", func() { _, _ = FoldSession(h, g.recs) }},
				{"clone", func() { _ = s.Clone() }},
				{"shown", func() { _ = Transcript(s) }},
				{"measured", func() { _, _, _ = s.measured() }},
			} {
				b.Run(fmt.Sprintf("%s/%s/n=%d", sh.name, op.name, n), func(b *testing.B) {
					b.ReportAllocs()
					for range b.N {
						op.run()
					}
				})
			}
		}
	}
}

// TestLateAnswersFoldInLine: a step of an ended turn is copied once in a
// fold, not once a record.
func TestLateAnswersFoldInLine(t *testing.T) {
	g := &shapeRecords{}
	g.start()
	_, steps := g.step(1, journal.ToolUnknown)
	g.end()
	for range 1000 {
		g.late(steps[0])
	}
	bytes := testing.Benchmark(func(b *testing.B) {
		for range b.N {
			if _, err := FoldSession(journal.Header{ID: "s"}, g.recs); err != nil {
				b.Fatal(err)
			}
		}
	}).AllocedBytesPerOp()
	if bytes > 8<<20 { // under 1 MB; a copy a record takes 69 MB
		t.Fatalf("folding 1,000 late answers of one step allocates %d bytes", bytes)
	}
}
