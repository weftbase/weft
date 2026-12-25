package engine

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// randomJournal makes the records of a session that a wake would take a
// long time to reach: branches into and out of turns, branch summaries,
// compactions and trims with and without pins, answers that come after
// their turn ended, a person's answers and the tool's that do not agree,
// approvals and edits, steers, subagents, custom messages, and, with fork,
// a fork point in the middle. A record the fold refuses is left out.
type randomJournal struct {
	r       *rand.Rand
	h       journal.Header
	recs    []journal.StoredRecord
	s       State // of recs
	steps   []string
	pending []string // calls with no result yet, of the open turn
	n       int
}

func newRandomJournal(seed uint64, records int, fork bool) *randomJournal {
	g := &randomJournal{r: rand.New(rand.NewPCG(seed, 29)), h: journal.Header{ID: "s"}}
	if fork {
		g.h.ForkOf = &journal.ForkRef{Session: "origin", Seq: uint64(records / 2)}
	}
	g.s, _ = FoldSession(g.h, nil)
	for tries := 0; len(g.recs) < records && tries < records*20; tries++ {
		g.step()
	}
	return g
}

func (g *randomJournal) id(p string) string { g.n++; return fmt.Sprint(p, g.n) }

func (g *randomJournal) rec(kind, phase, step string, head any, payload any) journal.Record {
	h, _ := json.Marshal(head)
	p, _ := json.Marshal(payload)
	return journal.Record{ID: g.id("r"), Kind: kind, V: 1, Phase: phase, Step: step, Head: h, Attempt: 1,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(p)), Inline: p}}
}

// add appends batch if every record of it folds.
func (g *randomJournal) add(batch ...journal.Record) bool {
	next := g.s.Clone()
	var recs []journal.StoredRecord
	for i, r := range batch {
		r.Seq = uint64(len(g.recs) + i + 1)
		r.At = time.Unix(int64(r.Seq), 0).UTC()
		recs = append(recs, journal.StoredRecord{Record: r})
	}
	if next.ApplyTail(recs) != nil {
		return false
	}
	g.s, g.recs = next, append(g.recs, recs...)
	return true
}

func pick[T any](g *randomJournal, from []T) (v T) {
	if len(from) > 0 {
		v = from[g.r.IntN(len(from))]
	}
	return v
}

// record is the id of any record so far, a late one more often.
func (g *randomJournal) record() string {
	if len(g.recs) == 0 {
		return ""
	}
	near := g.recs
	if g.r.IntN(3) > 0 {
		near = g.recs[max(0, len(g.recs)-12):]
	}
	return pick(g, near).ID
}

// shown is the id of a record whose message the transcript shows.
func (g *randomJournal) shown() string { return pick(g, g.s.items(g.s.Leaf)).id }

func (g *randomJournal) step() {
	turn := g.s.open()
	switch op := g.r.IntN(30); {
	case turn == nil && op < 12:
		id := g.id("t")
		if g.add(g.rec(journal.KindTurn, journal.PhaseStart, "", journal.TurnStartHead{TurnID: id}, core.User("ask "+id))) {
			g.pending = nil
		}
	case op < 2:
		g.add(g.rec(journal.KindTurn, journal.PhaseEnd, "", journal.TurnEndHead{}, struct{}{}))
	case op < 10:
		g.model()
	case op < 16:
		g.answer()
	case op < 18:
		g.late()
	case op == 18 && turn != nil:
		g.add(g.rec(journal.KindSteer, "", "", journal.SteerHead{TurnID: turn.ID}, core.User(g.id("steer "))))
	case op == 19, op == 20:
		leaf := g.rec(journal.KindLeaf, "", "", journal.LeafHead{Target: g.record()}, nil)
		if g.r.IntN(2) == 0 {
			g.add(leaf)
		} else {
			g.add(leaf, g.rec(journal.KindBranchSummary, "", "", journal.BranchSummaryHead{From: g.s.Leaf}, g.id("branch ")))
		}
	case op == 21:
		g.add(g.rec(journal.KindCustomMessage, "", "", journal.CustomHead{Kind: "note"}, core.User(g.id("custom "))))
	case op == 22, op == 23:
		g.add(g.rec(journal.KindPin, "", "", journal.PinHead{Target: g.record()}, nil))
	case op < 26:
		h := journal.CompactionHead{Reason: pick(g, []string{journal.CompactManual, journal.CompactThreshold, journal.CompactOverflow}), FirstKept: g.shown()}
		for id := range g.s.Pinned {
			if g.r.IntN(2) == 0 {
				h.Pinned = append(h.Pinned, id)
			}
		}
		g.add(g.rec(journal.KindCompaction, "", "", h, Compaction{Summary: g.id("sum ")}))
	case op == 26:
		if step := pick(g, g.steps); step != "" {
			cur := g.s.Steps[step].Current()
			at := g.s.models[cur.Model]
			g.add(g.rec(journal.KindCompaction, "", "", journal.CompactionHead{Reason: journal.CompactTrim},
				Compaction{Stubs: []TrimStub{{Record: g.recs[g.s.Turns[at[0]].Models[at[1]].Seq-1].ID, CallID: cur.Call, Content: "[cleared]"}}}))
		}
	case op == 27:
		g.add(g.rec(journal.KindLabel, "", "", journal.LabelHead{Target: g.record()}, "name"))
	default:
		g.approval()
	}
}

// model answers a step, with a text, some reasoning, or up to three calls and their first records.
func (g *randomJournal) model() {
	step := g.id("m")
	g.add(g.rec(journal.KindModel, journal.PhaseIntent, step, struct{}{}, struct{}{}))
	msg := core.Message{Role: core.RoleAssistant}
	if g.r.IntN(4) > 0 {
		msg.Content = append(msg.Content, core.ReasoningPart{Text: "hm", Signature: "sig", Provider: "p"}, core.TextPart{Text: "say " + step})
	}
	var calls []core.ToolCallPart
	for i := range g.r.IntN(4) {
		calls = append(calls, core.ToolCallPart{ID: fmt.Sprint("c", i), Name: pick(g, []string{"pay", "look", "sub"}), Args: json.RawMessage(`{"n":` + fmt.Sprint(i) + `}`)})
		msg.Content = append(msg.Content, calls[i])
	}
	resp := Response{Message: msg, Usage: core.Usage{InputTokens: int64(g.n)}}
	if !g.add(g.rec(journal.KindModel, journal.PhaseResult, step, journal.ModelResultHead{}, resp)) {
		return
	}
	g.pending = nil
	for _, c := range calls {
		id := step + "." + c.ID
		p := intentPayload{Model: step, Call: c.ID, Name: c.Name, Args: c.Args}
		var ok bool
		switch {
		case c.Name == "sub":
			ok = g.add(g.rec(journal.KindChild, journal.PhaseIntent, id, journal.ChildIntentHead{ChildSession: "kid" + id, DeadlineMs: 1000, Async: g.r.IntN(2) == 0}, childPayload{intentPayload: p, Input: "go"}))
		case g.r.IntN(4) == 0:
			ok = g.add(g.rec(journal.KindWait, "", id, journal.WaitHead{WaitID: "w" + id, DeadlineMs: 1000, Commitment: "c"}, p))
		default:
			ok = g.add(g.rec(journal.KindTool, journal.PhaseIntent, id, journal.ToolIntentHead{TTLMs: 1000}, p))
			if g.r.IntN(2) == 0 {
				g.add(g.rec(journal.KindStarted, "", "", journal.StartedHead{Calls: []journal.StepAttempt{{Step: id, Attempt: 1}}}, struct{}{}))
			}
		}
		if ok {
			g.steps, g.pending = append(g.steps, id), append(g.pending, id)
		}
	}
}

func (g *randomJournal) result(step, status string, late bool) journal.Record {
	kind := journal.KindTool
	if ts := g.s.Steps[step]; len(ts.Intents) > 0 && ts.Current().Child != "" {
		kind = journal.KindChild
	}
	payload := pick(g, []any{"plain " + step, `q"<&>é`, map[string]any{"a": 1}, nil, ""})
	if status != journal.ToolOK {
		payload = map[string]string{"error": "went wrong", "detail": step}
	}
	return g.rec(kind, journal.PhaseResult, step, journal.ToolResultHead{Status: status, Late: late}, payload)
}

// answer gives a pending call its result.
func (g *randomJournal) answer() {
	if len(g.pending) == 0 {
		return
	}
	if g.add(g.result(g.pending[0], pick(g, []string{journal.ToolOK, journal.ToolOK, journal.ToolError, journal.ToolUnknown, journal.ToolUnknown}), false)) {
		g.pending = g.pending[1:]
	}
}

// late changes a step of any turn: a late answer, a person's, a note.
func (g *randomJournal) late() {
	step := pick(g, g.steps)
	if step == "" {
		return
	}
	switch g.r.IntN(5) {
	case 0:
		r := g.rec(journal.KindTool, journal.PhaseResult, step, journal.ToolResultHead{Status: journal.ToolOK, Late: true, Resolved: journal.ResolvedDone}, "I saw it")
		r.Actor = &journal.Actor{ID: "ann"}
		g.add(r)
	case 1:
		g.add(g.rec(journal.KindInbox, journal.PhaseNote, step, journal.NoteHead{InputID: "7", Reason: NoteResolvedConflict}, "no"))
	case 2:
		g.add(g.rec(journal.KindInbox, journal.PhaseNote, step, journal.NoteHead{Reason: NoteChild, ChildUsage: &journal.Usage{InputTokens: 3}}, "done"))
	default:
		g.add(g.result(step, pick(g, []string{journal.ToolOK, journal.ToolError}), true))
	}
}

// approval decides an open wait: approve (then its intent), edit, resolve or evidence.
func (g *randomJournal) approval() {
	step := pick(g, g.steps)
	if step == "" || !g.s.Steps[step].Open() {
		return
	}
	w := g.s.Steps[step].Wait
	h := journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: pick(g, []string{OutcomeApprove, OutcomeEdit, OutcomeResolve})}
	d := g.rec(journal.KindDecision, "", step, h, "by hand")
	d.Actor, d.Flags, d.Attempt = &journal.Actor{ID: "ann"}, journal.FlagCritical, w.Attempt
	p := intentPayload{Model: w.Model, Call: w.Call, Name: w.Name, Args: w.Args}
	switch h.Outcome {
	case OutcomeApprove:
		if g.add(d) {
			g.add(g.rec(journal.KindTool, journal.PhaseIntent, step, journal.ToolIntentHead{TTLMs: 1000}, p))
		}
	case OutcomeEdit:
		p.Args = json.RawMessage(`{"n":9}`)
		next := g.rec(journal.KindWait, "", step, journal.WaitHead{WaitID: w.Head.WaitID + "e", Rev: w.Head.Rev + 1, DeadlineMs: 1000, Commitment: "c"}, p)
		next.Rev, next.Attempt = w.Head.Rev+1, w.Attempt
		g.add(d, next)
	default:
		g.add(d)
	}
}

// TestCloneSharesNothingWritten: the States one session's view and its
// wakes hold go on side by side. Every record is folded into a State whose
// clone, taken just before, is read meanwhile: each must stay the fold of
// the records it had (under -race: no memory written in place is shared).
func TestCloneSharesNothingWritten(t *testing.T) {
	t.Parallel()
	after := 0 // records that changed a step of an ended turn
	for seed := range uint64(40) {
		g := newRandomJournal(seed, 120, seed%2 == 1)
		s, _ := FoldSession(g.h, nil)
		for i, r := range g.recs {
			fresh, err := FoldSession(g.h, g.recs[:i])
			if err != nil { // between an edit and its new wait
				if err := s.Apply(r); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err := s.finish(); err != nil {
				t.Fatal(err)
			}
			if ts := s.Steps[r.Step]; ts != nil && (s.open() == nil || s.models[ts.Current().Model][0] != len(s.Turns)-1) {
				after++
			}
			old := s.Clone()
			same := make(chan bool)
			go func() { same <- reflect.DeepEqual(old, fresh) }()
			if err := s.Apply(r); err != nil {
				t.Fatal(err)
			}
			if !<-same || !reflect.DeepEqual(old, fresh) {
				t.Fatalf("seed %d: record %d (%s %s of %q) changed the clone taken before it", seed, i+1, r.Kind, r.Phase, r.Step)
			}
			if i%2 == 0 { // the clone goes on, the State it was taken from is the one kept
				if s = old; s.Apply(r) != nil {
					t.Fatalf("seed %d: the clone refuses record %d", seed, i+1)
				}
			}
		}
		if err := s.finish(); err != nil {
			t.Fatal(err)
		}
		if all, err := FoldSession(g.h, g.recs); err != nil || !reflect.DeepEqual(s, all) {
			t.Fatalf("seed %d: the clones' State differs from the fold of all %d records (%v)", seed, len(g.recs), err)
		}
	}
	if after < 20 {
		t.Fatalf("only %d records changed a step of an ended turn", after)
	}
}

// TestCloneSharesNoStepOfAnEndedTurn: no wake leaves a wait open in a turn
// that ended, or uses a step id again under another model step, but an
// import may hold it. What a wake then folds in and cannot append must not
// show in the State it was cloned from.
func TestCloneSharesNoStepOfAnEndedTurn(t *testing.T) {
	t.Parallel()
	call := func(model string) intentPayload {
		return intentPayload{Model: model, Call: "c", Name: "pay", Args: json.RawMessage(`{}`)}
	}
	answer := Response{Message: core.Message{Role: core.RoleAssistant, Content: []core.Part{core.ToolCallPart{ID: "c", Name: "pay", Args: json.RawMessage(`{}`)}}}}
	decide := func(g *randomJournal, phase, outcome string) journal.Record {
		d := g.rec(journal.KindDecision, phase, "m1.c", journal.DecisionHead{WaitID: "w", Commitment: "c", Outcome: outcome, Always: true}, struct{}{})
		d.Actor, d.Flags = &journal.Actor{ID: "ann"}, journal.FlagCritical
		return d
	}
	for name, batch := range map[string]func(g *randomJournal) []journal.Record{
		"approve": func(g *randomJournal) []journal.Record { return []journal.Record{decide(g, "", OutcomeApprove)} },
		"approved": func(g *randomJournal) []journal.Record {
			return []journal.Record{decide(g, journal.PhaseApproved, OutcomeApprove)}
		},
		"edit":    func(g *randomJournal) []journal.Record { return []journal.Record{decide(g, "", OutcomeEdit)} },
		"resolve": func(g *randomJournal) []journal.Record { return []journal.Record{decide(g, "", OutcomeResolve)} },
		"always refused": func(g *randomJournal) []journal.Record {
			return []journal.Record{decide(g, "", OutcomeApprove), g.rec(journal.KindInbox, journal.PhaseNote, "m1.c", journal.NoteHead{Reason: string(RefusedAlwaysNotAllowed)}, struct{}{})}
		},
		"intent of another model step": func(g *randomJournal) []journal.Record {
			i := g.rec(journal.KindTool, journal.PhaseIntent, "m1.c", journal.ToolIntentHead{TTLMs: 1000}, call("m2"))
			i.Attempt = 2
			return []journal.Record{i}
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newRandomJournal(0, 0, false)
			for _, r := range []journal.Record{
				g.rec(journal.KindTurn, journal.PhaseStart, "", journal.TurnStartHead{TurnID: "t1"}, core.User("a")),
				g.rec(journal.KindModel, journal.PhaseResult, "m1", journal.ModelResultHead{}, answer),
				g.rec(journal.KindWait, "", "m1.c", journal.WaitHead{WaitID: "w", DeadlineMs: 1000, Commitment: "c", Always: true}, call("m1")),
				g.rec(journal.KindTurn, journal.PhaseEnd, "", journal.TurnEndHead{}, struct{}{}),
				g.rec(journal.KindTurn, journal.PhaseStart, "", journal.TurnStartHead{TurnID: "t2"}, core.User("b")),
				g.rec(journal.KindModel, journal.PhaseResult, "m2", journal.ModelResultHead{}, answer),
			} {
				if !g.add(r) {
					t.Fatalf("no such journal: %s %s", r.Kind, r.Phase)
				}
			}
			cached, _ := FoldSession(g.h, g.recs)
			fresh, _ := FoldSession(g.h, g.recs)
			wake, before := cached.Clone(), cached.Clone()
			all := slices.Clone(g.recs)
			for _, r := range batch(g) {
				r.Seq = uint64(len(all) + 1)
				all = append(all, journal.StoredRecord{Record: r})
				if err := wake.Apply(all[len(all)-1]); err != nil {
					t.Fatal(err)
				}
			}
			if reflect.DeepEqual(wake.Steps, fresh.Steps) {
				t.Fatal("the records changed no step")
			}
			if !reflect.DeepEqual(cached, fresh) || !reflect.DeepEqual(before, fresh) {
				t.Fatalf("what a wake folded and never committed is in the State it was cloned from: %+v", cached.Steps["m1.c"])
			}
			if wake.editing != "" {
				return // no head: the edit's new wait is the next record
			}
			// The same for a clone of the wake's State, whose step now names
			// another turn's model step.
			next := wake.Clone()
			late := g.rec(journal.KindStarted, "", "", journal.StartedHead{Calls: []journal.StepAttempt{{Step: "m1.c", Attempt: 2}}}, struct{}{})
			late.Seq = uint64(len(all) + 1)
			if err := wake.Apply(journal.StoredRecord{Record: late}); err != nil {
				t.Fatal(err)
			}
			if held, err := FoldSession(g.h, all); err != nil || !reflect.DeepEqual(next.Steps, held.Steps) {
				t.Fatalf("a record folded after the clone is in it (%v)", err)
			}
		})
	}
}

// TestLateAnswersGrowInLine: a wake that folds n answers to one step of an
// ended turn, one append each, copies the step once: 4 times the answers
// cost at most 6 times the bytes. Not parallel: it counts the bytes of the
// process.
func TestLateAnswersGrowInLine(t *testing.T) {
	cost := func(n int) uint64 {
		g := newRandomJournal(0, 0, false)
		g.add(g.rec(journal.KindTurn, journal.PhaseStart, "", journal.TurnStartHead{TurnID: "t"}, core.User("a")))
		for len(g.pending) == 0 {
			g.model()
		}
		g.add(g.result(g.pending[0], journal.ToolUnknown, false))
		g.add(g.rec(journal.KindTurn, journal.PhaseEnd, "", journal.TurnEndHead{}, struct{}{}))
		late := make([]journal.StoredRecord, n)
		for i := range late {
			late[i].Record = g.result(g.pending[0], journal.ToolOK, true)
			late[i].Seq = uint64(len(g.recs) + i + 1)
		}
		cached, err := FoldSession(g.h, g.recs)
		if err != nil {
			t.Fatal(err)
		}
		x := wake{w: &Worker{}, st: cached.Clone()}
		x.ownState()
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		for _, r := range late {
			if err := x.st.Apply(r); err != nil {
				t.Fatal(err)
			}
		}
		runtime.ReadMemStats(&b)
		return b.TotalAlloc - a.TotalAlloc
	}
	if few, all := cost(200), cost(800); all > 6*few {
		t.Errorf("200 late answers cost %d bytes, 800 cost %d: more than 6 times as much", few, all)
	} else {
		t.Logf("200 late answers cost %d bytes, 800 cost %d", few, all)
	}
}
