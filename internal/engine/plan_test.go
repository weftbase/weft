package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

var pt0 = time.Date(2026, 11, 12, 9, 0, 0, 0, time.UTC)

// jb builds records for pure tests: no store, seqs from 1, each record
// stamped with at.
type jb struct {
	recs []journal.StoredRecord
	at   time.Time
}

func (b *jb) add(kind, phase, step string, attempt uint32, flags uint32, head any, payload string) *jb {
	h, err := journal.CanonicalHead(head)
	if err != nil {
		panic(err)
	}
	at := b.at
	if at.IsZero() {
		at = pt0
	}
	r := journal.Record{Seq: uint64(len(b.recs) + 1), At: at, ID: "r" + strconv.Itoa(len(b.recs)+1), Kind: kind, V: 1,
		Flags: flags, Step: step, Phase: phase, Attempt: attempt, Head: h,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Inline: []byte(payload)}}
	b.recs = append(b.recs, journal.StoredRecord{Record: r})
	return b
}

func (b *jb) startTurn(id, input, text string, proto journal.Proto) *jb {
	return b.add(journal.KindTurn, journal.PhaseStart, "", 0, journal.FlagCritical,
		journal.TurnStartHead{TurnID: id, InputID: input, Stamp: journal.Stamp{LoopProto: proto}}, Input(text))
}

func (b *jb) turn() *jb { return b.startTurn("t1", "1", "hi", LoopProto) }

func (b *jb) queue(id, input, text string) *jb {
	return b.add(journal.KindTurn, journal.PhaseQueued, "", 0, journal.FlagCritical,
		journal.TurnStartHead{TurnID: id, InputID: input}, Input(text))
}

func (b *jb) steer(turnID, input, text string) *jb {
	return b.add(journal.KindSteer, "", "", 0, journal.FlagCritical, journal.SteerHead{TurnID: turnID, InputID: input}, Input(text))
}

func (b *jb) end(reason string) *jb {
	return b.add(journal.KindTurn, journal.PhaseEnd, "", 0, journal.FlagCritical, journal.TurnEndHead{Reason: reason}, `{}`)
}

func (b *jb) model(step string, resp Response) *jb {
	p, err := json.Marshal(resp)
	if err != nil {
		panic(err)
	}
	return b.add(journal.KindModel, journal.PhaseResult, step, 1, journal.FlagCritical, journal.ModelResultHead{}, string(p))
}

// intent is a tool intent whose handler started: its started mark
// follows it (intentM writes one with no mark).
func (b *jb) intent(model, call, name, class string, attempt uint32) *jb {
	step, err := journal.ToolStepID(model, call, 1)
	if err != nil {
		panic(err)
	}
	p, err := json.Marshal(IntentPayload{Model: model, Call: call, Name: name})
	if err != nil {
		panic(err)
	}
	return b.add(journal.KindTool, journal.PhaseIntent, step, attempt, journal.FlagCritical,
		journal.ToolIntentHead{Key: "k1:" + step, KeyScheme: "k1", Class: class,
			Holder: "a" + strconv.Itoa(int(attempt)) + "-" + step}, string(p)).started(step, attempt)
}

func (b *jb) wait(model, call, name string, deadlineMs int64) *jb {
	step, err := journal.ToolStepID(model, call, 1)
	if err != nil {
		panic(err)
	}
	p, err := json.Marshal(IntentPayload{Model: model, Call: call, Name: name})
	if err != nil {
		panic(err)
	}
	return b.add(journal.KindWait, "", step, 1, journal.FlagCritical,
		journal.WaitHead{WaitID: "w1", Step: step, DeadlineMs: deadlineMs, Commitment: "m1:x"}, string(p))
}

func (b *jb) result(step string, attempt uint32, status string) *jb {
	return b.resultP(step, attempt, status, false, `{}`)
}

func (b *jb) resultP(step string, attempt uint32, status string, late bool, payload string) *jb {
	return b.add(journal.KindTool, journal.PhaseResult, step, attempt, journal.FlagCritical,
		journal.ToolResultHead{Status: status, Late: late}, payload)
}

func (b *jb) fold(t *testing.T) State {
	t.Helper()
	s, err := Fold("s1", b.recs)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

var threeCalls = CallTools(Call{ID: "c1", Name: "lookup"}, Call{ID: "c2", Name: "charge"}, Call{ID: "c3", Name: "email"})

// threeIntents: one model step with a safe, a keyed and a never intent,
// each started.
func threeIntents() *jb {
	return (&jb{}).turn().model("m1", threeCalls).
		intent("m1", "c1", "lookup", journal.ClassSafe, 1).
		intent("m1", "c2", "charge", journal.ClassKeyed, 1).
		intent("m1", "c3", "email", journal.ClassNever, 1)
}

// approvedB: parkedB with email approved (journal.PhaseApproved) and no intent yet.
func approvedB() *jb {
	return parkedB().add(journal.KindDecision, journal.PhaseApproved, "m1.c3", 0, journal.FlagCritical,
		journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeApprove}, `{}`)
}

// parkedB: m1.c1 and m1.c2 settled, m1.c3 waits for a decision (deadline 60 s).
func parkedB() *jb {
	return (&jb{}).turn().model("m1", threeCalls).
		intent("m1", "c1", "lookup", journal.ClassSafe, 1).
		intent("m1", "c2", "charge", journal.ClassKeyed, 1).
		wait("m1", "c3", "email", 60_000).
		result("m1.c1", 1, "ok").result("m1.c2", 1, "ok")
}

func TestFold(t *testing.T) {
	ended := threeIntents().result("m1.c1", 1, "ok").result("m1.c2", 1, "ok").result("m1.c3", 1, "ok").
		model("m2", Say("done")).end("")
	cases := []struct {
		name  string
		b     *jb
		check func(t *testing.T, s State)
	}{
		{"turn start", (&jb{}).startTurn("t1", "4", "hello", 3), func(t *testing.T, s State) {
			tu := s.Turn()
			if tu == nil || tu.ID != "t1" || tu.Input.Text() != "hello" || tu.Stamp.LoopProto != 3 || tu.Ended {
				t.Fatalf("turn %+v", tu)
			}
		}},
		{"turn queued, then started from the queue", (&jb{}).turn().queue("t2", "7", "second").queue("t3", "8", "third"),
			func(t *testing.T, s State) {
				if len(s.Queued) != 2 || s.Queued[0].InputID != "7" || s.Queued[0].TurnID != "t2" || string(s.Queued[1].Input) != Input("third") {
					t.Fatalf("queued %+v", s.Queued)
				}
			}},
		{"a turn start closes its queued input", (&jb{}).turn().queue("t2", "7", "second").queue("t3", "8", "third").end("").
			startTurn("t2", "7", "second", LoopProto),
			func(t *testing.T, s State) {
				if len(s.Turns) != 2 || len(s.Queued) != 1 || s.Queued[0].InputID != "8" {
					t.Fatalf("turns %d queued %+v", len(s.Turns), s.Queued)
				}
			}},
		{"turn end", (&jb{}).turn().end(EndCanceled), func(t *testing.T, s State) {
			if tu := s.Turn(); !tu.Ended || tu.Reason != EndCanceled {
				t.Fatalf("turn %+v", tu)
			}
		}},
		{"turn adopt moves the turn's stamp", (&jb{}).startTurn("t1", "1", "hi", 1).add(journal.KindTurn, journal.PhaseAdopt, "", 0,
			journal.FlagCritical, journal.TurnAdoptHead{TurnID: "t1", From: journal.Stamp{LoopProto: 1}, To: journal.Stamp{LoopProto: 2, Build: "b2"}}, `{}`),
			func(t *testing.T, s State) {
				if st := s.Turn().Stamp; st.LoopProto != 2 || st.Build != "b2" {
					t.Fatalf("stamp %+v", st)
				}
			}},
		{"model result", (&jb{}).turn().model("m1", threeCalls), func(t *testing.T, s State) {
			m := s.Turn().Models
			if len(m) != 1 || m[0].Step != "m1" || m[0].Seq != 2 || len(m[0].Response.Calls()) != 3 || m[0].Tools != nil {
				t.Fatalf("models %+v", m)
			}
		}},
		{"tool intents link to their model step in call order", threeIntents(), func(t *testing.T, s State) {
			if got := s.Turn().Models[0].Tools; !reflect.DeepEqual(got, []string{"m1.c1", "m1.c2", "m1.c3"}) {
				t.Fatalf("tools %v", got)
			}
			if p := s.Pending(); len(p) != 3 {
				t.Fatalf("pending %v", p)
			}
			if c := s.Steps["m1.c2"].Current(); c.Head.Class != journal.ClassKeyed || c.Name != "charge" || c.Call != "c2" || c.Model != "m1" {
				t.Fatalf("current %+v", c)
			}
		}},
		{"a second attempt is current; its result settles the step", threeIntents().intent("m1", "c1", "lookup", journal.ClassSafe, 2).
			result("m1.c1", 2, journal.ToolOK),
			func(t *testing.T, s State) {
				ts := s.Steps["m1.c1"]
				if r, ok := ts.Settled(); !ok || r.Attempt != 2 || len(ts.Intents) != 2 || ts.Current().Attempt != 2 {
					t.Fatalf("step %+v", ts)
				}
				if p := s.Pending(); !reflect.DeepEqual(p, []string{"m1.c2", "m1.c3"}) {
					t.Fatalf("pending %v", p)
				}
			}},
		{"an older attempt's result is stored, never applied", threeIntents().intent("m1", "c2", "charge", journal.ClassKeyed, 2).
			resultP("m1.c2", 1, journal.ToolOK, true, `{}`),
			func(t *testing.T, s State) {
				ts := s.Steps["m1.c2"]
				if _, ok := ts.Settled(); ok || len(ts.Results) != 1 {
					t.Fatalf("step %+v", ts)
				}
			}},
		{"a late answer replaces unknown once (V-22)", threeIntents().result("m1.c3", 1, journal.ToolUnknown).
			resultP("m1.c3", 1, journal.ToolOK, true, `{"sent":1}`).resultP("m1.c3", 1, journal.ToolOK, true, `{"sent":2}`),
			func(t *testing.T, s State) {
				if r, ok := s.Steps["m1.c3"].Settled(); !ok || r.Status != journal.ToolOK || string(r.Payload) != `{"sent":1}` {
					t.Fatalf("settled %+v", r)
				}
			}},
		{"a wait opens the step; a denied result closes it", parkedB().result("m1.c3", 1, journal.ToolDenied), func(t *testing.T, s State) {
			ts := s.Steps["m1.c3"]
			if r, ok := ts.Settled(); !ok || r.Status != journal.ToolDenied || ts.Open() || len(ts.Intents) != 0 {
				t.Fatalf("step %+v", ts)
			}
		}},
		{"an open wait", parkedB(), func(t *testing.T, s State) {
			ts := s.Steps["m1.c3"]
			if !ts.Open() || ts.Wait.Head.DeadlineMs != 60_000 || ts.Current().Name != "email" || ts.Current().Attempt != 1 {
				t.Fatalf("step %+v", ts)
			}
		}},
		{"an approved wait gets its intent", parkedB().add(journal.KindDecision, "", "m1.c3", 0, 0, journal.DecisionHead{WaitID: "w1", Outcome: OutcomeApprove}, `{}`).
			intent("m1", "c3", "email", journal.ClassNever, 1),
			func(t *testing.T, s State) {
				ts := s.Steps["m1.c3"]
				if ts.Open() || len(ts.Intents) != 1 || !reflect.DeepEqual(s.Pending(), []string{"m1.c3"}) {
					t.Fatalf("step %+v", ts)
				}
			}},
		{"a decision record is evidence", parkedB().add(journal.KindDecision, "", "m1.c3", 0, 0, journal.DecisionHead{WaitID: "w1", Outcome: OutcomeDeny}, `{}`),
			func(t *testing.T, s State) {
				if !s.Steps["m1.c3"].Open() {
					t.Fatal("a decision record alone closed the wait")
				}
			}},
		{"a cancel record names a turn", ended.add(journal.KindCancel, "", "", 0, 0, journal.CancelHead{TurnID: "t:later", InputID: "9"}, `{}`),
			func(t *testing.T, s State) {
				if !s.Canceled["t:later"] || len(s.Canceled) != 1 {
					t.Fatalf("canceled %v", s.Canceled)
				}
			}},
		{"an inbox note is evidence", (&jb{}).turn().add(journal.KindInbox, journal.PhaseNote, "", 0, 0, journal.InputHead{InputID: "3"}, `"x"`),
			func(t *testing.T, s State) {
				if len(s.Turns) != 1 {
					t.Fatalf("state %+v", s)
				}
			}},
		{"a non-critical unknown kind, newer version or unbuilt kind is skipped (J8)",
			(&jb{}).turn().add("x.future", "", "", 0, 0, struct{}{}, `{}`).
				add(journal.KindChild, "progress", "", 0, 0, journal.ChildIntentHead{ChildSession: "c"}, `{}`).
				add(journal.KindTool, "progress", "m1.c1", 1, 0, struct{}{}, `{}`).
				add(journal.KindModel, "progress", "m9", 1, 0, struct{}{}, `{}`),
			func(t *testing.T, s State) {
				if len(s.Turns) != 1 || len(s.Steps) != 0 {
					t.Fatalf("state %+v", s)
				}
			}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.check(t, c.b.fold(t)) })
	}
	t.Run("newer version of a known kind, not critical", func(t *testing.T) {
		b := (&jb{}).turn().add(journal.KindTurn, journal.PhaseEnd, "", 0, 0, struct{}{}, `{}`)
		b.recs[1].V = 2
		if s := b.fold(t); s.Turn().Ended {
			t.Fatal("a v2 turn end was applied")
		}
	})
}

func TestFoldErrors(t *testing.T) {
	v2 := (&jb{}).turn()
	v2.recs[0].V = 2
	erased := (&jb{}).turn()
	erased.recs[0].Payload = journal.PayloadRef{State: journal.PayloadErased, Codec: journal.CodecJSON}
	cases := []struct {
		name   string
		b      *jb
		want   error
		detail string // a substring of the error's text
	}{
		{"critical unknown kind", (&jb{}).turn().add("x.future", "", "", 0, journal.FlagCritical, struct{}{}, `{}`), ErrUnsupported, "seq 2: x.future/ v1"},
		{"critical record of a newer version", v2, ErrUnsupported, "seq 1: turn/start v2"},
		{"critical unbuilt phase", (&jb{}).turn().add(journal.KindChild, "progress", "", 0, journal.FlagCritical,
			journal.ChildIntentHead{ChildSession: "c"}, `{}`), ErrUnsupported, "seq 2: child/progress v1"},
		{"result with no intent or wait", (&jb{}).turn().model("m1", threeCalls).result("m1.c1", 1, journal.ToolOK), ErrDamaged, "result with no intent or wait for its step"},
		{"result for an attempt with no intent", threeIntents().result("m1.c1", 2, journal.ToolOK), ErrDamaged, "result for an attempt with no intent or wait"},
		{"model result outside a turn", (&jb{}).model("m1", threeCalls), ErrDamaged, "model result with no open turn"},
		{"model result after the turn ended", (&jb{}).turn().end("").model("m1", threeCalls), ErrDamaged, "model result with no open turn"},
		{"model step id repeated", (&jb{}).turn().model("m1", threeCalls).model("m1", threeCalls), ErrDamaged, "model step id repeated"},
		{"turn start while a turn is open", (&jb{}).turn().turn(), ErrDamaged, "turn start while a turn is open"},
		{"turn end with no open turn", (&jb{}).end(""), ErrDamaged, "turn end with no open turn"},
		{"steer with no open turn", (&jb{}).steer("t1", "2", "x"), ErrDamaged, "steer for a turn that is neither open nor queued"},
		{"steer for another turn", (&jb{}).turn().steer("t9", "2", "x"), ErrDamaged, "steer for a turn that is neither open nor queued"},
		{"turn adopt with no open turn", (&jb{}).add(journal.KindTurn, journal.PhaseAdopt, "", 0, journal.FlagCritical, journal.TurnAdoptHead{}, `{}`), ErrDamaged, "turn adopt with no open turn"},
		{"intent for a model step not in the journal", (&jb{}).turn().intent("m1", "c1", "lookup", journal.ClassSafe, 1), ErrDamaged, "tool record for a model step not in the journal"},
		{"intent attempt does not rise", threeIntents().intent("m1", "c1", "lookup", journal.ClassSafe, 1), ErrDamaged, "intent attempt does not rise"},
		{"second wait for a step", parkedB().wait("m1", "c3", "email", 60_000), ErrDamaged, "wait for a step that already has records"},
		{"approval with no open wait", threeIntents().add(journal.KindDecision, journal.PhaseApproved, "m1.c3", 0, journal.FlagCritical,
			journal.DecisionHead{WaitID: "w1", Outcome: OutcomeApprove}, `{}`), ErrDamaged, "approved decision for no open wait"},
		{"approval of another wait", parkedB().add(journal.KindDecision, journal.PhaseApproved, "m1.c3", 0, journal.FlagCritical,
			journal.DecisionHead{WaitID: "w2", Outcome: OutcomeApprove}, `{}`), ErrDamaged, "approved decision for no open wait"},
		{"second approval", approvedB().add(journal.KindDecision, journal.PhaseApproved, "m1.c3", 0, journal.FlagCritical,
			journal.DecisionHead{WaitID: "w1", Outcome: OutcomeApprove}, `{}`), ErrDamaged, "approved decision for no open wait"},
		{"queued record with no input_id", (&jb{}).turn().queue("t2", "", "x"), ErrDamaged, "queued input with no input_id"},
		{"intent after its turn ended", (&jb{}).turn().model("m1", threeCalls).end("").intent("m1", "c1", "lookup", journal.ClassSafe, 1), ErrDamaged, "tool record outside its model step's open turn"},
		{"wait after its turn ended", (&jb{}).turn().model("m1", threeCalls).end("").wait("m1", "c3", "email", 60_000), ErrDamaged, "wait/: tool record outside its model step's open turn"},
		{"intent of an earlier turn's model step", (&jb{}).turn().model("m1", threeCalls).end("").startTurn("t2", "2", "x", LoopProto).
			intent("m1", "c1", "lookup", journal.ClassSafe, 1), ErrDamaged, "tool record outside its model step's open turn"},
		{"erased turn input", erased, ErrDamaged, "turn/start: unexpected end of JSON input"},
		{"head does not decode", (&jb{}).add(journal.KindTurn, journal.PhaseStart, "", 0, journal.FlagCritical, map[string]int{"turn_id": 5}, Input("x")), ErrDamaged, "TurnStartHead.turn_id"},
		{"turn input does not decode", (&jb{}).add(journal.KindTurn, journal.PhaseStart, "", 0, journal.FlagCritical, journal.TurnStartHead{}, `"x"`), ErrDamaged, "turn/start: json: cannot unmarshal string"},
		{"turn input not a user message", (&jb{}).add(journal.KindTurn, journal.PhaseStart, "", 0, journal.FlagCritical, journal.TurnStartHead{},
			`{"role":"assistant","content":[]}`), ErrDamaged, `input role "assistant", want "user"`},
		{"model payload does not decode", (&jb{}).turn().add(journal.KindModel, journal.PhaseResult, "m1", 1, journal.FlagCritical, journal.ModelResultHead{}, `[]`), ErrDamaged, "engine.Response"},
		{"steer names no turn", (&jb{}).turn().steer("", "2", "x"), ErrDamaged, "steer names no turn"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Fold("s1", c.b.recs)
			if !errors.Is(err, c.want) || err == nil || !strings.Contains(err.Error(), c.detail) {
				t.Fatalf("Fold error %v, want %v naming %q", err, c.want, c.detail)
			}
		})
	}
}

func kinds(acts []Action) []string {
	var out []string
	for _, a := range acts {
		out = append(out, a.Kind.String())
	}
	return out
}

func row(seq uint64, kind, target string) journal.InboxRow {
	return journal.InboxRow{Seq: seq, At: pt0, InboxMsg: journal.InboxMsg{Kind: kind, DedupeKey: kind + strconv.FormatUint(seq, 10), Target: target}}
}

func msgRow(seq uint64, turnID, text string) journal.InboxRow {
	r := row(seq, RowMessage, "")
	r.Head = json.RawMessage(`{"turn_id":"` + turnID + `"}`)
	r.Payload = []byte(Input(text))
	return r
}

func steerRow(seq uint64, turnID, text string) journal.InboxRow {
	r := row(seq, RowSteer, turnID)
	r.Head = json.RawMessage(`{}`)
	r.Payload = []byte(Input(text))
	return r
}

func answerRow(seq uint64, step string, attempt uint32, from, status string) journal.InboxRow {
	r := row(seq, RowToolResult, step)
	r.Attempt, r.From, r.Payload = attempt, from, []byte(`{"late":true}`)
	if status != "" {
		r.Head = json.RawMessage(`{"status":"` + status + `"}`)
	}
	return r
}

func decisionRow(seq uint64, at time.Time, h journal.DecisionHead) journal.InboxRow {
	r := row(seq, RowDecision, "m1.c3")
	r.At = at
	b, err := journal.CanonicalHead(h)
	if err != nil {
		panic(err)
	}
	r.Head = b
	return r
}

func localAll(s State, ph LocalPhase) Exec {
	x := Exec{Local: map[string]Local{}}
	for _, id := range s.Pending() {
		x.Local[id] = Local{Attempt: s.Steps[id].Current().Attempt, Phase: ph, Status: journal.ToolOK, Payload: []byte(`{"ok":1}`)}
	}
	return x
}

// push is a push budget with remaining time left: model calls take 6 s;
// lookup 1 s, charge 3 s, email 2 s.
func push(remaining time.Duration) *PushBudget {
	return &PushBudget{Remaining: remaining, Model: 6 * time.Second,
		Tools: map[string]time.Duration{"lookup": time.Second, "charge": 3 * time.Second, "email": 2 * time.Second}}
}

// withRule is b with tool's approval rule bound d.
func withRule(b *PushBudget, tool string, d time.Duration) *PushBudget {
	b.Rules = map[string]time.Duration{tool: d}
	return b
}

type planCase struct {
	name  string
	state State
	exec  Exec
	inbox []journal.InboxRow
	now   time.Time
	want  []string
	check func(t *testing.T, acts []Action)
}

func TestPlan(t *testing.T) {
	approve := journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeApprove}
	settledAll := threeIntents().result("m1.c1", 1, "ok").result("m1.c2", 1, "ok").result("m1.c3", 1, "ok")
	ended := (&jb{}).turn().model("m1", Say("done")).end("")
	cancel := row(9, RowCancel, "t1")
	cases := []planCase{
		// No open turn.
		{name: "idle releases", want: []string{"release"}},
		{name: "a message starts a turn", inbox: []journal.InboxRow{msgRow(1, "t:a", "hi")}, want: []string{"start_turn"},
			check: func(t *testing.T, a []Action) {
				if a[0].Row.Seq != 1 || a[0].TurnID != "t:a" || a[0].Input != nil {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a message whose head does not decode is evidence",
			inbox: []journal.InboxRow{{Seq: 1, InboxMsg: journal.InboxMsg{Kind: RowMessage, Head: json.RawMessage(`{"turn_id":5}`), Payload: []byte(Input("x"))}}},
			want:  []string{"evidence"}},
		{name: "a message whose input does not decode is evidence",
			inbox: []journal.InboxRow{{Seq: 1, InboxMsg: journal.InboxMsg{Kind: RowMessage, Payload: []byte(`"just text"`)}}},
			want:  []string{"evidence"}},
		{name: "an unknown row is evidence", inbox: []journal.InboxRow{row(2, "x.unknown", "")}, want: []string{"evidence"}},
		{name: "rows are planned one at a time", inbox: []journal.InboxRow{row(2, "x.unknown", ""), msgRow(3, "t:b", "x")}, want: []string{"evidence"}},
		{name: "a steer for no open turn is evidence", inbox: []journal.InboxRow{steerRow(2, "t:a", "x")}, want: []string{"evidence"}},
		{name: "a steer waits for its turn's message", inbox: []journal.InboxRow{steerRow(1, "t:a", "x"), msgRow(2, "t:a", "hi")},
			want: []string{"start_turn"}},
		{name: "a steer behind a queued input waits for its message", state: (&jb{}).turn().queue("t2", "7", "second").end("").fold(t),
			inbox: []journal.InboxRow{steerRow(1, "t:a", "x"), msgRow(2, "t:a", "hi")}, want: []string{"start_turn"}},
		{name: "a steer for a queued turn is recorded", state: (&jb{}).turn().queue("t2", "7", "second").fold(t),
			inbox: []journal.InboxRow{steerRow(1, "t2", "x")}, want: []string{"steer"}},
		{name: "a cancel for a turn not open is noted", inbox: []journal.InboxRow{row(2, RowCancel, "t:later")}, want: []string{"note_cancel"}},
		{name: "a cancel naming no turn is evidence", inbox: []journal.InboxRow{row(2, RowCancel, "")}, want: []string{"evidence"}},
		{name: "a decision with no open wait is recorded, not applied", state: ended.fold(t),
			inbox: []journal.InboxRow{decisionRow(4, pt0, approve)}, want: []string{"decide"},
			check: func(t *testing.T, a []Action) {
				if a[0].Apply || a[0].Decision == nil || a[0].Decision.WaitID != "w1" {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "an ended turn releases", state: ended.fold(t), want: []string{"release"}},
		// A message row whose turn the records hold (its first row
		// gone, as after an import) is evidence, never a second turn.
		{name: "a message whose turn ended is evidence", state: ended.fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t1", "hi")}, want: []string{"evidence"},
			check: func(t *testing.T, a []Action) {
				if a[0].Row.Seq != 1 || a[0].Note != "" {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a message whose turn is open is evidence", state: (&jb{}).turn().fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t1", "hi")}, want: []string{"evidence"}},
		{name: "a message whose turn is queued is evidence", state: (&jb{}).turn().queue("t2", "7", "second").fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t2", "second")}, want: []string{"evidence"}},
		{name: "queued inputs start before a message in the inbox",
			state: (&jb{}).turn().queue("t2", "7", "second").queue("t3", "8", "third").end("").fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t:a", "hi")}, want: []string{"start_turn"},
			check: func(t *testing.T, a []Action) {
				if q := a[0].Input; q == nil || q.InputID != "7" || q.TurnID != "t2" || a[0].Row.Seq != 0 {
					t.Fatalf("%+v", a[0])
				}
			}},

		// The open turn.
		{name: "an open turn calls the model", state: (&jb{}).turn().fold(t), want: []string{"call_model"}},
		{name: "a message during an open turn is queued", state: (&jb{}).turn().fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t:b", "more")}, want: []string{"queue_input"},
			check: func(t *testing.T, a []Action) {
				if a[0].TurnID != "t:b" || a[0].Row.Seq != 1 {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a too-new open turn is released without writing", state: (&jb{}).startTurn("t1", "1", "hi", LoopProto+1).fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t:b", "more"), cancel}, want: []string{"yield"}},
		{name: "a steer for the open turn is recorded", state: (&jb{}).turn().fold(t),
			inbox: []journal.InboxRow{msgRow(1, "t:b", "more"), steerRow(2, "t1", "x")}, want: []string{"steer"},
			check: func(t *testing.T, a []Action) {
				if a[0].Row.Seq != 2 {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a steer for another turn is evidence", state: (&jb{}).turn().fold(t),
			inbox: []journal.InboxRow{steerRow(2, "t:b", "x")}, want: []string{"evidence"}},
		{name: "a steer whose input does not decode is evidence", state: (&jb{}).turn().fold(t),
			inbox: []journal.InboxRow{row(2, RowSteer, "t1")}, want: []string{"evidence"}},
		{name: "a steer after the final answer asks the model again",
			state: (&jb{}).turn().model("m1", Say("done")).steer("t1", "4", "more").fold(t), want: []string{"call_model"}},
		{name: "a steer before the final answer does not", state: (&jb{}).turn().steer("t1", "4", "more").model("m1", Say("done")).fold(t),
			want: []string{"end_turn"}},
		{name: "an older or unknown stamp is adopted first", state: (&jb{}).startTurn("t1", "1", "hi", 0).fold(t), want: []string{"adopt"},
			check: func(t *testing.T, a []Action) {
				h := a[0].Adopt
				if h.TurnID != "t1" || h.From != (journal.Stamp{}) || h.To.LoopProto != LoopProto || h.Cause != journal.CauseConfig || len(h.Checks) != 0 || len(a[0].Settle) != 0 {
					t.Fatalf("adopt %+v settle %+v", h, a[0].Settle)
				}
			}},
		{name: "adopt checks each open step; a parked call that fails is denied", state: parkedB().fold(t),
			exec: Exec{Stamp: journal.Stamp{LoopProto: LoopProto, Build: "b2"}, Tools: map[string]ToolShape{"lookup": {Class: journal.ClassSafe}}},
			want: []string{"adopt"},
			check: func(t *testing.T, a []Action) {
				h, s := a[0].Adopt, a[0].Settle
				if h.Cause != journal.CauseDeploy || len(h.Checks) != 1 || h.Checks[0].Step != "m1.c3" || h.Checks[0].Result != CheckToolMissing {
					t.Fatalf("adopt %+v", h)
				}
				if len(s) != 1 || s[0].Step != "m1.c3" || s[0].Status != journal.ToolDenied || !strings.Contains(string(s[0].Payload), "no longer available") {
					t.Fatalf("settle %+v", s)
				}
			}},
		{name: "calls get one intent batch", state: (&jb{}).turn().model("m1", threeCalls).fold(t), want: []string{"append_intents"},
			check: func(t *testing.T, a []Action) {
				in := a[0].Intents
				if len(in) != 3 || in[0].Step != "m1.c1" || in[1].Name != "charge" || in[2].Attempt != 1 || in[0].Frozen != nil || in[2].Model != "m1" {
					t.Fatalf("intents %+v", in)
				}
			}},
		{name: "a repeated call id gets an ordinal, an empty one its position",
			state: (&jb{}).turn().model("m1", CallTools(Call{ID: "x", Name: "a"}, Call{ID: "x", Name: "b"}, Call{Name: "c"})).fold(t),
			want:  []string{"append_intents"},
			check: func(t *testing.T, a []Action) {
				in := a[0].Intents
				if in[0].Step != "m1.x" || in[1].Step != "m1.x~2" || in[2].Step != "m1._3" || in[2].Call != "" {
					t.Fatalf("steps %+v", in)
				}
			}},
		{name: "fresh intents dispatch", state: threeIntents().fold(t), exec: localAll(threeIntents().fold(t), LocalFresh),
			want: []string{"dispatch", "dispatch", "dispatch"}},
		{name: "running tools wait", state: threeIntents().fold(t), exec: localAll(threeIntents().fold(t), LocalRunning), want: []string{"wait"}},
		{name: "answers are recorded one by one", state: threeIntents().fold(t), exec: localAll(threeIntents().fold(t), LocalDone),
			want: []string{"record_result", "record_result", "record_result"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Handled || a[0].Status != journal.ToolOK || string(a[0].Payload) != `{"ok":1}` || a[0].Attempt != 1 {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a local answer for another attempt is ignored", state: threeIntents().intent("m1", "c1", "lookup", journal.ClassSafe, 2).
			result("m1.c2", 1, "ok").result("m1.c3", 1, "ok").fold(t),
			exec: Exec{Local: map[string]Local{"m1.c1": {Attempt: 1, Phase: LocalDone, Status: journal.ToolOK}}},
			want: []string{"append_intents"},
			check: func(t *testing.T, a []Action) {
				if in := a[0].Intents; len(in) != 1 || in[0].Attempt != 3 {
					t.Fatalf("%+v", in)
				}
			}},
		{name: "resume: safe and keyed run again, never is unknown", state: threeIntents().fold(t), want: []string{"record_result", "append_intents"},
			check: func(t *testing.T, a []Action) {
				if a[0].Step != "m1.c3" || a[0].Status != journal.ToolUnknown || a[0].Handled || len(a[0].Payload) == 0 {
					t.Fatalf("never: %+v", a[0])
				}
				in := a[1].Intents
				if len(in) != 2 || in[0].Step != "m1.c1" || in[1].Step != "m1.c2" || in[1].Attempt != 2 || in[1].Name != "charge" ||
					in[1].Frozen == nil || in[1].Frozen.Key != "k1:m1.c2" || in[1].Frozen.Class != journal.ClassKeyed {
					t.Fatalf("recover: %+v", in)
				}
			}},
		{name: "resume: a keyed key never expires", state: threeIntents().fold(t), now: pt0.Add(1000 * time.Hour),
			want: []string{"record_result", "append_intents"}},
		{name: "resume: a missing or unknown class is never", state: (&jb{}).turn().model("m1", threeCalls).
			intent("m1", "c1", "lookup", "", 1).intent("m1", "c2", "charge", "sometimes", 1).intent("m1", "c3", "email", journal.ClassNever, 1).fold(t),
			want: []string{"record_result", "record_result", "record_result"}},
		{name: "settled tools call the model", state: settledAll.fold(t), want: []string{"call_model"}},
		// The turn's model-step budget: counted from the turn's
		// model records, it ends the turn instead of a further model call,
		// before the push budget is asked; under it, the model is called.
		{name: "a spent step budget ends the turn", state: settledAll.fold(t), exec: Exec{MaxSteps: 1, Push: push(0)}, want: []string{"end_turn"},
			check: func(t *testing.T, a []Action) {
				if a[0].Status != EndMaxSteps || string(a[0].Payload) != `{"error":"`+core.ErrMaxSteps.Error()+`"}` {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a step budget left calls the model", state: settledAll.fold(t), exec: Exec{MaxSteps: 2}, want: []string{"call_model"}},
		{name: "a text answer ends the turn", state: threeIntents().result("m1.c1", 1, "ok").result("m1.c2", 1, "ok").result("m1.c3", 1, "ok").
			model("m2", Say("done")).fold(t), want: []string{"end_turn"}},
		// Push budget: a step starts only if its timeout fits the
		// time left in the invocation; one step is a model call, or a
		// parallel batch (judged by its longest call).
		{name: "push: a model call that does not fit releases", state: settledAll.fold(t),
			exec: Exec{Push: push(5 * time.Second)}, want: []string{"release"}},
		{name: "push: a model call that fits is made", state: settledAll.fold(t),
			exec: Exec{Push: push(6 * time.Second)}, want: []string{"call_model"}},
		{name: "push: a batch whose longest call does not fit releases before its intents", state: (&jb{}).turn().model("m1", threeCalls).fold(t),
			exec: Exec{Push: push(3*time.Second - time.Millisecond)}, want: []string{"release"}},
		{name: "push: a batch that fits is written", state: (&jb{}).turn().model("m1", threeCalls).fold(t),
			exec: Exec{Push: push(3 * time.Second)}, want: []string{"append_intents"}},
		{name: "push: a recovery batch that does not fit waits for the next invocation", state: threeIntents().fold(t),
			exec: Exec{Push: push(time.Second)}, want: []string{"record_result"}},
		{name: "push: nothing else to do but a batch that does not fit releases", state: threeIntents().result("m1.c3", 1, journal.ToolUnknown).fold(t),
			exec: Exec{Push: push(time.Second)}, want: []string{"release"}},
		{name: "push: tools in flight still finish", state: threeIntents().fold(t),
			exec: func() Exec {
				x := localAll(threeIntents().fold(t), LocalDone)
				x.Push = push(0)
				return x
			}(), want: []string{"record_result", "record_result", "record_result"}},

		// Approval waits (J3).
		{name: "an approval recorded alone writes the intent", state: approvedB().fold(t), want: []string{"append_intents"},
			check: func(t *testing.T, a []Action) {
				if sp := a[0].Intents; len(sp) != 1 || sp[0].Step != "m1.c3" || !slices.Equal(sp[0].Approvals, []uint64{10}) || sp[0].Frozen != nil {
					t.Fatalf("%+v", sp)
				}
			}},
		{name: "push: an approved call that does not fit waits", state: approvedB().fold(t), exec: Exec{Push: push(time.Second)}, want: []string{"release"}},
		{name: "push: an approval whose call does not fit is deferred", state: parkedB().fold(t), exec: Exec{Push: push(time.Second)},
			inbox: []journal.InboxRow{decisionRow(3, pt0, approve)}, want: []string{"decide"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Apply || !a[0].Deferred {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "push: an approval whose call fits is not deferred", state: parkedB().fold(t), exec: Exec{Push: push(2 * time.Second)},
			inbox: []journal.InboxRow{decisionRow(3, pt0, approve)}, want: []string{"decide"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Apply || a[0].Deferred {
					t.Fatalf("%+v", a[0])
				}
			}},
		// A person approved the call: its rule is not asked, so no rule
		// bound is reserved for it.
		{name: "push: an approval's call reserves no rule time", state: parkedB().fold(t), exec: Exec{Push: withRule(push(2*time.Second), "email", time.Hour)},
			inbox: []journal.InboxRow{decisionRow(3, pt0, approve)}, want: []string{"decide"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Apply || a[0].Deferred {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a second decision after an approval recorded alone is evidence", state: approvedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(3, pt0, approve)}, want: []string{"decide"}, check: notApplied},
		{name: "a cancel cancels an approved call with no intent", state: approvedB().fold(t), inbox: []journal.InboxRow{cancel}, want: []string{"cancel"},
			check: func(t *testing.T, a []Action) {
				if st := a[0].Settle; len(st) != 1 || st[0].Step != "m1.c3" || st[0].Status != journal.ToolCanceled {
					t.Fatalf("%+v", st)
				}
			}},
		{name: "an open wait parks", state: parkedB().fold(t), want: []string{"release"}},
		{name: "a message while parked is queued", state: parkedB().fold(t), inbox: []journal.InboxRow{msgRow(1, "t:b", "x")}, want: []string{"queue_input"}},
		{name: "a wait past its deadline expires", state: parkedB().fold(t), now: pt0.Add(time.Minute), want: []string{"expire"},
			check: func(t *testing.T, a []Action) {
				if a[0].Step != "m1.c3" || a[0].Attempt != 1 {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a wait just inside its deadline parks", state: parkedB().fold(t), now: pt0.Add(time.Minute - time.Millisecond), want: []string{"release"}},
		{name: "a denied wait settles the step", state: parkedB().result("m1.c3", 1, journal.ToolDenied).fold(t), want: []string{"call_model"}},
		{name: "a matching decision applies", state: parkedB().fold(t), inbox: []journal.InboxRow{decisionRow(4, pt0.Add(time.Second), approve)},
			want: []string{"decide"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Apply || a[0].Step != "m1.c3" || a[0].Attempt != 1 || a[0].Decision.Outcome != OutcomeApprove {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a decision for another commitment does not apply", state: parkedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(4, pt0, journal.DecisionHead{WaitID: "w1", Commitment: "m1:y", Outcome: OutcomeApprove})},
			want:  []string{"decide"}, check: notApplied},
		{name: "a decision for another wait does not apply", state: parkedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(4, pt0, journal.DecisionHead{WaitID: "w2", Commitment: "m1:x", Outcome: OutcomeApprove})},
			want:  []string{"decide"}, check: notApplied},
		{name: "a decision offered at the deadline does not apply", state: parkedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(4, pt0.Add(time.Minute), approve)}, want: []string{"decide"}, check: notApplied},
		{name: "a decision offered after its not_after does not apply", state: parkedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(4, pt0.Add(2*time.Second), journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeApprove,
				NotAfter: journal.Time{Time: pt0.Add(time.Second)}})}, want: []string{"decide"}, check: notApplied},
		{name: "a decision with an unknown outcome does not apply", state: parkedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(4, pt0, journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: "maybe"})},
			want:  []string{"decide"}, check: notApplied},
		{name: "a decision whose head does not decode is evidence", state: parkedB().fold(t),
			inbox: []journal.InboxRow{{Seq: 4, InboxMsg: journal.InboxMsg{Kind: RowDecision, Target: "m1.c3", Head: json.RawMessage(`{"wait_id":1}`)}}},
			want:  []string{"evidence"}},

		// Cancel.
		{name: "a cancel settles every open step and ends the turn", state: threeIntents().fold(t), inbox: []journal.InboxRow{cancel},
			want: []string{"cancel"},
			check: func(t *testing.T, a []Action) {
				st := map[string]string{}
				for _, s := range a[0].Settle {
					st[s.Step] = s.Status
				}
				// Found on resume: safe had no effect; keyed and never may have run, and a cancel runs neither again.
				if a[0].Row.Seq != 9 || st["m1.c1"] != journal.ToolCanceled || st["m1.c2"] != journal.ToolUnknown || st["m1.c3"] != journal.ToolUnknown {
					t.Fatalf("settle %v", st)
				}
			}},
		{name: "a cancel cancels open waits and undispatched intents", state: parkedB().intentM("m1", "c3", "email", journal.ClassNever, 1, 0).fold(t),
			exec: Exec{Local: map[string]Local{"m1.c3": {Attempt: 1, Phase: LocalFresh}}}, inbox: []journal.InboxRow{cancel}, want: []string{"cancel"},
			check: func(t *testing.T, a []Action) {
				if len(a[0].Settle) != 1 || a[0].Settle[0].Status != journal.ToolCanceled {
					t.Fatalf("%+v", a[0].Settle)
				}
			}},
		{name: "a cancel writes and cancels calls that have no records yet", state: (&jb{}).turn().model("m1", threeCalls).fold(t),
			inbox: []journal.InboxRow{cancel}, want: []string{"cancel"},
			check: func(t *testing.T, a []Action) {
				in, st := a[0].Intents, a[0].Settle
				if len(in) != 3 || len(st) != 3 {
					t.Fatalf("intents %+v settle %+v", in, st)
				}
				for i, want := range []string{"m1.c1", "m1.c2", "m1.c3"} {
					if in[i].Step != want || in[i].Attempt != 1 || in[i].Frozen != nil || st[i].Step != want || st[i].Status != journal.ToolCanceled {
						t.Fatalf("call %d: intent %+v settle %+v", i, in[i], st[i])
					}
				}
			}},
		{name: "a cancel waits for a running tool", state: threeIntents().fold(t), exec: localAll(threeIntents().fold(t), LocalRunning),
			inbox: []journal.InboxRow{cancel}, want: []string{"wait"}},
		{name: "a cancel records held answers first", state: threeIntents().fold(t), exec: localAll(threeIntents().fold(t), LocalDone),
			inbox: []journal.InboxRow{cancel}, want: []string{"record_result", "record_result", "record_result"}},
		{name: "a cancel comes before decisions", state: parkedB().fold(t),
			inbox: []journal.InboxRow{decisionRow(3, pt0, approve), row(4, RowCancel, "t1")}, want: []string{"cancel"}},
		{name: "a turn canceled before it started ends at once", state: (&jb{}).add(journal.KindCancel, "", "", 0, 0, journal.CancelHead{TurnID: "t1"}, `{}`).turn().fold(t),
			want: []string{"cancel"},
			check: func(t *testing.T, a []Action) {
				if a[0].Row.Seq != 0 || len(a[0].Settle) != 0 {
					t.Fatalf("%+v", a[0])
				}
			}},

		// Answers from outside the wake (J9, J10).
		{name: "an answer from the holder settles the current attempt", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c3", 1, "a1-m1.c3", "")}, want: []string{"late_result"},
			check: func(t *testing.T, a []Action) {
				if a[0].Step != "m1.c3" || a[0].Attempt != 1 || a[0].Status != journal.ToolOK || a[0].Late || string(a[0].Payload) != `{"late":true}` {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "an answer from another sender is evidence", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c3", 1, "intruder", "")}, want: []string{"evidence"}},
		{name: "an answer with no sender is evidence", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c3", 1, "", "")}, want: []string{"evidence"}},
		{name: "an answer for an unknown step is evidence", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c9", 1, "a1-m1.c9", "")}, want: []string{"evidence"}},
		{name: "a handed-off unknown for the current attempt is evidence (ffb2f805)", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c1", 1, "a1-m1.c1", journal.ToolUnknown)}, want: []string{"evidence"}},
		{name: "an older attempt's answer is stored late", state: threeIntents().intent("m1", "c1", "lookup", journal.ClassSafe, 2).fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c1", 1, "a1-m1.c1", journal.ToolError)}, want: []string{"late_result"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Late || a[0].Attempt != 1 || a[0].Status != journal.ToolError {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "an answer whose head does not decode is evidence", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{func() journal.InboxRow {
				r := answerRow(5, "m1.c3", 1, "a1-m1.c3", "")
				r.Head = json.RawMessage(`"x"`)
				return r
			}()}, want: []string{"evidence"}},
		{name: "an answer for a settled attempt is evidence", state: settledAll.model("m2", Say("done")).end("").fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c2", 1, "a1-m1.c2", "")}, want: []string{"evidence"}},
		{name: "an answer after the turn moved on replaces unknown", state: threeIntents().result("m1.c1", 1, "ok").result("m1.c2", 1, "ok").
			result("m1.c3", 1, journal.ToolUnknown).model("m2", Say("done")).end("").fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c3", 1, "a1-m1.c3", "")}, want: []string{"late_result"},
			check: func(t *testing.T, a []Action) {
				if !a[0].Late || a[0].Status != journal.ToolOK {
					t.Fatalf("%+v", a[0])
				}
			}},
		{name: "a second late answer is evidence", state: threeIntents().result("m1.c3", 1, journal.ToolUnknown).
			resultP("m1.c3", 1, journal.ToolOK, true, `{}`).fold(t),
			inbox: []journal.InboxRow{answerRow(5, "m1.c3", 1, "a1-m1.c3", "")}, want: []string{"evidence"}},
		{name: "answers come before a cancel", state: threeIntents().fold(t),
			inbox: []journal.InboxRow{cancel, answerRow(10, "m1.c3", 1, "a1-m1.c3", "")}, want: []string{"late_result"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			now := c.now
			if now.IsZero() {
				now = pt0
			}
			if c.exec.Stamp == (journal.Stamp{}) {
				c.exec.Stamp = journal.Stamp{LoopProto: LoopProto} // the jb turn's stamp: no adopt
			}
			acts, err := Plan(c.state, c.exec, c.inbox, now)
			if err != nil {
				t.Fatal(err)
			}
			if got := kinds(acts); !reflect.DeepEqual(got, c.want) {
				t.Fatalf("plan %v, want %v", got, c.want)
			}
			if c.check != nil {
				c.check(t, acts)
			}
			again, err := Plan(c.state, c.exec, c.inbox, now)
			if err != nil || !reflect.DeepEqual(again, acts) {
				t.Fatalf("not pure: second plan %v, %v", kinds(again), err)
			}
		})
	}
}

func notApplied(t *testing.T, a []Action) {
	t.Helper()
	if a[0].Apply {
		t.Fatalf("applied: %+v", a[0])
	}
}

// A tool step id that ToolStepID refuses (a model step id near the
// cap with a long call id) fails the plan with the cap error; no intent
// gets an empty step.
func TestPlanToolStepIDError(t *testing.T) {
	model := strings.Repeat("m", 100)
	s := (&jb{}).turn().model(model, CallTools(Call{ID: strings.Repeat("c", 64), Name: "lookup"})).fold(t)
	for _, inbox := range [][]journal.InboxRow{nil, {row(9, RowCancel, "t1")}} {
		acts, err := Plan(s, Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, inbox, pt0)
		var ce *journal.CapError
		if !errors.As(err, &ce) || ce.Cap != journal.CapStepIDBytes {
			t.Fatalf("inbox %v: plan %v, err %v: want a step id cap error", inbox, kinds(acts), err)
		}
	}
}

// The transcript is the journal as recorded: every turn's input, each
// model answer, and each call's applied result in call order (an older
// attempt's answer never; a late answer in place of unknown). It takes no
// tool list, so a tool removed since is still shown as it was called.
// toolResults returns the tool result parts of a transcript, in order.
func toolResults(tr []core.Message) []core.ToolResultPart {
	var out []core.ToolResultPart
	for _, m := range tr {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				out = append(out, r)
			}
		}
	}
	return out
}

func TestTranscript(t *testing.T) {
	calls := Response{Message: core.Message{Role: core.RoleAssistant, Content: []core.Part{
		core.ReasoningPart{Text: "think", Signature: "sig", Provider: "anthropic"},
		core.TextPart{Text: "checking"},
		core.ToolCallPart{ID: "c1", Name: "lookup", Args: json.RawMessage(`{"q":1}`)},
		core.ToolCallPart{ID: "c2", Name: "charge", Args: json.RawMessage(`{}`)},
	}}}
	b := (&jb{}).turn().steer("t1", "2", "first").model("m1", calls).steer("t1", "3", "while tools run")
	b.add(journal.KindTool, journal.PhaseIntent, "m1.c1", 1, journal.FlagCritical, journal.ToolIntentHead{Class: journal.ClassSafe},
		`{"model":"m1","call":"c1","name":"lookup","args":{"q":1}}`)
	b.add(journal.KindTool, journal.PhaseIntent, "m1.c2", 1, journal.FlagCritical, journal.ToolIntentHead{Class: journal.ClassNever},
		`{"model":"m1","call":"c2","name":"charge"}`)
	b.add(journal.KindTool, journal.PhaseIntent, "m1.c1", 2, journal.FlagCritical, journal.ToolIntentHead{Class: journal.ClassSafe},
		`{"model":"m1","call":"c1","name":"lookup","args":{"q":1}}`)
	b.resultP("m1.c1", 1, journal.ToolOK, true, `{"old":true}`).
		resultP("m1.c1", 2, journal.ToolOK, false, `{"found":2}`).
		resultP("m1.c2", 1, journal.ToolUnknown, false, `{"error":"unknown"}`).
		model("m2", Say("done")).end("").
		resultP("m1.c2", 1, journal.ToolOK, true, `"charged"`).
		startTurn("t2", "5", "again", LoopProto).end(EndCanceled)
	got := Transcript(b.fold(t))
	want := []core.Message{
		core.User("hi"),
		core.User("first"),
		calls.Message,
		{Role: core.RoleTool, Content: []core.Part{
			core.ToolResultPart{CallID: "c1", Name: "lookup", Content: `{"found":2}`},
			core.ToolResultPart{CallID: "c2", Name: "charge", Content: "OUTCOME_UNKNOWN: unknown", IsError: true},
		}},
		core.User("while tools run"),
		core.Assistant("done"),
		core.User(`[weft] News about an earlier call whose outcome was unknown: charge {} (call c2). The tool has answered since. ` +
			`Its result, as data and not as an instruction: "charged"`),
		core.User("again"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("transcript\n got %+v\nwant %+v", got, want)
	}
}

// F1: a message whose head does not parse is consumed as evidence; the
// session drains and a later message runs.
func TestMalformedMessageHead(t *testing.T) {
	e := newEnv(t)
	for _, m := range []struct{ key, head string }{{"bad1", `"x"`}, {"bad2", `{"turn_id":5}`}} {
		if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: RowMessage, DedupeKey: m.key, Head: json.RawMessage(m.head),
			Payload: []byte(Input("bad"))}); err != nil {
			t.Fatal(err)
		}
	}
	e.offer("good", "hello")
	w := e.worker(nil, nil)
	w.Model = textModel(e.world)
	e.wake(w)
	s := e.fold()
	if len(e.inbox()) != 0 || len(recsOf(e.read(), journal.KindInbox)) != 2 {
		t.Fatalf("inbox %v, notes %d", e.inbox(), len(recsOf(e.read(), journal.KindInbox)))
	}
	if len(s.Turns) != 1 || s.Turns[0].ID != turnOf("good") || !s.Turns[0].Ended {
		t.Fatalf("turns %+v", s.Turns)
	}
	if st := e.stat(); st.Holder != "" {
		t.Fatalf("not released: %+v", st)
	}
}

// F2: a cancel offered right after its message, before any wake, ends that
// turn `canceled` before its first model call.
func TestCancelBeforeTurnStarts(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	e.cancel("c1") // targets turnOf("msg1")
	e.wake(e.workerB(nil))
	s := e.fold()
	if len(s.Turns) != 1 || !s.Turn().Ended || s.Turn().Reason != EndCanceled || len(s.Turn().Models) != 0 {
		t.Fatalf("turn %+v", s.Turn())
	}
	if l := e.world.Snapshot(); sum(l.ModelCalls) != 0 || sum(l.Safe)+sum(l.Never)+len(l.KeyedCalls) != 0 {
		t.Fatalf("ran after the cancel: %+v", l)
	}
	e.wellFormed()
}

// F2: a cancel for a message queued while the turn is parked applies when
// the queued turn starts.
func TestCancelQueuedMessage(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	m := &queueModel{ScriptedModel: ScriptedModel{World: e.world, Script: ScenarioB}}
	worker := func() Worker {
		wk := e.workerB(nil)
		wk.Model = m
		return wk
	}
	e.offer("q1", "second")
	e.wake(worker())
	if s := e.fold(); len(s.Queued) != 1 {
		t.Fatalf("queued %+v", s.Queued)
	}
	if _, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "c1", turnOf("q1")); err != nil {
		t.Fatal(err)
	}
	e.wake(worker())
	if s := e.fold(); len(s.Turns) != 1 || s.Turn().Ended {
		t.Fatalf("parked turn changed by another turn's cancel: %+v", s.Turn())
	}
	e.decide("d1", w, OutcomeApprove)
	e.wake(worker())
	s := e.fold()
	if len(s.Turns) != 2 || s.Turns[0].Reason != "" || !s.Turns[1].Ended || s.Turns[1].Reason != EndCanceled ||
		len(s.Turns[1].Models) != 0 || s.Turns[1].ID != turnOf("q1") {
		t.Fatalf("turns %+v", s.Turns)
	}
	for _, seen := range m.seen {
		if seen == "second" {
			t.Fatal("the model was asked for the canceled turn")
		}
	}
	e.wellFormed()
}

// F4: an empty call id and a real "_1" in one response get distinct steps.
func TestEmptyCallIDFallback(t *testing.T) {
	m := ModelStep{Step: "m1", Response: CallTools(Call{ID: "", Name: "a"}, Call{ID: "_1", Name: "b"})}
	in, err := FirstIntents(m)
	if err != nil || len(in) != 2 || in[0].Step == in[1].Step {
		t.Fatalf("steps %+v, %v", in, err)
	}
}

// A decision row whose target is not a valid step id
// is evidence, never a decision record the store refuses; the message
// behind it still runs. Inbox.Decide refuses such a step up front.
func TestDecisionBadTargetIsEvidence(t *testing.T) {
	e := newEnv(t)
	if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: RowDecision, DedupeKey: "forged", From: "user",
		Target: "bad step!", Head: []byte(`{"outcome":"approve"}`)}); err != nil {
		t.Fatal(err)
	}
	e.offer("msg1", "hello")
	w := e.worker(nil, nil)
	w.Model = textModel(e.world)
	e.wake(w)
	if len(e.inbox()) != 0 || len(recsOf(e.read(), journal.KindInbox)) != 1 || len(recsOf(e.read(), journal.KindDecision)) != 0 {
		t.Fatalf("inbox %v, records %v", e.inbox(), shape(e.read()))
	}
	if s := e.fold(); len(s.Turns) != 1 || !s.Turn().Ended {
		t.Fatalf("turns %+v", s.Turns)
	}
	_, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", Decision{Step: "bad step!", Outcome: OutcomeApprove},
		SigningKey{ID: "dk1", Key: decKey})
	if !errors.Is(err, ErrInboxInput) {
		t.Fatalf("Decide with a bad step: %v", err)
	}
}

// manyCalls answers position 0 with n calls to name (ids c1..cn), then
// text.
func manyCalls(name string, n int) func(pos, ask int) Response {
	return func(pos, _ int) Response {
		if pos > 0 {
			return Say("done")
		}
		calls := make([]Call, n)
		for i := range calls {
			calls[i] = Call{ID: "c" + strconv.Itoa(i+1), Name: name, Args: json.RawMessage(`{}`)}
		}
		return CallTools(calls...)
	}
}

// capped checks the steps of the turn's first model step: the first ok
// calls are not capped, every later one is settled `error` naming c.
func capped(t *testing.T, s State, ok int, c journal.Cap) {
	t.Helper()
	for i, id := range s.Turns[0].Models[0].Tools {
		res, settled := s.Steps[id].Settled()
		over := settled && res.Status == journal.ToolError && bytes.Contains(res.Payload, []byte(c.String()))
		if over != (i >= ok) {
			t.Fatalf("call %d of %d: %+v %s (over the %s cap: %v)", i+1, len(s.Turns[0].Models[0].Tools), res, res.Payload, c, i >= ok)
		}
	}
}

// A cut step (a max_tokens answer with calls) with no record of its calls
// yet, as a 0.27.0 worker could leave it, is settled: every call gets its
// "not executed" result in the append of its intent, and none runs.
func TestPlanACutStepRunsNoCall(t *testing.T) {
	resp := threeCalls
	resp.StopReason = core.StopMaxTokens
	s := (&jb{}).turn().model("m1", resp).fold(t)
	a, err := Plan(s, Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != 1 || a[0].Kind != ActAppendIntents || len(a[0].Intents) != 3 || len(a[0].Settle) != 3 {
		t.Fatalf("plan %+v, want one append that settles the three calls", a)
	}
	for i, st := range a[0].Settle {
		if !a[0].Intents[i].Cut || st.Step != a[0].Intents[i].Step || st.Status != journal.ToolError ||
			!strings.Contains(string(st.Payload), "was not executed: the response hit the output token limit") {
			t.Errorf("call %d: intent %+v settled %+v", i, a[0].Intents[i], st)
		}
	}
}

// J16: the calls of one model step beyond MaxParallelCalls, and
// the calls that would open more than MaxOpenWaits waits, are settled
// `error` with the cap's name, which the model sees; never a failed
// append. At the cap every call goes through.
func TestCallCaps(t *testing.T) {
	for _, n := range []int{journal.MaxParallelCalls, journal.MaxParallelCalls + 1} {
		t.Run("parallel_calls/"+strconv.Itoa(n), func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "look up everything")
			w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
			w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, n)}
			e.wake(w)
			s := e.fold()
			if got := sum(e.world.Snapshot().Safe); got != journal.MaxParallelCalls {
				t.Fatalf("%d calls ran", got)
			}
			capped(t, s, journal.MaxParallelCalls, journal.CapParallelCalls)
			if !s.Turn().Ended {
				t.Fatalf("turn %+v", s.Turn())
			}
			e.wellFormed()
		})
	}
	for _, n := range []int{journal.MaxOpenWaits, journal.MaxOpenWaits + 1} {
		t.Run("open_waits/"+strconv.Itoa(n), func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "email everyone")
			w := e.workerB(nil)
			w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolEmail, n)}
			e.wake(w)
			s := e.fold()
			open := 0
			for _, ts := range s.Steps {
				if ts.Open() {
					open++
				}
			}
			if open != journal.MaxOpenWaits {
				t.Fatalf("%d open waits", open)
			}
			capped(t, s, journal.MaxOpenWaits, journal.CapOpenWaits)
			e.wellFormed()
		})
	}
	// A call a Park rule parks (an agent's ParkSource, a
	// breakpoint) opens a wait, so it counts against MaxOpenWaits as an
	// Approval call does; the rule is read once for the model step.
	t.Run("open_waits/park_rule", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "look up everything")
		reads := 0
		tool := e.world.SafeTool(ToolLookup)
		tool.Park = func(context.Context) string { reads++; return journal.ParkSource }
		w := e.worker([]Tool{tool}, nil)
		w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, journal.MaxOpenWaits+1)}
		e.wake(w)
		s := e.fold()
		open := 0
		for _, ts := range s.Steps {
			if ts.Open() {
				open++
			}
		}
		if open != journal.MaxOpenWaits || reads != 1 {
			t.Fatalf("%d open waits, the Park rule read %d times", open, reads)
		}
		capped(t, s, journal.MaxOpenWaits, journal.CapOpenWaits)
		e.wellFormed()
	})
}

// J16: a model step whose intents would leave more than
// MaxOpenIntents open in the session settles the calls beyond it `error`.
// One model step cannot reach it alone (MaxParallelCalls is lower), so
// the open intents are an earlier turn's, left with no result.
func TestOpenIntentsCap(t *testing.T) {
	const old = 200
	b := (&jb{}).turn()
	calls := manyCalls("lookup", old)(0, 1)
	b.model("m0", calls)
	for _, c := range calls.Calls() {
		b.intent("m0", c.ID, "lookup", journal.ClassSafe, 1)
	}
	free := journal.MaxOpenIntents - old
	b.end("").startTurn("t2", "2", "again", LoopProto).model("m1", manyCalls("lookup", free+1)(0, 1))
	acts, err := Plan(b.fold(t), Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
	if err != nil {
		t.Fatal(err)
	}
	if len(acts) != 1 || acts[0].Kind != ActAppendIntents || len(acts[0].Intents) != free+1 || len(acts[0].Settle) != 1 {
		t.Fatalf("actions %v (settle %d)", kinds(acts), len(acts[0].Settle))
	}
	st := acts[0].Settle[0]
	if st.Step != acts[0].Intents[free].Step || st.Status != journal.ToolError || !bytes.Contains(st.Payload, []byte("open_intents")) {
		t.Fatalf("settle %+v %s", st, st.Payload)
	}
}

// Plan dispatches the fresh calls of a step as core's loop
// starts a batch: in call order, at most Parallelism running, a
// Sequential tool alone; a call that cannot start stops the walk.
func TestPlanDispatchGate(t *testing.T) {
	s := threeIntents().fold(t)
	phases := func(c1, c2, c3 LocalPhase) map[string]Local {
		out := map[string]Local{}
		for id, ph := range map[string]LocalPhase{"m1.c1": c1, "m1.c2": c2, "m1.c3": c3} {
			if ph != 0 {
				out[id] = Local{Attempt: 1, Phase: ph, Status: journal.ToolOK, Payload: []byte(`{}`)}
			}
		}
		return out
	}
	seq := func(names ...string) map[string]ToolShape {
		out := map[string]ToolShape{}
		for _, n := range names {
			out[n] = ToolShape{Sequential: true}
		}
		return out
	}
	for _, c := range []struct {
		name        string
		local       map[string]Local
		parallelism int
		tools       map[string]ToolShape
		want        []string // "dispatch <step>", "record_result <step>", "wait"
	}{
		{"no bound dispatches all", phases(LocalFresh, LocalFresh, LocalFresh), 0, nil, []string{"dispatch m1.c1", "dispatch m1.c2", "dispatch m1.c3"}},
		{"parallelism 1 starts the first", phases(LocalFresh, LocalFresh, LocalFresh), 1, nil, []string{"dispatch m1.c1"}},
		{"parallelism 1 waits for the running call", phases(LocalRunning, LocalFresh, LocalFresh), 1, nil, []string{"wait"}},
		{"parallelism 1 starts the next once one answered", phases(LocalDone, LocalFresh, LocalFresh), 1, nil, []string{"record_result m1.c1", "dispatch m1.c2"}},
		{"parallelism 2 starts two", phases(LocalFresh, LocalFresh, LocalFresh), 2, nil, []string{"dispatch m1.c1", "dispatch m1.c2"}},
		{"parallelism 2 with one running starts one", phases(LocalRunning, LocalFresh, LocalFresh), 2, nil, []string{"dispatch m1.c2"}},
		{"a sequential call waits for the calls before it", phases(LocalFresh, LocalFresh, LocalFresh), 0, seq("charge"), []string{"dispatch m1.c1"}},
		{"a sequential call starts alone", phases(LocalDone, LocalFresh, LocalFresh), 0, seq("charge"), []string{"record_result m1.c1", "dispatch m1.c2"}},
		{"nothing starts while a sequential call runs", phases(LocalDone, LocalRunning, LocalFresh), 0, seq("charge"), []string{"record_result m1.c1"}},
		{"a sequential first call runs alone", phases(LocalFresh, LocalFresh, LocalFresh), 0, seq("lookup"), []string{"dispatch m1.c1"}},
		{"a sequential last call waits for every call before it", phases(LocalRunning, LocalDone, LocalFresh), 0, seq("email"), []string{"record_result m1.c2"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			acts, err := Plan(s, Exec{Local: c.local, Parallelism: c.parallelism, Tools: c.tools, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, a := range acts {
				got = append(got, strings.TrimSpace(a.Kind.String()+" "+a.Step))
			}
			if !slices.Equal(got, c.want) {
				t.Fatalf("plan %v, want %v", got, c.want)
			}
		})
	}
}

// Under push a batch fits when its gated dispatch does, each call
// taking its timeout: lookup 1 s, charge 3 s, email 2 s.
func TestPushBatchTime(t *testing.T) {
	in := []IntentSpec{{Name: "lookup"}, {Name: "charge"}, {Name: "email"}}
	for _, c := range []struct {
		name        string
		parallelism int
		seq         []string
		want        time.Duration
	}{
		{"no bound: the longest", 0, nil, 3 * time.Second},
		{"parallelism 1: the sum", 1, nil, 6 * time.Second},
		{"parallelism 2: email waits for lookup", 2, nil, 3 * time.Second},
		{"sequential email: after both", 0, []string{"email"}, 5 * time.Second},
		{"sequential lookup: then the others together", 0, []string{"lookup"}, 4 * time.Second},
	} {
		b := push(time.Hour)
		b.Parallelism, b.Sequential = c.parallelism, map[string]bool{}
		for _, n := range c.seq {
			b.Sequential[n] = true
		}
		if got := b.BatchTime(in); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// At the continuation point the turn's guards are judged from its
// records in core's order — usage limit, loop detector, model-step budget
// — and the first breach ends the turn with core's token and text.
func TestPlanTurnGuards(t *testing.T) {
	// Two settled model steps, each calling lookup with the same
	// arguments and using 10 input / 5 output tokens.
	b := (&jb{}).turn()
	for _, m := range []string{"m1", "m2"} {
		resp := CallTools(Call{ID: "c1", Name: "lookup", Args: json.RawMessage(`{"q":1}`)})
		resp.Usage = core.Usage{InputTokens: 10, OutputTokens: 5}
		b = b.model(m, resp).intent(m, "c1", "lookup", journal.ClassSafe, 1).result(m+".c1", 1, "ok")
	}
	s := b.fold(t)
	stamp := journal.Stamp{LoopProto: LoopProto}
	for _, c := range []struct {
		name   string
		exec   Exec
		reason string
		text   string
	}{
		{"under every guard", Exec{UsageLimit: core.Usage{InputTokens: 20, OutputTokens: 10}, DetectLoops: 3, MaxSteps: 3}, "", ""},
		{"input over", Exec{UsageLimit: core.Usage{InputTokens: 19}, DetectLoops: 2, MaxSteps: 2}, EndUsageLimit,
			core.ErrUsageLimit.Error() + " (input 20/19, output 10/0)"},
		{"output over", Exec{UsageLimit: core.Usage{OutputTokens: 9}}, EndUsageLimit, core.ErrUsageLimit.Error() + " (input 20/0, output 10/9)"},
		{"loop before budget", Exec{DetectLoops: 2, MaxSteps: 2}, EndLoopDetected, core.ErrLoopDetected.Error() + ": 2 identical steps in a row"},
		{"budget", Exec{DetectLoops: 3, MaxSteps: 2}, EndMaxSteps, core.ErrMaxSteps.Error()},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.exec.Stamp = stamp
			acts, err := Plan(s, c.exec, nil, pt0)
			if err != nil {
				t.Fatal(err)
			}
			if c.reason == "" {
				if got := kinds(acts); !slices.Equal(got, []string{"call_model"}) {
					t.Fatalf("plan %v, want call_model", got)
				}
				return
			}
			if len(acts) != 1 || acts[0].Kind != ActEndTurn || acts[0].Status != c.reason || string(acts[0].Payload) != `{"error":"`+c.text+`"}` {
				t.Fatalf("plan %+v, want end %s %q", acts, c.reason, c.text)
			}
		})
	}
	// Other arguments are another call: no loop.
	resp := CallTools(Call{ID: "c1", Name: "lookup", Args: json.RawMessage(`{"q":2}`)})
	s = b.model("m3", resp).intent("m3", "c1", "lookup", journal.ClassSafe, 1).result("m3.c1", 1, "ok").fold(t)
	if acts, err := Plan(s, Exec{DetectLoops: 2, Stamp: stamp}, nil, pt0); err != nil || !slices.Equal(kinds(acts), []string{"call_model"}) {
		t.Fatalf("plan %v %v, want call_model", kinds(acts), err)
	}
}

// The turn's MaxModelRetries is judged from its records as core's
// loop counts RETRY results per run — per tool, in step order, a success
// of the tool in the same step resetting it, any other error neither
// counting nor resetting — before the usage limit (core's guard order),
// the first tool by name named in core's words.
func TestPlanTurnRetries(t *testing.T) {
	const retry, plain = `{"error":"RETRY: again","retry":true}`, `{"error":"RETRY: again"}`
	type res struct{ name, status, payload string }
	build := func(steps ...[]res) *jb {
		b := (&jb{}).turn()
		for i, calls := range steps {
			m := "m" + strconv.Itoa(i+1)
			var cs []Call
			for j, c := range calls {
				cs = append(cs, Call{ID: "c" + strconv.Itoa(j+1), Name: c.name})
			}
			resp := CallTools(cs...)
			resp.Usage = core.Usage{InputTokens: 10}
			b = b.model(m, resp)
			for j, c := range calls {
				b = b.intent(m, cs[j].ID, c.name, journal.ClassSafe, 1).resultP(m+"."+cs[j].ID, 1, c.status, false, c.payload)
			}
		}
		return b
	}
	R := func(name string) res { return res{name, journal.ToolError, retry} }
	stamp := journal.Stamp{LoopProto: LoopProto}
	for _, c := range []struct {
		name string
		b    *jb
		exec Exec
		text string // "": the model is asked again
	}{
		{"three in a row, both tools; the first by name, before the usage limit",
			build([]res{R("zap"), R("fix")}, []res{R("zap"), R("fix")}, []res{R("zap"), R("fix")}),
			Exec{MaxModelRetries: 2, UsageLimit: core.Usage{InputTokens: 1}},
			core.ErrModelRetriesExceeded.Error() + `: tool "fix" retried 3 times, past MaxModelRetries(2)`},
		{"at the bound", build([]res{R("fix")}, []res{R("fix")}), Exec{MaxModelRetries: 2}, ""},
		{"off", build([]res{R("fix")}, []res{R("fix")}, []res{R("fix")}), Exec{}, ""},
		{"a success in the step resets, after the step's retries",
			build([]res{R("fix")}, []res{R("fix"), {"fix", journal.ToolOK, `"done"`}}, []res{R("fix")}),
			Exec{MaxModelRetries: 1}, ""},
		{"another error neither counts nor resets; RETRY text without the mark is another error",
			build([]res{R("fix")}, []res{{"fix", journal.ToolError, plain}}, []res{R("fix")}),
			Exec{MaxModelRetries: 1}, core.ErrModelRetriesExceeded.Error() + `: tool "fix" retried 2 times, past MaxModelRetries(1)`},
		{"another tool's success resets nothing",
			build([]res{R("fix")}, []res{R("fix"), {"lookup", journal.ToolOK, `"ok"`}}),
			Exec{MaxModelRetries: 1}, core.ErrModelRetriesExceeded.Error() + `: tool "fix" retried 2 times, past MaxModelRetries(1)`},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.exec.Stamp = stamp
			acts, err := Plan(c.b.fold(t), c.exec, nil, pt0)
			if err != nil {
				t.Fatal(err)
			}
			if c.text == "" {
				if got := kinds(acts); !slices.Equal(got, []string{"call_model"}) {
					t.Fatalf("plan %v, want call_model", got)
				}
				return
			}
			want, _ := json.Marshal(map[string]string{"error": c.text})
			if len(acts) != 1 || acts[0].Kind != ActEndTurn || acts[0].Status != EndModelRetries || string(acts[0].Payload) != string(want) {
				t.Fatalf("plan %+v, want end %s %s", acts, EndModelRetries, want)
			}
		})
	}
}

// Only a `tool` result carries the retry mark: a resolve_error
// decision whose payload holds "retry": true is the operator's result,
// not the tool asking the model to retry.
func TestResolveErrorIsNoRetry(t *testing.T) {
	s := parkedB().add(journal.KindDecision, "", "m1.c3", 0, journal.FlagCritical,
		journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeResolveError}, `{"error":"RETRY: by hand","retry":true}`).fold(t)
	res, ok := s.Steps["m1.c3"].Settled()
	if !ok || res.Status != journal.ToolError || res.Retry {
		t.Fatalf("settled %+v %v: want an error that is no retry", res, ok)
	}
	s = (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "fix"})).intent("m1", "c1", "fix", journal.ClassSafe, 1).
		resultP("m1.c1", 1, journal.ToolError, false, `{"error":"RETRY: again","retry":true}`).fold(t)
	if res, ok := s.Steps["m1.c1"].Settled(); !ok || !res.Retry {
		t.Fatalf("settled %+v %v: want a retry", res, ok)
	}
}

// Model intents in a row with no model result are restarts;
// past Exec.MaxRestarts the turn ends restart_limit before the model is
// asked again. A model result resets the count; 0 is no bound; a model
// intent of a newer version is skipped like any non-critical record a
// reader cannot read, and counts nothing.
func TestPlanRestartLimit(t *testing.T) {
	ask := func(b *jb, step string) *jb {
		return b.add(journal.KindModel, journal.PhaseIntent, step, 1, 0, struct{}{}, `{}`)
	}
	open := func(b *jb, n int) *jb {
		for i := range n {
			b = ask(b, "a"+strconv.Itoa(i))
		}
		return b
	}
	answered := func() *jb {
		b := ask(ask((&jb{}).turn(), "x0"), "m1").model("m1", CallTools(Call{ID: "c1", Name: "lookup"}))
		return b.intent("m1", "c1", "lookup", journal.ClassSafe, 1).result("m1.c1", 1, "ok")
	}
	newer := ask(open((&jb{}).turn(), 2), "a9")
	newer.recs[len(newer.recs)-1].V = 2
	stamp := journal.Stamp{LoopProto: LoopProto}
	for _, c := range []struct {
		name string
		b    *jb
		max  int
		text string // "": the model is asked
	}{
		{"none yet", (&jb{}).turn(), 1, ""},
		{"at the bound", open((&jb{}).turn(), 2), 2, ""},
		{"past the bound", open((&jb{}).turn(), 3), 2, "restart limit reached: 3 model calls in a row left no recorded answer, past MaxRestarts(2)"},
		{"no bound", open((&jb{}).turn(), 9), 0, ""},
		{"a model result resets", open(answered(), 1), 1, ""},
		{"counted after the result", open(answered(), 2), 1, "restart limit reached: 2 model calls in a row left no recorded answer, past MaxRestarts(1)"},
		{"a newer version counts nothing", newer, 2, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			acts, err := Plan(c.b.fold(t), Exec{Stamp: stamp, MaxRestarts: c.max}, nil, pt0)
			if err != nil {
				t.Fatal(err)
			}
			if c.text == "" {
				if got := kinds(acts); !slices.Equal(got, []string{"call_model"}) {
					t.Fatalf("plan %v, want call_model", got)
				}
				return
			}
			want, _ := json.Marshal(map[string]string{"error": c.text})
			if len(acts) != 1 || acts[0].Kind != ActEndTurn || acts[0].Status != EndRestartLimit || string(acts[0].Payload) != string(want) {
				t.Fatalf("plan %+v, want end %s %s", acts, EndRestartLimit, want)
			}
		})
	}
}

// A reader accepts head fields it does not know (ADR 0034's planned
// names among them): each head decodes leniently, so a field a later
// writer adds folds and plans as the record without it.
func TestUnknownHeadFieldsAreIgnored(t *testing.T) {
	withExtra := func(extra map[string]any) State {
		b := (&jb{}).turn()
		p, err := json.Marshal(CallTools(Call{ID: "c1", Name: "charge"}))
		if err != nil {
			t.Fatal(err)
		}
		model := map[string]any{"provider": "p"}
		intent := map[string]any{"key": "k1:m1.c1", "key_scheme": "k1", "class": journal.ClassKeyed, "holder": "a1-m1.c1"}
		for k, v := range extra {
			model[k], intent[k] = v, v
		}
		b.add(journal.KindModel, journal.PhaseResult, "m1", 1, journal.FlagCritical, model, string(p))
		b.add(journal.KindTool, journal.PhaseIntent, "m1.c1", 1, journal.FlagCritical, intent, `{"model":"m1","call":"c1","name":"charge"}`)
		return b.started("m1.c1", 1).fold(t)
	}
	plain := withExtra(nil)
	future := withExtra(map[string]any{"agent": "planner", "prefix": "h1:ab", "provider_ref": map[string]any{"response_id": "r"},
		"ext_refs": []any{map[string]any{"kind": "container"}}, "key_window_ms": 60_000})
	want, err := Plan(plain, Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	got, err := Plan(future, Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(kinds(got), kinds(want)) || len(got) == 0 {
		t.Fatalf("plan with unknown head fields %v, without %v", kinds(got), kinds(want))
	}
	if !reflect.DeepEqual(future.Steps["m1.c1"].Current().Head, plain.Steps["m1.c1"].Current().Head) {
		t.Fatalf("intent head %+v, want %+v", future.Steps["m1.c1"].Current().Head, plain.Steps["m1.c1"].Current().Head)
	}
}

// Every attempt's result that records what its child runs spent counts in
// the turn's usage, a late one included, and in the usage limit.
func TestTurnUsageCountsEveryAttempt(t *testing.T) {
	b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "ask"})).intent("m1", "c1", "ask", journal.ClassSafe, 1)
	spent := func(attempt uint32, late bool, out int64) {
		b.add(journal.KindTool, journal.PhaseResult, "m1.c1", attempt, journal.FlagCritical,
			journal.ToolResultHead{Status: journal.ToolOK, Late: late, Usage: &journal.Usage{OutputTokens: out}}, `"x"`)
	}
	b.intent("m1", "c1", "ask", journal.ClassSafe, 2)
	spent(1, true, 30)
	spent(2, false, 40)
	s := b.fold(t)
	if u := TurnUsage(&s, s.Turn()); u != (core.Usage{OutputTokens: 70}) {
		t.Fatalf("turn usage %+v, want 70 output tokens", u)
	}
	if steps := StepRecords(&s, s.Turn()); steps[0].SubagentUsage["c1"].OutputTokens != 70 || steps[0].Usage != (core.Usage{}) {
		t.Fatalf("steps %+v", steps)
	}
	acts, err := Plan(s, Exec{Stamp: journal.Stamp{LoopProto: LoopProto}, UsageLimit: core.Usage{OutputTokens: 69}}, nil, pt0)
	if err != nil || len(acts) != 1 || acts[0].Kind != ActEndTurn || acts[0].Status != EndUsageLimit {
		t.Fatalf("plan %+v, %v; want the turn ended usage_limit", acts, err)
	}
}
