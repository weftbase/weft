package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// dk2 is a second approver's decision key.
var dk2 = []byte("decision-test-key-2")

// argLog records the arguments every email call ran with.
type argLog struct {
	mu   sync.Mutex
	args []string
}

func (l *argLog) ran() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.args...)
}

// setQuorum gives every tool of w the quorum (Tool.Quorum).
func setQuorum(w *Worker, quorum uint32) {
	for i := range w.Tools {
		w.Tools[i].Quorum = quorum
	}
}

// workerQ is a scenario B worker whose tools need quorum approvals, with
// two approvers' keys; log, when set, records the email call's
// arguments.
func (e *env) workerQ(quorum uint32, log *argLog) Worker {
	w := e.workerB(nil)
	setQuorum(&w, quorum)
	w.DecisionKeys["dk2"] = dk2
	if log != nil {
		for i := range w.Tools {
			if w.Tools[i].Name != ToolEmail {
				continue
			}
			run := w.Tools[i].Run
			w.Tools[i].Run = func(c2 context.Context, c ToolCall) (json.RawMessage, error) {
				log.mu.Lock()
				log.args = append(log.args, string(c.Args))
				log.mu.Unlock()
				return run(c2, c)
			}
		}
	}
	return w
}

// decideAs offers d signed with the named approver's key.
func (e *env) decideAs(key, approver string, d Decision) {
	e.t.Helper()
	sk := SigningKey{ID: "dk1", Key: decKey}
	if approver == "dk2" {
		sk = SigningKey{ID: "dk2", Key: dk2}
	}
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, key, d, sk); err != nil {
		e.t.Fatal(err)
	}
}

// parkQ runs scenario B's first wake under w and returns email's wait.
func parkQ(t *testing.T, e *env, w Worker) *Wait {
	t.Helper()
	e.offer("msg1", "refund order 7")
	e.wake(w)
	email := stepByName(t, e.fold(), ToolEmail)
	if !email.Open() {
		t.Fatalf("email not parked: %+v", email)
	}
	return email.Wait
}

// TestDecisionOutcomes: each outcome a decision can carry, on a parked
// call. approve runs it; deny writes a `denied` result; edit closes the
// wait and opens a new one at rev+1 over the corrected arguments, which
// the edit approves (quorum 1), so the call runs on them under a new key
// and the transcript says so; resolve and resolve_error settle it with
// the decision's payload verbatim, no intent and no tool result.
func TestDecisionOutcomes(t *testing.T) {
	edited := `{"to":"b@example.com"}`
	result := `{"sent":"by hand"}`
	for _, c := range []struct {
		outcome string
		args    string
		result  string
		shape   []string
		ran     []string
		status  string
		payload string // "" : not checked
	}{
		{outcome: OutcomeApprove, shape: []string{"decision/", "tool/intent", "started/", "tool/result", "model/intent", "model/result", "turn/end"},
			ran: []string{`{"to":"a@example.com"}`}, status: journal.ToolOK, payload: `{"sent":true}`},
		{outcome: OutcomeDeny, shape: []string{"decision/", "tool/result", "model/intent", "model/result", "turn/end"},
			status: journal.ToolDenied},
		{outcome: OutcomeEdit, args: edited, shape: []string{"decision/", "wait/", "tool/intent", "started/", "tool/result", "model/intent", "model/result", "turn/end"},
			ran: []string{edited}, status: journal.ToolOK, payload: `{"sent":true}`},
		{outcome: OutcomeResolve, result: result, shape: []string{"decision/", "model/intent", "model/result", "turn/end"},
			status: journal.ToolOK, payload: result},
		{outcome: OutcomeResolveError, result: result, shape: []string{"decision/", "model/intent", "model/result", "turn/end"},
			status: journal.ToolError, payload: result},
	} {
		t.Run(c.outcome, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			w := parkQ(t, e, e.workerQ(0, log))
			before := len(e.read())
			d := DecisionFor(w, c.outcome)
			d.Args, d.Result = json.RawMessage(c.args), json.RawMessage(c.result)
			e.decideAs("d1", "dk1", d)
			e.wake(e.workerQ(0, log))
			rs := e.read()
			if got := shape(rs[before:]); strings.Join(got, " ") != strings.Join(c.shape, " ") {
				t.Fatalf("journal %v, want %v", got, c.shape)
			}
			if got := log.ran(); strings.Join(got, "|") != strings.Join(c.ran, "|") {
				t.Fatalf("email ran with %v, want %v", got, c.ran)
			}
			dec := rs[before]
			critical := dec.Flags&journal.FlagCritical != 0
			if wantCritical := c.outcome != OutcomeApprove && c.outcome != OutcomeDeny; critical != wantCritical {
				t.Fatalf("decision critical %v, want %v", critical, wantCritical)
			}
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			res, ok := email.Settled()
			if !ok || res.Status != c.status || (c.payload != "" && string(res.Payload) != c.payload) {
				t.Fatalf("settled %v %+v (payload %s), want %s %s", ok, res, res.Payload, c.status, c.payload)
			}
			if !s.Turn().Ended {
				t.Fatalf("turn not ended: %+v", s.Turn())
			}
			var tool core.ToolResultPart
			for _, r := range toolResults(Transcript(s)) {
				if r.Name == ToolEmail {
					tool = r
				}
			}
			shownEdited := strings.HasPrefix(tool.Content, "EDITED: the call ran with the arguments "+c.args+"\n")
			if tool.IsError != (c.status != journal.ToolOK) || shownEdited != (c.args != "") {
				t.Fatalf("transcript tool result %+v, want status %s edited %s", tool, c.status, c.args)
			}
			if c.outcome == OutcomeEdit {
				checkEdit(t, e, rs[before:], w, edited)
			}
			e.wellFormed()
		})
	}
}

// checkEdit checks an edit's append: the decision holds the corrected
// arguments; the new wait is for the same step at rev+1 with a new wait
// id and a commitment over them; the intent at rev+1 names the edit in
// authz and mints a key other than rev 0's.
func checkEdit(t *testing.T, e *env, rs []journal.StoredRecord, old *Wait, edited string) {
	t.Helper()
	dec, wr, in := rs[0], rs[1], rs[2]
	if string(dec.Payload.Inline) != edited || decisionHead(t, dec).Outcome != OutcomeEdit {
		t.Fatalf("edit decision %+v payload %s", decisionHead(t, dec), dec.Payload.Inline)
	}
	var wh journal.WaitHead
	if err := DecodeHead(wr.Head, &wh); err != nil {
		t.Fatal(err)
	}
	cm, _ := journal.Commit(salt, json.RawMessage(edited))
	if wr.Step != old.Head.Step || wr.Rev != 1 || wh.Rev != 1 || wh.WaitID == old.Head.WaitID || wh.Commitment != cm ||
		wh.Source != journal.ParkApproval || wr.Seq != dec.Seq+1 {
		t.Fatalf("new wait %+v head %+v", wr.Record, wh)
	}
	var ih journal.ToolIntentHead
	if err := DecodeHead(in.Head, &ih); err != nil {
		t.Fatal(err)
	}
	old0, _ := journal.MintKey(salt, old.Head.Step, 0)
	if in.Rev != 1 || len(ih.Authz) != 1 || ih.Authz[0].Seq != dec.Seq || ih.Key == old0 {
		t.Fatalf("intent rev %d head %+v", in.Rev, ih)
	}
}

// TestDecisionPayloadRequired: an edit with no arguments, or a resolve
// with no result, is refused at the Inbox (nothing is offered).
func TestDecisionPayloadRequired(t *testing.T) {
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(0, nil))
	in := Inbox{Store: e.store}
	for _, d := range []Decision{
		DecisionFor(w, OutcomeEdit),
		DecisionFor(w, OutcomeResolve),
		DecisionFor(w, OutcomeResolveError),
		func() Decision { d := DecisionFor(w, OutcomeEdit); d.Args = json.RawMessage(`{"to":`); return d }(),
		func() Decision { d := DecisionFor(w, OutcomeApprove); d.Result = json.RawMessage(`{}`); return d }(),
	} {
		if _, err := in.Decide(ctx, e.k, user, "k-"+d.Outcome, d, SigningKey{ID: "dk1", Key: decKey}); !errors.Is(err, ErrInboxInput) {
			t.Fatalf("%s args %s result %s: %v, want ErrInboxInput", d.Outcome, d.Args, d.Result, err)
		}
	}
}

// TestQuorum: a wait with quorum 2 resolves on the second approval from
// another approver; a repeat by the same approver does not count; the
// intent names both approvals. One deny decides at once, whatever was
// approved before.
func TestQuorum(t *testing.T) {
	t.Run("approve", func(t *testing.T) {
		e := newEnv(t)
		log := &argLog{}
		w := parkQ(t, e, e.workerQ(2, log))
		if w.Head.Quorum != 2 || w.Head.Source != journal.ParkApproval {
			t.Fatalf("wait head %+v", w.Head)
		}
		e.decideAs("a1", "dk1", DecisionFor(w, OutcomeApprove))
		e.decideAs("a1-again", "dk1", DecisionFor(w, OutcomeApprove))
		e.wake(e.workerQ(2, log))
		email := stepByName(t, e.fold(), ToolEmail)
		if !email.Open() || len(email.Approvals) != 1 || email.Approvals[0].Approver != "key:dk1" || len(log.ran()) != 0 {
			t.Fatalf("after one approver: %+v ran %v", email, log.ran())
		}
		decs := recsOf(e.read(), journal.KindDecision)
		if len(decs) != 2 || decs[0].Flags&journal.FlagCritical == 0 || decs[1].Flags&journal.FlagCritical != 0 {
			t.Fatalf("decisions %+v: want the first counted (critical), the repeat evidence", decs)
		}
		if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(et0.Add(deadline)) {
			t.Fatalf("not parked: %+v", st)
		}
		e.decideAs("a2", "dk2", DecisionFor(w, OutcomeApprove))
		e.wake(e.workerQ(2, log))
		s := e.fold()
		email = stepByName(t, s, ToolEmail)
		if len(log.ran()) != 1 || len(email.Intents) != 1 || !s.Turn().Ended {
			t.Fatalf("after two approvers: %+v ran %v", email, log.ran())
		}
		decs = recsOf(e.read(), journal.KindDecision)
		authz := email.Intents[0].Head.Authz
		if len(authz) != 2 || authz[0].Seq != decs[0].Seq || authz[1].Seq != decs[2].Seq {
			t.Fatalf("authz %+v, want the two approvals %d and %d", authz, decs[0].Seq, decs[2].Seq)
		}
		e.wellFormed()
	})
	t.Run("deny", func(t *testing.T) {
		e := newEnv(t)
		w := parkQ(t, e, e.workerQ(2, nil))
		e.decideAs("a1", "dk1", DecisionFor(w, OutcomeApprove))
		e.decideAs("n2", "dk2", DecisionFor(w, OutcomeDeny))
		e.wake(e.workerQ(2, nil))
		if r, ok := stepByName(t, e.fold(), ToolEmail).Settled(); !ok || r.Status != journal.ToolDenied {
			t.Fatalf("deny did not decide: %+v", r)
		}
		e.wellFormed()
	})
	t.Run("edit", func(t *testing.T) {
		// The editor counts as one approver of the revision; approvals of
		// the old arguments never count.
		e := newEnv(t)
		log := &argLog{}
		w := parkQ(t, e, e.workerQ(2, log))
		e.decideAs("a2", "dk2", DecisionFor(w, OutcomeApprove))
		e.wake(e.workerQ(2, log))
		d := DecisionFor(w, OutcomeEdit)
		d.Args = json.RawMessage(`{"to":"c@example.com"}`)
		e.decideAs("e1", "dk1", d)
		e.wake(e.workerQ(2, log))
		email := stepByName(t, e.fold(), ToolEmail)
		rev := email.Wait
		if !email.Open() || rev.Head.Rev != 1 || rev.Head.Quorum != 2 || len(email.Approvals) != 1 ||
			email.Approvals[0].Approver != "key:dk1" || len(log.ran()) != 0 {
			t.Fatalf("after the edit: %+v approvals %+v ran %v", rev.Head, email.Approvals, log.ran())
		}
		e.decideAs("a1-rev", "dk1", DecisionFor(rev, OutcomeApprove)) // the editor again: evidence
		e.wake(e.workerQ(2, log))
		if !stepByName(t, e.fold(), ToolEmail).Open() {
			t.Fatal("the editor's second approval counted")
		}
		e.decideAs("a2-rev", "dk2", DecisionFor(rev, OutcomeApprove))
		e.wake(e.workerQ(2, log))
		if got := log.ran(); len(got) != 1 || got[0] != `{"to":"c@example.com"}` {
			t.Fatalf("email ran with %v", got)
		}
		e.wellFormed()
	})
}

// TestRequestExpiry: Worker.RequestExpiry is the wait's deadline
// (thread's RequestExpiry); a decision offered past it is evidence and the
// wait expires.
func TestRequestExpiry(t *testing.T) {
	e := newEnv(t)
	w := e.workerQ(0, nil)
	w.RequestExpiry = 30 * time.Minute
	wt := parkQ(t, e, w)
	if wt.Head.DeadlineMs != (30 * time.Minute).Milliseconds() {
		t.Fatalf("deadline_ms %d", wt.Head.DeadlineMs)
	}
	e.clk.Add(30 * time.Minute)
	e.decideAs("late", "dk1", DecisionFor(wt, OutcomeApprove))
	w = e.workerQ(0, nil)
	w.RequestExpiry = 30 * time.Minute
	e.wake(w)
	email := stepByName(t, e.fold(), ToolEmail)
	if r, ok := email.Settled(); !ok || r.Status != journal.ToolDenied || len(email.Intents) != 0 {
		t.Fatalf("expired wait %+v %+v", email, r)
	}
	e.wellFormed()
}

// TestAudit: the approval trail is read from the records: each wait (the
// park, its source and quorum) and each decision in seq order, with its
// approver and whether it changed the call.
func TestAudit(t *testing.T) {
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(2, nil))
	e.decideAs("a1", "dk1", DecisionFor(w, OutcomeApprove))
	e.decideAs("a1-again", "dk1", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, nil))
	d := DecisionFor(w, OutcomeEdit)
	d.Args = json.RawMessage(`{"to":"c@example.com"}`)
	e.decideAs("e2", "dk2", d)
	e.wake(e.workerQ(2, nil))
	rev := stepByName(t, e.fold(), ToolEmail).Wait
	e.decideAs("n1", "dk1", DecisionFor(rev, OutcomeDeny))
	e.wake(e.workerQ(2, nil))
	got, err := Audit(e.k.ID, 0, e.read())
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		kind, outcome, approver, source string
		rev                             uint32
		applied                         bool
	}
	want := []row{
		{kind: journal.KindWait, source: journal.ParkApproval},
		{kind: journal.KindDecision, outcome: OutcomeApprove, approver: "dk1", applied: true},
		{kind: journal.KindDecision, outcome: OutcomeApprove, approver: "dk1"},
		{kind: journal.KindDecision, outcome: OutcomeEdit, approver: "dk2", applied: true},
		{kind: journal.KindWait, source: journal.ParkApproval, rev: 1},
		{kind: journal.KindDecision, outcome: OutcomeDeny, approver: "dk1", rev: 1, applied: true},
	}
	if len(got) != len(want) {
		t.Fatalf("audit %+v, want %d rows", got, len(want))
	}
	for i, g := range got {
		r := row{kind: g.Kind, outcome: g.Outcome, approver: g.Approver, source: g.Source, rev: g.Rev, applied: g.Applied}
		if r != want[i] || g.Step != w.Head.Step || g.Seq == 0 || g.At.IsZero() || g.WaitID == "" {
			t.Errorf("row %d %+v, want %+v", i, g, want[i])
		}
		if g.Kind == journal.KindWait && g.Quorum != 2 {
			t.Errorf("row %d quorum %d", i, g.Quorum)
		}
	}
}

// TestFoldDecisionRules: a critical decision is applied on the fold, so
// one that names no open wait is damage, and one whose outcome this
// engine does not know is unsupported (J8).
func TestFoldDecisionRules(t *testing.T) {
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(0, nil))
	rs := e.read()
	dec := func(h journal.DecisionHead, payload string) journal.StoredRecord {
		return journal.StoredRecord{Record: e.rec(journal.KindDecision, "", w.Head.Step, 0, h, payload)}
	}
	for _, c := range []struct {
		name string
		r    journal.StoredRecord
		want error
	}{
		{"unknown outcome", dec(journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: "escalate"}, `{}`), ErrUnsupported},
		{"other wait", dec(journal.DecisionHead{WaitID: "wother", Commitment: w.Head.Commitment, Outcome: OutcomeResolve}, `{}`), ErrDamaged},
		{"edit with no new wait", dec(journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeEdit}, `{}`), ErrDamaged},
	} {
		recs := append(append([]journal.StoredRecord(nil), rs...), c.r)
		recs[len(recs)-1].Seq = rs[len(rs)-1].Seq + 1
		if _, err := Fold("s1", recs); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
}

// TestPushEditDeferred: under push, an edit whose call does not fit the
// time left writes the edit and its new wait alone; the edit approves the
// new wait on the fold (quorum 1), and a later invocation writes the
// intent at rev+1 naming the edit, as a deferred approval's.
func TestPushEditDeferred(t *testing.T) {
	e := newEnv(t)
	edited := `{"to":"d@example.com"}`
	deferApproval(t, e, func(w *Wait) Decision {
		d := DecisionFor(w, OutcomeEdit)
		d.Args = json.RawMessage(edited)
		return d
	})
	email := stepByName(t, e.fold(), ToolEmail)
	if email.Wait.Head.Rev != 1 || email.Approved == 0 || len(email.Intents) != 0 {
		t.Fatalf("first invocation: email %+v wait %+v, want the edit's wait approved and no intent", email, email.Wait.Head)
	}
	e.wake(e.pushWorkerB())
	email = stepByName(t, e.fold(), ToolEmail)
	if len(email.Intents) != 1 || email.Intents[0].Rev != 1 || string(email.Intents[0].Args) != edited ||
		len(email.Intents[0].Head.Authz) != 1 || email.Intents[0].Head.Authz[0].Seq != email.Approved {
		t.Fatalf("intents %+v", email.Intents)
	}
	if r, ok := email.Settled(); !ok || r.Status != journal.ToolOK || sum(e.world.Snapshot().Never) != 1 {
		t.Fatalf("email %+v ran %d", r, sum(e.world.Snapshot().Never))
	}
	e.wellFormed()
}
