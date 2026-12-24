package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// newLife is w for the session deleted and created again under its id: its
// key_ref names another secret.
func newLife(w Worker) Worker {
	w.Keyring = map[string][]byte{}
	for ref := range originRing {
		w.Keyring[ref] = bytes.Repeat([]byte{7}, 32)
	}
	return w
}

// A session is deleted and created again under the same id, and asks for
// the same call. Whoever can write the store kept the signed approval of
// the first life and gives the new wait everything that signature names:
// the step, the wait id, and the commitment too, with a header that calls
// the session a fork. The signature is of another life: the call does not
// run.
func TestSignedApprovalOfADeletedSession(t *testing.T) {
	keyed := Tool{Class: journal.ClassKeyed, Approval: true}
	for _, tc := range []struct {
		name       string
		commitment bool
		fork       bool
	}{{"its wait id", false, false}, {"its commitment", true, false}, {"its commitment, in a fork", true, true}, {"its wait id, in a fork", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			first := newMoneyEnv(t, nil, keyed, money("c1", "refund", "100"))
			first.wake(first.signedWorker(nil))
			was := first.waitOf("refund")
			first.decideAs("d1", "dk1", DecisionFor(was, OutcomeApprove))
			first.wake(first.signedWorker(nil))
			var kept journal.Record
			for _, r := range first.read() {
				if r.Kind == journal.KindDecision {
					kept = r.Record
				}
			}
			if len(first.ran) != 1 || kept.ID == "" {
				t.Fatalf("the first life ran %v on decision %q", first.ran, kept.ID)
			}

			m := newMoneyEnv(t, nil, keyed, money("c1", "refund", "100"))
			m.wake(newLife(m.signedWorker(nil)))
			now := m.waitOf("refund")
			// The new session itself commits to the first life's request.
			call, err := journal.Marshal(map[string]any{"model": was.Model, "call": "c1", "name": "refund", "args": was.Args})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := (Inbox{Store: m.env.store}).Custom(ctx, m.k, user, "x", "note", call); err != nil {
				t.Fatal(err)
			}
			m.clk.Add(ttl)
			m.wake(newLife(m.signedWorker(nil)))
			m.rewrite(func(h *journal.Header, rs []journal.Record) []journal.Record {
				note := rs[at(rs, journal.KindCustom, "")[0]]
				rs = slices.DeleteFunc(rs, func(r journal.Record) bool { return r.Kind == journal.KindCustom })
				for i := range rs {
					r := &rs[i]
					r.ID = strings.ReplaceAll(r.ID, now.Model, was.Model)
					r.Step = strings.ReplaceAll(r.Step, now.Model, was.Model)
					r.Head = bytes.ReplaceAll(r.Head, []byte(now.Model), []byte(was.Model))
				}
				i := at(rs, journal.KindWait, "")[0]
				w := &rs[i]
				w.Payload, w.Commit = note.Payload, note.Commit
				setHead(t, w, "wait_id", was.Head.WaitID)
				if tc.commitment {
					setHead(t, w, "commitment", was.Head.Commitment)
				}
				if tc.fork {
					h.ForkOf = &journal.ForkRef{Session: "other", Seq: uint64(i + 1), ID: w.ID, Hash: "h1:" + strings.Repeat("0", 64)}
				}
				d, last := kept, rs[len(rs)-1]
				d.Phase, d.Flags, d.End, d.Epoch, d.At = journal.PhaseApproved, journal.FlagCritical, true, last.Epoch, last.At
				return append(rs, d)
			})
			for range 2 {
				if err := newLife(m.signedWorker(nil)).Wake(ctx, m.k); !errors.Is(err, ErrDamaged) {
					t.Errorf("the wake gives %v, want ErrDamaged", err)
				}
				m.clk.Add(ttl)
			}
			if len(m.ran) != 0 {
				t.Errorf("ran %v on the signature of the deleted session", m.ran)
			}
		})
	}
}

// The signed "always" of a session decides after an import of it, which
// keeps its secret, and not in a session created again under its id. There
// the person is asked, and can answer.
func TestSignedAlwaysOfADeletedSession(t *testing.T) {
	for _, again := range []bool{false, true} {
		m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed, Approval: true, Always: true}, money("c1", "refund", "100"))
		m.wake(m.signedWorker(nil))
		d := DecisionFor(m.waitOf("refund"), OutcomeApprove)
		d.Always = true
		m.decideAs("d1", "dk1", d)
		m.wake(m.signedWorker(nil))
		m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record { return rs })
		m.ran = nil
		m.offer("msg2", "again")
		w := m.signedWorker(nil)
		if again {
			w = newLife(w)
		}
		w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
			if len(toolResults(req.Transcript)) > 1 {
				return Say("done"), nil
			}
			return CallTools(money("c9", "refund", "100")), nil
		})
		m.wake(w)
		if want := map[bool]int{false: 1, true: 0}[again]; len(m.ran) != want {
			t.Errorf("created again %v: ran %v, want %d calls", again, m.ran, want)
		}
		if !again {
			continue
		}
		s := m.fold()
		for _, ts := range s.Steps {
			if ts.Open() {
				m.decideAs("d2", "dk1", DecisionFor(ts.Wait, OutcomeApprove))
			}
		}
		m.wake(w)
		if len(m.ran) != 1 || !m.turn().Ended {
			t.Errorf("answered in the new session: ran %v, ended %v", m.ran, m.turn().Ended)
		}
	}
}

// An import of a session, under its own id and secret, takes the decisions
// signed for it before: one that waits in the inbox, one counted toward a
// quorum, and one recorded when the wake was cut off before the call.
func TestImportKeepsItsSignedApprovals(t *testing.T) {
	same := func(_ *journal.Header, rs []journal.Record) []journal.Record { return rs }
	one := Tool{Class: journal.ClassKeyed, Approval: true}
	two := one
	two.Quorum = 2
	for _, tc := range []struct {
		name string
		tool Tool
		do   func(m *moneyEnv, sign func(key, by string))
	}{
		{"offered", one, func(m *moneyEnv, sign func(string, string)) { sign("d1", "dk1"); m.rewrite(same) }},
		{"counted", two, func(m *moneyEnv, sign func(string, string)) {
			sign("d1", "dk1")
			m.wake(m.signedWorker(nil))
			m.rewrite(same)
			sign("d2", "dk2")
		}},
		{"cut off", one, func(m *moneyEnv, sign func(string, string)) { sign("d1", "dk1"); m.killed(); m.rewrite(same) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMoneyEnv(t, nil, tc.tool, money("c1", "refund", "100"))
			m.wake(m.signedWorker(nil))
			w := m.waitOf("refund")
			tc.do(m, func(key, by string) { m.decideAs(key, by, DecisionFor(w, OutcomeApprove)) })
			m.wake(m.signedWorker(nil))
			if len(m.ran) != 1 || !m.turn().Ended {
				t.Errorf("ran %v, ended %v; want the approved call run once", m.ran, m.turn().Ended)
			}
		})
	}
}

// The approval a fork copies is asked again under the fork's own secret,
// also in a fork of the fork and after an edit: a decision made for the
// origin's does not fit it, one made for its own runs the call.
func TestForkAsksItsApprovalsAgain(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			w0 := parkQ(t, e, e.workerQ(2, nil))
			d := DecisionFor(w0, OutcomeEdit)
			d.Args = json.RawMessage(`{"body":"edited","to":"a@example.com"}`)
			e.decideAs("d0", "dk1", d)
			e.wake(e.workerQ(2, nil))
			wait := func(k journal.SessionKey) *Wait { return stepByName(t, e.foldOf(k), ToolEmail).Wait }
			w1 := wait(e.k)
			if w1.Head.Rev != 1 {
				t.Fatalf("the edited call waits at rev %d", w1.Head.Rev)
			}
			f1 := e.fork(uint64(len(e.read())), "f1")
			h, err := Fork(ctx, e.store, f1, uint64(len(e.readOf(f1))), ForkSpec{ID: "f2", KeyRef: "key3", Salt: bytes.Repeat([]byte{3}, 32), Keyring: originRing, Clock: e.clk})
			if err != nil {
				t.Fatal(err)
			}
			f2 := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
			w2, w3 := wait(f1), wait(f2)
			if w1.Head.Commitment == w2.Head.Commitment || w2.Head.Commitment == w3.Head.Commitment || w1.Head.Commitment == w3.Head.Commitment {
				t.Fatalf("commitments %q, %q, %q: want one for each session", w1.Head.Commitment, w2.Head.Commitment, w3.Head.Commitment)
			}
			in, ran := Inbox{Store: e.store}, e.emailRan()
			for i, f := range []journal.SessionKey{f1, f2} {
				if _, err := in.Decide(ctx, f, user, "old", DecisionFor(w1, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey}); !errors.Is(err, ErrArgsChanged) {
					t.Errorf("%s: the origin's approval gives %v, want ErrArgsChanged", f.ID, err)
				}
				for key, sk := range map[string]SigningKey{"n1": {ID: "dk1", Key: decKey}, "n2": {ID: "dk2", Key: dk2}} {
					if _, err := in.Decide(ctx, f, user, key, DecisionFor(wait(f), OutcomeApprove), sk); err != nil {
						t.Fatal(err)
					}
				}
				wk := forkWorker(e.workerQ(2, nil))
				wk.Keyring["key3"] = bytes.Repeat([]byte{3}, 32)
				if err := wk.Wake(ctx, f); err != nil {
					t.Fatal(err)
				}
				if got := e.emailRan() - ran; got != i+1 {
					t.Errorf("%s: %d emails sent, want %d", f.ID, got, i+1)
				}
			}
		})
	}
}

// An unsigned session: a call waits for one approver and the tool asks for
// two since. An unsigned approve or edit cannot bring them: it is kept with
// the reason, the approval stays open, and a deny or a cancel ends it.
func TestQuorumRaisedInAnUnsignedSession(t *testing.T) {
	for _, first := range []string{OutcomeApprove, OutcomeEdit} {
		for _, then := range []string{OutcomeDeny, "cancel"} {
			t.Run(first+", "+then, func(t *testing.T) {
				m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed, Approval: true}, money("c1", "refund", "100"))
				m.wake(m.worker(nil))
				for i := range m.tools {
					m.tools[i].Quorum = 2
				}
				answer := func(key, outcome string) {
					d := DecisionFor(m.waitOf("refund"), outcome)
					if outcome == OutcomeEdit {
						d.Args = json.RawMessage(`{"amount":50}`)
					}
					if _, err := (Inbox{Store: m.env.store}).Decide(ctx, m.k, user, key, d, SigningKey{}); err != nil {
						t.Fatal(err)
					}
				}
				answer("d1", first)
				m.wake(m.worker(nil))
				s := m.fold()
				v := View{Header: m.headerOf(m.k), Records: m.read(), State: &s}
				i := slices.IndexFunc(v.Records, func(r journal.StoredRecord) bool { return r.Kind == journal.KindDecision })
				if _, applied, why, ok := JudgeAnswer(&v, v.Records[i], v.Records[i].At, nil); !ok || applied || why != RefusedQuorum {
					t.Errorf("the answer reads applied %v, %q, %v; want refused for the quorum", applied, why, ok)
				}
				if m.turn().Ended || len(m.ran) != 0 {
					t.Fatalf("ended %v, ran %v; want the call waiting", m.turn().Ended, m.ran)
				}
				if then == "cancel" {
					m.cancel("stop")
				} else {
					answer("d2", then)
				}
				m.wake(m.worker(nil))
				if !m.turn().Ended || len(m.ran) != 0 {
					t.Errorf("after the %s: ended %v, ran %v", then, m.turn().Ended, m.ran)
				}
			})
		}
	}
}

// A decision kept as evidence may name a request the session never made:
// a fork copies it as it is.
func TestForkCopiesADecisionOfNoWait(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			w := parkQ(t, e, e.workerQ(2, nil))
			head, err := journal.CanonicalHead(journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: "m1:" + strings.Repeat("0", 64), Outcome: OutcomeApprove})
			if err != nil {
				t.Fatal(err)
			}
			e.offerRaw(journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:raw", From: "user", Target: w.Head.Step, Head: head})
			e.wake(e.workerQ(2, nil))
			kept := func(rs []journal.StoredRecord) string {
				for _, r := range rs {
					if r.Kind == journal.KindDecision {
						return string(r.Head)
					}
				}
				return ""
			}
			was := kept(e.read())
			if was == "" {
				t.Fatal("the decision was not kept")
			}
			if got := kept(e.readOf(e.fork(uint64(len(e.read())), "f1"))); got != was {
				t.Errorf("the fork holds %s, want %s", got, was)
			}
		})
	}
}
