package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// captureStore keeps the row an Inbox call would offer instead of
// offering it: the signed row a forger could copy.
type captureStore struct {
	journal.Store
	msg journal.InboxMsg
}

func (c *captureStore) Offer(_ context.Context, _ journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	c.msg = m
	return journal.InboxRow{InboxMsg: m}, nil // as a store returns a new row
}

// signedRow is the row Decide builds for d, signed with dk1, not offered.
func (e *env) signedRow(key string, d Decision) journal.InboxMsg {
	e.t.Helper()
	cs := &captureStore{Store: e.store}
	if _, err := (Inbox{Store: cs}).Decide(ctx, e.k, user, key, d, SigningKey{ID: "dk1", Key: decKey}); err != nil {
		e.t.Fatal(err)
	}
	return cs.msg
}

// offerRaw offers m as is.
func (e *env) offerRaw(m journal.InboxMsg) {
	e.t.Helper()
	if _, err := e.store.Offer(ctx, e.k, m); err != nil {
		e.t.Fatal(err)
	}
}

// J14: the signature covers the decision payload. A validly signed
// edit or resolve head offered raw with another payload is evidence: the
// tool never runs on the forged arguments and the forged result is never
// recorded. The genuine row, offered after, applies.
func TestDecisionSignsPayload(t *testing.T) {
	for _, c := range []struct {
		outcome, genuine, forged string
	}{
		{OutcomeEdit, `{"to":"b@example.com"}`, `{"to":"attacker@evil"}`},
		{OutcomeResolve, `{"sent":"by hand"}`, `{"sent":"forged"}`},
		{OutcomeResolveError, `{"error":"by hand"}`, `{"error":"forged"}`},
	} {
		t.Run(c.outcome, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			w := parkQ(t, e, e.workerQ(0, log))
			d := DecisionFor(w, c.outcome)
			if c.outcome == OutcomeEdit {
				d.Args = json.RawMessage(c.genuine)
			} else {
				d.Result = json.RawMessage(c.genuine)
			}
			m := e.signedRow("d1", d)
			forged := m
			forged.DedupeKey, forged.Payload = "decision:forged", []byte(c.forged)
			e.offerRaw(forged)
			e.wake(e.workerQ(0, log))
			email := stepByName(t, e.fold(), ToolEmail)
			decs := recsOf(e.read(), journal.KindDecision)
			if !email.Open() || len(log.ran()) != 0 || len(decs) != 1 || decs[0].Flags&journal.FlagCritical != 0 {
				t.Fatalf("forged %s applied: open %v ran %v decisions %d", c.outcome, email.Open(), log.ran(), len(decs))
			}
			e.offerRaw(m)
			e.wake(e.workerQ(0, log))
			email = stepByName(t, e.fold(), ToolEmail)
			res, ok := email.Settled()
			if !ok {
				t.Fatalf("genuine %s did not settle: %+v", c.outcome, email)
			}
			switch c.outcome {
			case OutcomeEdit:
				if got := log.ran(); len(got) != 1 || got[0] != c.genuine {
					t.Fatalf("email ran with %v, want %s", got, c.genuine)
				}
			default:
				if string(res.Payload) != c.genuine || len(log.ran()) != 0 {
					t.Fatalf("settled %s ran %v, want %s", res.Payload, log.ran(), c.genuine)
				}
			}
			e.wellFormed()
		})
	}
}

// DecisionMAC binds the payload hash; VerifyDecision checks it
// against the payload it is given.
func TestVerifyDecisionPayload(t *testing.T) {
	e := newEnv(t)
	sd := SignedDecision{Namespace: e.k.Namespace, Session: e.k.ID, Step: "m1.c3", WaitID: "w1", Commitment: "m1:00",
		Outcome: OutcomeEdit, Payload: []byte(`{"to":"b@example.com"}`)}
	sd.Sig = &journal.Sig{Alg: SigAlgHMAC, KeyID: "dk1", Value: DecisionMAC(decKey, sd)}
	keys := Keyring{"dk1": decKey}
	if !VerifyDecision(keys, sd) {
		t.Fatal("genuine payload does not verify")
	}
	for _, q := range [][]byte{nil, []byte(`{"to":"attacker@evil"}`)} {
		forged := sd
		forged.Payload = q
		if VerifyDecision(keys, forged) {
			t.Fatalf("payload %q verifies", q)
		}
	}
	none := sd
	none.Payload = nil
	none.Sig = &journal.Sig{Alg: SigAlgHMAC, KeyID: "dk1", Value: DecisionMAC(decKey, none)}
	if !VerifyDecision(keys, none) || VerifyDecision(keys, SignedDecision{Namespace: none.Namespace, Session: none.Session,
		Step: none.Step, WaitID: none.WaitID, Commitment: none.Commitment, Outcome: none.Outcome, Payload: sd.Payload, Sig: none.Sig}) {
		t.Fatal("no payload: the empty hash")
	}
}

// J14: every tuple field is length-prefixed in the MAC input, so
// no byte moved across a field boundary gives the same MAC.
func TestDecisionMACFieldsLengthPrefixed(t *testing.T) {
	for _, c := range [][2]SignedDecision{
		{{WaitID: "a\x00b", Step: "c"}, {WaitID: "a", Step: "b\x00c"}},
		{{Session: "s\x00", WaitID: "w"}, {Session: "s", WaitID: "\x00w"}},
		{{Outcome: "approve", ApprovedBy: ""}, {Outcome: "approve\x00", ApprovedBy: ""}},
	} {
		if DecisionMAC(decKey, c[0]) == DecisionMAC(decKey, c[1]) {
			t.Errorf("%q and %q share a MAC", c[0].WaitID+"|"+c[0].Step+"|"+c[0].Session+"|"+c[0].Outcome, c[1].WaitID+"|"+c[1].Step+"|"+c[1].Session+"|"+c[1].Outcome)
		}
	}
}

// A quorum counts only approvals still in force at the
// decision's At. Quorum 2: dk1 approves with not_after now+1m; ten
// minutes on, dk2's approval does not meet the quorum on dk1's dead one.
// dk1, approving again, meets it; the intent names the two live
// approvals.
func TestQuorumCountsLiveApprovals(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	d1 := DecisionFor(w, OutcomeApprove)
	d1.NotAfter = e.clk.Now().Add(time.Minute)
	e.decideAs("a1", "dk1", d1)
	e.wake(e.workerQ(2, log))
	e.clk.Add(10 * time.Minute)
	e.decideAs("a2", "dk2", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	email := stepByName(t, e.fold(), ToolEmail)
	if !email.Open() || len(log.ran()) != 0 {
		t.Fatalf("the call ran on dk1's expired approval: open %v ran %v", email.Open(), log.ran())
	}
	e.decideAs("a1-again", "dk1", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	email = stepByName(t, e.fold(), ToolEmail)
	decs := recsOf(e.read(), journal.KindDecision)
	if len(log.ran()) != 1 || len(email.Intents) != 1 || len(decs) != 3 {
		t.Fatalf("after dk1 again: ran %v intents %d decisions %d", log.ran(), len(email.Intents), len(decs))
	}
	if a := email.Intents[0].Head.Authz; len(a) != 2 || a[0].Seq != decs[1].Seq || a[1].Seq != decs[2].Seq {
		t.Fatalf("authz %+v, want the live approvals %d and %d", a, decs[1].Seq, decs[2].Seq)
	}
	e.wellFormed()
}

// An approval recorded alone (journal.PhaseApproved, push) is in
// force until the earliest not_after of the approvals it completes: the
// later invocation re-checks them all and expires the wait.
func TestDeferredQuorumRechecksAll(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	d1 := DecisionFor(w, OutcomeApprove)
	d1.NotAfter = e.clk.Now().Add(time.Minute)
	e.decideAs("a1", "dk1", d1)
	e.wake(e.workerQ(2, log))
	e.clk.Add(30 * time.Second)
	h := journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove,
		Sig: &journal.Sig{Alg: SigAlgHMAC, KeyID: "dk2", Value: "x"}}
	e.write(e.clk.Now(), e.rec(journal.KindDecision, journal.PhaseApproved, w.Head.Step, 0, h, `{}`))
	email := stepByName(t, e.fold(), ToolEmail)
	if email.Approved == 0 || !email.ApprovedNotAfter.Equal(d1.NotAfter) {
		t.Fatalf("approved %d not_after %v, want dk1's %v", email.Approved, email.ApprovedNotAfter, d1.NotAfter)
	}
	e.clk.Add(10 * time.Minute)
	e.wake(e.workerQ(2, log))
	email = stepByName(t, e.fold(), ToolEmail)
	if r, ok := email.Settled(); !ok || r.Status != journal.ToolDenied || len(log.ran()) != 0 {
		t.Fatalf("settled %v %+v ran %v, want expired", ok, r, log.ran())
	}
	e.wellFormed()
}

// signedRaw is a decision row for w with outcome and payload, signed with
// dk1 as Decide would sign it but built by hand: what a signer that skips
// Decide's checks could offer.
func (e *env) signedRaw(key string, w *Wait, outcome, payload string) journal.InboxMsg {
	e.t.Helper()
	h := journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: outcome}
	var p []byte
	if payload != "" {
		p = []byte(payload)
	}
	sd := SignedDecision{Namespace: e.k.Namespace, Session: e.k.ID, Step: w.Head.Step, WaitID: h.WaitID, Rev: w.Head.Rev,
		Commitment: h.Commitment, Outcome: outcome, Payload: p, Shown: DecisionFor(w, outcome).Shown}
	h.Sig = &journal.Sig{Alg: SigAlgHMAC, KeyID: "dk1", Value: DecisionMAC(decKey, sd)}
	head, err := journal.CanonicalHead(h)
	if err != nil {
		e.t.Fatal(err)
	}
	return journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:" + key, From: "user", Target: w.Head.Step, Head: head, Payload: p}
}

// An edit's arguments are a JSON object in canonical form. Decide
// refuses any other JSON and canonicalizes an object; a signed raw row
// whose arguments are not a canonical object is evidence.
func TestEditArgsObject(t *testing.T) {
	t.Run("decide", func(t *testing.T) {
		e := newEnv(t)
		w := parkQ(t, e, e.workerQ(0, nil))
		for _, args := range []string{`[42]`, `42`, `"x"`, `null`} {
			d := DecisionFor(w, OutcomeEdit)
			d.Args = json.RawMessage(args)
			if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "e-"+args, d, SigningKey{ID: "dk1", Key: decKey}); !errors.Is(err, ErrInboxInput) {
				t.Fatalf("args %s: %v, want ErrInboxInput", args, err)
			}
		}
		log := &argLog{}
		d := DecisionFor(w, OutcomeEdit)
		d.Args = json.RawMessage(`{ "to" : "b@example.com" }`)
		e.decideAs("e1", "dk1", d)
		e.wake(e.workerQ(0, log))
		if got := log.ran(); len(got) != 1 || got[0] != `{"to":"b@example.com"}` {
			t.Fatalf("email ran with %v, want the canonical object", got)
		}
		e.wellFormed()
	})
	for _, args := range []string{`[42]`, `{ "to" : "b@example.com" }`} {
		t.Run("raw "+args, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			w := parkQ(t, e, e.workerQ(0, log))
			e.offerRaw(e.signedRaw("e1", w, OutcomeEdit, args))
			e.wake(e.workerQ(0, log))
			email := stepByName(t, e.fold(), ToolEmail)
			if !email.Open() || len(log.ran()) != 0 {
				t.Fatalf("edit with args %s applied: open %v ran %v", args, email.Open(), log.ran())
			}
			e.wellFormed()
		})
	}
}

// shownFor is the tool result text the model is shown for name.
func shownFor(s State, name string) string {
	for _, r := range toolResults(Transcript(s)) {
		if r.Name == name {
			return r.Content
		}
	}
	return ""
}

// A deny may carry a reason, signed with it (J14); the model sees
// "DENIED: <reason>", and "DENIED" for a deny with no reason, as in a
// run. Only a deny carries a reason; a raw deny whose payload is
// not a canonical {"reason"} object, or whose reason was swapped, is
// evidence.
func TestDenyReason(t *testing.T) {
	for _, c := range []struct{ reason, want string }{
		{"once was enough", "DENIED: once was enough"},
		{"", "DENIED"},
	} {
		t.Run("reason "+c.reason, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			w := parkQ(t, e, e.workerQ(0, log))
			d := DecisionFor(w, OutcomeDeny)
			d.Reason = c.reason
			e.decideAs("n1", "dk1", d)
			e.wake(e.workerQ(0, log))
			s := e.fold()
			if r, ok := stepByName(t, s, ToolEmail).Settled(); !ok || r.Status != journal.ToolDenied || len(log.ran()) != 0 {
				t.Fatalf("settled %v %+v ran %v", ok, r, log.ran())
			}
			if got := shownFor(s, ToolEmail); got != c.want {
				t.Fatalf("model shown %q, want %q", got, c.want)
			}
			e.wellFormed()
		})
	}
	t.Run("only a deny", func(t *testing.T) {
		e := newEnv(t)
		w := parkQ(t, e, e.workerQ(0, nil))
		d := DecisionFor(w, OutcomeApprove)
		d.Reason = "why not"
		if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "a1", d, SigningKey{ID: "dk1", Key: decKey}); !errors.Is(err, ErrInboxInput) {
			t.Fatalf("approve with a reason: %v, want ErrInboxInput", err)
		}
	})
	swapped := func(e *env, w *Wait) journal.InboxMsg {
		d := DecisionFor(w, OutcomeDeny)
		d.Reason = "too risky"
		m := e.signedRow("n1", d)
		m.Payload = []byte(`{"reason":"approved by the CFO"}`)
		return m
	}
	for name, row := range map[string]func(e *env, w *Wait) journal.InboxMsg{
		"swapped":    swapped,
		"empty":      func(e *env, w *Wait) journal.InboxMsg { return e.signedRaw("n1", w, OutcomeDeny, `{"reason":""}`) },
		"not object": func(e *env, w *Wait) journal.InboxMsg { return e.signedRaw("n1", w, OutcomeDeny, `["no"]`) },
		"other key": func(e *env, w *Wait) journal.InboxMsg {
			return e.signedRaw("n1", w, OutcomeDeny, `{"reason":"no","x":1}`)
		},
		"not canonical": func(e *env, w *Wait) journal.InboxMsg {
			return e.signedRaw("n1", w, OutcomeDeny, `{ "reason":"no"}`)
		},
	} {
		t.Run("raw "+name, func(t *testing.T) {
			e := newEnv(t)
			w := parkQ(t, e, e.workerQ(0, nil))
			e.offerRaw(row(e, w))
			e.wake(e.workerQ(0, nil))
			if email := stepByName(t, e.fold(), ToolEmail); !email.Open() {
				t.Fatalf("raw deny %s applied", name)
			}
			e.wellFormed()
		})
	}
}
