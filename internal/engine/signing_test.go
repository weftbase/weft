package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// offerSignedRaw offers d signed with dk1 as DecideSigned builds the row,
// past the inbox's ErrArgsChanged check: an approver that raced a change
// of the wait, or a store-level writer.
func (e *env) offerSignedRaw(key string, d Decision) {
	e.t.Helper()
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, d)
	if err != nil {
		e.t.Fatal(err)
	}
	head, err := journal.CanonicalHead(journal.DecisionHead{WaitID: sd.WaitID, Commitment: sd.Commitment, Outcome: sd.Outcome,
		NotAfter: sd.NotAfter, Sig: sd.Sig})
	if err != nil {
		e.t.Fatal(err)
	}
	e.offerRaw(journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:" + key, From: "user", Target: sd.Step, Head: head, Payload: sd.Payload})
}

// J14: a decision signed on one side and offered on the other. The
// signer holds the key; the inbox side holds none. SignDecision's value
// crosses the boundary as JSON; DecideSigned offers it; the worker
// verifies it and applies it.
func TestDecideSignedRoundTrip(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(0, log))
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, DecisionFor(w, OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	wire, err := json.Marshal(sd)
	if err != nil {
		t.Fatal(err)
	}
	var got SignedDecision
	if err := json.Unmarshal(wire, &got); err != nil {
		t.Fatal(err)
	}
	got.Shown = DecisionFor(w, OutcomeApprove).Shown // the verifier's own, not on the wire
	if !VerifyDecision(Keyring{"dk1": decKey}, got) {
		t.Fatalf("the decision does not verify after the wire: %s", wire)
	}
	if _, err := (Inbox{Store: e.store}).DecideSigned(ctx, e.k, user, got); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(0, log))
	if len(log.ran()) != 1 {
		t.Fatalf("email ran %v, want once", log.ran())
	}
	decs := recsOf(e.read(), journal.KindDecision)
	if h := decisionHead(t, decs[0]); h.Sig == nil || h.Sig.KeyID != "dk1" || h.Sig.Value != sd.Sig.Value {
		t.Fatalf("decision head %+v, want the offered signature", h)
	}
	e.wellFormed()
}

// A Keyring with an empty key id or an empty secret is
// ErrBadKeyring at Validate, at Sign and at Wake, never a decision that
// silently fails to verify. An empty ring is valid.
func TestKeyringValidate(t *testing.T) {
	if err := (Keyring{}).Validate(); err != nil {
		t.Fatalf("empty ring: %v", err)
	}
	if err := (Keyring{"dk1": decKey}).Validate(); err != nil {
		t.Fatalf("good ring: %v", err)
	}
	for name, ring := range map[string]Keyring{
		"empty id":     {"": decKey},
		"empty secret": {"dk1": decKey, "dk2": {}},
		"nil secret":   {"dk2": nil},
	} {
		if err := ring.Validate(); !errors.Is(err, ErrBadKeyring) {
			t.Errorf("%s: Validate %v, want ErrBadKeyring", name, err)
		}
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		w := e.workerB(nil)
		w.DecisionKeys = ring
		if err := w.Wake(ctx, e.k); !errors.Is(err, ErrBadKeyring) {
			t.Errorf("%s: Wake %v, want ErrBadKeyring", name, err)
		}
	}
}

// Rotation: the worker's ring holds the old key and the new; a decision
// signed with either applies, one signed with a key the ring does not
// hold is evidence. The signer signs with the key it names
// (SignDecision).
func TestKeyringRotation(t *testing.T) {
	ring := Keyring{"old": []byte("old-secret"), "new": []byte("new-secret")}
	for _, c := range []struct {
		signer Keyring
		id     string
		ran    int
	}{
		{ring, "old", 1},
		{ring, "new", 1},
		{Keyring{"gone": []byte("gone-secret")}, "gone", 0},
	} {
		t.Run(c.id, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			wk := func() Worker { w := e.workerQ(0, log); w.DecisionKeys = ring; return w }
			w := parkQ(t, e, wk())
			sd, err := SignDecision(ctx, SigningKey{ID: c.id, Key: c.signer[c.id]}, e.k, DecisionFor(w, OutcomeApprove))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := (Inbox{Store: e.store}).DecideSigned(ctx, e.k, user, sd); err != nil {
				t.Fatal(err)
			}
			e.wake(wk())
			if len(log.ran()) != c.ran {
				t.Fatalf("email ran %v, want %d", log.ran(), c.ran)
			}
		})
	}
}

// Replay protection is the inbox dedupe: the same signed decision offered
// again, by the same sender, is the first row, before and after the
// worker consumed it; the call runs once.
func TestDecideSignedReplay(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(0, log))
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, DecisionFor(w, OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	in := Inbox{Store: e.store}
	r1, err := in.DecideSigned(ctx, e.k, user, sd)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := in.DecideSigned(ctx, e.k, user, sd)
	if err != nil || r2.Seq != r1.Seq {
		t.Fatalf("replay before the wake: seq %d, first %d, %v", r2.Seq, r1.Seq, err)
	}
	e.wake(e.workerQ(0, log))
	r3, err := in.DecideSigned(ctx, e.k, user, sd)
	if err != nil || r3.Seq != r1.Seq {
		t.Fatalf("replay after the wake: seq %d, first %d, %v", r3.Seq, r1.Seq, err)
	}
	e.wake(e.workerQ(0, log))
	if len(log.ran()) != 1 || len(recsOf(e.read(), journal.KindDecision)) != 1 {
		t.Fatalf("email ran %v, decisions %d: want once, one", log.ran(), len(recsOf(e.read(), journal.KindDecision)))
	}
	e.wellFormed()
}

// A signed decision that a worker could not verify is offered once more
// after each such refusal: one row however often it is offered. A
// refusal for another reason (here its approver counted already) ends that,
// and an approver counts once.
func TestDecideSignedAfterUnverified(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	with := func(ring Keyring) Worker { w := e.workerQ(2, log); w.DecisionKeys = ring; return w }
	full, other := Keyring{"dk1": decKey}, Keyring{"dk2": []byte("another secret")}
	w := parkQ(t, e, with(full))
	sign := func(notAfter time.Time) SignedDecision {
		d := DecisionFor(w, OutcomeApprove)
		d.NotAfter = notAfter
		sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, d)
		if err != nil {
			t.Fatal(err)
		}
		return sd
	}
	first, second := sign(time.Time{}), sign(time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC))
	in := Inbox{Store: e.store}
	var last uint64
	offer := func(sd SignedDecision, fresh bool) {
		t.Helper()
		for range 3 {
			r, err := in.DecideSigned(ctx, e.k, user, sd)
			if err != nil {
				t.Fatal(err)
			}
			if (r.Seq > last) != fresh {
				t.Fatalf("row %d after row %d, want a new one: %v", r.Seq, last, fresh)
			}
			last, fresh = max(last, r.Seq), false
		}
	}
	decisions := func(n int) {
		t.Helper()
		if got := len(recsOf(e.read(), journal.KindDecision)); got != n {
			t.Fatalf("%d decision records, want %d", got, n)
		}
	}
	offer(first, true)
	e.wake(with(other))
	offer(first, true)
	e.wake(with(other))
	decisions(2)
	offer(second, true)
	e.wake(with(full)) // counts dk1
	offer(first, true)
	e.wake(with(full)) // counted already: final
	decisions(4)
	offer(first, false)
	e.wake(with(full))
	decisions(4)
	if len(log.ran()) != 0 {
		t.Fatalf("one approver of two, and the call ran: %v", log.ran())
	}
	e.wellFormed()
}

// A row under the signature scheme of an older weft, and the note of
// another row beside a refused decision: the first says nothing about the
// decision, which is offered again; the second is not its reason, so the
// decision counts as answered.
func TestDecideSignedAgainOnlyByItsOwnNote(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, DecisionFor(w, OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	old, in := sd, Inbox{Store: e.store}
	old.Sig = &journal.Sig{Alg: SigAlgScheme1, KeyID: "dk1", Value: sd.Sig.Value}
	r1, err := in.DecideSigned(ctx, e.k, user, old)
	if err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(2, log))
	recs := e.read()
	note := recs[len(recs)-1]
	var h journal.NoteHead
	if err := json.Unmarshal(note.Head, &h); err != nil || note.Kind != journal.KindInbox || h.Reason != string(RefusedOldSignature) {
		t.Fatalf("the last record %+v, %v; want the note of an old signature", note, err)
	}
	if sd.RecordedIn(recs) {
		t.Error("the decision counts as answered by a row of the old scheme")
	}
	h.InputID = "another"
	if note.Head, err = json.Marshal(h); err != nil {
		t.Fatal(err)
	}
	if !sd.RecordedIn(append(recs[:len(recs)-1:len(recs)-1], note)) {
		t.Error("the note of another row lets the decision be offered again")
	}
	if r2, err := in.DecideSigned(ctx, e.k, user, sd); err != nil || r2.Seq == r1.Seq {
		t.Errorf("offered again: row %d, %v; want a new one after %d", r2.Seq, err, r1.Seq)
	}
}

// An edit moved the wait on after a worker could not verify a decision: the
// decision binds the old arguments and is refused before it is offered.
func TestDecideSignedAfterUnverifiedAndAnEdit(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	sign := func(id string, key []byte, d Decision) SignedDecision {
		sd, err := SignDecision(ctx, SigningKey{ID: id, Key: key}, e.k, d)
		if err != nil {
			t.Fatal(err)
		}
		return sd
	}
	in := Inbox{Store: e.store}
	old := sign("dk1", decKey, DecisionFor(w, OutcomeApprove))
	edit := DecisionFor(w, OutcomeEdit)
	edit.Args = json.RawMessage(`{"to":"b@example.com"}`)
	for _, sd := range []SignedDecision{old, sign("dk2", dk2, edit)} {
		if _, err := in.DecideSigned(ctx, e.k, user, sd); err != nil {
			t.Fatal(err)
		}
		late := e.workerQ(2, log)
		late.DecisionKeys = Keyring{"dk2": dk2}
		e.wake(late)
	}
	if _, err := in.DecideSigned(ctx, e.k, user, old); !errors.Is(err, ErrArgsChanged) {
		t.Fatalf("the old approve after the edit: %v, want ErrArgsChanged", err)
	}
	if len(log.ran()) != 0 {
		t.Fatalf("the call ran with one approver: %v", log.ran())
	}
}

// A signed edit redelivered after it applied is the first row,
// not ErrArgsChanged: the wait is at rev 1 because the edit opened it,
// and the session records the edit's signature. The ordering is the one
// a host meets when its cached view still shows the rev-0 wait while the
// wake has already applied the edit.
func TestDecideSignedEditReplay(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(0, log))
	ed := DecisionFor(w, OutcomeEdit)
	ed.Args = json.RawMessage(`{"to":"b@example.com"}`)
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, ed)
	if err != nil {
		t.Fatal(err)
	}
	in := Inbox{Store: e.store}
	r1, err := in.DecideSigned(ctx, e.k, user, sd)
	if err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(0, log))
	if email := stepByName(t, e.fold(), ToolEmail); email.Wait.Head.Rev != 1 {
		t.Fatalf("the edit opened no rev 1: %+v", email.Wait.Head)
	}
	r2, err := in.DecideSigned(ctx, e.k, user, sd)
	if err != nil || r2.Seq != r1.Seq {
		t.Fatalf("the edit again after it applied: seq %d, first %d, %v; want the first row", r2.Seq, r1.Seq, err)
	}
	e.wake(e.workerQ(0, log))
	if len(log.ran()) != 1 || len(recsOf(e.read(), journal.KindDecision)) != 1 {
		t.Fatalf("email ran %v, decisions %d: want once, one", log.ran(), len(recsOf(e.read(), journal.KindDecision)))
	}
	e.wellFormed()
}

// An unsigned edit redelivered after it applied dedupes as a
// signed one does. The same sender's same key is the first row,
// not ErrArgsChanged; the same decision under another key is kept as
// evidence, never applied twice. An unsigned decision is named by what it
// decides and who sent it, so another decision over the old rev, or the
// same one from another sender, is still ErrArgsChanged.
func TestDecideUnsignedEditReplay(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(0, log))
	ed := DecisionFor(w, OutcomeEdit)
	ed.Args = json.RawMessage(`{"to":"b@example.com"}`)
	in := Inbox{Store: e.store}
	r1, err := in.Decide(ctx, e.k, user, "edit-1", ed, SigningKey{})
	if err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(0, log))
	if email := stepByName(t, e.fold(), ToolEmail); email.Wait.Head.Rev != 1 {
		t.Fatalf("the edit opened no rev 1: %+v", email.Wait.Head)
	}
	r2, err := in.Decide(ctx, e.k, user, "edit-1", ed, SigningKey{})
	if err != nil || r2.Seq != r1.Seq {
		t.Fatalf("the edit again under its key: seq %d, first %d, %v; want the first row", r2.Seq, r1.Seq, err)
	}
	r3, err := in.Decide(ctx, e.k, user, "edit-2", ed, SigningKey{})
	if err != nil || r3.Seq == r1.Seq {
		t.Fatalf("the edit again under another key: seq %d, first %d, %v; want a row of its own", r3.Seq, r1.Seq, err)
	}
	if _, err := in.Decide(ctx, e.k, user, "approve-0", DecisionFor(w, OutcomeApprove), SigningKey{}); !errors.Is(err, ErrArgsChanged) {
		t.Fatalf("an approval of rev 0 after the edit: %v; want ErrArgsChanged", err)
	}
	if _, err := in.Decide(ctx, e.k, Verified("bob"), "edit-1", ed, SigningKey{}); !errors.Is(err, ErrArgsChanged) {
		t.Fatalf("the same edit from another sender: %v; want ErrArgsChanged", err)
	}
	e.wake(e.workerQ(0, log))
	if decs := recsOf(e.read(), journal.KindDecision); len(log.ran()) != 1 || len(decs) != 2 || decs[1].Flags&journal.FlagCritical != 0 {
		t.Fatalf("email ran %v, decisions %d: want once, the edit and its repeat kept as evidence", log.ran(), len(decs))
	}
	e.wellFormed()
}

// The worker reads the inbox's decision rows together. Two signed approvals offered before any wake meet a
// quorum of two that neither meets alone; a deny decides with them, and
// the wake reaches the outcome the rows' order gives (the first that
// decides wins); approvals short of a quorum of three do not decide.
// A signed row the worker's keys reject (forged, or under a key
// it lacks) never counts: no decision, and the wait stays open.
func TestDecisionsOfferedTogether(t *testing.T) {
	k1, k2 := SigningKey{ID: "dk1", Key: decKey}, SigningKey{ID: "dk2", Key: dk2}
	forged := SigningKey{ID: "dk2", Key: []byte("not the worker's dk2")} // a forged dk2
	unknown := SigningKey{ID: "dk9", Key: dk2}                           // a key the worker lacks
	type offer struct {
		key     string
		outcome string
		sign    SigningKey
	}
	for _, c := range []struct {
		name    string
		quorum  uint32
		offers  []offer
		decided bool
		status  string // the email step's result after the wake; "": still open
	}{
		{"two approvals", 2, []offer{{"a1", OutcomeApprove, k1}, {"a2", OutcomeApprove, k2}}, true, journal.ToolOK},
		{"approval then deny", 2, []offer{{"a1", OutcomeApprove, k1}, {"d1", OutcomeDeny, SigningKey{}}}, true, journal.ToolDenied},
		{"quorum met before a deny", 2, []offer{{"a1", OutcomeApprove, k1}, {"a2", OutcomeApprove, k2}, {"d1", OutcomeDeny, SigningKey{}}}, true, journal.ToolOK},
		{"short of a quorum of three", 3, []offer{{"a1", OutcomeApprove, k1}, {"a2", OutcomeApprove, k2}}, false, ""},
		{"one forged of two", 2, []offer{{"a1", OutcomeApprove, k1}, {"a2", OutcomeApprove, forged}}, false, ""},
		{"one under an unknown key", 2, []offer{{"a1", OutcomeApprove, k1}, {"a2", OutcomeApprove, unknown}}, false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			w := parkQ(t, e, e.workerQ(c.quorum, nil))
			in := Inbox{Store: e.store}
			for _, o := range c.offers {
				if _, err := in.Decide(ctx, e.k, user, o.key, DecisionFor(w, o.outcome), o.sign); err != nil {
					t.Fatal(err)
				}
			}
			e.wake(e.workerQ(c.quorum, nil))
			email := stepByName(t, e.fold(), ToolEmail)
			res, settled := email.Settled()
			if c.status == "" {
				if settled || !email.Open() {
					t.Fatalf("the wait closed: %+v", res)
				}
				return
			}
			if !settled || res.Status != c.status {
				t.Fatalf("after the wake: %+v, settled %v; want %s", res, settled, c.status)
			}
		})
	}
}

// A signed decision altered in flight is offered (the inbox holds no key)
// and kept as evidence: the worker never applies it. One signed for
// another session, or carrying no signature, is refused at the door.
func TestDecideSignedTampered(t *testing.T) {
	for name, tamper := range map[string]func(*SignedDecision){
		"outcome":   func(sd *SignedDecision) { sd.Outcome = OutcomeDeny },
		"not_after": func(sd *SignedDecision) { sd.NotAfter = journal.Time{Time: et0.Add(48 * time.Hour)} },
		"key id":    func(sd *SignedDecision) { sd.Sig.KeyID = "dk2" },
		"alg":       func(sd *SignedDecision) { sd.Sig.Alg = "ed25519" },
		"value":     func(sd *SignedDecision) { v := []byte(sd.Sig.Value); v[0] ^= 1; sd.Sig.Value = string(v) },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			w := parkQ(t, e, e.workerQ(0, log))
			d := DecisionFor(w, OutcomeApprove)
			d.NotAfter = et0.Add(24 * time.Hour)
			sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, d)
			if err != nil {
				t.Fatal(err)
			}
			tamper(&sd)
			if _, err := (Inbox{Store: e.store}).DecideSigned(ctx, e.k, user, sd); err != nil {
				t.Fatal(err)
			}
			e.wake(e.workerQ(0, log))
			email := stepByName(t, e.fold(), ToolEmail)
			if !email.Open() || len(log.ran()) != 0 {
				t.Fatalf("tampered decision applied: open %v ran %v", email.Open(), log.ran())
			}
			e.wellFormed()
		})
	}
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(0, nil))
	in := Inbox{Store: e.store}
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, journal.SessionKey{Namespace: "ns", ID: "s9"}, DecisionFor(w, OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := in.DecideSigned(ctx, e.k, user, sd); !errors.Is(err, ErrInboxInput) {
		t.Fatalf("decision signed for another session: %v, want ErrInboxInput", err)
	}
	sd, err = SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, DecisionFor(w, OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	sd.Sig = nil
	if _, err := in.DecideSigned(ctx, e.k, user, sd); !errors.Is(err, ErrInboxInput) {
		t.Fatalf("decision with no signature: %v, want ErrInboxInput", err)
	}
	if rows, err := e.store.Inbox(ctx, e.k, 0); err != nil || len(rows) != 0 {
		t.Fatalf("refused decisions offered rows: %v %v", rows, err)
	}
}

// not_after replaces the old nonces: a signed decision offered past its
// not_after is evidence, and the call stays parked.
func TestSignedDecisionPastNotAfter(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(0, log))
	d := DecisionFor(w, OutcomeApprove)
	d.NotAfter = e.clk.Now().Add(time.Minute)
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, d)
	if err != nil {
		t.Fatal(err)
	}
	e.clk.Add(2 * time.Minute)
	if _, err := (Inbox{Store: e.store}).DecideSigned(ctx, e.k, user, sd); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(0, log))
	if email := stepByName(t, e.fold(), ToolEmail); !email.Open() || len(log.ran()) != 0 {
		t.Fatalf("a decision past its not_after applied: open %v ran %v", email.Open(), log.ran())
	}
}

// ErrArgsChanged: after an edit opened rev 1 over new arguments (quorum
// 2, so the edit is a tally and the call waits), a decision over rev 0's
// commitment is refused at the door, signed or offered pre-signed, and
// nothing is offered.
func TestDecisionOverChangedArgs(t *testing.T) {
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(2, nil))
	ed := DecisionFor(w, OutcomeEdit)
	ed.Args = json.RawMessage(`{"to":"b@example.com"}`)
	e.decideAs("edit", "dk1", ed)
	e.wake(e.workerQ(2, nil))
	if email := stepByName(t, e.fold(), ToolEmail); email.Wait.Head.Rev != 1 {
		t.Fatalf("the edit opened no rev 1: %+v", email.Wait.Head)
	}
	before, err := e.store.Inbox(ctx, e.k, 0)
	if err != nil {
		t.Fatal(err)
	}
	in := Inbox{Store: e.store}
	if _, err := in.Decide(ctx, e.k, user, "stale", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk2", Key: dk2}); !errors.Is(err, ErrArgsChanged) {
		t.Fatalf("Decide over rev 0: %v, want ErrArgsChanged", err)
	}
	sd, err := SignDecision(ctx, SigningKey{ID: "dk2", Key: dk2}, e.k, DecisionFor(w, OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := in.DecideSigned(ctx, e.k, user, sd); !errors.Is(err, ErrArgsChanged) {
		t.Fatalf("DecideSigned over rev 0: %v, want ErrArgsChanged", err)
	}
	if after, err := e.store.Inbox(ctx, e.k, 0); err != nil || len(after) != len(before) {
		t.Fatalf("refused decisions offered rows: %d, before %d, %v", len(after), len(before), err)
	}
}

// requireSignedEnv is newEnv on a second session, created with
// RequireSigned when require is set.
func requireSignedEnv(t *testing.T, require bool) *env {
	e := newEnv(t)
	h := journal.Header{Format: journal.Format, ID: "s2", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1}
	if require {
		h = RequireSigned(h)
	}
	got, err := e.store.Create(ctx, h)
	if err != nil {
		t.Fatal(err)
	}
	if RequiresSigned(got) != require {
		t.Fatalf("stored header %+v: RequiresSigned %v, want %v", got, RequiresSigned(got), require)
	}
	e.k = journal.SessionKey{Namespace: got.Namespace, ID: got.ID}
	return e
}

// RequireSigned is the session's, in its header: an unsigned decision (the
// zero SigningKey) applies on a session without it, as its sender; on a
// session with it, Decide refuses it (ErrSignatureRequired) and
// an unsigned row offered past the inbox is evidence; only a signed
// decision applies.
func TestRequireSigned(t *testing.T) {
	for _, require := range []bool{false, true} {
		e := requireSignedEnv(t, require)
		log := &argLog{}
		w := parkQ(t, e, e.workerQ(0, log))
		_, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "unsigned", DecisionFor(w, OutcomeApprove), SigningKey{})
		switch {
		case require && !errors.Is(err, ErrSignatureRequired):
			t.Fatalf("unsigned Decide under RequireSigned: %v, want ErrSignatureRequired", err)
		case !require && err != nil:
			t.Fatal(err)
		}
		if require {
			if rows, err := e.store.Inbox(ctx, e.k, 0); err != nil || len(rows) != 0 {
				t.Fatalf("refused decision offered: %d rows, %v", len(rows), err)
			}
			head, err := journal.CanonicalHead(journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove})
			if err != nil {
				t.Fatal(err)
			}
			e.offerRaw(journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:raw", From: "user", Target: w.Head.Step, Head: head})
		}
		e.wake(e.workerQ(0, log))
		decs := recsOf(e.read(), journal.KindDecision)
		if h := decisionHead(t, decs[0]); h.Sig != nil {
			t.Fatalf("require %v: the unsigned decision carries %+v", require, h.Sig)
		}
		if got, want := len(log.ran()), map[bool]int{false: 1, true: 0}[require]; got != want {
			t.Fatalf("require %v: email ran %d times on an unsigned decision, want %d", require, got, want)
		}
		if !require {
			continue
		}
		e.decideAs("signed", "dk1", DecisionFor(w, OutcomeApprove))
		e.wake(e.workerQ(0, log))
		if len(log.ran()) != 1 {
			t.Fatalf("signed decision under RequireSigned: email ran %v, want once", log.ran())
		}
		e.wellFormed()
	}
	h := RequireSigned(journal.Header{Flags: map[string]string{"other": "x"}})
	if h.Flags["other"] != "x" || !RequiresSigned(h) || RequiresSigned(journal.Header{}) {
		t.Fatalf("RequireSigned dropped a flag or reads wrong: %+v", h)
	}
}

// J14: under a quorum above one only signed approvals count,
// so Decide refuses an unsigned approve, edit or resolve with
// ErrSignatureRequired and offers nothing; an unsigned deny is offered
// (deny wins).
func TestQuorumRefusesUnsigned(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	in := Inbox{Store: e.store}
	edit := DecisionFor(w, OutcomeEdit)
	edit.Args = json.RawMessage(`{"to":"c@example.com"}`)
	resolve := DecisionFor(w, OutcomeResolve)
	resolve.Result = json.RawMessage(`{"sent":"by hand"}`)
	for i, d := range []Decision{DecisionFor(w, OutcomeApprove), edit, resolve} {
		if _, err := in.Decide(ctx, e.k, Verified("alice"), fmt.Sprintf("u%d", i), d, SigningKey{}); !errors.Is(err, ErrSignatureRequired) {
			t.Fatalf("unsigned %s under a quorum of 2 = %v, want ErrSignatureRequired", d.Outcome, err)
		}
	}
	rows, err := e.store.Inbox(ctx, e.k, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("refused decisions offered %d rows", len(rows))
	}
	if _, err := in.Decide(ctx, e.k, Verified("alice"), "n1", DecisionFor(w, OutcomeDeny), SigningKey{}); err != nil {
		t.Fatalf("unsigned deny under a quorum of 2: %v", err)
	}
	e.wake(e.workerQ(2, log))
	if email := stepByName(t, e.fold(), ToolEmail); email.Open() || len(log.ran()) != 0 {
		t.Fatalf("unsigned deny did not decide: open %v ran %v", email.Open(), log.ran())
	}
	e.wellFormed()
}

// J14: under a quorum above one only signed approvals count, one key
// one approver. Two unsigned rows (offered past Decide's refusal) do not
// meet a quorum of two.
func TestUnsignedQuorumDoesNotCount(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	in := Inbox{Store: e.store}
	for _, s := range []struct {
		from Sender
		key  string
	}{{Verified("alice"), "a1"}, {Verified("bob"), "b1"}} {
		if _, err := in.OfferUnsigned(ctx, e.k, s.from, s.key, DecisionFor(w, OutcomeApprove)); err != nil {
			t.Fatal(err)
		}
		e.wake(e.workerQ(2, log))
		if len(log.ran()) != 0 {
			t.Fatalf("after unsigned %s: email ran %v, want parked", s.key, log.ran())
		}
	}
	e.wellFormed()
}

// Reviewer sequence one: alice approves unsigned (a row offered
// past Decide's refusal), then signs
// with dk1. The unsigned approval is evidence on a quorum wait, so alice
// is one approver (dk1), not two.
func TestQuorumSenderCannotCountTwice(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	in := Inbox{Store: e.store}
	if _, err := in.OfferUnsigned(ctx, e.k, Verified("alice"), "a1", DecisionFor(w, OutcomeApprove)); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(2, log))
	if _, err := in.Decide(ctx, e.k, Verified("alice"), "a2", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(2, log))
	if len(log.ran()) != 0 {
		t.Fatalf("alice unsigned then signed: email ran %v, want parked", log.ran())
	}
	e.decideAs("b1", "dk2", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	if len(log.ran()) != 1 {
		t.Fatalf("dk1 and dk2: email ran %v, want once", log.ran())
	}
	e.wellFormed()
}

// Reviewer sequence two: a sender whose verified id is "dk1"
// approves unsigned; it neither counts nor blocks the genuine dk1
// approval. dk2 alone leaves the quorum unmet; dk2 and dk1 meet it.
func TestQuorumSenderCannotBlockKey(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	if _, err := (Inbox{Store: e.store}).OfferUnsigned(ctx, e.k, Verified("dk1"), "m1", DecisionFor(w, OutcomeApprove)); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(2, log))
	e.decideAs("b1", "dk2", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	if len(log.ran()) != 0 {
		t.Fatalf("sender dk1 unsigned and key dk2: email ran %v, want parked", log.ran())
	}
	e.decideAs("a1", "dk1", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	if len(log.ran()) != 1 {
		t.Fatalf("genuine dk1 after the sender dk1: email ran %v, want once", log.ran())
	}
	e.wellFormed()
}

// On a quorum wait an unsigned edit row (offered past Decide's
// refusal) is evidence; an unsigned deny
// still decides (deny wins).
func TestQuorumUnsignedEditAndDeny(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := parkQ(t, e, e.workerQ(2, log))
	in := Inbox{Store: e.store}
	d := DecisionFor(w, OutcomeEdit)
	d.Args = json.RawMessage(`{"to":"c@example.com"}`)
	if _, err := in.OfferUnsigned(ctx, e.k, Verified("alice"), "e1", d); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(2, log))
	if email := stepByName(t, e.fold(), ToolEmail); !email.Open() || email.Wait.Head.Rev != w.Head.Rev {
		t.Fatalf("unsigned edit applied on a quorum wait: %+v", email.Wait)
	}
	if _, err := in.Decide(ctx, e.k, Verified("alice"), "n1", DecisionFor(w, OutcomeDeny), SigningKey{}); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(2, log))
	if email := stepByName(t, e.fold(), ToolEmail); email.Open() || len(log.ran()) != 0 {
		t.Fatalf("unsigned deny did not decide: open %v ran %v", email.Open(), log.ran())
	}
	e.wellFormed()
}

// On the fold: an unsigned resolve on a quorum wait is damage
// (Plan never applies one); an unsigned approve is kept and not counted.
func TestFoldUnsignedOnQuorum(t *testing.T) {
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(2, nil))
	rs := e.read()
	add := func(outcome string) []journal.StoredRecord {
		r := journal.StoredRecord{Record: e.rec(journal.KindDecision, "", w.Head.Step, 0,
			journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: outcome}, `{}`)}
		r.Seq = rs[len(rs)-1].Seq + 1
		r.Actor = &journal.Actor{Kind: ViaUser, ID: "alice"}
		return append(append([]journal.StoredRecord(nil), rs...), r)
	}
	if _, err := Fold(e.k.ID, add(OutcomeResolve)); !errors.Is(err, ErrDamaged) {
		t.Fatalf("unsigned resolve on a quorum wait: %v, want ErrDamaged", err)
	}
	s, err := Fold(e.k.ID, add(OutcomeApprove))
	if err != nil {
		t.Fatal(err)
	}
	if email := stepByName(t, s, ToolEmail); !email.Open() || len(email.Approvals) != 1 || email.Approvals[0].Approver != "from:alice" {
		t.Fatalf("unsigned approve on a quorum wait: %+v", email)
	}
}

// v3 tuple (J14): always and approved_by are signed. A signed one-time
// approval re-offered with always set, or under another approved_by
// class, is evidence: the call stays parked and no grant is written. The
// genuine row, offered after, applies once and grants nothing.
func TestSignedApprovalCannotBecomeAlways(t *testing.T) {
	for name, edit := range map[string]func(*SignedDecision){
		"always":      func(sd *SignedDecision) { sd.Always = true },
		"approved_by": func(sd *SignedDecision) { sd.ApprovedBy = "operator" },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			log := &argLog{}
			w := parkQ(t, e, e.workerQ(0, log))
			sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, DecisionFor(w, OutcomeApprove))
			if err != nil {
				t.Fatal(err)
			}
			forged := sd
			edit(&forged)
			in := Inbox{Store: e.store}
			if _, err := in.DecideSigned(ctx, e.k, Verified("mallory"), forged); err != nil {
				t.Fatal(err)
			}
			e.wake(e.workerQ(0, log))
			s := e.fold()
			if !stepByName(t, s, ToolEmail).Open() || len(s.Grants) != 0 || len(log.ran()) != 0 {
				t.Fatalf("forged %s applied: grants %d ran %v", name, len(s.Grants), log.ran())
			}
			if _, err := in.DecideSigned(ctx, e.k, user, sd); err != nil {
				t.Fatal(err)
			}
			e.wake(e.workerQ(0, log))
			if s := e.fold(); len(s.Grants) != 0 || len(log.ran()) != 1 {
				t.Fatalf("genuine approval: grants %d ran %v, want none and once", len(s.Grants), log.ran())
			}
			e.wellFormed()
		})
	}
	// The signed always applies and grants.
	e := newEnv(t)
	w := parkQ(t, e, e.workerQ(0, nil))
	d := DecisionFor(w, OutcomeApprove)
	d.Always = true
	sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, e.k, d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (Inbox{Store: e.store}).DecideSigned(ctx, e.k, user, sd); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerQ(0, nil))
	if s := e.fold(); len(s.Grants) != 1 {
		t.Fatalf("signed always: grants %d, want one", len(s.Grants))
	}
	decs := recsOf(e.read(), journal.KindDecision)
	if a := decs[0].Actor; a == nil || a.Kind != ViaUser {
		t.Fatalf("decision actor %+v, want the user", a)
	}
}

// TestRequireSignedGrant: a grant row is unsigned, so on a
// RequireSigned session Inbox.Grant refuses it (ErrSignatureRequired, as
// an unsigned Decide), and a grant row offered past the inbox is
// evidence: no grant record, the next call still waits.
func TestRequireSignedGrant(t *testing.T) {
	e := requireSignedEnv(t, true)
	in := Inbox{Store: e.store}
	if _, err := in.Grant(ctx, e.k, user, "g1", Grant{Tool: ToolEmail}); !errors.Is(err, ErrSignatureRequired) {
		t.Fatalf("Grant under RequireSigned: %v, want ErrSignatureRequired", err)
	}
	if rows, err := e.store.Inbox(ctx, e.k, 0); err != nil || len(rows) != 0 {
		t.Fatalf("refused grant offered: %d rows, %v", len(rows), err)
	}
	e.offerRaw(journal.InboxMsg{Kind: RowGrant, DedupeKey: "grant:raw", From: "user", Head: []byte(`{}`), Payload: []byte(`{"tool":"email"}`)})
	log := &argLog{}
	parkQ(t, e, e.workerQ(0, log))
	if gs := recsOf(e.read(), journal.KindGrant); len(gs) != 0 || len(e.fold().Grants) != 0 {
		t.Fatalf("grant records %d, fold grants %d: want the unsigned grant row kept as evidence", len(gs), len(e.fold().Grants))
	}
	if len(log.ran()) != 0 {
		t.Fatalf("email ran %v on an unsigned grant", log.ran())
	}
	if _, err := (Inbox{Store: newEnv(t).store}).Grant(ctx, e.k, user, "g2", Grant{Tool: ToolEmail}); err != nil && errors.Is(err, ErrSignatureRequired) {
		t.Fatalf("Grant on a session the store does not hold: %v", err)
	}
	e.wellFormed()
}
