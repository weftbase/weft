package thread_test

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// otherKey is an approver key no Storage of these tests holds beside
// testKey's ring unless a test says so.
var otherKey = thread.ApproverKey{ID: "k2", Secret: []byte("another sixteen-byte secret")}

// signedWorld is one store shared by the processes of a test: the
// session is started with RequireSignedDecisions and parked on one
// "refund" call by a Worker whose definition does not carry the flag,
// so every check below reads it from the header.
type signedWorld struct {
	js    journal.Store
	clock *threadtest.Clock
	key   thread.SessionKey
	ran   *ranLog
	agent *core.Agent
	// keyed holds testKey's ring and worker, on it, serves the plain
	// definition (no RequireSignedDecisions).
	keyed  *thread.Storage
	plain  *thread.Definition
	worker *thread.Worker
}

// newSignedWorld is a signedWorld over a store open returns, parked on
// call_1 after the turns.
func newSignedWorld(t *testing.T, open openJournal) *signedWorld {
	t.Helper()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"7"}`}), wefttest.Say("done"))
	w := newSignedSession(t, open, agent, ran, testRing(t))
	w.send(t)
	return w
}

// newSignedSession is a signedWorld whose session is started with
// RequireSignedDecisions for agent, nothing sent yet.
func newSignedSession(t *testing.T, open openJournal, agent *core.Agent, ran *ranLog, ring *thread.Keyring) *signedWorld {
	t.Helper()
	ctx := context.Background()
	clock := newFakeClock()
	w := &signedWorld{js: open(t, clock.Now), clock: clock, key: thread.SessionKey{ID: thread.NewSessionID()}, agent: agent, ran: ran}
	signedDef, err := thread.Define("support", w.agent, thread.RequireSignedDecisions())
	if err != nil {
		t.Fatal(err)
	}
	if w.plain, err = thread.Define("support", w.agent); err != nil {
		t.Fatal(err)
	}
	w.keyed = w.open(t, thread.ApproverKeys(ring))
	w.worker = mustWorker(t, w.keyed, w.plain)
	if _, err := w.keyed.Session(w.key).Start(ctx, signedDef); err != nil {
		t.Fatal(err)
	}
	return w
}

// send asks for the refund and wakes the session under the plain
// definition: call_1 parks.
func (w *signedWorld) send(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	s := w.keyed.Session(w.key)
	if _, err := s.Send(ctx, core.User("refund order 7")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.worker.Wake(ctx, w.key); err != nil {
		t.Fatalf("Wake: %v", err)
	}
	if ps := mustPending(t, s); len(ps) != 1 || ps[0].Call.ID != "call_1" {
		t.Fatalf("pending = %+v, want call_1 parked", ps)
	}
}

// open is another process's Storage over the world's store.
func (w *signedWorld) open(t *testing.T, opts ...thread.StorageOption) *thread.Storage {
	return over(t, w.js, append([]thread.StorageOption{thread.WithClock(w.clock)}, opts...)...)
}

// session is the world's session as st reaches it.
func (w *signedWorld) session(st *thread.Storage) *thread.Session { return st.Session(w.key) }

// inject offers, at the store, an unsigned approval of call_1 bound to
// its open request, as a process that ignored the header's flag (an
// older build, a misconfigured one) would have: the row lands in the
// inbox past every check of the write path.
func (w *signedWorld) inject(t *testing.T) {
	t.Helper()
	r := mustPending(t, w.session(w.keyed))[0]
	head, err := journal.CanonicalHead(journal.DecisionHead{WaitID: waitIDOf(t, r.ID), Commitment: commitmentOf(t, r.ID), Outcome: string(core.OutcomeApprove)})
	if err != nil {
		t.Fatal(err)
	}
	w.offerRaw(t, journal.InboxMsg{Kind: journal.OfferDecision, DedupeKey: journal.OfferDecision + ":injected",
		From: "mallory", Target: stepOf(t, r.ID), Head: head})
}

// offerRaw offers m at the store, past every check of the write path,
// and fails unless it is the one row in the inbox.
func (w *signedWorld) offerRaw(t *testing.T, m journal.InboxMsg) {
	t.Helper()
	ctx := context.Background()
	if _, err := w.js.Offer(ctx, w.key, m); err != nil {
		t.Fatalf("Offer: %v", err)
	}
	rows, err := w.js.Inbox(ctx, w.key, 0)
	if err != nil || len(rows) != 1 {
		t.Fatalf("inbox = %v, %v; want the one injected row", rows, err)
	}
}

// inboxEmpty fails unless every row was consumed.
func (w *signedWorld) inboxEmpty(t *testing.T) {
	t.Helper()
	if rows, err := w.js.Inbox(context.Background(), w.key, 0); err != nil || len(rows) != 0 {
		t.Fatalf("inbox = %v, %v; want every row consumed", rows, err)
	}
}

// notApplied fails unless call_1 is still the one open request, never
// ran, and every decision the session records is evidence.
func (w *signedWorld) notApplied(t *testing.T) {
	t.Helper()
	s := w.session(w.keyed)
	if ps := mustPending(t, s); len(ps) != 1 || ps[0].Call.ID != "call_1" {
		t.Fatalf("pending = %+v, want call_1 still open", ps)
	}
	if got := w.ran.snapshot(); len(got) != 0 {
		t.Fatalf("the call ran: %v", got)
	}
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision && e.Applied {
			t.Fatalf("a decision applied: %+v", e)
		}
	}
}

// ran1 fails unless call_1 ran once, approved.
func (w *signedWorld) ran1(t *testing.T) {
	t.Helper()
	if got := w.ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("ran = %v, want one approved run", got)
	}
}

// Signed decisions are the session's rule, read from its header at
// every point a decision is accepted or applied, whatever the process's
// own configuration: the writing Storage's keys, the Worker's keys, the
// definition the Worker serves the session under.
func TestSignedDecisionsComeFromTheHeader(t *testing.T) {
	eachJournal(t, testSignedFromTheHeader)
}

func testSignedFromTheHeader(t *testing.T, open openJournal) {
	ctx := context.Background()

	t.Run("an unsigned decision is refused at the write", func(t *testing.T) {
		w := newSignedWorld(t, open)
		for name, st := range map[string]*thread.Storage{
			"no keys":   w.open(t, thread.ExternalWorkers()),
			"held keys": w.keyed,
		} {
			s := w.session(st)
			for _, d := range []answer{approveCall("call_1"), denyCall("call_1", "no"),
				resolveCall("call_1", "done by hand"), editCall("call_1", []byte(`{"order_id":"8"}`))} {
				if _, err := decideAll(ctx, s, bind(s, d)); !errors.Is(err, thread.ErrSignatureRequired) {
					t.Errorf("%s: unsigned %s = %v, want ErrSignatureRequired", name, d.Kind, err)
				}
			}
			if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund"}); !errors.Is(err, thread.ErrSignatureRequired) {
				t.Errorf("%s: Grant = %v, want ErrSignatureRequired", name, err)
			}
		}
		if rows, err := w.js.Inbox(ctx, w.key, 0); err != nil || len(rows) != 0 {
			t.Fatalf("inbox = %v, %v; want nothing offered", rows, err)
		}
		w.notApplied(t)
	})

	t.Run("an unsigned row in the inbox is never applied", func(t *testing.T) {
		for name, storage := range map[string]func(w *signedWorld) *thread.Storage{
			"held keys, definition without the flag": func(w *signedWorld) *thread.Storage { return w.keyed },
			"other keys": func(w *signedWorld) *thread.Storage {
				return w.open(t, thread.ApproverKeys(mustRing(t, otherKey)))
			},
		} {
			t.Run(name, func(t *testing.T) {
				w := newSignedWorld(t, open)
				w.inject(t)
				if _, err := mustWorker(t, storage(w), w.plain).Wake(ctx, w.key); err != nil {
					t.Fatalf("Wake: %v", err)
				}
				w.notApplied(t)
				if n := countKind(w.session(w.keyed), journal.KindDecision); n != 1 {
					t.Fatalf("decision records = %d, want the row kept as evidence", n)
				}
				w.inboxEmpty(t)
			})
		}
	})

	t.Run("a worker without approver keys cannot serve the session", func(t *testing.T) {
		w := newSignedWorld(t, open)
		w.inject(t)
		bare := w.open(t)
		worker := mustWorker(t, bare, w.plain)
		before := storedOf(w.session(w.keyed))
		_, err := worker.Wake(ctx, w.key)
		if !errors.Is(err, thread.ErrNoKeyring) || !errors.Is(err, thread.ErrNotServable) {
			t.Fatalf("Wake = %v, want ErrNoKeyring in the ErrNotServable class", err)
		}
		if _, err := worker.Compact(ctx, w.key); !errors.Is(err, thread.ErrNoKeyring) {
			t.Fatalf("Compact = %v, want ErrNoKeyring", err)
		}
		if after := storedOf(w.session(w.keyed)); len(after) != len(before) {
			t.Fatalf("records %d -> %d: the refused wake wrote", len(before), len(after))
		}
		w.notApplied(t)
		// The keyed Worker serves it: the row is evidence there.
		if _, err := mustWorker(t, w.keyed, w.plain).Wake(ctx, w.key); err != nil {
			t.Fatalf("Wake with approver keys: %v", err)
		}
		w.notApplied(t)
	})

	t.Run("a signature by a key the Storage does not hold is refused", func(t *testing.T) {
		w := newSignedWorld(t, open)
		s := w.session(w.keyed)
		foreign := signFor(t, ctx, s, otherKey, approveCall("call_1"))
		if _, err := submitSigned(ctx, s, foreign); !errors.Is(err, thread.ErrBadSignature) {
			t.Fatalf("DecideSigned under an unknown key = %v, want ErrBadSignature", err)
		}
		// A process that holds the other key offers it; the Worker,
		// which does not, keeps it as evidence.
		elsewhere := w.session(w.open(t, thread.ApproverKeys(mustRing(t, otherKey)), thread.ExternalWorkers()))
		if _, err := submitSigned(ctx, elsewhere, foreign); err != nil {
			t.Fatalf("DecideSigned where the key is held: %v", err)
		}
		if _, err := mustWorker(t, w.keyed, w.plain).Wake(ctx, w.key); err != nil {
			t.Fatalf("Wake: %v", err)
		}
		w.notApplied(t)
		// Signed by the held key: applied.
		mustDecideSigned(t, ctx, s, signFor(t, ctx, s, testKey, approveCall("call_1")))
		if _, err := mustWorker(t, w.keyed, w.plain).Wake(ctx, w.key); err != nil {
			t.Fatalf("Wake: %v", err)
		}
		w.ran1(t)
	})

	t.Run("the flag outlives every public call", func(t *testing.T) {
		w := newSignedWorld(t, open)
		s := w.session(w.keyed)
		if created, err := s.Start(ctx, w.plain); err != nil || created {
			t.Fatalf("Start attach under a definition without the flag = %v, %v", created, err)
		}
		if err := s.SetInfo(ctx, thread.Title("renamed"), thread.Metadata(map[string]string{"k": "v"})); err != nil {
			t.Fatal(err)
		}
		if !info(t, ctx, s).RequireSignedDecisions {
			t.Fatal("Info lost the flag after an attach and a SetInfo")
		}
		var waitID string
		for _, e := range mustEntries(t, s) {
			if e.Kind == journal.KindWait {
				waitID = e.ID
			}
		}
		f, err := s.Fork(ctx, waitID)
		if err != nil {
			t.Fatal(err)
		}
		if !info(t, ctx, f).RequireSignedDecisions {
			t.Fatal("the fork lost the flag")
		}
		var exported bytes.Buffer
		if err := s.Export(ctx, &exported); err != nil {
			t.Fatal(err)
		}
		other := over(t, open(t, w.clock.Now), thread.WithClock(w.clock), thread.ExternalWorkers())
		k, err := other.Import(ctx, &exported)
		if err != nil {
			t.Fatal(err)
		}
		imported := other.Session(k)
		if !info(t, ctx, imported).RequireSignedDecisions {
			t.Fatal("the import lost the flag")
		}
		if _, err := decideAll(ctx, imported, bind(imported, approveCall("call_1"))); !errors.Is(err, thread.ErrSignatureRequired) {
			t.Fatalf("unsigned Decide on the import = %v, want ErrSignatureRequired", err)
		}
	})

	t.Run("the tool's approval rule decides before any approval opens", func(t *testing.T) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		agent, ran := ruleAgent(1, func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() },
			wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
		signedDef, err := thread.Define("support", agent, thread.RequireSignedDecisions())
		if err != nil {
			t.Fatal(err)
		}
		st := over(t, js, thread.WithClock(clock), thread.ApproverKeys(testRing(t)))
		worker := mustWorker(t, st, signedDef)
		s := st.Session(thread.SessionKey{ID: "rule"})
		if _, err := s.Start(ctx, signedDef); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Send(ctx, core.User("refund it")); err != nil {
			t.Fatal(err)
		}
		if _, err := worker.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		if got := ran.snapshot(); len(got) != 1 || !got[0] {
			t.Fatalf("ran = %v, want the rule's approval applied", got)
		}
		var via []string
		for _, e := range audit(t, s) {
			if e.Kind == thread.AuditDecision {
				via = append(via, e.Via)
			}
		}
		if len(via) != 1 || via[0] != thread.ViaRule {
			t.Fatalf("decisions via %v, want one via the rule", via)
		}
	})

	t.Run("the serving definition's option counts for a session without the flag", func(t *testing.T) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
		plain, err := thread.Define("support", agent)
		if err != nil {
			t.Fatal(err)
		}
		signedNow, err := thread.Define("support", agent, thread.RequireSignedDecisions())
		if err != nil {
			t.Fatal(err)
		}
		st := over(t, js, thread.WithClock(clock), thread.ApproverKeys(testRing(t)))
		worker := mustWorker(t, st, signedNow) // the deploy added the flag
		s := st.Session(thread.SessionKey{ID: "before-the-deploy"})
		if _, err := s.Start(ctx, plain); err != nil {
			t.Fatal(err)
		}
		if created, err := s.Start(ctx, signedNow); err != nil || created {
			t.Fatalf("attach under the flagged definition = %v, %v", created, err)
		}
		if info(t, ctx, s).RequireSignedDecisions {
			t.Fatal("attaching under a definition with the flag set it")
		}
		if _, err := s.Send(ctx, core.User("refund it")); err != nil {
			t.Fatal(err)
		}
		if _, err := worker.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		if _, err := decideAll(ctx, s, bind(s, approveCall("call_1"))); err != nil {
			t.Fatalf("unsigned Decide on a session started before the flag: %v", err)
		}
		if _, err := worker.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		if got := ran.snapshot(); len(got) != 0 {
			t.Fatalf("ran = %v, want nothing: the definition asks for signed decisions", got)
		}
		mustDecideSigned(t, ctx, s, signFor(t, ctx, s, testKey, approveCall("call_1")))
		if _, err := worker.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		if got := ran.snapshot(); len(got) != 1 || !got[0] {
			t.Fatalf("ran = %v, want the signed approval applied", got)
		}
	})
	t.Run("an unsigned grant row in the inbox is never applied", func(t *testing.T) {
		agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"7"}`}), wefttest.Say("done"))
		w := newSignedSession(t, open, agent, ran, testRing(t))
		payload, err := journal.Marshal(map[string]string{"tool": "refund"})
		if err != nil {
			t.Fatal(err)
		}
		w.offerRaw(t, journal.InboxMsg{Kind: "grant", DedupeKey: "grant:injected", From: "mallory", Payload: payload})
		w.send(t) // the grant would have run call_1 at once; it parks
		w.notApplied(t)
		s := w.session(w.keyed)
		if gs, err := s.Grants(ctx); err != nil || len(gs) != 0 {
			t.Fatalf("Grants = %+v, %v; want none", gs, err)
		}
		if n, g := countKind(s, journal.KindInbox), countKind(s, journal.KindGrant); n != 1 || g != 0 {
			t.Fatalf("inbox notes %d, grant records %d; want the row kept as evidence, no grant", n, g)
		}
		w.inboxEmpty(t)
	})

	t.Run("an unsigned row never counts toward a quorum", func(t *testing.T) {
		alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
		agent, ran := quorumAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"7"}`}), wefttest.Say("done"))
		w := newSignedSession(t, open, agent, ran, mustRing(t, testKey, alice))
		w.send(t)
		s := w.session(w.keyed)
		mustDecideSigned(t, ctx, s, signFor(t, ctx, s, alice, approveCall("call_1")))
		if _, err := w.worker.Wake(ctx, w.key); err != nil {
			t.Fatalf("Wake: %v", err)
		}
		w.inject(t) // a second approver, unsigned
		if _, err := w.worker.Wake(ctx, w.key); err != nil {
			t.Fatalf("Wake: %v", err)
		}
		if ps := mustPending(t, s); len(ps) != 1 || ps[0].Call.ID != "call_1" {
			t.Fatalf("pending = %+v, want call_1 still open", ps)
		}
		if got := w.ran.snapshot(); len(got) != 0 {
			t.Fatalf("the call ran: %v", got)
		}
		if n := countKind(s, journal.KindDecision); n != 2 {
			t.Fatalf("decision records = %d, want alice's and the row kept as evidence", n)
		}
		w.inboxEmpty(t)
	})
}
