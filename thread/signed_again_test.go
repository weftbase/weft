package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// keyRollout is a store with two processes: one that holds every approver
// key, and one whose Workers do not hold alice's yet.
type keyRollout struct {
	js          journal.Store
	ahead, late *thread.Storage
	s           *thread.Session
	turn        *thread.Turn
	def         *thread.Definition
	ran         *argLog
	log         *bytes.Buffer
	ask         thread.ToolApproval
}

var (
	rollAlice = thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	rollBob   = thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
)

// logTo sends slog's default logger to buf until the test ends.
func logTo(t *testing.T, buf *bytes.Buffer) {
	was, out, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(was); log.SetOutput(out); log.SetFlags(flags) }) // SetDefault moved package log too
}

func newKeyRollout(t *testing.T, js journal.Store, opts ...core.ToolOption) *keyRollout {
	t.Helper()
	r := &keyRollout{js: js, ran: &argLog{}, log: &bytes.Buffer{}}
	logTo(t, r.log)
	r.ahead = over(t, js, thread.ApproverKeys(mustRing(t, rollAlice, rollBob)), thread.ExternalWorkers())
	r.late = over(t, js, thread.ApproverKeys(mustRing(t, rollBob)), thread.ExternalWorkers())
	r.def = mustDefineAs(t, "desk", oneCallAgent("desk", typedOrderTool(r.ran, opts...)), thread.RequireSignedDecisions())
	r.s = r.ahead.Session(thread.SessionKey{ID: "s"})
	if _, err := r.s.Start(t.Context(), r.def); err != nil {
		t.Fatal(err)
	}
	turn, err := r.s.Send(t.Context(), core.User("refund order 7"))
	if err != nil {
		t.Fatal(err)
	}
	r.turn = turn
	r.wake(t, r.ahead)
	r.ask = mustPending(t, r.s)[0]
	return r
}

func (r *keyRollout) wake(t *testing.T, st *thread.Storage) {
	t.Helper()
	if err := workerWake(t.Context(), st, r.s.Key(), r.def); err != nil {
		t.Fatal(err)
	}
}

func (r *keyRollout) sign(t *testing.T, k thread.ApproverKey, d core.Decision) thread.SignedDecision {
	t.Helper()
	sd, err := k.Sign(r.ask, d)
	if err != nil {
		t.Fatal(err)
	}
	return sd
}

func (r *keyRollout) submit(t *testing.T, sd thread.SignedDecision, times int) {
	t.Helper()
	for range times {
		if err := r.ahead.ToolApproval(sd.ApprovalID).Submit(t.Context(), sd); err != nil {
			t.Fatalf("Submit: %v", err)
		}
	}
}

func (r *keyRollout) rows(t *testing.T, want int) {
	t.Helper()
	rows, err := r.js.Inbox(t.Context(), r.s.Key(), 0)
	if err != nil || len(rows) != want {
		t.Fatalf("%d rows wait, %v; want %d", len(rows), err, want)
	}
}

// waited is what Submit with WaitApplied returns while st's Worker wakes
// the session once the row is there.
func (r *keyRollout) waited(t *testing.T, sd thread.SignedDecision, st *thread.Storage) error {
	t.Helper()
	got := make(chan error, 1)
	go func() { got <- r.ahead.ToolApproval(sd.ApprovalID).Submit(bounded(t), sd, thread.WaitApplied()) }()
	for {
		select {
		case err := <-got:
			return err
		case <-time.After(time.Millisecond):
		}
		if rows, err := r.js.Inbox(t.Context(), r.s.Key(), 0); err != nil {
			t.Fatal(err)
		} else if len(rows) > 0 {
			r.wake(t, st)
		}
	}
}

func (r *keyRollout) refusals(t *testing.T) []error {
	t.Helper()
	var out []error
	for _, e := range audit(t, r.s) {
		if e.Kind == thread.AuditDecision {
			out = append(out, e.Refused)
		}
	}
	return out
}

// A Worker that does not hold a new approver's key yet takes her decision:
// it cannot apply it. Submitted again, the same decision is one new row,
// and a Worker with the key applies it.
func TestSignedDecisionAgainAfterAWorkerWithoutTheKey(t *testing.T) {
	for name, c := range map[string]struct {
		sign func(t *testing.T, r *keyRollout) thread.SignedDecision
		ran  int
	}{
		"approve": {func(t *testing.T, r *keyRollout) thread.SignedDecision {
			return r.sign(t, rollAlice, core.ApproveToolCall("c1"))
		}, 1},
		"always": {func(t *testing.T, r *keyRollout) thread.SignedDecision {
			sd, err := rollAlice.SignApproveAlways(r.ask)
			if err != nil {
				t.Fatal(err)
			}
			return sd
		}, 1},
		"edit": {func(t *testing.T, r *keyRollout) thread.SignedDecision {
			return r.sign(t, rollAlice, core.EditToolCall("c1", []byte(`{"order_id":"8"}`)))
		}, 1},
		"deny": {func(t *testing.T, r *keyRollout) thread.SignedDecision {
			return r.sign(t, rollAlice, core.DenyToolCall("c1", "not this one"))
		}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				r := newKeyRollout(t, open(t, time.Now), core.AllowAlways())
				sd := c.sign(t, r)
				r.submit(t, sd, 2)
				r.rows(t, 1)
				r.wake(t, r.late)
				r.rows(t, 0)
				var lines []string
				for l := range strings.Lines(r.log.String()) {
					if strings.Contains(l, "an answer to an approval was not applied") {
						lines = append(lines, l)
					}
				}
				if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], "does not hold the approver key") || !strings.Contains(lines[0], "key=alice") ||
					!strings.Contains(lines[0], "reason=bad_signature") || !strings.Contains(lines[0], "session=s ") || !strings.Contains(lines[0], "approval="+r.ask.ID) {
					t.Errorf("the Worker's log: %q", lines)
				}
				for _, content := range []string{"order", "refund", "not this one", sd.Sig} {
					if strings.Contains(fmt.Sprint(lines), content) {
						t.Errorf("the log holds %q: %q", content, lines)
					}
				}
				if a, err := r.ahead.ToolApproval(r.ask.ID).Info(t.Context()); err != nil || a.State != thread.ToolApprovalOpen {
					t.Fatalf("Info = %+v, %v; want it open", a, err)
				}
				// Again to a Worker without the key: WaitApplied tells of this
				// row, not of the one before.
				if err := r.waited(t, sd, r.late); !errors.Is(err, thread.ErrBadSignature) || !strings.Contains(err.Error(), "submit it again") {
					t.Errorf("WaitApplied = %v", err)
				}
				r.submit(t, sd, 10)
				r.rows(t, 1)
				if err := r.waited(t, sd, r.ahead); err != nil {
					t.Errorf("WaitApplied once a Worker has the key: %v", err)
				}
				r.wake(t, r.ahead)
				if res, err := r.turn.Wait(bounded(t)); err != nil {
					t.Errorf("the turn: %+v, %v", res, err)
				}
				if a, err := r.ahead.ToolApproval(r.ask.ID).Info(t.Context()); err != nil || a.State == thread.ToolApprovalOpen || a.DecidedBy != "alice" {
					t.Errorf("Info = %+v, %v; want alice's answer", a, err)
				}
				// Applied: the same decision is a repeat from now on.
				r.submit(t, sd, 3)
				if err := r.ahead.ToolApproval(sd.ApprovalID).Submit(t.Context(), sd, thread.WaitApplied()); err != nil {
					t.Errorf("after it applied: %v", err)
				}
				r.rows(t, 0)
				if got := r.refusals(t); len(got) != 3 || !errors.Is(got[0], thread.ErrBadSignature) || !errors.Is(got[1], thread.ErrBadSignature) || got[2] != nil {
					t.Errorf("the audit: %v", got)
				}
				if got := r.ran.snapshot(); len(got) != c.ran {
					t.Errorf("the tool ran %v, want %d times", got, c.ran)
				}
			})
		})
	}
}

// Under a quorum each approver still counts once, however often a decision
// was submitted again.
func TestSignedDecisionAgainCountsOnce(t *testing.T) {
	r := newKeyRollout(t, memstore.New(time.Now), core.RequireApprovers(2))
	alice, bob := r.sign(t, rollAlice, core.ApproveToolCall("c1")), r.sign(t, rollBob, core.ApproveToolCall("c1"))
	r.submit(t, alice, 1)
	r.wake(t, r.late)
	// Two senders of the one decision are two rows.
	for _, who := range []string{"relay-1", "relay-2"} {
		if err := r.ahead.ToolApproval(alice.ApprovalID).Submit(t.Context(), alice, thread.Actor(who)); err != nil {
			t.Fatal(err)
		}
	}
	r.rows(t, 2)
	r.wake(t, r.ahead)
	if a, err := r.ahead.ToolApproval(r.ask.ID).Info(t.Context()); err != nil || a.State != thread.ToolApprovalOpen || fmt.Sprint(a.Approved) != "[alice]" {
		t.Fatalf("Info = %+v, %v; want it open with alice counted once", a, err)
	}
	r.submit(t, alice, 3)
	r.rows(t, 0)
	if got := r.ran.snapshot(); len(got) != 0 {
		t.Fatalf("the call ran with one approver: %v", got)
	}
	r.submit(t, bob, 1)
	r.wake(t, r.ahead)
	if got := r.ran.snapshot(); len(got) != 1 {
		t.Errorf("the call ran %d times", len(got))
	}
}

// An "always" that waited while the tool lost its permission is refused:
// the Worker logs the approval and the reason, for an unsigned one too.
func TestRefusedAlwaysIsLogged(t *testing.T) {
	for _, signed := range []bool{true, false} {
		r := &keyRollout{js: memstore.New(time.Now), ran: &argLog{}, log: &bytes.Buffer{}}
		logTo(t, r.log)
		r.ahead = over(t, r.js, thread.ApproverKeys(mustRing(t, rollAlice)), thread.ExternalWorkers())
		def := func(o ...core.ToolOption) *thread.Definition {
			return mustDefineAs(t, "desk", oneCallAgent("desk", typedOrderTool(r.ran, o...)))
		}
		r.def = def(core.AllowAlways())
		r.s = r.ahead.Session(thread.SessionKey{ID: "s"})
		if _, err := r.s.Start(t.Context(), r.def); err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.Send(t.Context(), core.User("refund order 7")); err != nil {
			t.Fatal(err)
		}
		r.wake(t, r.ahead)
		r.ask = mustPending(t, r.s)[0]
		h := r.ahead.ToolApproval(r.ask.ID)
		var err error
		if signed {
			var sd thread.SignedDecision
			if sd, err = rollAlice.SignApproveAlways(r.ask); err == nil {
				err = h.Submit(t.Context(), sd)
			}
		} else {
			err = h.ApproveAlways(t.Context(), thread.Actor("ann@example.com"))
		}
		if err != nil {
			t.Fatal(err)
		}
		r.log.Reset()
		r.def = def()
		r.wake(t, r.ahead)
		got := r.log.String()
		if strings.Count(got, "was not applied") != 1 || !strings.Contains(got, "reason=always_not_allowed") || !strings.Contains(got, "approval="+r.ask.ID) {
			t.Errorf("signed %v: the log: %s", signed, got)
		}
		if strings.Contains(got, "refund") || strings.Contains(got, "order_id") || strings.Contains(got, "ann@") {
			t.Errorf("signed %v: the log holds content: %s", signed, got)
		}
	}
}

// A signed "always" whose key left the ring decides nothing, and Grants
// says so; a Storage without keys cannot tell.
func TestInertWithoutAValidSignature(t *testing.T) {
	r := newKeyRollout(t, memstore.New(time.Now), core.AllowAlways())
	sd, err := rollAlice.SignApproveAlways(r.ask)
	if err != nil {
		t.Fatal(err)
	}
	r.submit(t, sd, 1)
	r.wake(t, r.ahead)
	for name, c := range map[string]struct {
		st    *thread.Storage
		inert bool
	}{
		"the key":         {r.ahead, false},
		"the key is gone": {r.late, true},
		"no keys":         {over(t, r.js, thread.ExternalWorkers()), false},
	} {
		gs, err := c.st.Session(r.s.Key()).Grants(t.Context())
		if err != nil || len(gs) != 1 || gs[0].Inert != c.inert {
			t.Errorf("%s: %+v, %v; want one grant, inert %v", name, gs, err, c.inert)
		}
	}
}

// A deny grant needs no signature: it decides, and is not Inert, in a
// session that requires signatures too.
func TestDenyGrantInASignedSessionIsNotInert(t *testing.T) {
	r := &keyRollout{js: memstore.New(time.Now), ran: &argLog{}}
	keys := thread.ApproverKeys(mustRing(t, rollAlice))
	from := over(t, r.js, keys, thread.ExternalWorkers())
	r.def = mustDefineAs(t, "desk", oneCallAgent("desk", typedOrderTool(r.ran)))
	r.s = from.Session(thread.SessionKey{ID: "s"})
	if _, err := r.s.Start(t.Context(), r.def); err != nil {
		t.Fatal(err)
	}
	if _, err := r.s.Grant(t.Context(), thread.Grant{Tool: "refund", Deny: true}, thread.IdempotencyKey("no")); err != nil {
		t.Fatal(err)
	}
	r.wake(t, from)
	s := moved(t, r.s, over(t, memstore.New(time.Now), keys, thread.ExternalWorkers()), func(x *journal.Exported) {
		var h map[string]any
		if err := json.Unmarshal(x.Header, &h); err != nil {
			t.Fatal(err)
		}
		h["flags"] = map[string]string{"require_signed": "true"}
		b, err := json.Marshal(h)
		if err != nil {
			t.Fatal(err)
		}
		if x.Header, err = journal.Canonicalize(b); err != nil {
			t.Fatal(err)
		}
		*x, _ = stripMessageTurns(t, *x) // the chain follows the header
	})
	if gs, err := s.Grants(t.Context()); err != nil || len(gs) != 1 || !gs[0].Grant.Deny || gs[0].Inert {
		t.Errorf("Grants = %+v, %v; want the deny grant, not inert", gs, err)
	}
}

// Refused for a reason of its own once a Worker could verify it, a
// decision is answered for good.
func TestSignedDecisionAgainRefusedForGood(t *testing.T) {
	r := newKeyRollout(t, memstore.New(time.Now))
	sd := r.sign(t, rollAlice, core.EditToolCall("c1", []byte(`{"order_id":8}`))) // the tool takes a string
	r.submit(t, sd, 1)
	r.wake(t, r.late)
	if err := r.waited(t, sd, r.ahead); !errors.Is(err, core.ErrInvalidDecision) {
		t.Errorf("WaitApplied = %v, want the edit refused", err)
	}
	r.submit(t, sd, 3)
	r.rows(t, 0)
	if err := r.ahead.ToolApproval(sd.ApprovalID).Submit(t.Context(), sd, thread.WaitApplied()); !errors.Is(err, core.ErrInvalidDecision) {
		t.Errorf("again = %v, want the same reason", err)
	}
	r.submit(t, r.sign(t, rollAlice, core.ApproveToolCall("c1")), 1)
	r.wake(t, r.ahead)
	if got := r.ran.snapshot(); len(got) != 1 {
		t.Errorf("ran %v, want once", got)
	}
}

// Alice is counted. Bob's decision is taken by a Worker without alice's key,
// where the quorum cannot be verified. Submitted again it counts, once a
// Worker with both keys takes it.
func TestSignedDecisionAgainAfterAQuorumNotVerified(t *testing.T) {
	r := newKeyRollout(t, memstore.New(time.Now), core.RequireApprovers(2))
	r.submit(t, r.sign(t, rollAlice, core.ApproveToolCall("c1")), 1)
	r.wake(t, r.ahead)
	bob := r.sign(t, rollBob, core.ApproveToolCall("c1"))
	r.log.Reset()
	r.submit(t, bob, 1)
	r.wake(t, r.late)
	if got := r.log.String(); strings.Count(got, "was not applied") != 1 || !strings.Contains(got, "reason=quorum_unverified") || !strings.Contains(got, "approval="+r.ask.ID) {
		t.Errorf("the log: %s", got)
	}
	// A Storage without alice's key cannot tell that it would count: the
	// refusal stands there, and nothing is written.
	late := r.late.ToolApproval(bob.ApprovalID)
	for range 3 {
		if err := late.Submit(t.Context(), bob); err != nil {
			t.Fatal(err)
		}
	}
	if err := late.Submit(t.Context(), bob, thread.WaitApplied()); !errors.Is(err, thread.ErrNotApplied) || !strings.Contains(err.Error(), "submit it again") {
		t.Errorf("WaitApplied = %v, want the refusal", err)
	}
	r.rows(t, 0)
	r.submit(t, bob, 10)
	r.rows(t, 1)
	r.wake(t, r.ahead)
	if got := r.ran.snapshot(); len(got) != 1 {
		t.Fatalf("the call ran %d times, want once", len(got))
	}
	r.submit(t, bob, 3)
	r.rows(t, 0)
}

// The tool asks for more approvers since: no signature of this approval can
// complete it, and submitting again writes nothing.
func TestSignedDecisionAgainAfterTheNumberWasRaised(t *testing.T) {
	r := newKeyRollout(t, memstore.New(time.Now), core.RequireApprovers(2))
	r.submit(t, r.sign(t, rollAlice, core.ApproveToolCall("c1")), 1)
	r.wake(t, r.ahead)
	r.def = mustDefineAs(t, "desk", oneCallAgent("desk", typedOrderTool(r.ran, core.RequireApprovers(3))), thread.RequireSignedDecisions())
	bob := r.sign(t, rollBob, core.ApproveToolCall("c1"))
	r.log.Reset()
	if err := r.waited(t, bob, r.ahead); !errors.Is(err, thread.ErrNotApplied) {
		t.Errorf("WaitApplied = %v, want ErrNotApplied", err)
	}
	if got := r.log.String(); strings.Count(got, "was not applied") != 1 || !strings.Contains(got, "reason=quorum ") {
		t.Errorf("the log: %s", got)
	}
	r.submit(t, bob, 3)
	r.rows(t, 0)
}

// Another answer closed the approval, or an edit moved it on, before the
// decision came again: it stays without effect, and no row is written.
func TestSignedDecisionAgainAfterAnotherAnswer(t *testing.T) {
	for name, other := range map[string]core.Decision{
		"denied": core.DenyToolCall("c1", "no"),
		"edited": core.EditToolCall("c1", []byte(`{"order_id":"8"}`)),
	} {
		t.Run(name, func(t *testing.T) {
			r := newKeyRollout(t, memstore.New(time.Now), core.RequireApprovers(2))
			alice := r.sign(t, rollAlice, core.ApproveToolCall("c1"))
			r.submit(t, alice, 1)
			r.wake(t, r.late)
			r.submit(t, r.sign(t, rollBob, other), 1)
			r.wake(t, r.ahead)
			for range 3 {
				if err := r.ahead.ToolApproval(alice.ApprovalID).Submit(t.Context(), alice); !errors.Is(err, thread.ErrApprovalClosed) {
					t.Errorf("Submit = %v, want ErrApprovalClosed", err)
				}
			}
			r.rows(t, 0)
			if got := r.ran.snapshot(); len(got) != 0 {
				t.Errorf("the call ran: %v", got)
			}
		})
	}
}

// A fork asks under its own secret, an import goes on where the session
// was, and an erased session takes nothing.
func TestSignedDecisionAgainInAnotherLife(t *testing.T) {
	lost := func(t *testing.T) (*keyRollout, thread.SignedDecision) {
		r := newKeyRollout(t, memstore.New(time.Now))
		sd := r.sign(t, rollAlice, core.ApproveToolCall("c1"))
		r.submit(t, sd, 1)
		r.wake(t, r.late)
		return r, sd
	}
	t.Run("fork", func(t *testing.T) {
		r, sd := lost(t)
		all := mustEntries(t, r.s)
		f, err := r.s.Fork(t.Context(), all[len(all)-1].ID)
		if err != nil {
			t.Fatal(err)
		}
		r.wake2(t, f)
		a := mustPending(t, f)[0]
		moved := sd
		moved.ApprovalID = a.ID
		if err := r.ahead.ToolApproval(a.ID).Submit(t.Context(), moved); !errors.Is(err, thread.ErrBadSignature) {
			t.Errorf("the origin's decision in the fork: %v", err)
		}
		own, err := rollAlice.Sign(a, core.ApproveToolCall("c1"))
		if err != nil {
			t.Fatal(err)
		}
		if err := r.ahead.ToolApproval(a.ID).Submit(t.Context(), own); err != nil {
			t.Fatal(err)
		}
		r.wake2(t, f)
		if got := r.ran.snapshot(); len(got) != 1 {
			t.Errorf("ran %v, want once, in the fork", got)
		}
	})
	t.Run("import", func(t *testing.T) {
		r, sd := lost(t)
		var file bytes.Buffer
		if err := r.s.Export(t.Context(), &file); err != nil {
			t.Fatal(err)
		}
		r.js = memstore.New(time.Now)
		r.ahead = over(t, r.js, thread.ApproverKeys(mustRing(t, rollAlice, rollBob)), thread.ExternalWorkers())
		if _, err := r.ahead.Import(t.Context(), &file); err != nil {
			t.Fatal(err)
		}
		r.s = r.ahead.Session(r.s.Key())
		r.submit(t, sd, 3)
		r.rows(t, 1)
		r.wake(t, r.ahead)
		r.submit(t, sd, 1)
		r.rows(t, 0)
		if got := r.ran.snapshot(); len(got) != 1 {
			t.Errorf("ran %v, want once", got)
		}
	})
	t.Run("erase", func(t *testing.T) {
		r, sd := lost(t)
		if err := removed(r.s.Erase(t.Context(), "ops")); err != nil {
			t.Fatal(err)
		}
		if err := r.ahead.ToolApproval(sd.ApprovalID).Submit(context.Background(), sd); !errors.Is(err, thread.ErrErased) {
			t.Errorf("Submit = %v, want ErrErased", err)
		}
	})
}

func (r *keyRollout) wake2(t *testing.T, s *thread.Session) {
	t.Helper()
	if err := workerWake(t.Context(), r.ahead, s.Key(), r.def); err != nil {
		t.Fatal(err)
	}
}

// atStep runs fn before the n-th call of the store, once.
type atStep struct {
	journal.Store
	n  atomic.Int32
	fn func()
}

func (s *atStep) step() {
	if s.n.Add(-1) == 0 {
		s.fn()
	}
}

func (s *atStep) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	s.step()
	return s.Store.Stat(ctx, k)
}

func (s *atStep) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	s.step()
	return s.Store.Read(ctx, k, after, limit)
}

func (s *atStep) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	s.step()
	return s.Store.Inbox(ctx, k, limit)
}

func (s *atStep) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	s.step()
	return s.Store.Offer(ctx, k, m)
}

// A decision a Worker could not verify waits as a new row, and a Worker with
// the key applies that row while the decision is submitted once more:
// wherever in that Submit it happens, WaitApplied says it was applied.
func TestSignedDecisionAgainWhileItIsApplied(t *testing.T) {
	for n := int32(1); ; n++ {
		r := newKeyRollout(t, memstore.New(time.Now))
		sd := r.sign(t, rollAlice, core.ApproveToolCall("c1"))
		r.submit(t, sd, 1)
		r.wake(t, r.late)
		r.submit(t, sd, 1)
		r.rows(t, 1)
		woken := false
		js := &atStep{Store: r.js, fn: func() { woken = true; r.wake(t, r.ahead) }}
		st := over(t, js, thread.ApproverKeys(mustRing(t, rollAlice)), thread.ExternalWorkers())
		js.n.Store(n)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		err := st.ToolApproval(sd.ApprovalID).Submit(ctx, sd, thread.WaitApplied())
		cancel()
		if !woken {
			if n < 5 {
				t.Fatalf("Submit made only %d store calls", n-1)
			}
			return
		}
		if err != nil {
			t.Errorf("applied at store call %d: WaitApplied = %v", n, err)
		}
		if got := r.ran.snapshot(); len(got) != 1 {
			t.Errorf("applied at store call %d: the tool ran %d times", n, len(got))
		}
		if n > 40 { // the follow goes on reading
			return
		}
	}
}

// Two senders submit one signed decision, and a Worker applies the first
// one's: the second is told that the decision applied, wherever in its Submit
// that happens, as a Submit after it is; when the Worker refused the first, the
// second is told why. Another answer that closed the
// approval first is still ErrApprovalClosed.
func TestSignedDecisionOfTwoSenders(t *testing.T) {
	for name, tc := range map[string]struct {
		first  func(r *keyRollout) thread.SignedDecision // applied first
		second func(r *keyRollout) thread.SignedDecision
		opts   []core.ToolOption
		want   error
	}{
		"same approve": {
			first:  func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.ApproveToolCall("c1")) },
			second: func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.ApproveToolCall("c1")) },
		},
		"same edit": {
			first: func(r *keyRollout) thread.SignedDecision {
				return r.sign(t, rollAlice, core.EditToolCall("c1", []byte(`{"order_id":"8"}`)))
			},
			second: func(r *keyRollout) thread.SignedDecision {
				return r.sign(t, rollAlice, core.EditToolCall("c1", []byte(`{"order_id":"8"}`)))
			},
		},
		"same approve, counted": {
			first:  func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.ApproveToolCall("c1")) },
			second: func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.ApproveToolCall("c1")) },
			opts:   []core.ToolOption{core.RequireApprovers(2)},
		},
		"another key's approve": {
			first:  func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollBob, core.ApproveToolCall("c1")) },
			second: func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.ApproveToolCall("c1")) },
			want:   thread.ErrApprovalClosed,
		},
		"same edit, refused by the tool": {
			first: func(r *keyRollout) thread.SignedDecision {
				return r.sign(t, rollAlice, core.EditToolCall("c1", []byte(`{"order_id":8}`)))
			},
			second: func(r *keyRollout) thread.SignedDecision {
				return r.sign(t, rollAlice, core.EditToolCall("c1", []byte(`{"order_id":8}`)))
			},
			want: core.ErrInvalidDecision,
		},
		"a deny": {
			first:  func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.DenyToolCall("c1", "no")) },
			second: func(r *keyRollout) thread.SignedDecision { return r.sign(t, rollAlice, core.ApproveToolCall("c1")) },
			want:   thread.ErrApprovalClosed,
		},
	} {
		t.Run(name, func(t *testing.T) {
			raced := false
			for n := int32(1); n <= 10; n++ {
				r := newKeyRollout(t, memstore.New(time.Now), tc.opts...)
				first, second := tc.first(r), tc.second(r)
				r.submit(t, first, 1)
				woken, offered := false, false
				js := &atStep{Store: r.js}
				var late sync.WaitGroup
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				js.fn = func() {
					rows, err := r.js.Inbox(t.Context(), r.s.Key(), 0)
					if err != nil {
						t.Error(err)
					}
					woken, offered = true, len(rows) == 2
					r.wake(t, r.ahead)
					if offered {
						return
					}
					late.Go(func() { // the second row, if one comes, needs a wake of its own
						for ctx.Err() == nil {
							if rows, _ := r.js.Inbox(t.Context(), r.s.Key(), 0); len(rows) > 0 {
								if err := workerWake(t.Context(), r.ahead, r.s.Key(), r.def); err != nil {
									t.Error(err)
								}
								return
							}
							time.Sleep(time.Millisecond)
						}
					})
				}
				st := over(t, js, thread.ApproverKeys(mustRing(t, rollAlice, rollBob)), thread.ExternalWorkers())
				js.n.Store(n)
				err := st.ToolApproval(second.ApprovalID).Submit(ctx, second, thread.Actor("relay"), thread.WaitApplied())
				cancel()
				late.Wait()
				if !woken {
					t.Fatalf("Submit made only %d store calls", n-1)
				}
				raced = raced || offered
				if !errors.Is(err, tc.want) || tc.want == nil && err != nil {
					t.Errorf("applied at store call %d: WaitApplied = %v, want %v", n, err, tc.want)
				}
			}
			if !raced {
				t.Error("no run had both rows waiting at the wake")
			}
		})
	}
}
