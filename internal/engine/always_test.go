package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// alwaysEnv is a money session, its calls asked again at each message.
type alwaysEnv struct {
	*moneyEnv
	signed bool
	turns  int
}

func newAlwaysEnv(t *testing.T, backend string, signed, always bool, calls ...Call) *alwaysEnv {
	shape := Tool{Class: journal.ClassKeyed, Approval: true, Always: always, Sequential: true}
	return &alwaysEnv{moneyEnv: newMoneyEnvOn(t, backend, nil, shape, calls...), signed: signed, turns: 1}
}

func (a *alwaysEnv) always(on bool) {
	for i := range a.tools {
		a.tools[i].Always = on
	}
}

func (a *alwaysEnv) worker(hook func(Boundary) bool) Worker {
	w := a.moneyEnv.worker(hook)
	w.RequireSigned = a.signed
	w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
		if len(toolResults(req.Transcript)) >= a.turns*len(a.calls) {
			return Say("done"), nil
		}
		return CallTools(a.calls...), nil
	})
	return w
}

// answer approves the open calls, once or always.
func (a *alwaysEnv) answer(key string, always bool) error {
	for id, ts := range a.fold().Steps {
		if !ts.Open() {
			continue
		}
		d := DecisionFor(ts.Wait, OutcomeApprove)
		d.Always = always
		sk := SigningKey{}
		if a.signed {
			sk = SigningKey{ID: "dk1", Key: decKey}
		}
		if _, err := (Inbox{Store: a.store}).Decide(ctx, a.k, user, key+id, d, sk); err != nil {
			return err
		}
	}
	return nil
}

func (a *alwaysEnv) again() {
	a.turns++
	a.offer("again", "again")
}

// last is the first call of the latest message.
func (a *alwaysEnv) last() *ToolStep {
	s := a.fold()
	m := s.Turn().Models
	for i := len(m) - 1; i >= 0; i-- {
		if len(m[i].Tools) > 0 {
			return s.Steps[m[i].Tools[0]]
		}
	}
	a.t.Fatal("no call")
	return nil
}

// A standing approval given while the tool permitted one decides no call
// once the worker's tool does not: one that had not started is denied, one
// that had finishes. A call approved for once, and a tool that asks nobody
// any more, are as before. Signed sessions and unsigned ones do the same.
func TestStandingApprovalEndsWithThePermission(t *testing.T) {
	// The two calls have their intents, and neither its started mark.
	unstarted := func(b Boundary) bool { return b.Kind == BAppendBefore && b.Step != "" && callOf(b.Step) == "c1" }
	for i := range 4 {
		signed, backend := i%2 == 1, backends[i/2]
		for _, tc := range []struct {
			name   string
			dies   func(Boundary) bool // where the wake that uses the grant dies
			change func(*alwaysEnv)
			runs   int  // 2 before
			asks   bool // the first call waits for a person
			denied bool
		}{
			{name: "permitted", change: func(*alwaysEnv) {}, runs: 4},
			{name: "before the call", change: func(a *alwaysEnv) { a.always(false) }, runs: 2, asks: true},
			{name: "a quorum now", change: func(a *alwaysEnv) { a.tools[0].Quorum = 2 }, runs: 2, asks: true},
			{name: "before it started", dies: unstarted, change: func(a *alwaysEnv) { a.always(false) }, runs: 2, denied: true},
			{name: "before it started, asks nobody now", dies: unstarted,
				change: func(a *alwaysEnv) { a.tools[0].Approval, a.tools[0].Always = false, false }, runs: 4},
			// Its outcome is not known: finished under its key. The second
			// call had not started.
			{name: "after it ran", dies: func(b Boundary) bool { return b.Kind == BToolAfter }, change: func(a *alwaysEnv) { a.always(false) }, runs: 4},
		} {
			t.Run(fmt.Sprintf("%s/signed %v/%s", backend, signed, tc.name), func(t *testing.T) {
				a := newAlwaysEnv(t, backend, signed, true, money("c1", "refund", "100"), money("c2", "refund", "200"))
				a.wake(a.worker(nil))
				if err := a.answer("d1", true); err != nil {
					t.Fatal(err)
				}
				a.wake(a.worker(nil))
				if len(a.ran) != 2 || len(a.fold().Grants) != 2 {
					t.Fatalf("ran %v, grants %v", a.ran, a.fold().Grants)
				}
				a.again()
				if tc.dies != nil {
					if err := a.worker(tc.dies).Wake(ctx, a.k); !errors.Is(err, ErrKilled) {
						t.Fatalf("the first wake: %v", err)
					}
				}
				tc.change(a)
				a.clk.Add(ttl)
				a.wake(a.worker(nil))
				if len(a.ran) != tc.runs {
					t.Errorf("ran %v, want %d", a.ran, tc.runs)
				}
				call := a.last()
				if call.Open() != tc.asks {
					t.Errorf("waits for a person: %v, want %v", call.Open(), tc.asks)
				}
				if tc.asks && call.Wait.Head.Always {
					t.Error("the new wait says that always is allowed")
				}
				res, _ := call.Settled()
				if (res.Status == journal.ToolDenied) != tc.denied || tc.denied && !strings.Contains(string(res.Payload), "no longer takes a standing approval; the call was not run. If it is still needed, call it again: a person is asked then") {
					t.Errorf("result %s %s, denied: want %v", res.Status, res.Payload, tc.denied)
				}
			})
		}
	}
}

// An approve always needs the wait and the worker's own tool: refused at
// the inbox when the wait does not permit it, and kept as evidence when it
// gets past. The approval stays open for an approve.
func TestApproveAlwaysNeedsWaitAndTool(t *testing.T) {
	for _, signed := range []bool{false, true} {
		for _, tc := range []struct {
			name       string
			wait, tool bool
		}{
			{"neither", false, false},
			{"the tool alone", false, true}, // a wait of an older weft
			{"the wait alone", true, false}, // a deploy, or a wait changed in the store
		} {
			t.Run(map[bool]string{false: "unsigned/", true: "signed/"}[signed]+tc.name, func(t *testing.T) {
				a := newAlwaysEnv(t, "memory", signed, tc.wait, money("c1", "refund", "100"))
				a.wake(a.worker(nil))
				if got := a.waitOf("refund").Head.Always; got != tc.wait {
					t.Fatalf("the wait says always %v, want %v", got, tc.wait)
				}
				err := a.answer("d1", true)
				if tc.wait != (err == nil) || err != nil && !errors.Is(err, ErrAlwaysNotAllowed) {
					t.Fatalf("Decide = %v", err)
				}
				if err != nil {
					if n := len(a.inbox()); n != 0 {
						t.Fatalf("%d rows offered with the refusal", n)
					}
					if !strings.Contains(err.Error(), `"refund"`) || !strings.Contains(err.Error(), "weft.AllowAlways") {
						t.Errorf("the error does not say what to do: %v", err)
					}
					a.rawAlways()
				}
				a.always(tc.tool)
				a.wake(a.worker(nil))
				s := a.fold()
				if len(a.ran) != 0 || len(s.Grants) != 0 || !a.last().Open() {
					t.Fatalf("ran %v, grants %v, open %v", a.ran, s.Grants, a.last().Open())
				}
				if why := a.refusal(); why != RefusedAlwaysNotAllowed {
					t.Errorf("refused as %q", why)
				}
				// The approval says so from then on.
				if a.waitOf("refund").Head.Always {
					t.Error("the approval still permits always")
				}
				if err := a.answer("d2", false); err != nil {
					t.Fatal(err)
				}
				a.wake(a.worker(nil))
				if len(a.ran) != 1 {
					t.Errorf("ran %v after an approve", a.ran)
				}
			})
		}
	}
}

// rawAlways offers an approve always past the inbox's checks, as another
// weft does.
func (a *alwaysEnv) rawAlways() {
	a.t.Helper()
	d := DecisionFor(a.waitOf("refund"), OutcomeApprove)
	d.Always = true
	h := journal.DecisionHead{WaitID: d.WaitID, Commitment: d.Commitment, Outcome: d.Outcome, Always: true}
	if a.signed {
		sd, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, a.k, d)
		if err != nil {
			a.t.Fatal(err)
		}
		h.Sig = sd.Sig
	}
	head, err := journal.CanonicalHead(h)
	if err != nil {
		a.t.Fatal(err)
	}
	a.offerRaw(journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:raw", From: "user", Target: d.Step, Head: head})
}

// refusal is why the first decision was kept as evidence.
func (a *alwaysEnv) refusal() Refusal {
	rs := a.read()
	i := slices.IndexFunc(rs, func(r journal.StoredRecord) bool { return r.Kind == journal.KindDecision })
	if i < 0 {
		return ""
	}
	s := a.fold()
	_, _, why, _ := JudgeAnswer(&View{Header: journal.Header{Namespace: a.k.Namespace, ID: a.k.ID}, Records: rs, State: &s}, rs[i], time.Time{}, nil)
	return why
}

// A call approved once, not started when the process died, runs after a
// restart: its tool never permitted a standing approval.
func TestApprovedOnceIsNotWithdrawn(t *testing.T) {
	for _, signed := range []bool{false, true} {
		a := newAlwaysEnv(t, "memory", signed, false, money("c1", "refund", "100"), money("c2", "refund", "200"))
		a.wake(a.worker(nil))
		if err := a.answer("d1", false); err != nil {
			t.Fatal(err)
		}
		started := 0
		if err := a.worker(func(b Boundary) bool {
			if b.Kind == BToolAfter {
				started++
			}
			return started == 1
		}).Wake(ctx, a.k); !errors.Is(err, ErrKilled) {
			t.Fatal(err)
		}
		a.clk.Add(ttl)
		a.wake(a.worker(nil))
		for id, ts := range a.fold().Steps {
			if res, _ := ts.Settled(); res.Status != journal.ToolOK {
				t.Errorf("signed %v: %s ended %s %s", signed, id, res.Status, res.Payload)
			}
		}
	}
}

// A granted subagent call whose child was never created is denied once the
// tool permits no standing approval.
func TestWithdrawnSubagentIsNotCreated(t *testing.T) {
	for i := range 4 {
		signed, backend := i%2 == 1, backends[i/2]
		t.Run(fmt.Sprintf("%s/signed %v", backend, signed), func(t *testing.T) {
			a := newAlwaysEnv(t, backend, signed, true, money("c1", "refund", "100"))
			subagent := ChildTool("refund", a.tools[0].Schema, RunsAgent(testChildAgent))
			subagent.Approval, subagent.Always, subagent.Timeout = true, true, time.Minute
			a.tools[0] = subagent
			a.wake(a.worker(nil))
			if err := a.answer("d1", true); err != nil {
				t.Fatal(err)
			}
			a.wake(a.worker(nil))
			a.clk.Add(2 * time.Minute) // the first subagent never answers
			a.wake(a.worker(nil))
			a.again()
			if err := a.worker(func(b Boundary) bool { return b.Kind == BChildBefore }).Wake(ctx, a.k); !errors.Is(err, ErrKilled) {
				t.Fatal(err)
			}
			if c := a.last(); c.Open() || len(c.Current().Head.Authz) != 1 {
				t.Fatalf("the call was not granted: %+v", c)
			}
			step := a.last().Step
			a.clk.Add(ttl)
			a.always(false)
			a.wake(a.worker(nil))
			if res, _ := a.fold().Steps[step].Settled(); res.Status != journal.ToolDenied {
				t.Errorf("the call ended %q %s, want denied", res.Status, res.Payload)
			}
		})
	}
}

// The new wait of an edit keeps the quorum of the call: it permits no
// "always" even if the tool asks one person since, and permits it.
func TestEditUnderAQuorumPermitsNoAlways(t *testing.T) {
	a := newAlwaysEnv(t, "memory", true, false, money("c1", "refund", "100"))
	a.tools[0].Quorum = 2
	a.wake(a.worker(nil))
	d := DecisionFor(a.waitOf("refund"), OutcomeEdit)
	d.Args = []byte(`{"amount":50}`)
	a.decideAs("d1", "dk1", d)
	a.tools[0].Quorum, a.tools[0].Always = 1, true
	a.wake(a.worker(nil))
	if w := a.waitOf("refund"); w.Head.Rev != 1 || w.Head.Quorum != 2 || w.Head.Always {
		t.Errorf("the edit's wait is %+v", w.Head)
	}
}
