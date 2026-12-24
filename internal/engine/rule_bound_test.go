package engine_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// setRuleTimeout gives every approval tool of w the rule bound d.
func setRuleTimeout(w *Worker, d time.Duration) {
	for i := range w.Tools {
		if w.Tools[i].Approval {
			w.Tools[i].RuleTimeout = d
		}
	}
}

// A rule slower than the lease's TTL but within its own bound keeps the
// lease as a model call does: the wake renews it while the rule runs,
// the verdict is recorded, and the rule is asked once. On every store.
func TestLongRuleKeepsLease(t *testing.T) {
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			e := newEnvOn(t, backend)
			e.offer("msg1", "refund order 7")
			ls := newLeaseStore(e)
			w := e.workerB(nil)
			w.Store = ls
			setRuleTimeout(&w, 3*ttl)
			var asked atomic.Int32
			setRule(&w, func(context.Context, core.ToolCallPart) (string, string) {
				asked.Add(1)
				for range 4 {
					e.clk.Add(ttl/2 + time.Millisecond)
					if _, err := recvErr(ls.renewed, "a renew"); err != nil {
						return "", ""
					}
				}
				return OutcomeApprove, ""
			})
			e.wakeOK(w)
			decs := recsOf(e.read(), journal.KindDecision)
			if asked.Load() != 1 || e.emailRan() != 1 || len(decs) != 1 || decisionHead(t, decs[0]).Outcome != OutcomeApprove {
				t.Fatalf("asked %d, ran %d, decisions %+v; want one ask, the call run on the rule's approval", asked.Load(), e.emailRan(), decs)
			}
			if n := ls.count(); n != 4 {
				t.Fatalf("%d renews during 2 TTLs, want 4", n)
			}
			e.wellFormed()
		})
	}
}

// A rule that never answers is given up on at its own bound, with no
// budget: the lease kept meanwhile, the call parks for a person beside
// the rule's timeout evidence, and the rule is asked once. On every
// store.
func TestHungRuleParksAtItsBound(t *testing.T) {
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			e := newEnvOn(t, backend)
			e.offer("msg1", "refund order 7")
			ls := newLeaseStore(e)
			w := e.workerB(nil)
			w.Store = ls
			bound := ttl + ttl/2
			setRuleTimeout(&w, bound)
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			var asked atomic.Int32
			setRule(&w, func(context.Context, core.ToolCallPart) (string, string) {
				asked.Add(1)
				for range 2 {
					e.clk.Add(ttl/2 + time.Millisecond)
					if _, err := recvErr(ls.renewed, "a renew"); err != nil {
						return "", ""
					}
				}
				e.clk.Add(bound - ttl) // past the bound
				<-release              // hangs, its context ignored
				return OutcomeApprove, ""
			})
			if err := e.wakeBounded(w); err != nil {
				t.Fatalf("wake: %v", err)
			}
			email := stepByName(t, e.fold(), ToolEmail)
			decs := recsOf(e.read(), journal.KindDecision)
			if asked.Load() != 1 || !email.Open() || e.emailRan() != 0 || len(decs) != 1 || decisionHead(t, decs[0]).Outcome != OutcomeTimedOut {
				t.Fatalf("asked %d, email %+v, ran %d, decisions %+v; want one ask and the call parked beside timeout evidence", asked.Load(), email, e.emailRan(), decs)
			}
			e.wellFormed()
		})
	}
}

// Under a budget the plan reserves each rule's bound before the batch's
// own time: a batch whose rule and calls do not fit what is left is
// released for the next invocation, never asked short and recorded as
// a timeout. An approving rule that takes most of its bound decides the
// call in the invocation the batch fits.
func TestPushReservesTheRuleBound(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	w := e.pushWorkerB()
	setRuleTimeout(&w, 2*time.Second)
	wclk := w.Clock.(interface{ Add(time.Duration) })
	var asked atomic.Int32
	setRule(&w, func(context.Context, core.ToolCallPart) (string, string) {
		asked.Add(1)
		wclk.Add(1500 * time.Millisecond) // within its bound, past what a short budget would leave it
		e.clk.Add(1500 * time.Millisecond)
		return OutcomeApprove, ""
	})
	ended := func() bool { s := e.fold(); return s.Turn() != nil && s.Turn().Ended }
	for i := 0; i < 20 && !ended(); i++ {
		if _, err := w.WakeReport(ctx, e.k); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range recsOf(e.read(), journal.KindDecision) {
		if o := decisionHead(t, d).Outcome; o == OutcomeTimedOut {
			t.Fatalf("a rule asked short of its bound was recorded %s", o)
		}
	}
	if asked.Load() != 1 || e.emailRan() != 1 || !ended() {
		t.Fatalf("asked %d, ran %d; want one ask and the call run", asked.Load(), e.emailRan())
	}
	e.wellFormed()
}

// A tool whose rule's bound and own timeout together exceed the budget
// could never run under it: Wake refuses the worker before the claim
// (ErrPushConfig); one that fits exactly is accepted.
func TestPushRefusesARuleAndCallPastTheBudget(t *testing.T) {
	for _, c := range []struct {
		rule time.Duration
		ok   bool
	}{{6 * time.Second, true}, {6001 * time.Millisecond, false}} {
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		w := e.pushWorkerB() // budget 10 s, email 4 s
		setRuleTimeout(&w, c.rule)
		setRule(&w, func(context.Context, core.ToolCallPart) (string, string) { return "", "" })
		err := w.Wake(ctx, e.k)
		if ok := !errors.Is(err, ErrPushConfig); ok != c.ok {
			t.Fatalf("rule bound %v: Wake() = %v, want accepted %v", c.rule, err, c.ok)
		}
	}
}

// A batch that no invocation could fit (each tool fits alone, but the
// Sequential calls one after another and the rule's bound before them
// do not) is not started: a fresh invocation releases with work left and
// returns ErrPushConfig naming the step and what it needs, for the host
// to raise the budget or lower the bounds.
func TestPushNamesTheBatchThatCanNeverFit(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	w := e.pushWorkerB() // budget 10 s; lookup 1 s, charge 3 s, email 4 s
	for i := range w.Tools {
		w.Tools[i].Sequential = true
	}
	setRuleTimeout(&w, 3*time.Second)
	setRule(&w, func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" })
	var err error
	for i := 0; i < 5 && err == nil; i++ {
		_, err = w.WakeReport(ctx, e.k)
	}
	if !errors.Is(err, ErrPushConfig) || !strings.Contains(err.Error(), "the tool calls of model step ") || !strings.Contains(err.Error(), " need 11s (approval rules 3s, then the calls 8s), 10s left of 10s") {
		t.Fatalf("Wake() = %v, want ErrPushConfig naming the step and what it needs", err)
	}
	if n := len(recsOf(e.read(), journal.KindTool)); n != 0 {
		t.Fatalf("%d tool records written, want none: the batch never started", n)
	}
}

// Every verdict of a rule is in the audit beside an allow grant that
// matches the call, and the grant decides only a call the rule really
// left to a person: a rule that panicked or did not answer in time
// fails closed, the call parking for a person with the grant unused.
func TestRuleVerdictBesideAnAllowGrant(t *testing.T) {
	for _, c := range []struct {
		name    string
		rule    ruleFunc
		outcome string // the rule's decision record's outcome
		parked  bool
		ran     int
		uses    int
		denied  bool
	}{
		{"ask", func(context.Context, core.ToolCallPart) (string, string) { return "", "" }, OutcomeDeclined, false, 1, 1, false},
		{"panic", func(context.Context, core.ToolCallPart) (string, string) { panic("boom") }, OutcomePanicked, true, 0, 0, false},
		{"timeout", nil, OutcomeTimedOut, true, 0, 0, false},
		{"approve", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" }, OutcomeApprove, false, 1, 0, false},
		{"deny", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeDeny, "no" }, OutcomeDeny, false, 0, 0, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.grant("g1", Grant{Tool: ToolEmail})
			e.offer("msg1", "refund order 7")
			w := e.workerB(nil)
			setRuleTimeout(&w, time.Second)
			rule := c.rule
			if rule == nil {
				rule = func(cx context.Context, _ core.ToolCallPart) (string, string) {
					e.clk.Add(2 * time.Second)
					<-cx.Done()
					return OutcomeApprove, ""
				}
			}
			setRule(&w, rule)
			e.wake(w)
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			decs := recsOf(e.read(), journal.KindDecision)
			if len(decs) != 1 || decisionHead(t, decs[0]).Outcome != c.outcome || decisionHead(t, decs[0]).Via != ViaRule {
				t.Fatalf("decisions %+v, want the rule's %s", decs, c.outcome)
			}
			res, settled := email.Settled()
			if email.Open() != c.parked || e.emailRan() != c.ran || grantOf(t, s).Uses != c.uses || (settled && res.Status == journal.ToolDenied) != c.denied {
				t.Fatalf("open %v, ran %d, grant uses %d, result %+v", email.Open(), e.emailRan(), grantOf(t, s).Uses, res)
			}
			entries, err := Audit(e.k.ID, 0, e.read())
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, a := range entries {
				found = found || a.Kind == journal.KindDecision && a.Outcome == c.outcome && a.Via == ViaRule
			}
			if !found {
				t.Fatalf("audit %+v has no rule entry %s", entries, c.outcome)
			}
			e.wellFormed()
		})
	}
}
