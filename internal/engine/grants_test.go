package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// emailArgs are scenario B's email call arguments on the first ask.
const emailArgs = `{"to":"a@example.com"}`

// grant offers g from user under key.
func (e *env) grant(key string, g Grant) {
	e.t.Helper()
	if _, err := (Inbox{Store: e.store}).Grant(ctx, e.k, user, key, g); err != nil {
		e.t.Fatal(err)
	}
}

// grantOf returns the session's only grant from the fold.
func grantOf(t *testing.T, s State) *GrantState {
	t.Helper()
	if len(s.Grants) != 1 {
		t.Fatalf("grants %+v, want one", s.Grants)
	}
	for _, g := range s.Grants {
		return g
	}
	return nil
}

// emailRan reports how many times scenario B's email ran.
func (e *env) emailRan() int { return sum(e.world.Snapshot().Never) }

// TestGrantPredicateTable: a session grant decides a call that would
// park when its tool matches and every argument predicate holds: a
// match runs the call at once, its intent's authz naming the grant; a
// miss parks it.
func TestGrantPredicateTable(t *testing.T) {
	for _, c := range []struct {
		name string
		args []Arg
		want bool
	}{
		{"no predicates", nil, true},
		{"equals string", []Arg{ArgEquals("/to", json.RawMessage(`"a@example.com"`))}, true},
		{"equals miss", []Arg{ArgEquals("/to", json.RawMessage(`"b@example.com"`))}, false},
		{"equals whole document", []Arg{ArgEquals("", json.RawMessage(` { "to" : "a@example.com" } `))}, true},
		{"prefix", []Arg{ArgPrefix("/to", "a@")}, true},
		{"prefix miss", []Arg{ArgPrefix("/to", "b@")}, false},
		{"glob", []Arg{ArgGlob("/to", "*@example.com")}, true},
		{"glob anchored miss", []Arg{ArgGlob("/to", "a@example")}, false},
		{"missing pointer", []Arg{ArgEquals("/cc", json.RawMessage(`"x"`))}, false},
		{"and of two", []Arg{ArgPrefix("/to", "a@"), ArgGlob("/to", "*.com")}, true},
		{"and fails one", []Arg{ArgPrefix("/to", "a@"), ArgGlob("/to", "*.org")}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.grant("g1", Grant{Tool: ToolEmail, Args: c.args})
			e.offer("msg1", "refund order 7")
			e.wake(e.workerB(nil))
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			if got := email.Wait == nil; got != c.want {
				t.Fatalf("decided by the grant %v, want %v: %+v", got, c.want, email)
			}
			g := grantOf(t, s)
			if !c.want {
				if g.Uses != 0 || e.emailRan() != 0 {
					t.Fatalf("a miss used the grant: uses %d, ran %d", g.Uses, e.emailRan())
				}
				return
			}
			if a := email.Intents[0].Head.Authz; len(a) != 1 || a[0].Seq != g.Seq || a[0].Journal != e.k.ID {
				t.Fatalf("authz %+v, want the grant at seq %d", a, g.Seq)
			}
			if g.Uses != 1 || e.emailRan() != 1 || !s.Turn().Ended {
				t.Fatalf("uses %d, ran %d, turn %+v", g.Uses, e.emailRan(), s.Turn())
			}
			e.wellFormed()
		})
	}
}

// TestGrantRecord: Inbox.Grant becomes a critical grant record: the tool,
// deny, the tool's schema hash at the mint, expiry_ms, max_uses and via
// in the head; the predicates and the reason in the payload; the sender
// as the Actor, of kind "user".
func TestGrantRecord(t *testing.T) {
	e := newEnv(t)
	g := Grant{Tool: ToolEmail, Args: []Arg{ArgPrefix("/to", "a@")}, Reason: "standing", Expiry: 90 * time.Second, MaxUses: 3}
	if _, err := (Inbox{Store: e.store}).Grant(ctx, e.k, user, "g1", g); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	rs := recsOf(e.read(), journal.KindGrant)
	if len(rs) != 1 {
		t.Fatalf("grant records %d", len(rs))
	}
	r := rs[0]
	var h journal.GrantHead
	if err := DecodeHead(r.Head, &h); err != nil {
		t.Fatal(err)
	}
	schema := e.workerB(nil).Tools[2].Schema
	if h.Tool != ToolEmail || h.Deny || h.ExpiryMs != 90000 || h.MaxUses != 3 || h.Via != "user" || h.Schema != SchemaHash(schema) || h.InputID == "" {
		t.Fatalf("head %+v", h)
	}
	if r.Flags&journal.FlagCritical == 0 || r.Step != "" || r.Actor == nil || *r.Actor != (journal.Actor{Kind: "user", ID: "user"}) {
		t.Fatalf("record %+v actor %+v", r.Record, r.Actor)
	}
	if !strings.Contains(string(r.Payload.Inline), `"reason":"standing"`) || !strings.Contains(string(r.Payload.Inline), `"prefix":"a@"`) {
		t.Fatalf("payload %s", r.Payload.Inline)
	}
	fg := grantOf(t, e.fold())
	if fg.ID != r.ID || fg.Grant.Tool != ToolEmail || fg.Grant.MaxUses != 3 || fg.Grant.Expiry != 90*time.Second || len(fg.Grant.Args) != 1 {
		t.Fatalf("folded grant %+v", fg)
	}
	e.wellFormed()
}

// TestGrantInboxInput: a grant with no tool, a negative limit, an Arg
// with a bad pointer, or a revocation naming no grant is refused before
// anything is offered.
func TestGrantInboxInput(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	for _, g := range []Grant{{}, {Tool: "x", MaxUses: -1}, {Tool: "x", Expiry: -time.Second}, {Tool: "x", Args: []Arg{ArgPrefix("nope", "a")}}} {
		if _, err := in.Grant(ctx, e.k, user, "g", g); !errors.Is(err, ErrInboxInput) {
			t.Errorf("grant %+v: %v", g, err)
		}
	}
	if _, err := in.Revoke(ctx, e.k, user, "r", ""); !errors.Is(err, ErrInboxInput) {
		t.Errorf("revoke of no grant: %v", err)
	}
}

// TestDenyGrant: a deny grant refuses a matching call at once with no
// wait: an intent naming the grant and a `denied` result whose error is
// "DENIED: " and the grant's reason, or "denied by grant" when it has
// none. The model
// sees it and the turn goes on.
func TestDenyGrant(t *testing.T) {
	for _, reason := range []string{"", "never email customers"} {
		e := newEnv(t)
		e.grant("g1", Grant{Tool: ToolEmail, Deny: true, Reason: reason})
		e.offer("msg1", "refund order 7")
		e.wake(e.workerB(nil))
		s := e.fold()
		email := stepByName(t, s, ToolEmail)
		res, ok := email.Settled()
		want := "DENIED: " + reason
		if reason == "" {
			want = "DENIED: denied by grant"
		}
		var p struct{ Error string }
		_ = json.Unmarshal(res.Payload, &p)
		if email.Wait != nil || len(email.Intents) != 1 || !ok || res.Status != journal.ToolDenied || p.Error != want {
			t.Fatalf("email %+v result %+v (%s)", email, res, res.Payload)
		}
		g := grantOf(t, s)
		if a := email.Intents[0].Head.Authz; len(a) != 1 || a[0].Seq != g.Seq || g.Uses != 1 {
			t.Fatalf("authz %+v uses %d", a, g.Uses)
		}
		if e.emailRan() != 0 || !s.Turn().Ended {
			t.Fatalf("ran %d turn %+v", e.emailRan(), s.Turn())
		}
		e.wellFormed()
	}
}

// TestGrantMaxUsesAcrossRestart: MaxUses is counted on the fold from the
// intents that name the grant, so a fresh worker after a restart sees
// the uses already spent: the second turn's call parks. Two calls in one
// step spend the limit within the step too.
func TestGrantMaxUsesAcrossRestart(t *testing.T) {
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			e := newEnvOn(t, backend)
			e.grant("g1", Grant{Tool: ToolEmail, MaxUses: 1})
			e.offer("msg1", "refund order 7")
			e.wake(e.workerB(nil))
			if g := grantOf(t, e.fold()); g.Uses != 1 || e.emailRan() != 1 {
				t.Fatalf("first use: uses %d ran %d", g.Uses, e.emailRan())
			}
			// A restart: a new store handle and a new worker value.
			e.store = e.handle()
			e.offer("msg2", "refund order 8")
			e.wake(e.workerB(nil))
			s := e.fold()
			if g := grantOf(t, s); g.Uses != 1 {
				t.Fatalf("uses %d after the restart", g.Uses)
			}
			var parked int
			for _, ts := range s.Steps {
				if ts.Open() {
					parked++
				}
			}
			if parked != 1 || e.emailRan() != 1 {
				t.Fatalf("parked %d ran %d: the spent grant decided again", parked, e.emailRan())
			}
		})
	}
}

// twoEmails asks for the email tool twice in one step, then answers.
func twoEmails(pos, _ int) Response {
	if pos > 0 {
		return Say("done")
	}
	return CallTools(
		Call{ID: "e1", Name: ToolEmail, Args: json.RawMessage(emailArgs)},
		Call{ID: "e2", Name: ToolEmail, Args: json.RawMessage(emailArgs)},
	)
}

// TestGrantMaxUsesWithinAStep: two matching calls of one step spend a
// MaxUses 1 grant once: the first runs, the second parks.
func TestGrantMaxUsesWithinAStep(t *testing.T) {
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail, MaxUses: 1})
	e.offer("msg1", "two emails")
	w := e.workerB(nil)
	w.Model = ScriptedModel{World: e.world, Script: twoEmails}
	e.wake(w)
	s := e.fold()
	open, ran := 0, 0
	for _, ts := range s.Steps {
		switch {
		case ts.Open():
			open++
		case len(ts.Intents) == 1:
			ran++
		}
	}
	if open != 1 || ran != 1 || grantOf(t, s).Uses != 1 {
		t.Fatalf("open %d ran %d uses %d", open, ran, grantOf(t, s).Uses)
	}
}

// TestGrantRevoke: a revocation ends a grant with a record and the next
// call parks; a revocation naming no live grant is evidence.
func TestGrantRevoke(t *testing.T) {
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail})
	e.wake(e.workerB(nil))
	id := grantOf(t, e.fold()).ID
	in := Inbox{Store: e.store}
	for _, key := range []string{"r1", "r2"} { // the second finds it revoked
		if _, err := in.Revoke(ctx, e.k, user, key, id); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := in.Revoke(ctx, e.k, user, "r3", "no-such-grant"); err != nil {
		t.Fatal(err)
	}
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	rs := e.read()
	if revs := recsOf(rs, journal.KindGrantRevoked); len(revs) != 1 || revs[0].Flags&journal.FlagCritical == 0 {
		t.Fatalf("revocations %+v", revs)
	}
	if notes := recsOf(rs, journal.KindInbox); len(notes) != 2 {
		t.Fatalf("evidence notes %d, want 2", len(notes))
	}
	s := e.fold()
	if g := grantOf(t, s); !g.Revoked || g.Uses != 0 {
		t.Fatalf("grant %+v", g)
	}
	if !stepByName(t, s, ToolEmail).Open() {
		t.Fatal("a revoked grant decided")
	}
	e.wellFormed()
}

// TestGrantExpiry: a grant lapses expiry_ms after its record's At, on
// the store's clock.
func TestGrantExpiry(t *testing.T) {
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail, Expiry: time.Minute})
	e.wake(e.workerB(nil))
	e.clk.Add(2 * time.Minute)
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	if !stepByName(t, e.fold(), ToolEmail).Open() {
		t.Fatal("an expired grant decided")
	}
}

// TestGrantSchemaBound: a grant is bound to the tool's input schema at
// the mint; once the tool's schema changes, it no longer matches.
func TestGrantSchemaBound(t *testing.T) {
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail})
	e.wake(e.workerB(nil))
	w := e.workerB(nil)
	w.Tools[2].Schema = []byte(`{"type":"object","properties":{"to":{"type":"string"},"cc":{"type":"string"}}}`)
	e.offer("msg1", "refund order 7")
	e.wake(w)
	if !stepByName(t, e.fold(), ToolEmail).Open() {
		t.Fatal("a grant for the old schema decided")
	}
}

// TestDenyGrantGatesEveryCall: a deny grant refuses a call to a tool
// that needs no approval too, its use counted; an allow grant of such a
// tool decides nothing (the call runs as without it) and is noted inert
// when it is recorded.
func TestDenyGrantGatesEveryCall(t *testing.T) {
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolLookup, Deny: true})
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	s := e.fold()
	if r, _ := stepByName(t, s, ToolLookup).Settled(); r.Status != journal.ToolDenied || grantOf(t, s).Uses != 1 || grantOf(t, s).Inert {
		t.Fatalf("lookup %+v grant %+v", r, grantOf(t, s))
	}

	e = newEnv(t)
	e.grant("g1", Grant{Tool: ToolLookup})
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	s = e.fold()
	if r, _ := stepByName(t, s, ToolLookup).Settled(); r.Status != journal.ToolOK || grantOf(t, s).Uses != 0 || !grantOf(t, s).Inert {
		t.Fatalf("lookup %+v grant %+v", r, grantOf(t, s))
	}
}

// TestApproveAlways: a decision that approves "always" writes, in the
// same append, a grant for the tool and the call's exact arguments, with
// the decider as its grantor; the next turn's same call runs by it.
func TestApproveAlways(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	before := len(e.read())
	d := DecisionFor(w, OutcomeApprove)
	d.Always = true
	row, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", d, SigningKey{ID: "dk1", Key: decKey})
	if err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	rs := e.read()
	got := shape(rs[before:])
	if strings.Join(got[:3], " ") != "decision/ tool/intent grant/" || rs[before].Seq+2 != rs[before+2].Seq {
		t.Fatalf("journal %v", got)
	}
	if id := rs[before+2].ID; id != RowGrantID(row) {
		t.Fatalf("grant id %q, want the decision row's %q", id, RowGrantID(row))
	}
	if a := rs[before+2].Actor; a == nil || *a != (journal.Actor{Kind: "user", ID: "user"}) {
		t.Fatalf("grantor %+v", a)
	}
	g := grantOf(t, e.fold())
	if g.Grant.Tool != ToolEmail || len(g.Grant.Args) != 1 || g.Grant.Args[0].Pointer != "" {
		t.Fatalf("grant %+v", g.Grant)
	}
	e.offer("msg2", "refund order 8") // a new input: the model asks with the same arguments
	e.wake(e.workerB(nil))
	if g := grantOf(t, e.fold()); g.Uses != 1 || e.emailRan() != 2 {
		t.Fatalf("uses %d ran %d", g.Uses, e.emailRan())
	}
	// Always on an outcome other than approve is refused.
	d.Outcome = OutcomeDeny
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d2", d, SigningKey{ID: "dk1", Key: decKey}); !errors.Is(err, ErrInboxInput) {
		t.Fatalf("always deny: %v", err)
	}
}

// TestApprovedByIsTheDecisionActor: a decision record's Actor is the
// sender the host verified, of kind "user" (J14).
func TestApprovedByIsTheDecisionActor(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	decs := recsOf(e.read(), journal.KindDecision)
	if want := (journal.Actor{Kind: "user", ID: "user"}); len(decs) != 1 || decs[0].Actor == nil || *decs[0].Actor != want {
		t.Fatalf("decision actor %+v", decs[0].Actor)
	}
	if e.emailRan() != 1 {
		t.Fatal("the decision did not apply")
	}
}

// verdicts counts the decisions that approve or deny; any other is the
// chain's evidence of a step that gave no verdict (TestAuditNoVerdict),
// never applied.
func verdicts(t *testing.T, decs []journal.StoredRecord) int {
	t.Helper()
	n := 0
	for _, d := range decs {
		switch decisionHead(t, d).Outcome {
		case OutcomeApprove, OutcomeDeny:
			n++
		default:
			if d.Flags&journal.FlagCritical != 0 {
				t.Fatalf("critical evidence %+v", d.Record)
			}
		}
	}
	return n
}

// ruleFunc is an engine Rule answering outcome and reason.
type ruleFunc = func(context.Context, core.ToolCallPart) (string, string)

// setRule gives every approval tool of w the rule fn.
func setRule(w *Worker, fn ruleFunc) {
	for i := range w.Tools {
		if w.Tools[i].Approval {
			w.Tools[i].Rule = fn
		}
	}
}

// TestRule: the chain's step after the session's deny grants: a tool's
// approval rule that approves or denies decides the call, recorded as a
// decision over a wait (via rule, the tool's name as the Actor); a rule
// that asks for a person, answers once its context ended, or panics
// leaves the call parked, its evidence kept. Under a quorum its approval
// is unsigned: kept as evidence, the call parks.
func TestRule(t *testing.T) {
	for _, c := range []struct {
		name     string
		rule     ruleFunc
		quorum   uint32
		outcome  string // "": no verdict recorded
		evidence string // the evidence of no verdict
		ran      int
		result   string // a refusal's text
	}{
		{"approve", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" }, 0, OutcomeApprove, "", 1, ""},
		{"deny", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeDeny, "not today" }, 0, OutcomeDeny, "", 0, "DENIED: not today"},
		{"deny with no reason", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeDeny, "" }, 0, OutcomeDeny, "", 0, "DENIED"},
		{"ask", func(context.Context, core.ToolCallPart) (string, string) { return "", "" }, 0, "", OutcomeDeclined, 0, ""},
		{"panic", func(context.Context, core.ToolCallPart) (string, string) { panic("boom") }, 0, "", OutcomePanicked, 0, ""},
		{"quorum part", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" }, 2, OutcomeApprove, "", 0, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "refund order 7")
			w := e.workerB(nil)
			setQuorum(&w, c.quorum)
			var mu sync.Mutex
			var seen core.ToolCallPart
			setRule(&w, func(cx context.Context, call core.ToolCallPart) (string, string) {
				mu.Lock()
				seen = call
				mu.Unlock()
				return c.rule(cx, call)
			})
			e.wake(w)
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			mu.Lock()
			defer mu.Unlock()
			if seen.Name != ToolEmail || string(seen.Args) != emailArgs || seen.ID != email.Current().Call {
				t.Fatalf("rule shown %+v", seen)
			}
			decs := recsOf(e.read(), journal.KindDecision)
			if len(decs) != 1 || decs[0].Actor == nil || *decs[0].Actor != (journal.Actor{Kind: ViaRule, ID: ToolEmail}) {
				t.Fatalf("decisions %+v", decs)
			}
			h := decisionHead(t, decs[0])
			if h.Via != ViaRule {
				t.Fatalf("via %q", h.Via)
			}
			if c.outcome == "" {
				if !email.Open() || verdicts(t, decs) != 0 || h.Outcome != c.evidence {
					t.Fatalf("not parked: %+v decision %+v", email, h)
				}
				return
			}
			if h.Outcome != c.outcome || e.emailRan() != c.ran {
				t.Fatalf("decision %+v, ran %d", h, e.emailRan())
			}
			if c.quorum > 1 { // unsigned: evidence, never counted (J14)
				if !email.Open() || len(email.Approvals) != 0 || decs[0].Flags&journal.FlagCritical != 0 {
					t.Fatalf("quorum part: %+v", email)
				}
				return
			}
			if c.result != "" {
				if r, ok := email.Settled(); !ok || r.Status != journal.ToolDenied || !strings.Contains(string(r.Payload), `"error":"`+c.result+`"`) {
					t.Fatalf("refusal %+v, want %q", r, c.result)
				}
			}
			if !s.Turn().Ended {
				t.Fatalf("turn %+v", s.Turn())
			}
			e.wellFormed()
		})
	}
}

// TestRuleNotAskedOfADecidedCall: the rule is asked once per call: a
// call its rule left to a person is decided by the person, and the
// wake that applies the decision does not ask the rule again.
func TestRuleNotAskedOfADecidedCall(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	w := e.workerB(nil)
	var asked atomic.Int32
	setRule(&w, func(context.Context, core.ToolCallPart) (string, string) { asked.Add(1); return "", "" })
	e.wake(w)
	email := stepByName(t, e.fold(), ToolEmail)
	e.decide("d1", email.Wait, OutcomeApprove)
	e.wake(w)
	if asked.Load() != 1 || e.emailRan() != 1 {
		t.Fatalf("asked %d, ran %d", asked.Load(), e.emailRan())
	}
}

// TestGrantIDFromItsRow: a grant row's grant is recorded under the id
// RowGrantID gives its row, which the offering process knows at once; a
// revoke offered before the grant applied (HoldsGrant reads the inbox)
// is applied after it, in inbox order.
func TestGrantIDFromItsRow(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	row, err := in.Grant(ctx, e.k, user, "g1", Grant{Tool: ToolEmail})
	if err != nil {
		t.Fatal(err)
	}
	id := RowGrantID(row)
	if again, err := in.Grant(ctx, e.k, user, "g1", Grant{Tool: ToolEmail}); err != nil || RowGrantID(again) != id || again.Seq != row.Seq {
		t.Fatalf("repeat = %+v, %v; want the first row", again, err)
	}
	if ok, err := in.HoldsGrant(ctx, e.k, id); err != nil || !ok {
		t.Fatalf("HoldsGrant before the wake = %v, %v", ok, err)
	}
	if ok, err := in.HoldsGrant(ctx, e.k, "gnone"); err != nil || ok {
		t.Fatalf("HoldsGrant of an unknown id = %v, %v", ok, err)
	}
	if _, err := in.Revoke(ctx, e.k, user, "revoke:"+id, id); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	s := e.fold()
	if g := s.Grants[id]; g == nil || !g.Revoked || len(s.Grants) != 1 {
		t.Fatalf("grants %+v, want %q revoked", s.Grants, id)
	}
	e.wellFormed()
}

// TestAuditGrants: the approval trail holds each grant, each revocation
// and each call a session grant decided (the intent naming it), in seq
// order.
func TestAuditGrants(t *testing.T) {
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail})
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	id := grantOf(t, e.fold()).ID
	if _, err := (Inbox{Store: e.store}).Revoke(ctx, e.k, user, "r1", id); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	got, err := Audit(e.k.ID, 0, e.read())
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		kind, grant, tool, outcome, approver string
		applied                              bool
	}
	want := []row{
		{kind: journal.KindGrant, grant: id, tool: ToolEmail, approver: "user", applied: true},
		{kind: journal.KindTool, grant: id, tool: ToolEmail, outcome: OutcomeApprove, applied: true},
		{kind: journal.KindGrantRevoked, grant: id, approver: "user", applied: true},
	}
	if len(got) != len(want) {
		t.Fatalf("audit %+v", got)
	}
	for i, g := range got {
		if r := (row{g.Kind, g.Grant, g.Tool, g.Outcome, g.Approver, g.Applied}); r != want[i] {
			t.Errorf("row %d %+v, want %+v", i, r, want[i])
		}
	}
	if got[1].Step == "" || got[1].Via != ViaGrant {
		t.Errorf("use row %+v", got[1])
	}
}

// TestGrantUnderQuorum: under a quorum above one a session
// allow grant is unsigned and cannot count toward it (J14): the call
// parks for signed approvers with no decision and no grant use, and
// runs once two keys approve; the Audit rows name signed approvers. A
// deny grant still decides at once.
func TestGrantUnderQuorum(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	e.grant("g1", Grant{Tool: ToolEmail})
	w := parkQ(t, e, e.workerQ(2, log))
	s := e.fold()
	if email := stepByName(t, s, ToolEmail); !email.Open() || len(log.ran()) != 0 || len(email.Approvals) != 0 {
		t.Fatalf("the grant decided under a quorum of 2: %+v ran %v", email, log.ran())
	}
	if n := len(recsOf(e.read(), journal.KindDecision)); n != 0 || grantOf(t, s).Uses != 0 {
		t.Fatalf("decisions %d uses %d: the grant pretended to count", n, grantOf(t, s).Uses)
	}
	e.decideAs("d1", "dk1", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	if len(log.ran()) != 0 {
		t.Fatalf("one key and the grant: ran %v", log.ran())
	}
	e.decideAs("d2", "dk2", DecisionFor(w, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	if s := e.fold(); len(log.ran()) != 1 || !s.Turn().Ended || grantOf(t, s).Uses != 0 {
		t.Fatalf("after two keys: ran %v turn %+v", log.ran(), s.Turn())
	}
	a, err := Audit(e.k.ID, 0, e.read())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range a {
		if r.Kind == journal.KindDecision && (!r.Signed || !strings.HasPrefix(r.Approver, "dk")) {
			t.Fatalf("audit decision row %+v, want a signed key id", r)
		}
	}
	e.wellFormed()

	d := newEnv(t)
	d.grant("g1", Grant{Tool: ToolEmail, Deny: true})
	d.offer("msg1", "refund order 7")
	d.wake(d.workerQ(2, nil))
	if r, ok := stepByName(t, d.fold(), ToolEmail).Settled(); !ok || r.Status != journal.ToolDenied {
		t.Fatalf("a deny grant under a quorum: %+v", r)
	}
}

// TestRuleAskedInParallel: the chain asks the rules of every call of a
// model step at once: a rule that answers only once both calls are
// before it approves both. Asked one after the other, the first would
// wait for ever (bounded only by the wake).
func TestRuleAskedInParallel(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "two emails")
	w := e.workerB(nil)
	w.Model = ScriptedModel{World: e.world, Script: twoEmails}
	var mu sync.Mutex
	both := make(chan struct{})
	in := 0
	setRule(&w, func(cx context.Context, _ core.ToolCallPart) (string, string) {
		mu.Lock()
		if in++; in == 2 {
			close(both)
		}
		mu.Unlock()
		select {
		case <-both:
			return OutcomeApprove, ""
		case <-cx.Done():
			return "", ""
		}
	})
	e.wake(w)
	if s := e.fold(); e.emailRan() != 2 || !s.Turn().Ended {
		t.Fatalf("ran %d: the rules were asked one call at a time", e.emailRan())
	}
}

// TestChainFitsTheSegment: a model answer is recorded only with room for
// everything the decision chain can write after it. One email call its
// approval rule approves takes the model intent, the answer, a wait, a
// decision, the intent, the email's started mark, the email's result,
// then a cancel record and the turn's end: 9 records. The answer holds
// the room the reserve fixes for a call's chain (two records more than
// this chain writes: chainRoom) and the record kept for a cancel row
// (journal.CancelRoom). With room for 12 the answer is recorded and a
// cancel during the email fills the segment but for those three; with
// room for 11 it is refused.
func TestChainFitsTheSegment(t *testing.T) {
	smallSegment(t)
	for _, room := range []int{12, 11} {
		t.Run(strconv.Itoa(room), func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, "memory")
			e.fill(segmentRecords - room - 1)
			e.offer("msg1", "send it")
			email := e.world.NeverTool(ToolEmail)
			email.Approval = true
			w := e.worker([]Tool{email}, nil)
			w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolEmail, 1)}
			setRule(&w, func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" })
			g := e.world.Block(ToolEmail)
			errc := make(chan error, 1)
			go func() { errc <- w.Wake(ctx, e.k) }()
			if room == 11 {
				select {
				case <-g.Entered:
					g.Release()
					<-errc
					t.Fatal("room 11: the answer was recorded and the email started")
				case err := <-errc:
					if err != nil {
						t.Fatal(err)
					}
				}
				s := e.fold()
				if !s.Turn().Ended || s.Turn().Reason != EndModelError || len(s.Turn().Models) != 0 {
					t.Fatalf("room 11: turn %+v, want the answer refused", s.Turn())
				}
				return
			}
			recv(t, g.Entered, "the email's start")
			e.cancel("cancel1")
			g.Release()
			if err := recv(t, errc, "the wake"); err != nil {
				t.Fatal(err)
			}
			e.wake(w)
			s := e.fold()
			if !s.Turn().Ended || s.Turn().Reason != EndCanceled {
				t.Fatalf("turn %+v", s.Turn())
			}
			if st := e.stat(); st.HeadSeq != segmentRecords-3 {
				t.Fatalf("head seq %d, want the segment full but for the chain's unused record, the policy error's record and the kept one", st.HeadSeq)
			}
		})
	}
}

// TestGrantedCallsOpenNoWait: the open-waits cap counts only
// calls that will open a wait: 65 calls a tool-wide grant approves run
// as intents, none is over MaxOpenWaits (64).
func TestGrantedCallsOpenNoWait(t *testing.T) {
	e := newEnvOn(t, "memory")
	email := e.world.SafeTool(ToolEmail)
	email.Approval, email.Always = true, true
	e.grant("g1", Grant{Tool: ToolEmail})
	e.offer("msg1", "send them all")
	w := e.worker([]Tool{email}, nil)
	w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolEmail, journal.MaxOpenWaits+1)}
	e.wake(w)
	s := e.fold()
	ok := 0
	for _, ts := range s.Steps {
		if r, done := ts.Settled(); done && r.Status == journal.ToolOK {
			ok++
		}
	}
	if ok != journal.MaxOpenWaits+1 || !s.Turn().Ended {
		t.Fatalf("%d of %d granted calls ran", ok, journal.MaxOpenWaits+1)
	}
}

// TestGrantUseOncePerStep: a recovery attempt copies the frozen
// authz of the intent it re-runs, naming the grant again: that is still
// one use. A Safe approval call a grant approved is killed before it
// starts; the next wake runs attempt 2 under the same authz.
func TestGrantUseOncePerStep(t *testing.T) {
	e := newEnv(t)
	lookup := e.world.SafeTool(ToolLookup)
	lookup.Approval, lookup.Always = true, true
	e.grant("g1", Grant{Tool: ToolLookup, MaxUses: 2})
	e.offer("msg1", "look it up")
	w := e.worker([]Tool{lookup}, func(b Boundary) bool { return b.Kind == BToolBefore })
	w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, 1)}
	if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("want ErrKilled, got %v", err)
	}
	e.clk.Add(ttl + time.Second)
	w = e.worker([]Tool{lookup}, nil)
	w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, 1)}
	e.wake(w)
	s := e.fold()
	step := stepByName(t, s, ToolLookup)
	g := grantOf(t, s)
	if len(step.Intents) != 2 || step.Intents[1].Head.Authz[0].Seq != g.Seq {
		t.Fatalf("intents %+v, want a recovery attempt naming the grant", step.Intents)
	}
	if g.Uses != 1 {
		t.Fatalf("uses %d after a recovery attempt, want 1", g.Uses)
	}
}

// TestGrantUseNamesItsJournal: an authz ref is a use of the
// session's grant at its seq only when it names the session's own
// journal; a ref naming another journal (an intent a fork copied) is
// not, on the fold nor in the audit trail.
func TestGrantUseNamesItsJournal(t *testing.T) {
	for _, c := range []struct {
		journal string
		uses    int
	}{{"s1", 1}, {"other", 0}} {
		e := newEnvOn(t, "memory")
		recs, step, args, _ := e.emailCall(LoopProto)
		g := e.rec(journal.KindGrant, "", "", 0, journal.GrantHead{Tool: ToolEmail}, `{}`)
		g.Step, g.Attempt = "", 0
		in := e.rec(journal.KindTool, journal.PhaseIntent, step, 0, journal.ToolIntentHead{Key: "k1:00", KeyScheme: journal.KeySchemeK1,
			Class: journal.ClassNever, TTLMs: 5000, Authz: []journal.Ref{{Journal: c.journal, Seq: 3}}},
			`{"model":"m1","call":"c1","name":"`+ToolEmail+`","args":`+args+`}`)
		e.write(time.Time{}, append(recs, g, in)...)
		if got := grantOf(t, e.fold()).Uses; got != c.uses {
			t.Fatalf("ref to journal %q: uses %d, want %d", c.journal, got, c.uses)
		}
		a, err := Audit(e.k.ID, 0, e.read())
		if err != nil {
			t.Fatal(err)
		}
		if uses := len(a) - 1; uses != c.uses {
			t.Fatalf("ref to journal %q: audit %+v", c.journal, a)
		}
	}
}

// TestAlwaysUnderQuorum: an "approve always" on a quorum wait would
// mint an exact-args grant no quorum call can use (capCalls ignores
// allow grants under a quorum), so it is refused: Decide and
// DecideSigned refuse a signed one (ErrAlwaysUnderQuorum, nothing
// offered); a signed row offered past the inbox is evidence. The quorum
// then completes with plain approvals and no grant.
func TestAlwaysUnderQuorum(t *testing.T) {
	e := newEnv(t)
	log := &argLog{}
	w := e.workerQ(2, log)
	wt := parkQ(t, e, w)
	d := DecisionFor(wt, OutcomeApprove)
	d.Always = true
	sk := SigningKey{ID: "dk1", Key: decKey}
	in := Inbox{Store: e.store}
	if _, err := in.Decide(ctx, e.k, user, "d1", d, sk); !errors.Is(err, ErrAlwaysUnderQuorum) {
		t.Fatalf("Decide always on a quorum wait: %v, want ErrAlwaysUnderQuorum", err)
	}
	sd, err := SignDecision(ctx, sk, e.k, d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := in.DecideSigned(ctx, e.k, user, sd); !errors.Is(err, ErrAlwaysUnderQuorum) {
		t.Fatalf("DecideSigned always on a quorum wait: %v, want ErrAlwaysUnderQuorum", err)
	}
	if rows, err := e.store.Inbox(ctx, e.k, 0); err != nil || len(rows) != 0 {
		t.Fatalf("refused decisions offered: %d rows, %v", len(rows), err)
	}
	head, err := journal.CanonicalHead(journal.DecisionHead{WaitID: wt.Head.WaitID, Commitment: wt.Head.Commitment, Outcome: OutcomeApprove,
		Always: true, Sig: sd.Sig})
	if err != nil {
		t.Fatal(err)
	}
	e.offerRaw(journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:raw", From: "user", Target: wt.Head.Step, Head: head})
	e.wake(e.workerQ(2, log))
	if email := stepByName(t, e.fold(), ToolEmail); !email.Open() || len(email.Approvals) != 0 {
		t.Fatalf("email %+v: the signed always row counted", email)
	}
	e.decideAs("d2", "dk1", DecisionFor(wt, OutcomeApprove))
	e.decideAs("d3", "dk2", DecisionFor(wt, OutcomeApprove))
	e.wake(e.workerQ(2, log))
	if len(log.ran()) != 1 || len(recsOf(e.read(), journal.KindGrant)) != 0 {
		t.Fatalf("ran %v grants %d, want one run and no grant", log.ran(), len(recsOf(e.read(), journal.KindGrant)))
	}
	e.wellFormed()
}

// TestAuditNoVerdict: the chain keeps, beside the wait, a
// non-critical decision as evidence when a tool's approval rule gave no
// verdict (it asked for a person, panicked, or outlived its bound under
// push), so Audit shows why the call parked; the decision never
// applies.
func TestAuditNoVerdict(t *testing.T) {
	for _, c := range []struct {
		name    string
		rule    ruleFunc
		outcome string
	}{
		{"declined", func(context.Context, core.ToolCallPart) (string, string) { return "", "" }, OutcomeDeclined},
		{"other outcome", func(context.Context, core.ToolCallPart) (string, string) { return OutcomeEdit, "" }, OutcomeDeclined},
		{"timeout", nil, OutcomeTimedOut},
		{"panic", func(context.Context, core.ToolCallPart) (string, string) { panic("boom") }, OutcomePanicked},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "refund order 7")
			w := e.workerB(nil)
			setRule(&w, c.rule)
			if c.rule == nil { // past the rule's own bound
				setRuleTimeout(&w, time.Second)
				setRule(&w, func(cx context.Context, _ core.ToolCallPart) (string, string) {
					e.clk.Add(2 * time.Second)
					<-cx.Done()
					return OutcomeApprove, ""
				})
			}
			e.wake(w)
			if !stepByName(t, e.fold(), ToolEmail).Open() {
				t.Fatal("the call did not park")
			}
			a, err := Audit(e.k.ID, 0, e.read())
			if err != nil {
				t.Fatal(err)
			}
			var got, vias []string
			for _, r := range a {
				if r.Kind == journal.KindDecision {
					if r.Applied || r.Step == "" || r.WaitID == "" || r.Approver != ToolEmail {
						t.Fatalf("evidence row %+v", r)
					}
					got, vias = append(got, r.Outcome), append(vias, r.Via)
				}
			}
			if strings.Join(got, " ") != c.outcome || strings.Join(vias, " ") != ViaRule {
				t.Fatalf("audit decisions %v via %v, want %v via %v", got, vias, c.outcome, ViaRule)
			}
			e.wellFormed()
		})
	}
}

// TestDenyWins: any deny beats any allow, whatever the order of the
// grants: a session deny grant beats a session allow grant, newer or
// older.
func TestDenyWins(t *testing.T) {
	allow := Grant{Tool: ToolEmail}
	deny := Grant{Tool: ToolEmail, Deny: true, Reason: "no"}
	for _, c := range []struct {
		name    string
		session []Grant // offered in order
	}{
		{"session deny over newer session allow", []Grant{deny, allow}},
		{"session deny over older session allow", []Grant{allow, deny}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			for i, g := range c.session {
				e.grant("g"+strconv.Itoa(i), g)
			}
			e.offer("msg1", "refund order 7")
			e.wake(e.workerB(nil))
			s := e.fold()
			r, ok := stepByName(t, s, ToolEmail).Settled()
			if !ok || r.Status != journal.ToolDenied || e.emailRan() != 0 {
				t.Fatalf("email %+v ran %d: an allow beat a deny", r, e.emailRan())
			}
			for _, g := range s.Grants {
				if !g.Grant.Deny && g.Uses != 0 {
					t.Fatalf("the allow grant was used: %+v", g)
				}
			}
			e.wellFormed()
		})
	}
}

// TestEditMeetsDenyGrants: an edit's corrected arguments meet the
// refusal a first call meets: a session deny grant. A match writes no
// new wait and no intent: the edit is
// evidence beside a `denied` result showing "DENIED: <reason>", and the
// call never runs on the edited arguments.
func TestEditMeetsDenyGrants(t *testing.T) {
	toB := []Arg{ArgEquals("/to", json.RawMessage(`"b@example.com"`))}
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	email := stepByName(t, e.fold(), ToolEmail)
	if !email.Open() {
		t.Fatalf("email %+v, want parked", email)
	}
	e.grant("g1", Grant{Tool: ToolEmail, Args: toB, Deny: true, Reason: "no b"})
	d := DecisionFor(email.Wait, OutcomeEdit)
	d.Args = json.RawMessage(`{"to":"b@example.com"}`)
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "e1", d, SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	e.wake(e.workerB(nil))
	s := e.fold()
	email = stepByName(t, s, ToolEmail)
	res, ok := email.Settled()
	var p struct{ Error string }
	_ = json.Unmarshal(res.Payload, &p)
	if !ok || res.Status != journal.ToolDenied || p.Error != "DENIED: no b" || len(email.Intents) != 0 || e.emailRan() != 0 {
		t.Fatalf("email %+v result %s %s ran %d, want denied \"DENIED: no b\", never run", email, res.Status, res.Payload, e.emailRan())
	}
	if len(recsOf(e.read(), journal.KindWait)) != 1 {
		t.Fatalf("a new wait was written for the refused edit: %v", shape(e.read()))
	}
	if !s.Turn().Ended {
		t.Fatalf("turn %+v, want it to go on after the denial", s.Turn())
	}
	e.wellFormed()
}

// TestGrantPredicateNeverMatches: a predicate that could never
// match — an empty ArgPrefix or ArgGlob, an ArgEquals of no value or of
// bytes that are not JSON, an Arg with no test — is refused at Grant
// (ErrGrantPredicate, an ErrInboxInput): a deny grant built from one
// would silently never deny. A raw row carrying one is evidence.
func TestGrantPredicateNeverMatches(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	for _, a := range []Arg{
		ArgPrefix("/to", ""),
		ArgGlob("/to", ""),
		ArgEquals("/to", nil),
		ArgEquals("/to", json.RawMessage(`"a@example.com`)),
		ArgEquals("/to", json.RawMessage(`{"a":1} x`)),
		{Pointer: "/to"},
	} {
		_, err := in.Grant(ctx, e.k, user, "g", Grant{Tool: ToolEmail, Deny: true, Args: []Arg{a}})
		if !errors.Is(err, ErrGrantPredicate) || !errors.Is(err, ErrInboxInput) {
			t.Errorf("grant with %+v: %v, want ErrGrantPredicate", a, err)
		}
	}
	if rows, err := e.store.Inbox(ctx, e.k, 0); err != nil || len(rows) != 0 {
		t.Fatalf("refused grants offered: %d rows, %v", len(rows), err)
	}
	e.offerRaw(journal.InboxMsg{Kind: RowGrant, DedupeKey: "grant:raw", From: "user", Head: []byte(`{}`),
		Payload: []byte(`{"tool":"email","deny":true,"args":[{"pointer":"/to","prefix":""}]}`)})
	e.offer("msg1", "refund order 7")
	e.wake(e.workerB(nil))
	if gs := recsOf(e.read(), journal.KindGrant); len(gs) != 0 {
		t.Fatalf("grant records %d: want the raw row kept as evidence", len(gs))
	}
}

// TestRuleBetweenGrants: the chain's order: a session deny grant
// refuses a call before its tool's rule is asked; the rule decides
// before any allow grant (an allow grant it overrules is not used); a
// call the rule leaves to a person meets the allow grants, and one that
// matches runs it with no wait, its use counted.
func TestRuleBetweenGrants(t *testing.T) {
	for _, c := range []struct {
		name    string
		deny    bool
		verdict string
		asked   bool
		status  string // "": the call waits
		uses    int
	}{
		{"deny grant over an approving rule", true, OutcomeApprove, false, journal.ToolDenied, 1},
		{"approving rule before an allow grant", false, OutcomeApprove, true, journal.ToolOK, 0},
		{"denying rule before an allow grant", false, OutcomeDeny, true, journal.ToolDenied, 0},
		{"allow grant after a rule that asks", false, "", true, journal.ToolOK, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.grant("g1", Grant{Tool: ToolEmail, Deny: c.deny, Reason: "no email"})
			e.offer("msg1", "refund order 7")
			w := e.workerB(nil)
			asked := false
			setRule(&w, func(context.Context, core.ToolCallPart) (string, string) {
				asked = true
				return c.verdict, "rule says no"
			})
			e.wake(w)
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			res, settled := email.Settled()
			if asked != c.asked || !settled || res.Status != c.status {
				t.Fatalf("asked %v, email %+v result %s %s", asked, email, res.Status, res.Payload)
			}
			if uses := grantOf(t, s).Uses; uses != c.uses {
				t.Fatalf("grant uses %d, want %d", uses, c.uses)
			}
			if wants := c.status == journal.ToolOK; (e.emailRan() == 1) != wants {
				t.Fatalf("ran %d", e.emailRan())
			}
			e.wellFormed()
		})
	}
}
