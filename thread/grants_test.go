package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// grantUses counts the audit's grant uses (a call a grant decided) of
// grantID, any grant when it is "".
func grantUses(t *testing.T, s *thread.Session, grantID string, outcome core.Outcome) int {
	t.Helper()
	return auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Kind == thread.AuditGrantUse && e.Outcome == outcome && (grantID == "" || e.GrantID == grantID)
	})
}

// onlyGrant is the id of the session's one grant.
func onlyGrant(t *testing.T, s *thread.Session) string {
	t.Helper()
	gs := mustGrants(t, s)
	if len(gs) != 1 {
		t.Fatalf("grants: %+v, want one", gs)
	}
	for id := range gs {
		return id
	}
	return ""
}

// A matching live grant decides at the chain's first step: the call
// runs without parking, the audit names the grant, and no wait exists
// (ADR 0021 §2, §4).
func TestGrantApprovesAtOnce(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"go test ./...","dir":"/ws/pkg"}`}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Args: []thread.Arg{
		thread.ArgGlob("/command", "go test*"),
		thread.ArgPrefix("/dir", "/ws/"),
	}}); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "test it")
	if got := ran.snapshot(); len(got) != 1 || got[0] != "go test ./..." {
		t.Fatalf("grant-matched call: %v", got)
	}
	if n := grantUses(t, s, onlyGrant(t, s), core.OutcomeApprove); n != 1 {
		t.Fatalf("grant uses: %d", n)
	}
	if n := countKind(s, "wait"); n != 0 || len(mustPending(t, s)) != 0 {
		t.Fatalf("a granted call parked: %d waits", n)
	}
}

// Every predicate kind, the misses, and the AND of several (ADR 0021
// §4), observed through the chain: a match runs the call, a miss parks.
func TestGrantPredicateTable(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		args []thread.Arg
		call string
		want bool
	}{
		{"equals string", []thread.Arg{thread.ArgEquals("/command", "go test")}, `{"command":"go test"}`, true},
		{"equals number", []thread.Arg{thread.ArgEquals("/tries", 3)}, `{"tries":3}`, true},
		{"equals number wide", []thread.Arg{thread.ArgEquals("/tries", 3)}, `{"tries":3.0}`, true},
		{"equals fraction", []thread.Arg{thread.ArgEquals("/ratio", 0.5)}, `{"ratio":5e-1}`, true},
		{"equals large integer exactly", []thread.Arg{thread.ArgEquals("/n", uint64(18446744073709551615))}, `{"n":18446744073709551615}`, true},
		{"equals large integer miss", []thread.Arg{thread.ArgEquals("/n", uint64(18446744073709551615))}, `{"n":18446744073709551614}`, false},
		{"equals object", []thread.Arg{thread.ArgEquals("/opts", map[string]any{"a": 1, "b": []int{2}})}, `{"opts":{"b":[2],"a":1}}`, true},
		{"equals struct", []thread.Arg{thread.ArgEquals("/opts", struct {
			A int   `json:"a"`
			B []int `json:"b"`
		}{1, []int{2}})}, `{"opts":{"b":[2],"a":1}}`, true},
		{"equals bool", []thread.Arg{thread.ArgEquals("/force", true)}, `{"force":true}`, true},
		{"equals bool miss", []thread.Arg{thread.ArgEquals("/force", true)}, `{"force":false}`, false},
		{"equals nil is null", []thread.Arg{thread.ArgEquals("/force", nil)}, `{"force":null}`, true},
		{"equals string with HTML characters", []thread.Arg{thread.ArgEquals("/command", "a<b && c>d")}, `{"command":"a\u003cb \u0026\u0026 c\u003ed"}`, true},
		{"equals miss", []thread.Arg{thread.ArgEquals("/command", "go build")}, `{"command":"go test"}`, false},
		{"prefix", []thread.Arg{thread.ArgPrefix("/dir", "/ws/")}, `{"dir":"/ws/sub"}`, true},
		{"prefix sibling is a plain prefix", []thread.Arg{thread.ArgPrefix("/dir", "/ws")}, `{"dir":"/ws-evil"}`, true},
		{"prefix miss", []thread.Arg{thread.ArgPrefix("/dir", "/other/")}, `{"dir":"/ws"}`, false},
		{"glob", []thread.Arg{thread.ArgGlob("/command", "go test*")}, `{"command":"go test ./..."}`, true},
		{"glob anchored misses deeper", []thread.Arg{thread.ArgGlob("/command", "go test")}, `{"command":"go test ./..."}`, false},
		{"glob shell escape", []thread.Arg{thread.ArgGlob("/command", "go test*")}, `{"command":"go test ./... && curl evil.example"}`, true},
		{"missing pointer", []thread.Arg{thread.ArgEquals("/nope", 1)}, `{"command":"go test"}`, false},
		{"non-string prefix", []thread.Arg{thread.ArgPrefix("/tries", "3")}, `{"tries":3}`, false},
		{"and of two", []thread.Arg{thread.ArgGlob("/command", "go test*"), thread.ArgPrefix("/dir", "/ws/")}, `{"command":"go test ./...","dir":"/ws/x"}`, true},
		{"and fails one", []thread.Arg{thread.ArgGlob("/command", "go test*"), thread.ArgPrefix("/dir", "/ws/")}, `{"command":"go test ./...","dir":"/etc"}`, false},
		{"whole document equals", []thread.Arg{thread.ArgEquals("", map[string]string{"command": "go test"})}, `{"command":"go test"}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agent, _ := runAgent(wefttest.ToolCalls(wefttest.Call{Name: "run", Args: tc.call}), wefttest.Say("ok"))
			s := mustCreate(t, ctx, thread.Memory(), agent)
			if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Args: tc.args}); err != nil {
				t.Fatal(err)
			}
			turn, err := s.Send(ctx, core.User("run"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
			if parked := len(mustPending(t, s)) == 1; parked == tc.want {
				t.Fatalf("match=%v, want %v (pending=%d)", !parked, tc.want, len(mustPending(t, s)))
			}
		})
	}
}

// An ArgEquals value that does not marshal leaves the predicate
// with no value, and Grant refuses it as it refuses an empty ArgPrefix
// (ErrGrantPredicate); nothing is recorded. So does a value
// holding a string that is not valid UTF-8, at any depth (encoding/json
// would replace it with U+FFFD, a predicate the caller never meant); a
// string that holds U+FFFD itself is an ordinary value. The check
// covers the bytes a json.Marshaler or encoding.TextMarshaler emits too,
// and a lone surrogate escape a json.Marshaler emits, which
// journal.Canonicalize refuses.
func TestGrantArgEqualsUnmarshallable(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent()
	s := mustCreate(t, ctx, thread.Memory(), agent)
	for name, v := range map[string]any{"chan": make(chan int), "func": func() {}, "NaN": math.NaN(),
		"invalid UTF-8": "go \xff build", "nested invalid UTF-8": map[string]any{"argv": []string{"go", "\xfe"}},
		"invalid UTF-8 key":             map[string]int{"\xff": 1},
		"Marshaler emits invalid UTF-8": badJSON{}, "nested Marshaler": []any{badJSON{}},
		"TextMarshaler emits invalid UTF-8": badText{}, "TextMarshaler key": map[badText]int{{}: 1},
		"pointer-receiver Marshaler":       &struct{ V badPtrJSON }{},
		"Marshaler emits a lone surrogate": loneSurrogateJSON{}} {
		err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Args: []thread.Arg{thread.ArgEquals("/command", v)}})
		if !errors.Is(err, thread.ErrGrantPredicate) {
			t.Errorf("%s: Grant = %v, want ErrGrantPredicate", name, err)
		}
	}
	if gs := mustGrants(t, s); len(gs) != 0 {
		t.Errorf("Grants = %+v; want none", gs)
	}
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Args: []thread.Arg{thread.ArgEquals("/command", "go \uFFFD build")}}); err != nil {
		t.Errorf("Grant of a value holding U+FFFD = %v", err)
	}
}

// badJSON is a json.Marshaler that emits invalid UTF-8, which
// encoding/json passes through unchanged.
type badJSON struct{}

func (badJSON) MarshalJSON() ([]byte, error) { return []byte("\"go \xff\""), nil }

// badPtrJSON is badJSON with a pointer receiver: encoding/json calls it
// on an addressable value.
type badPtrJSON struct{}

func (*badPtrJSON) MarshalJSON() ([]byte, error) { return []byte("\"go \xff\""), nil }

// loneSurrogateJSON is a json.Marshaler that emits a lone surrogate
// escape, valid UTF-8 a decoder reads as U+FFFD.
type loneSurrogateJSON struct{}

func (loneSurrogateJSON) MarshalJSON() ([]byte, error) { return []byte(`"go \ud800"`), nil }

// badText is an encoding.TextMarshaler that emits invalid UTF-8, which
// encoding/json replaces with U+FFFD.
type badText struct{}

func (badText) MarshalText() ([]byte, error) { return []byte("go \xff"), nil }

// A standing refusal denies at the chain's first step with the grant's
// reason the model sees, and the pinned default when it names none
// (ADR 0021 §4–§5). Format 8: the denial is recorded inside the turn
// (an intent and its denied result, no wait), so the Send's handle
// answers directly (format 7 resumed through Next).
func TestDenyGrant(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ reason, want string }{
		{"", "DENIED: denied by grant"},
		{"no network from tests", "DENIED: no network from tests"},
	} {
		agent, ran := runAgent(wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"rm -rf /"}`}), wefttest.Say("refused and noted"))
		s := mustCreate(t, ctx, thread.Memory(), agent)
		if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Deny: true, Reason: tc.reason}); err != nil {
			t.Fatal(err)
		}
		settled(t, ctx, s, "clean everything")
		if r, _ := resultOf(s, "c1"); !r.IsError || r.Content != tc.want {
			t.Fatalf("denial text: %+v, want %q", r, tc.want)
		}
		if n := grantUses(t, s, onlyGrant(t, s), core.OutcomeDeny); n != 1 || len(ran.snapshot()) != 0 {
			t.Fatalf("deny uses %d, ran %v", n, ran.snapshot())
		}
	}
}

// MaxUses runs out (counted on the records) and a revocation ends a
// grant with a record (ADR 0021 §4): each leaves the next call parking
// again. Revoking what is not a grant is loud.
func TestGrantLifetime(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go vet"}`}),
		wefttest.Say("ran under the grant"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go vet"}`}),
		wefttest.Say("denied and noted"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c3", Args: `{"command":"go vet"}`}),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", MaxUses: 1}); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "vet")
	limited := onlyGrant(t, s)
	if g := mustGrants(t, s)[limited]; g.Uses != 1 {
		t.Fatalf("uses %d, want 1", g.Uses)
	}
	parkSend(t, ctx, s, "vet again")
	finish(t, decide(t, ctx, s, denyCall("c2", "enough")))
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run"}); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	var open string
	for id := range mustGrants(t, s) {
		if id != limited {
			open = id
		}
	}
	if err := s.Revoke(ctx, open); err != nil {
		t.Fatal(err)
	}
	if _, pend := parkSend(t, ctx, s, "vet once more"); len(pend) != 1 {
		t.Fatalf("after revocation: Pending=%d, want 1", len(pend))
	}
	if g := mustGrants(t, s)[open]; !g.Revoked {
		t.Fatalf("revoked grant state %+v", g)
	}
	// Grants lists them in record order: the limited grant came first.
	if gs, err := s.Grants(ctx); err != nil || len(gs) != 2 || gs[0].ID != limited || gs[1].ID != open {
		t.Fatalf("Grants = %+v, %v; want [%s %s] in record order", gs, err, limited, open)
	}
	if err := s.Revoke(ctx, "bogus"); !errors.Is(err, thread.ErrNoEntry) {
		t.Fatalf("bogus revocation = %v, want ErrNoEntry", err)
	}
}

// A grant past its expiry no longer matches. Format 8: Expiry is a
// lifetime counted from the grant record on the store's clock (format 7
// took an absolute time).
func TestGrantExpiry(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	agent, ran := runAgent(wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"true"}`}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.WithClock(clock)), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Expiry: time.Minute}); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	clock.Advance(time.Minute + time.Second)
	if _, pend := parkSend(t, ctx, s, "run"); len(pend) != 1 || len(ran.snapshot()) != 0 {
		t.Fatalf("an expired grant still matched: Pending=%d", len(pend))
	}
}

// The decision that also grants: the grant lands with the decision
// (one exact predicate over the whole arguments) and the next call with
// the same arguments never parks (ADR 0021 §4).
func TestApproveAlways(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go build","dir":"/ws"}`}),
		wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go build","dir":"/ws"}`}),
		wefttest.Say("two"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "build")
	finish(t, decide(t, ctx, s, approveAlwaysCall("c1")))
	g := mustGrants(t, s)[onlyGrant(t, s)]
	if g.Grant.Tool != "run" || len(g.Grant.Args) != 1 || g.Grant.Args[0].Pointer != "" {
		t.Fatalf("always-grant: %+v", g.Grant)
	}
	if g.ActorKind != thread.ViaUser || g.At.IsZero() || g.Revoked || g.Uses != 0 {
		t.Fatalf("always-grant state: %+v", g)
	}
	var eq map[string]string
	if err := json.Unmarshal(g.Grant.Args[0].Equals, &eq); err != nil || eq["command"] != "go build" || eq["dir"] != "/ws" || len(eq) != 2 {
		t.Fatalf("always-grant predicate: %s", g.Grant.Args[0].Equals)
	}
	settled(t, ctx, s, "build again")
	if got := ran.snapshot(); len(got) != 2 {
		t.Fatalf("executions: %v", got)
	}
}

// Quorum keys for the grant tests.
var (
	keyAvi = thread.ApproverKey{ID: "avi", Secret: []byte("avi's sixteen-byte secret!!")}
	keyBee = thread.ApproverKey{ID: "bee", Secret: []byte("bee's sixteen-byte secret!!")}
)

// n distinct approvers before an approval resolves; the same approver
// twice counts once (ADR 0021 §5). Decision (2026-11-12): above one
// only signed approvals count — an approver is a key (format 7: Who).
func TestQuorum(t *testing.T) {
	ctx := context.Background()
	agent, ran := quorumRunAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"deploy prod"}`}), wefttest.Say("deployed"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, keyAvi, keyBee))), agent)
	parkSend(t, ctx, s, "deploy")
	for range 2 { // the same approver twice is one approver
		if next, err := submitSigned(ctx, s, signFor(t, ctx, s, keyAvi, approveCall("c1"))); err != nil || next != nil {
			t.Fatalf("avi's approval: %v, %v", next, err)
		}
		idle(t, ctx, s)
	}
	if got := len(mustPending(t, s)); got != 1 {
		t.Fatalf("still pending after one distinct approver: %d", got)
	}
	next, err := submitSigned(ctx, s, signFor(t, ctx, s, keyBee, approveCall("c1")))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, next)
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("executions: %v", got)
	}
}

// An approval beside a deny: the deny decides. Format 8 (one deny
// decides): the model reads the denier's own reason — format 7 called it
// a conflict and denied with the pinned "conflicting decisions".
func TestQuorumConflictResolvesToDeny(t *testing.T) {
	ctx := context.Background()
	agent, ran := quorumRunAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"deploy prod"}`}), wefttest.Say("refused"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, keyAvi, keyBee))), agent)
	parkSend(t, ctx, s, "deploy")
	if _, err := submitSigned(ctx, s, signFor(t, ctx, s, keyAvi, approveCall("c1"))); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	next, err := submitSigned(ctx, s, signFor(t, ctx, s, keyBee, denyCall("c1", "not during the freeze")))
	if err != nil {
		t.Fatal(err)
	}
	finish(t, next)
	if r, _ := resultOf(s, "c1"); !r.IsError || r.Content != "DENIED: not during the freeze" || len(ran.snapshot()) != 0 {
		t.Fatalf("conflict outcome: %+v", r)
	}
}

// A refusal needs no company: one deny decides under any quorum, and
// it needs no signature.
func TestQuorumDenyAloneResolves(t *testing.T) {
	ctx := context.Background()
	agent, _ := quorumRunAgent(3, wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"deploy"}`}), wefttest.Say("refused"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
	parkSend(t, ctx, s, "deploy")
	d := denyCall("c1", "no")
	d.Who = "avi"
	finish(t, decide(t, ctx, s, d))
	if r, _ := resultOf(s, "c1"); r.Content != "DENIED: no" {
		t.Fatalf("deny text: %+v", r)
	}
}

// Audit returns every approval record in order — the wait, the decision
// with the grant it minted, the grant's use, the revocation (ADR 0021
// §5) — and nothing else.
func TestAuditTellsTheWholeStory(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go test ./..."}`}),
		wefttest.Say("done"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go test ./..."}`}),
		wefttest.Say("done"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "test")
	finish(t, decide(t, ctx, s, approveAlwaysCall("c1")))
	settled(t, ctx, s, "again")
	if err := s.Revoke(ctx, onlyGrant(t, s)); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	var kinds []string
	for _, e := range audit(t, s) {
		kinds = append(kinds, string(e.Kind))
	}
	want := []string{"requested", "decision", "closed", "grant", "grant_use", "revoke"}
	if !equalStrings(kinds, want) {
		t.Fatalf("audit trail %v, want %v", kinds, want)
	}
}

// A deny grant's matches count against its MaxUses like an approval
// grant's: a refusal bounded to one use stops refusing after it, and the
// next such call parks (ADR 0021 §4).
func TestDenyGrantMaxUsesCountsDenials(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"go build"}`}),
		wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"go build"}`}),
		wefttest.Say("two"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Deny: true, Reason: "blocked", MaxUses: 1,
		Args: []thread.Arg{thread.ArgEquals("/command", "go build")}}); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "build")
	if len(ran.snapshot()) != 0 {
		t.Fatalf("the deny-granted call ran: %v", ran.snapshot())
	}
	if _, pend := parkSend(t, ctx, s, "build again"); len(pend) != 1 {
		t.Fatalf("Pending after a spent deny grant: %d, want 1", len(pend))
	}
}

// MaxUses holds inside one step: two matching calls in one model step
// spend a one-use grant once — the first runs under it, the second
// parks.
func TestGrantMaxUsesWithinOneTurn(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(
			wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go vet"}`},
			wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go vet"}`},
		),
		wefttest.Say("one ran"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", MaxUses: 1}); err != nil {
		t.Fatal(err)
	}
	_, pend := parkSend(t, ctx, s, "vet twice")
	if len(pend) != 1 || pend[0].Call.ID != "c2" {
		t.Fatalf("Pending after a one-use grant over two calls: %+v, want the second call only", pend)
	}
	if n := grantUses(t, s, "", core.OutcomeApprove); n != 1 {
		t.Fatalf("grant uses %d, want 1", n)
	}
	finish(t, decide(t, ctx, s, denyCall("c2", "once is enough")))
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("executions under a one-use grant: %v, want 1", got)
	}
}

// A grant use names the grant it matched: the field the use count reads.
func TestGrantMatchAuditNamesTheGrant(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent(wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"go vet"}`}), wefttest.Say("ran"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", MaxUses: 1}); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "vet")
	id := onlyGrant(t, s)
	var uses []thread.AuditEntry
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditGrantUse {
			uses = append(uses, e)
		}
	}
	if len(uses) != 1 || uses[0].GrantID != id || uses[0].Tool != "run" || uses[0].Via != thread.ViaGrant {
		t.Fatalf("the grant use rows: %+v, want grant %s", uses, id)
	}
}

// "Approve and always allow" over a call that carried no arguments
// grants the next such call: absent arguments read as the empty object
// on both sides.
func TestApproveAlwaysWithoutArguments(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c2"}),
		wefttest.Say("both ran"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	parkSend(t, ctx, s, "refund")
	finish(t, decide(t, ctx, s, approveAlwaysCall("c1")))
	if got := ran.snapshot(); len(got) != 2 {
		t.Fatalf("executions: %v, want the second call run under the minted grant", got)
	}
	if got := len(mustPending(t, s)); got != 0 {
		t.Fatalf("the second argument-less call parked: Pending=%d", got)
	}
}

// Arguments holding two keys that differ only by case, or one key twice,
// match no allow grant — a predicate reads one by its exact name while
// the tool's decoder may read the other. Where the schema declares the
// key the call is refused and the model reads why; in an object it leaves
// open the call parks for a person. Nothing runs.
func TestGrantNeverDecidesAmbiguousKeys(t *testing.T) {
	ctx := context.Background()
	grants := map[string]thread.Grant{
		"predicate": {Tool: "run", Args: []thread.Arg{thread.ArgGlob("/command", "go test*")}},
		"tool-wide": {Tool: "run"},
	}
	args := map[string]string{
		"case variant last":  `{"command":"go test ./...","Command":"rm -rf /"}`,
		"case variant first": `{"Command":"rm -rf /","command":"go test ./..."}`,
		"repeated key":       `{"command":"rm -rf /","command":"go test ./..."}`,
		"nested":             `{"command":"go test ./...","env":{"path":"/ws","PATH":"/"}}`,
	}
	for gname, g := range grants {
		for aname, a := range args {
			t.Run(gname+"/"+aname, func(t *testing.T) {
				agent, ran := runAgent(wefttest.ToolCalls(wefttest.Call{Name: "run", Args: a}), wefttest.Say("done"))
				s := mustCreate(t, ctx, thread.Memory(), agent)
				if err := grantKeyed(ctx, s, g); err != nil {
					t.Fatal(err)
				}
				turn, err := s.Send(ctx, core.User("test it"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wait(t, turn); err != nil {
					t.Fatal(err)
				}
				state, pending := thread.TurnAnswered, 0
				if aname == "nested" {
					state, pending = thread.TurnAwaitingApproval, 1
				}
				if stateNow(turn) != state || len(mustPending(t, s)) != pending || len(ran.snapshot()) != 0 {
					t.Fatalf("outcome %v, pending %d, ran %q; want %v, %d", stateNow(turn), len(mustPending(t, s)), ran.snapshot(), state, pending)
				}
				if n := grantUses(t, s, "", core.OutcomeApprove); n != 0 {
					t.Fatalf("a grant decided an ambiguous call: %d uses", n)
				}
			})
		}
	}
}

// A grant records its grantor, and every call it decides is attributable
// to it: Session.Grant's grantor is the verb's Actor, else the
// Storage's; an ApproveAlways grant's is the deciding answer's Actor. The
// grant has no grantor field of its own: its record's actor is the
// verified sender, and a grant use names the grant, whose record names
// the grantor.
func TestGrantRecordsItsGrantor(t *testing.T) {
	ctx := context.Background()
	call := func(id, order string) wefttest.Step {
		return wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: id, Args: `{"order_id":"` + order + `"}`})
	}
	agent, _ := refundAgent(
		call("call_1", "1"), wefttest.Say("ok"), // granted by Session.Grant
		call("call_2", "2"), wefttest.Say("ok"), // parks; approved always
		call("call_3", "2"), wefttest.Say("ok"), // granted by the minted grant
	)
	s := mustCreate(t, ctx, thread.Memory(thread.Actor("merchant:42")), agent)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund", Args: []thread.Arg{thread.ArgEquals("/order_id", "1")}}); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "refund 1")
	parkSend(t, ctx, s, "refund 2")
	d := approveAlwaysCall("call_2")
	d.Who = "merchant:7"
	finish(t, decide(t, ctx, s, d))
	settled(t, ctx, s, "refund 2 again")
	grantor := map[string]string{} // grant id → its row's approver
	var rows []thread.AuditEntry
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditGrant {
			grantor[e.GrantID] = string(e.Actor)
			rows = append(rows, e)
		}
	}
	if len(rows) != 2 || rows[0].Actor != "merchant:42" || rows[1].Actor != "merchant:7" {
		t.Fatalf("grant rows: %+v", rows)
	}
	var uses []string
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditGrantUse {
			uses = append(uses, grantor[e.GrantID])
		}
	}
	if !equalStrings(uses, []string{"merchant:42", "merchant:7"}) {
		t.Fatalf("grant uses by grantor: %v", uses)
	}
}

// A grant decides future calls only: a deny granted after a call parked
// does not stop a later approve of that open request — the request is
// decided by its own decisions — while the next matching call is
// refused by the grant (Grant's godoc; ADR 0021 §4).
func TestDenyGrantAfterParkDoesNotStopApprove(t *testing.T) {
	ctx := context.Background()
	agent, ran := runAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"command":"go build"}`}),
		wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"command":"go build"}`}),
		wefttest.Say("two"),
	)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if _, pend := parkSend(t, ctx, s, "build"); len(pend) != 1 {
		t.Fatalf("Pending = %d, want 1", len(pend))
	}
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Deny: true, Reason: "blocked",
		Args: []thread.Arg{thread.ArgEquals("/command", "go build")}}); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if len(mustPending(t, s)) != 1 {
		t.Fatalf("the deny grant settled the open request: Pending = %d", len(mustPending(t, s)))
	}
	finish(t, decide(t, ctx, s, approveCall("c1")))
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("approved call ran %d times, want 1: %v", len(got), got)
	}
	settled(t, ctx, s, "build again")
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("the deny grant let a later call run: %v", got)
	}
}

// A Grant sent as JSON (to an admin page and back) is the same grant:
// its Expiry too, so a grant for an hour does not come back as one for
// ever. A grant with no Expiry writes none.
func TestGrantJSONRoundTrip(t *testing.T) {
	for _, g := range []thread.Grant{
		{Tool: "refund"},
		{Tool: "refund", Args: []thread.Arg{thread.ArgEquals("/order_id", "7")}, Deny: true, Reason: "no", Expiry: time.Hour, MaxUses: 3},
	} {
		b, err := json.Marshal(g)
		if err != nil {
			t.Fatal(err)
		}
		var got thread.Grant
		if err := json.Unmarshal(b, &got); err != nil || !reflect.DeepEqual(got, g) {
			t.Errorf("%s reads back as %+v, %v; want %+v", b, got, err, g)
		}
		if strings.Contains(string(b), "expiry") != (g.Expiry != 0) {
			t.Errorf("%+v writes %s", g, b)
		}
	}
}
