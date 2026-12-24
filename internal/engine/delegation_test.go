package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// The delegation tests: Delegate, Delegations, ChildTool, Async,
// MaxSubagents and Usage.Delegated, read from the journals; a child's
// turn is canceled and steered through its own inbox.

// childUsage is what every child model answer costs in these tests.
var childUsage = core.Usage{InputTokens: 10, OutputTokens: 4}

// delegEnv is a childEnv whose parent holds the tools a test gives it (a
// child tool) and whose child answers cost childUsage.
type delegEnv struct {
	*childEnv
	dlg Delegator
	// parentTools are the parent's tools; nil: none.
	parentTools []Tool
	// observe is the parent worker's Observer; nil: none.
	observe *Observer
	// parentResponder, when set, is the parent's model in place of the
	// scripted parentModel.
	parentResponder Model
	// maxDelivered is the parent worker's MaxDeliveredTurns.
	maxDelivered int
}

func newDelegEnv(t *testing.T, backend string) *delegEnv {
	c := newChildEnv(t, backend)
	c.childModel = func(pos, ask int) Response {
		r := childScript(pos, ask)
		r.Usage = childUsage
		return r
	}
	return &delegEnv{childEnv: c, dlg: Delegator{Store: c.store, Keyring: map[string][]byte{"key1": salt}, Clock: c.clk}}
}

// workerFor is the host's worker for k: the parent's tools, or a child's.
func (p *delegEnv) workerFor(k journal.SessionKey) Worker {
	if k != p.k {
		return p.childEnv.workerFor(k, nil)
	}
	w := p.worker(p.parentTools, nil)
	script := p.parentModel
	if script == nil {
		script = func(int, int) Response { return Say("idle") }
	}
	w.Model = ScriptedModel{World: p.world, Script: script, Deterministic: true}
	if p.parentResponder != nil {
		w.Model = p.parentResponder
	}
	w.MaxDeliveredTurns = p.maxDelivered
	w.Observe = p.observe
	return w
}

// drive wakes every due session until none is due.
func (p *delegEnv) drive() {
	p.t.Helper()
	for n := 0; ; n++ {
		ks := p.due()
		if len(ks) == 0 {
			return
		}
		if n > 40 {
			p.t.Fatalf("still due after 40 rounds: %v", ks)
		}
		for _, k := range ks {
			if err := p.workerFor(k).Wake(ctx, k); err != nil {
				p.t.Fatalf("wake %s: %v", k.ID, err)
			}
		}
	}
}

// delegate delegates task under key, through d, to a child running
// testChildAgent.
func (p *delegEnv) delegate(d Delegator, key, task string) (Receipt, error) {
	p.t.Helper()
	child, _, err := d.Delegate(ctx, p.k, key, task, []string{testChildAgent}, false, "", nil)
	if err != nil {
		return Receipt{}, err
	}
	return p.receipt(child), nil
}

func (p *delegEnv) submit(key, task string) Receipt {
	p.t.Helper()
	r, err := p.delegate(p.dlg, key, task)
	if err != nil {
		p.t.Fatal(err)
	}
	return r
}

// delegations is every delegation of k through d, as Delegations yields
// it.
func (p *delegEnv) delegations(d Delegator, k journal.SessionKey) ([]Delegation[struct{}], error) {
	var out []Delegation[struct{}]
	for dl, err := range Delegations[struct{}](ctx, d, k, nil) {
		if err != nil {
			return out, err
		}
		out = append(out, dl)
	}
	return out, nil
}

// find is the delegation of child of the parent.
func (p *delegEnv) find(child string) Delegation[struct{}] {
	p.t.Helper()
	ds, err := p.delegations(p.dlg, p.k)
	if err != nil {
		p.t.Fatal(err)
	}
	for _, d := range ds {
		if d.Child == child {
			return d
		}
	}
	p.t.Fatalf("no delegation of child %s", child)
	return Delegation[struct{}]{}
}

func (p *delegEnv) receipts() []Receipt {
	p.t.Helper()
	ds, err := p.delegations(p.dlg, p.k)
	if err != nil {
		p.t.Fatal(err)
	}
	var rs []Receipt
	for _, d := range ds {
		rs = append(rs, d.Receipt)
	}
	return rs
}

// receipt is child's receipt as the journals hold it now.
func (p *delegEnv) receipt(child string) Receipt {
	p.t.Helper()
	return p.find(child).Receipt
}

// children is the ids of k's children, in Delegations' order.
func (p *delegEnv) children(k journal.SessionKey) ([]string, error) {
	ds, err := p.delegations(p.dlg, k)
	var ids []string
	for _, d := range ds {
		ids = append(ids, d.Child)
	}
	return ids, err
}

// usage is k's Usage as a reader takes it: UsageOf inside k's view, then
// UsageFrom.
func (p *delegEnv) usage(d Delegator, k journal.SessionKey) (SessionUsage, error) {
	var uv UsageView
	if err := NewViews(d.Store).View(ctx, k, func(v *View) error {
		uv = UsageOf(v)
		return nil
	}); err != nil {
		return SessionUsage{}, err
	}
	return d.UsageFrom(ctx, k, uv)
}

// childKey is the key of child session id, in the parent's namespace.
func (p *delegEnv) childKey(id string) journal.SessionKey {
	return journal.SessionKey{Namespace: p.k.Namespace, ID: id}
}

// cancel cancels the turn the parent started in child, through the
// child's own inbox, as a Turn's Cancel does.
func (p *delegEnv) cancel(child string) {
	p.t.Helper()
	if _, err := (Inbox{Store: p.store}).Cancel(ctx, p.childKey(child), user, "cancel-"+child, p.find(child).Turn); err != nil {
		p.t.Fatal(err)
	}
}

// waitsOf is the approval waits open in session k now.
func (p *delegEnv) waitsOf(k journal.SessionKey) []*Wait {
	p.t.Helper()
	s := p.foldOf(k)
	var out []*Wait
	for _, id := range s.Pending() {
		if ts := s.Steps[id]; ts.Open() {
			out = append(out, ts.Wait)
		}
	}
	return out
}

// noteOf is the payload of the parent's inbox note on step: the child's
// answer, consumed as evidence where no step awaits it.
func (p *delegEnv) noteOf(step string) string {
	p.t.Helper()
	for _, r := range p.read() {
		if r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && r.Step == step {
			return string(r.Payload.Inline)
		}
	}
	return ""
}

// Delegate records the definition's name in the child's header
// (ExtAgent).
func TestDelegateRecordsAgent(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			named, _, err := p.dlg.Delegate(ctx, p.k, "job-1", "find order 7", []string{"summarizer"}, false, "", nil)
			if err != nil {
				t.Fatal(err)
			}
			plain := p.submit("job-2", "find order 8")
			for id, want := range map[string]string{named: "summarizer", plain.Child: testChildAgent} {
				h, err := journal.ReadHeader(ctx, p.store, p.childKey(id))
				if err != nil {
					t.Fatal(err)
				}
				if got := HeaderAgent(h); got != want {
					t.Errorf("HeaderAgent(%s) = %q, want %q (ext %s)", id, got, want, h.Ext)
				}
			}
		})
	}
}

// Delegate (ADR 0022 §2 on child sessions): the child session is created
// with its lineage and a key_ref of its own, its id minted from the
// parent's salt and the delegation's step, and offered the task from the
// parent's reserved sender; the receipt reads accepted until the child
// runs. Driven, the child answers the parent's inbox, which the parent's
// journal keeps as a note on the step; Delegations reads it done with
// the answer, and Usage.Delegated bills its turns. A repeat of the key
// is the same delegation; the same key with another task is a conflict.
func TestDelegate(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			r := p.submit("job-1", "find order 7")
			want, err := ChildSessionID(salt, p.k.ID, r.Step)
			if err != nil {
				t.Fatal(err)
			}
			if r.Child != want || r.State != ChildAccepted || r.Settled() || r.Call != "" {
				t.Fatalf("receipt = %+v, want accepted, child %s", r, want)
			}
			var hdr *journal.Header
			for _, e := range p.sessions() {
				if e.Key.ID == r.Child {
					hdr = e.Header
				}
			}
			wantLineage := journal.Lineage{ParentSession: p.k.ID, ParentStep: r.Step, RootSession: p.k.ID}
			if hdr == nil || hdr.Lineage == nil || *hdr.Lineage != wantLineage || hdr.KeyRef != ChildKeyRef("key1", r.Child) {
				t.Fatalf("child header = %+v, want lineage %+v and its own key_ref", hdr, wantLineage)
			}
			again := p.submit("job-1", "find order 7")
			if again != r || len(p.sessions()) != 2 {
				t.Fatalf("repeat = %+v with %d sessions, want %+v and one child", again, len(p.sessions()), r)
			}
			if _, err := p.delegate(p.dlg, "job-1", "find order 8"); !errors.Is(err, journal.ErrConflict) || !strings.Contains(err.Error(), "was given another task") {
				t.Fatalf("same key, other task: %v, want ErrConflict", err)
			}

			p.drive()

			got := p.receipt(r.Child)
			wantUsage := childUsage.Add(childUsage)
			if got.State != ChildDone || got.Stop != "child found" || got.Usage != wantUsage {
				t.Fatalf("receipt = %+v, want done with the child's answer and usage %+v", got, wantUsage)
			}
			if note := p.noteOf(r.Step); note != `"child found"` {
				t.Fatalf("parent note on %s = %q, want the child's answer", r.Step, note)
			}
			if rs := p.receipts(); len(rs) != 1 || rs[0] != got {
				t.Fatalf("receipts = %+v, want [%+v]", rs, got)
			}
			u, err := p.usage(p.dlg, p.k)
			if err != nil || u.Delegated != wantUsage || u.Turns != (core.Usage{}) {
				t.Fatalf("usage = %+v %v, want delegated %+v and no turns", u, err, wantUsage)
			}
		})
	}
}

// Delegate's argument contract: an empty key, a missing parent, a parent
// with no key material and an erased parent are errors before any child
// exists; a child session cannot delegate (depth 1, ErrChildDepth).
func TestDelegateValidates(t *testing.T) {
	p := newDelegEnv(t, "memory")
	names := []string{testChildAgent}
	if _, _, err := p.dlg.Delegate(ctx, p.k, "", "x", names, false, "", nil); !errors.Is(err, ErrInboxInput) {
		t.Errorf("empty key: %v, want ErrInboxInput", err)
	}
	if _, _, err := p.dlg.Delegate(ctx, journal.SessionKey{Namespace: "ns", ID: "nobody"}, "k", "x", names, false, "", nil); !errors.Is(err, journal.ErrNotFound) {
		t.Errorf("missing parent: %v, want ErrNotFound", err)
	}
	if _, _, err := (Delegator{Store: p.store}).Delegate(ctx, p.k, "k", "x", names, false, "", nil); !errors.Is(err, journal.ErrNoSalt) {
		t.Errorf("no keyring: %v, want ErrNoSalt", err)
	}
	r := p.submit("k", "x")
	if _, _, err := p.dlg.Delegate(ctx, p.childKey(r.Child), "k2", "x", names, false, "", nil); !errors.Is(err, ErrChildDepth) {
		t.Errorf("delegate from a child: %v, want ErrChildDepth", err)
	}
	er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
	if _, _, err := p.store.Erase(ctx, p.k, er); err != nil {
		t.Fatal(err)
	}
	if _, _, err := p.dlg.Delegate(ctx, p.k, "k3", "x", names, false, "", nil); !errors.Is(err, journal.ErrErased) {
		t.Errorf("erased parent: %v, want ErrErased", err)
	}
	if n := len(p.sessions()); n != 2 {
		t.Errorf("%d sessions, want the parent and the first child only", n)
	}
}

// A sync child tool (ADR 0022 §2): the call waits for the child's
// answer, and the delegation names the call.
func TestChildToolSync(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))}
			p.parentModel = parentScript
			p.offer("m1", "delegate it")
			p.drive()
			step, ck := p.childOf()
			if res, ok := p.fold().Steps[step].Settled(); !ok || string(res.Payload) != `"child found"` {
				t.Fatalf("call result = %+v %v, want the child's answer", res, ok)
			}
			ds, err := p.delegations(p.dlg, p.k)
			if err != nil {
				t.Fatal(err)
			}
			if len(ds) != 1 || ds[0].Child != ck.ID || ds[0].Step != step || ds[0].Call != "r1" || ds[0].Tool != toolResearch || ds[0].State != ChildDone || ds[0].Stop != "child found" {
				t.Fatalf("delegations = %+v, want the call's child done", ds)
			}
		})
	}
}

// Async (ADR 0022 D1): the child call's result is the receipt line,
// at once, and the parent's turn goes on without the child; the child's
// answer, when it comes, is kept in the parent's journal as a note on
// the step and settles the receipt done.
func TestChildToolAsync(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), Async(), RunsAgent(testChildAgent))}
			p.parentModel = parentScript
			p.offer("m1", "delegate it")
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			step, ck := p.childOf()
			s := p.fold()
			res, ok := s.Steps[step].Settled()
			line, _ := json.Marshal(fmt.Sprintf("background task accepted; receipt %s", ck.ID))
			if !ok || res.Status != journal.ToolOK || string(res.Payload) != string(line) {
				t.Fatalf("async call result = %+v %s %v, want the receipt line %s", res, res.Payload, ok, line)
			}
			if tr := s.Turn(); !tr.Ended || tr.Reason != "" {
				t.Fatalf("parent turn = %+v, want ended without waiting for the child", tr)
			}
			if rs := p.receipts(); len(rs) != 1 || rs[0].State != ChildAccepted {
				t.Fatalf("receipts before the child ran = %+v, want accepted", rs)
			}
			p.drive()
			if res2, _ := p.fold().Steps[step].Settled(); string(res2.Payload) != string(line) {
				t.Fatalf("call result after the child = %s, want the receipt line kept", res2.Payload)
			}
			if note := p.noteOf(step); note != `"child found"` {
				t.Fatalf("parent note = %q, want the child's answer", note)
			}
			if got := p.receipt(ck.ID); got.State != ChildDone || got.Stop != "child found" {
				t.Fatalf("receipt = %+v, want done", got)
			}
		})
	}
}

// Cancel (D4): a delegation accepted and not yet run, whose turn a
// cancel in the child's own inbox names, is canceled before its turn
// starts, so the child runs nothing and reads canceled.
func TestDelegationCancel(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			r := p.submit("job-1", "find order 7")
			p.cancel(r.Child)
			p.drive()
			got := p.receipt(r.Child)
			if got.State != ChildCanceled || !got.Settled() {
				t.Fatalf("receipt = %+v, want canceled", got)
			}
			if n := sum(p.world.Snapshot().Safe); n != 0 {
				t.Fatalf("the canceled child ran %d calls", n)
			}
		})
	}
}

// Child approvals (depth 1, no mirrors): a child whose call needs
// approval parks in its own session; the receipt reads parked, the
// child's fold holds the wait, and the host decides it through the
// child's own inbox; a steer of the child's turn meanwhile joins it.
// Driven, the child runs the approved call and answers.
func TestDelegationApprovalAndSteer(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			lookup := p.world.SafeTool(ToolLookup)
			lookup.Approval = true
			p.childTools = []Tool{lookup}
			r := p.submit("job-1", "find order 7")
			p.drive()
			if got := p.receipt(r.Child); got.State != ChildParked || got.Settled() {
				t.Fatalf("receipt = %+v, want parked", got)
			}
			ck := p.childKey(r.Child)
			ws := p.waitsOf(ck)
			if len(ws) != 1 {
				t.Fatalf("child waits = %+v, want one", ws)
			}
			in := Inbox{Store: p.store}
			if _, err := in.Steer(ctx, ck, user, "f1", p.find(r.Child).Turn, core.User("also order 8")); err != nil {
				t.Fatal(err)
			}
			// The child's approval is answered in the child, through its own
			// inbox, as a handle does.
			if _, err := in.Decide(ctx, ck, user, "d1", DecisionFor(ws[0], OutcomeApprove), SigningKey{}); err != nil {
				t.Fatal(err)
			}
			p.drive()
			// The steer restarted the child's script, which asks to look up
			// again: approve that one too.
			if ws := p.waitsOf(ck); len(ws) != 0 {
				for _, w := range ws {
					if _, err := in.Decide(ctx, ck, user, "d-"+w.Head.WaitID, DecisionFor(w, OutcomeApprove), SigningKey{}); err != nil {
						t.Fatal(err)
					}
				}
				p.drive()
			}
			got := p.receipt(r.Child)
			if got.State != ChildDone || got.Stop != "child found" {
				t.Fatalf("receipt = %+v, want done", got)
			}
			cs := p.foldOf(ck)
			if tr := cs.Turn(); len(tr.Steers) != 1 || tr.Steers[0].Input.Text() != "also order 8" {
				t.Fatalf("child steers = %+v, want the steer", tr.Steers)
			}
			if n := sum(p.world.Snapshot().Safe); n == 0 {
				t.Fatal("the approved call never ran")
			}
		})
	}
}

// Erase cascades to children delegated by code too (decision 3): a child
// found by its lineage is erased with its parent.
func TestDelegationErasure(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			r := p.submit("job-1", "find order 7")
			p.drive()
			er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
			if err := errors.Join(Erase(ctx, p.store, p.k, er)); err != nil {
				t.Fatal(err)
			}
			st, err := p.store.Stat(ctx, p.childKey(r.Child))
			if err != nil || st.Status != journal.StatusErased {
				t.Fatalf("delegated child = %+v %v, want erased", st, err)
			}
		})
	}
}

// A fork lists none of its origin's children: its copied child intents
// name the origin's child, which stays the origin's.
func TestDelegationForkHasNoChildren(t *testing.T) {
	p := newDelegEnv(t, "memory")
	p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))}
	p.parentModel = parentScript
	p.offer("m1", "delegate it")
	p.drive()
	_, ck := p.childOf()
	if kids, err := p.children(p.k); err != nil || !slices.Equal(kids, []string{ck.ID}) {
		t.Fatalf("origin children = %v %v, want [%s]", kids, err, ck.ID)
	}
	f, err := Fork(ctx, p.store, p.k, p.stat().HeadSeq, ForkSpec{ID: "f1", KeyRef: "key2", Salt: []byte("fork-salt"), Keyring: originRing})
	if err != nil {
		t.Fatal(err)
	}
	fk := journal.SessionKey{Namespace: f.Namespace, ID: f.ID}
	if kids, err := p.children(fk); err != nil || len(kids) != 0 {
		t.Fatalf("fork children = %v %v, want none", kids, err)
	}
}

// steerHookStore runs hook once, before the first steer row lands.
type steerHookStore struct {
	journal.Store
	hook func()
}

func (s *steerHookStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if m.Kind == RowSteer && s.hook != nil {
		h := s.hook
		s.hook = nil
		h()
	}
	return s.Store.Offer(ctx, k, m)
}

// A steer of a child's turn that ends before the steer lands meets an
// ended turn and is evidence, never a follow-up turn (its answer would
// go nowhere, its tokens billed twice).
func TestDelegationSteerRacesTurnEnd(t *testing.T) {
	p := newDelegEnv(t, "memory")
	r := p.submit("job-1", "find order 7")
	turn := p.find(r.Child).Turn
	rs := &steerHookStore{Store: p.store, hook: p.drive}
	if _, err := (Inbox{Store: rs}).Steer(ctx, p.childKey(r.Child), user, "f1", turn, core.User("more")); err != nil {
		t.Fatalf("steer: %v", err)
	}
	before := p.receipt(r.Child)
	p.drive()
	after := p.receipt(r.Child)
	cs := p.foldOf(p.childKey(r.Child))
	if len(cs.Turns) != 1 || after.Usage != before.Usage {
		t.Fatalf("child turns = %d, usage %+v -> %+v: the late steer started a follow-up", len(cs.Turns), before.Usage, after.Usage)
	}
}

// A steer of a child's ended turn, from any sender, is evidence: a child
// session never starts a follow-up turn, whose answer no parent would
// read.
func TestChildSteerAfterTurnEndIsEvidence(t *testing.T) {
	p := newDelegEnv(t, "memory")
	r := p.submit("job-1", "find order 7")
	p.drive()
	before := p.receipt(r.Child)
	ck := p.childKey(r.Child)
	cs := p.foldOf(ck)
	if len(cs.Turns) != 1 || !cs.Turns[0].Ended {
		t.Fatalf("child turns %+v, want one ended", cs.Turns)
	}
	if _, err := (Inbox{Store: p.store}).Steer(ctx, ck, alice, "late", cs.Turns[0].ID, core.User("more")); err != nil {
		t.Fatal(err)
	}
	p.drive()
	after := p.receipt(r.Child)
	if cs := p.foldOf(ck); len(cs.Turns) != 1 || after.Usage != before.Usage {
		t.Fatalf("child turns = %d, usage %+v -> %+v: the late steer started a follow-up", len(cs.Turns), before.Usage, after.Usage)
	}
	if rows, err := p.store.Inbox(ctx, ck, 0); err != nil || len(rows) != 0 {
		t.Fatalf("child inbox %v, %v; want the steer consumed", rows, err)
	}
}

// A child call's sync/async mode is frozen in its intent (J9): a
// deploy that flips the tool's Async while the call is in flight changes
// its agent_rev and leaves the call as it was started. A sync call stays
// awaiting its child's answer, never the receipt line; an Async call
// whose wake died after the child was created still gets the receipt.
func TestChildToolAsyncFrozenInIntent(t *testing.T) {
	schema := []byte(`{"type":"object"}`)
	t.Run("sync-to-async", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, schema, RunsAgent(testChildAgent))}
		p.parentModel = parentScript
		p.offer("m1", "delegate it")
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		step, ck := p.childOf()
		w1 := p.workerFor(p.k)
		p.parentTools = []Tool{ChildTool(toolResearch, schema, Async(), RunsAgent(testChildAgent))}
		if w2 := p.workerFor(p.k); w2.Stamp().AgentRev == w1.Stamp().AgentRev {
			t.Fatal("flipping Async left agent_rev unchanged")
		}
		// Handing the tool's calls to another agent changes who
		// runs them: agent_rev too.
		a, b := ChildTool(toolResearch, schema, RunsAgent("researcher")), ChildTool(toolResearch, schema, RunsAgent("other"))
		if (&Worker{Tools: []Tool{a}}).Stamp().AgentRev == (&Worker{Tools: []Tool{b}}).Stamp().AgentRev {
			t.Fatal("another child agent left agent_rev unchanged")
		}
		p.offer("m2", "anything")
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		if res, ok := p.fold().Steps[step].Settled(); ok {
			t.Fatalf("sync call settled by the flip: %s, want it awaiting its child", res.Payload)
		}
		p.drive()
		if res, ok := p.fold().Steps[step].Settled(); !ok || string(res.Payload) != `"child found"` {
			t.Fatalf("sync call result = %s %v, want the child's answer", res.Payload, ok)
		}
		if got := p.receipt(ck.ID); got.State != ChildDone {
			t.Fatalf("child = %+v, want done", got)
		}
	})
	t.Run("async-to-sync", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, schema, Async(), RunsAgent(testChildAgent))}
		p.parentModel = parentScript
		p.offer("m1", "delegate it")
		w := p.workerFor(p.k)
		w.Hook = func(b Boundary) bool { return b.Kind == BChildAfter }
		if err := w.Wake(ctx, p.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("wake = %v, want killed after the child's creation", err)
		}
		p.parentTools = []Tool{ChildTool(toolResearch, schema, RunsAgent(testChildAgent))}
		p.clk.Add(ttl + 1)
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		step, ck := p.childOf()
		line, _ := json.Marshal(fmt.Sprintf("background task accepted; receipt %s", ck.ID))
		if res, ok := p.fold().Steps[step].Settled(); !ok || string(res.Payload) != string(line) {
			t.Fatalf("async call result after the flip = %s %v, want the receipt line", res.Payload, ok)
		}
	})
}

// parentListStore fails every List that names no Parent and reads more
// than one entry (a namespace scan; ReadHeader's point read is one), and
// adds an entry whose header cannot be read to every List of
// unreadable's children.
type parentListStore struct {
	journal.Store
	t          *testing.T
	unreadable string
}

func (s *parentListStore) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	if q.Parent == "" && q.Limit != 1 {
		s.t.Errorf("List(%+v) scans the namespace", q)
	}
	es, err := s.Store.List(ctx, q)
	if err == nil && q.Parent != "" && q.Parent == s.unreadable {
		es = append(es, journal.ListEntry{Key: journal.SessionKey{Namespace: q.Namespace, ID: "cbroken"}, Format: 99})
	}
	return es, err
}

// Delegations, Usage and Erase find a parent's delegated children by
// List's Parent filter, never by a scan of the namespace; Erase fails
// with ErrUnreadableChild on a child whose header it cannot read, having
// erased the others, where it skipped it before.
func TestDelegationsListByParent(t *testing.T) {
	p := newDelegEnv(t, "memory")
	ps := &parentListStore{Store: p.store, t: t}
	p.dlg.Store = ps
	r := p.submit("job-1", "find order 7")
	p.drive()
	if kids, err := p.children(p.k); err != nil || !slices.Equal(kids, []string{r.Child}) {
		t.Fatalf("children = %v %v", kids, err)
	}
	if _, err := p.usage(p.dlg, p.k); err != nil {
		t.Fatal(err)
	}
	ps.unreadable = p.k.ID
	er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
	if err := errors.Join(Erase(ctx, ps, p.k, er)); !errors.Is(err, ErrUnreadableChild) || !strings.Contains(err.Error(), "cbroken") {
		t.Fatalf("erase over an unreadable child: %v, want ErrUnreadableChild", err)
	}
	if st, err := p.store.Stat(ctx, p.childKey(r.Child)); err != nil || st.Status != journal.StatusErased {
		t.Fatalf("readable child = %+v %v, want erased", st, err)
	}
}

// threeDelegations delegates three tasks in one step, then answers.
func threeDelegations(pos, _ int) Response {
	if pos > 0 {
		return Say("done")
	}
	var cs []Call
	for _, id := range []string{"r1", "r2", "r3"} {
		cs = append(cs, Call{ID: id, Name: toolResearch, Args: json.RawMessage(`{"task":"` + id + `"}`)})
	}
	return CallTools(cs...)
}

// exists reports whether session id exists in the parent's namespace.
func (p *delegEnv) exists(id string) bool {
	p.t.Helper()
	_, err := p.store.Stat(ctx, p.childKey(id))
	if err != nil && !errors.Is(err, journal.ErrNotFound) {
		p.t.Fatal(err)
	}
	return err == nil
}

// settle wakes child session id until its delegation settles.
func (p *delegEnv) settle(id string) {
	p.t.Helper()
	ck := p.childKey(id)
	for range 5 {
		if err := p.workerFor(ck).Wake(ctx, ck); err != nil {
			p.t.Fatal(err)
		}
		rs := p.receipts()
		if i := slices.IndexFunc(rs, func(r Receipt) bool { return r.Child == id }); i >= 0 && rs[i].Settled() {
			return
		}
	}
	p.t.Fatalf("child %s did not settle", id)
}

// MaxSubagents: a child call beyond max running children of the parent
// waits, holding nothing in a process: its child session is not created
// until a running one settles, as the journals tell, and the parent,
// woken by that child's answer, starts it. A restart in between (new
// Worker values, a wake that writes nothing) keeps the order: the third
// starts, after one of the first two settles. A delegation by code is
// never held back, and counts toward the bound while it runs.
func TestMaxSubagents(t *testing.T) {
	schema := []byte(`{"type":"object"}`)
	t.Run("calls", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, schema, RunsAgent(testChildAgent), MaxSubagents(2))}
		p.parentModel = threeDelegations
		p.offer("m1", "delegate it")
		kids := map[string]string{}
		for range 2 { // the second wake is a restart: it starts nothing
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			for _, ts := range p.fold().Steps {
				kids[ts.Current().Call] = ts.Current().Child
			}
			if !p.exists(kids["r1"]) || !p.exists(kids["r2"]) || p.exists(kids["r3"]) {
				t.Fatalf("children r1 %v r2 %v r3 %v, want r1 and r2 only", p.exists(kids["r1"]), p.exists(kids["r2"]), p.exists(kids["r3"]))
			}
		}
		p.settle(kids["r1"])
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		if !p.exists(kids["r3"]) {
			t.Fatal("the third call's child did not start once the first settled")
		}
		p.drive()
		s := p.fold()
		if tr := s.Turn(); !tr.Ended || tr.Reason != "" {
			t.Fatalf("parent turn %+v", tr)
		}
	})
	t.Run("delegations", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, schema, RunsAgent(testChildAgent), MaxSubagents(1))}
		p.parentModel = parentScript
		r1, r2 := p.submit("job-1", "find job-1"), p.submit("job-2", "find job-2")
		if !p.exists(r1.Child) || !p.exists(r2.Child) {
			t.Fatal("a delegation by code was held back by MaxSubagents")
		}
		p.offer("m1", "delegate it")
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		if _, ck := p.childOf(); !p.exists(ck.ID) {
			t.Fatal("the call's child waited for delegations by code: MaxSubagents bounds subagent calls only")
		}
	})
}

// A fork's Usage counts only its own work: Turns leaves out the
// model answers it copied from its origin, as Delegated leaves out the
// origin's children. The origin's Usage keeps both.
func TestDelegationForkUsage(t *testing.T) {
	p := newDelegEnv(t, "memory")
	p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))}
	p.parentModel = func(pos, ask int) Response {
		r := parentScript(pos, ask)
		r.Usage = core.Usage{InputTokens: 7, OutputTokens: 3}
		return r
	}
	p.offer("m1", "delegate it")
	p.drive()
	origin, err := p.usage(p.dlg, p.k)
	if err != nil {
		t.Fatal(err)
	}
	if origin.Delegated == (core.Usage{}) || origin.Turns == (core.Usage{}) {
		t.Fatalf("origin usage %+v, want its child's", origin)
	}
	f, err := Fork(ctx, p.store, p.k, p.stat().HeadSeq, ForkSpec{ID: "f1", KeyRef: "key2", Salt: []byte("fork-salt"), Keyring: originRing})
	if err != nil {
		t.Fatal(err)
	}
	fu, err := p.usage(p.dlg, journal.SessionKey{Namespace: f.Namespace, ID: f.ID})
	if err != nil {
		t.Fatal(err)
	}
	if fu != (SessionUsage{}) {
		t.Fatalf("fork usage = %+v, want none: its records up to the fork are the origin's", fu)
	}
}

// createHookStore runs hook once, before the first child session's Create.
type createHookStore struct {
	journal.Store
	hook func()
}

func (s *createHookStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if h.Lineage != nil && s.hook != nil {
		f := s.hook
		s.hook = nil
		f()
	}
	return s.Store.Create(ctx, h)
}

// A Delegate racing an Erase of its parent: the erasure runs after
// Delegate read the parent live and before the child's Create, so Erase
// finds no child; startChild's re-check sees the parent erased and
// deletes the child it created. Delegate fails with journal.ErrErased
// and no child session is left.
func TestDelegateRacesErase(t *testing.T) {
	p := newDelegEnv(t, "memory")
	er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
	hs := &createHookStore{Store: p.store}
	hs.hook = func() {
		if err := errors.Join(Erase(ctx, p.store, p.k, er)); err != nil {
			t.Errorf("erase: %v", err)
		}
	}
	d := p.dlg
	d.Store = hs
	if _, _, err := d.Delegate(ctx, p.k, "job-1", "find order 7", []string{testChildAgent}, false, "", nil); !errors.Is(err, journal.ErrErased) {
		t.Fatalf("delegate racing an erase: %v, want ErrErased", err)
	}
	if n := len(p.sessions()); n != 1 {
		t.Fatalf("%d sessions, want the erased parent alone", n)
	}
}

// offerCountStore counts the rows offered to child sessions and ends the
// call's context at the first one, as a caller that dies there does.
type offerCountStore struct {
	journal.Store
	parent string
	offers int
	cancel context.CancelFunc
}

func (s *offerCountStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	r, err := s.Store.Offer(ctx, k, m)
	if k.ID != s.parent {
		s.offers++
		s.cancel()
	}
	return r, err
}

// A child created while its parent is erased or deleted is never given
// its input, so a caller that dies before it deletes the child leaves no
// content behind an erasure that returned nil, and nothing to run.
func TestChildOfAGoneParentGetsNoInput(t *testing.T) {
	er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
	for _, b := range backends {
		for verb, tc := range map[string]struct {
			do   func(p *delegEnv) error
			want error
		}{
			"erase":  {func(p *delegEnv) error { return errors.Join(Erase(ctx, p.store, p.k, er)) }, journal.ErrErased},
			"delete": {func(p *delegEnv) error { return errors.Join(Delete(ctx, p.store, p.k)) }, journal.ErrNotFound},
		} {
			t.Run(verb+"/"+b, func(t *testing.T) {
				p := newDelegEnv(t, b)
				cctx, cancel := context.WithCancel(ctx)
				defer cancel()
				count := &offerCountStore{Store: p.store, parent: p.k.ID, cancel: cancel}
				d := p.dlg
				d.Store = &createHookStore{Store: count, hook: func() {
					if err := tc.do(p); err != nil {
						t.Errorf("%s: %v", verb, err)
					}
				}}
				if _, _, err := d.Delegate(cctx, p.k, "job-1", "the patient is Jane Doe", []string{testChildAgent}, false, "", nil); !errors.Is(err, tc.want) {
					t.Errorf("delegate = %v, want %v", err, tc.want)
				}
				if count.offers != 0 {
					t.Errorf("%d rows offered to the child of a parent that is gone, want none", count.offers)
				}
			})
		}
	}
}

// appendTo appends recs to session k under a claim of its own.
func (p *delegEnv) appendTo(k journal.SessionKey, recs ...journal.Record) {
	p.t.Helper()
	l, err := p.store.Claim(ctx, k, "w0", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
	if err != nil {
		p.t.Fatal(err)
	}
	if _, _, err := p.store.Append(ctx, k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{Records: recs}); err != nil {
		p.t.Fatal(err)
	}
	if err := p.store.Release(ctx, k, l.Token, time.Time{}); err != nil {
		p.t.Fatal(err)
	}
}

// One child a reader cannot read never wedges its parent: a child erased
// alone is a settled receipt (erased); a child whose header this build
// cannot read, or whose journal holds a newer critical record, is a
// receipt in state unreadable, which holds no slot. Under
// MaxSubagents(1), Delegations, Usage, a Delegate and the parent's wake
// all go on.
func TestDelegationUnreadableChild(t *testing.T) {
	schema := []byte(`{"type":"object"}`)
	newParent := func(t *testing.T, b string) *delegEnv {
		p := newDelegEnv(t, b)
		p.parentTools = []Tool{ChildTool(toolResearch, schema, RunsAgent(testChildAgent), MaxSubagents(1))}
		p.parentModel = parentScript
		return p
	}
	// goesOn checks Delegations holds want for child, Usage reads, and
	// the parent's wake under MaxSubagents(1) starts its call's child.
	goesOn := func(t *testing.T, p *delegEnv, child string, want ChildState) {
		t.Helper()
		rs := p.receipts()
		i := slices.IndexFunc(rs, func(r Receipt) bool { return r.Child == child })
		if i < 0 || rs[i].State != want || !rs[i].Settled() {
			t.Fatalf("receipts = %+v, want %s settled %s", rs, child, want)
		}
		if _, err := p.usage(p.dlg, p.k); err != nil {
			t.Fatalf("usage: %v", err)
		}
		p.offer("m1", "delegate it")
		w := p.workerFor(p.k)
		w.Store = p.dlg.Store
		if err := w.Wake(ctx, p.k); err != nil {
			t.Fatalf("parent wake: %v", err)
		}
		_, ck := p.childOf()
		if !p.exists(ck.ID) {
			t.Fatal("the parent's call did not start its child under MaxSubagents(1)")
		}
	}
	for _, b := range backends {
		t.Run("erased/"+b, func(t *testing.T) {
			p := newParent(t, b)
			r := p.submit("job-1", "find order 7")
			p.settle(r.Child)
			er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}
			if _, _, err := p.store.Erase(ctx, p.childKey(r.Child), er); err != nil {
				t.Fatal(err)
			}
			r2, err := p.delegate(p.dlg, "job-2", "find order 8")
			if err != nil {
				t.Fatalf("delegate beside an erased child: %v", err)
			}
			p.settle(r2.Child)
			goesOn(t, p, r.Child, ChildErased)
		})
		t.Run("too-new/"+b, func(t *testing.T) {
			p := newParent(t, b)
			r := p.submit("job-1", "find order 7")
			p.settle(r.Child)
			p.appendTo(p.childKey(r.Child), journal.Record{ID: "future-1", Kind: "future", V: 1, Flags: journal.FlagCritical})
			goesOn(t, p, r.Child, ChildUnreadable)
		})
	}
	t.Run("unreadable-header", func(t *testing.T) {
		p := newParent(t, "memory")
		ps := &parentListStore{Store: p.store, t: t, unreadable: p.k.ID}
		p.dlg.Store = ps
		goesOn(t, p, "cbroken", ChildUnreadable)
	})
}

// An Async call under MaxSubagents records its receipt at once: the turn
// goes on; only the child's creation waits for a free slot, and the
// parent creates the deferred child on a later wake, once a running
// child settled, as the journals tell. MaxSubagents(1), three Async
// calls: three receipts in the turn, the children created one at a
// time, in order.
func TestChildToolAsyncUnderMaxSubagents(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), Async(), RunsAgent(testChildAgent), MaxSubagents(1))}
			p.parentModel = threeDelegations
			p.offer("m1", "delegate it")
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			s := p.fold()
			kids := map[string]string{}
			for _, ts := range s.Steps {
				cur := ts.Current()
				kids[cur.Call] = cur.Child
				line, _ := json.Marshal(fmt.Sprintf("background task accepted; receipt %s", cur.Child))
				if res, ok := ts.Settled(); !ok || string(res.Payload) != string(line) {
					t.Fatalf("call %s result = %s %v, want its receipt at once", cur.Call, res.Payload, ok)
				}
			}
			if tr := s.Turn(); len(kids) != 3 || !tr.Ended || tr.Reason != "" {
				t.Fatalf("parent turn %+v with %d calls, want ended on three receipts", tr, len(kids))
			}
			created := func(want ...string) {
				t.Helper()
				for _, c := range []string{"r1", "r2", "r3"} {
					if got := p.exists(kids[c]); got != slices.Contains(want, c) {
						t.Fatalf("child of %s exists %v, want only %v", c, got, want)
					}
				}
			}
			created("r1")
			p.settle(kids["r1"])
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			created("r1", "r2")
			p.settle(kids["r2"])
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			created("r1", "r2", "r3")
			p.drive()
			for _, c := range []string{"r1", "r2", "r3"} {
				if w := p.receipt(kids[c]); w.State != ChildDone {
					t.Fatalf("%s = %+v, want done", c, w)
				}
			}
		})
	}
}

// inputLostStore fails the first Offer of a child's input from its
// parent: a Delegate that created its child and died before the input.
type inputLostStore struct {
	journal.Store
	failed bool
}

func (s *inputLostStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if !s.failed && m.Kind == RowMessage && strings.HasPrefix(k.ID, "c") {
		s.failed = true
		return journal.InboxRow{}, errors.New("offer lost")
	}
	return s.Store.Offer(ctx, k, m)
}

// Slots under MaxSubagents never leak: a child created whose input was
// never offered (Delegate failed between the Create and the Send) holds
// no slot, since it runs only once its parent's input exists; a child
// step past its deadline forwards a cancel to its child, as a cancel of
// the parent's turn does, so the child stops and frees its slot.
func TestMaxSubagentsSlots(t *testing.T) {
	t.Run("no-input", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent), MaxSubagents(1))}
		p.parentModel = parentScript
		d := p.dlg
		d.Store = &inputLostStore{Store: p.store}
		if _, _, err := d.Delegate(ctx, p.k, "job-1", "find order 7", []string{testChildAgent}, false, "", nil); err == nil {
			t.Fatal("delegate with its input lost succeeded")
		}
		p.offer("m1", "delegate it")
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		if _, ck := p.childOf(); !p.exists(ck.ID) {
			t.Fatal("the call's child was held back by a child with no input: want a free slot")
		}
	})
	for _, b := range backends {
		t.Run("expired/"+b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			rt := ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent), MaxSubagents(1))
			rt.Timeout = time.Minute
			p.parentTools = []Tool{rt}
			p.parentModel = parentScript
			p.offer("m1", "delegate it")
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			step, ck := p.childOf()
			p.clk.Add(time.Minute)
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			if res, ok := p.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolUnknown {
				t.Fatalf("expired child step = %+v %v, want unknown", res, ok)
			}
			in, err := p.store.Inbox(ctx, ck, 0)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(in, func(r journal.InboxRow) bool { return r.Kind == RowCancel }) {
				t.Fatalf("child inbox %+v, want the parent's cancel forwarded at expiry", in)
			}
			p.settle(ck.ID)
			if r := p.receipt(ck.ID); r.State != ChildCanceled || !r.Settled() {
				t.Fatalf("expired child = %+v, want canceled: settled, its slot free", r)
			}
		})
	}
}

// readCountStore counts the Reads of each session's journal.
type readCountStore struct {
	journal.Store
	mu    sync.Mutex
	reads map[string]int
}

func (s *readCountStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	s.mu.Lock()
	if s.reads == nil {
		s.reads = map[string]int{}
	}
	s.reads[k.ID]++
	s.mu.Unlock()
	return s.Store.Read(ctx, k, after, limit)
}

func (s *readCountStore) count(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads[id]
}

// Erase finds a session's children by List's Parent filter
// alone, never reading the parent's journal for its child intents; and
// a parent's wake under MaxSubagents judges its running children from its
// own state and treats a settled child as final, reading only the
// journals of children that may still run: a child whose answer the
// parent's journal holds is never read again.
func TestDelegationReadsOnlyUnsettled(t *testing.T) {
	t.Run("erase", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))}
		p.parentModel = parentScript
		p.offer("m1", "delegate it")
		r := p.submit("job-1", "find order 7")
		p.drive()
		_, ck := p.childOf()
		rc := &readCountStore{Store: p.store}
		er := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}
		if err := errors.Join(Erase(ctx, rc, p.k, er)); err != nil {
			t.Fatal(err)
		}
		if n := rc.count(p.k.ID); n != 0 {
			t.Fatalf("Erase read the parent's journal %d times, want none", n)
		}
		for _, id := range []string{ck.ID, r.Child} {
			if st, err := p.store.Stat(ctx, p.childKey(id)); err != nil || st.Status != journal.StatusErased {
				t.Fatalf("child %s = %+v %v, want erased", id, st, err)
			}
		}
	})
	t.Run("wake", func(t *testing.T) {
		p := newDelegEnv(t, "memory")
		p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent), MaxSubagents(1))}
		p.parentModel = threeDelegations
		p.offer("m1", "delegate it")
		if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		kids := map[string]string{}
		for _, ts := range p.fold().Steps {
			kids[ts.Current().Call] = ts.Current().Child
		}
		p.settle(kids["r1"])
		rc := &readCountStore{Store: p.store}
		w := p.workerFor(p.k)
		w.Store = rc
		if err := w.Wake(ctx, p.k); err != nil {
			t.Fatal(err)
		}
		if !p.exists(kids["r2"]) || p.exists(kids["r3"]) {
			t.Fatal("want r2's child started and r3's waiting")
		}
		if n := rc.count(kids["r1"]); n != 0 {
			t.Fatalf("the wake read settled child r1's journal %d times, want none", n)
		}
		if n := rc.count(kids["r2"]); n > 1 {
			t.Fatalf("the wake read running child r2's journal %d times, want at most once per append", n)
		}
	})
}

// A call waiting for a MaxSubagents slot whose tool the serving worker no
// longer has (the definition dropped it between wakes) settles with the
// missing-tool reason and its child is never created: a sync call reads
// it as its `denied` result; an Async call, settled by its receipt, keeps
// it as its child's answer, so it is never planned again. The wake does
// not fail, and the parent's turn ends. So does one a grant let run, whose
// tool permits no standing approval any more.
func TestQueuedCallWhoseToolIsGone(t *testing.T) {
	for i := range 4 {
		async, granted := i%2 == 1, i > 1
		t.Run(fmt.Sprintf("async=%v/granted=%v", async, granted), func(t *testing.T) {
			p := newDelegEnv(t, "memory")
			opts := []ChildOption{RunsAgent(testChildAgent), MaxSubagents(1)}
			if async {
				opts = append(opts, Async())
			}
			p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), opts...)}
			if granted {
				p.parentTools[0].Approval, p.parentTools[0].Always = true, true
				p.grant("g1", Grant{Tool: toolResearch})
			}
			p.parentModel = threeDelegations
			p.offer("m1", "delegate it")
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			kids := map[string]string{}
			for _, ts := range p.fold().Steps {
				kids[ts.Current().Call] = ts.Current().Child
			}
			if !p.exists(kids["r1"]) || p.exists(kids["r2"]) {
				t.Fatal("want r1's child created and r2's waiting")
			}
			gone := `tool "research" is no longer available; the call was not run`
			if p.parentTools = p.parentTools[:0]; granted {
				p.parentTools = p.parentTools[:1]
				p.parentTools[0].Always = false
				gone = `tool "research" no longer takes a standing approval; the call was not run`
			}
			for range 3 {
				if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
					t.Fatalf("wake without the tool = %v", err)
				}
			}
			s := p.fold()
			for _, c := range []string{"r2", "r3"} {
				if p.exists(kids[c]) {
					t.Fatalf("%s's child was created", c)
				}
				var ts *ToolStep
				for _, x := range s.Steps {
					if x.Current().Call == c {
						ts = x
					}
				}
				res, _ := ts.Settled()
				switch {
				case async && !ts.ChildAnswered:
					t.Fatalf("%s = %+v, want its tool-gone answer kept on it", c, ts)
				case !async && (res.Status != journal.ToolDenied || !strings.Contains(string(res.Payload), strings.ReplaceAll(gone, `"`, `\"`))):
					t.Fatalf("%s result = %s %s, want denied: %s", c, res.Status, res.Payload, gone)
				}
				if r := p.receipt(kids[c]); r.State != ChildFailed || !strings.Contains(r.Stop, gone) {
					t.Fatalf("%s's delegation = %+v, want failed: %s", c, r, gone)
				}
			}
		})
	}
}
