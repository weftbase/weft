package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// toolResearch is the child tool of the child-session tests: a call runs
// as a child session (Tool.Child).
const toolResearch = "research"

// researchArgs are the parent's call arguments, the child's input text.
const researchArgs = `{"task":"find order 7"}`

// parentScript delegates once, then answers.
func parentScript(pos, _ int) Response {
	if pos > 0 {
		return Say("done")
	}
	return CallTools(Call{ID: "r1", Name: toolResearch, Args: json.RawMessage(researchArgs)})
}

// childScript looks up once, then answers: the child's answer.
func childScript(pos, _ int) Response {
	if pos > 0 {
		return Say("child found")
	}
	return CallTools(Call{ID: "c1", Name: ToolLookup, Args: json.RawMessage(`{"q":"order 7"}`)})
}

// The model-visible error payloads of a child call to research (ADR
// 0014 rule 5: pinned).
const (
	goldenCanceled = `{"error":"SUBAGENT_CANCELED: agent \"research\" was canceled before it finished"}`
)

// researchTool is the parent's child tool, its children running
// testChildAgent.
func researchTool() Tool {
	return ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))
}

// childEnv runs a parent session (e.k) and its child sessions on one
// store: the parent's worker delegates with research, a child's worker
// looks up and answers.
type childEnv struct {
	*env
	// childTools are the tools a child session's worker holds; nil: lookup.
	childTools []Tool
	// childModel answers a child session; nil: childScript.
	childModel func(pos, ask int) Response
	// approval makes the parent's research tool need approval.
	approval bool
	// parentModel answers the parent session; nil: parentScript.
	parentModel func(pos, ask int) Response
	// childResponder, when set, answers a child session in place of
	// childModel.
	childResponder Model
	// childTimeout is the parent's research tool's Timeout; 0: none.
	childTimeout time.Duration
	// childInput, when set, is the parent's research tool's ChildInput.
	childInput func(json.RawMessage) string
}

func newChildEnv(t *testing.T, backend string) *childEnv {
	return &childEnv{env: newEnvOn(t, backend)}
}

// workerFor is the worker a host resolves for session k: the parent's or
// a child's configuration.
func (c *childEnv) workerFor(k journal.SessionKey, hook func(Boundary) bool) Worker {
	if k == c.k {
		rt := researchTool()
		if c.childInput != nil {
			rt = ChildTool(toolResearch, rt.Schema, RunsAgent(testChildAgent), ChildInput(c.childInput))
		}
		rt.Approval, rt.Always = c.approval, c.approval
		rt.Timeout = c.childTimeout
		w := c.worker([]Tool{rt}, hook)
		script := c.parentModel
		if script == nil {
			script = parentScript
		}
		w.Model = ScriptedModel{World: c.world, Script: script, Deterministic: true}
		return w
	}
	tools, script := c.childTools, c.childModel
	if tools == nil {
		tools = []Tool{c.world.SafeTool(ToolLookup)}
	}
	if script == nil {
		script = childScript
	}
	w := c.worker(tools, hook)
	w.Model = ScriptedModel{World: c.world, Script: script, Deterministic: true}
	if c.childResponder != nil {
		w.Model = c.childResponder
	}
	return w
}

// due is the sessions the store's wake index names now.
func (c *childEnv) due() []journal.SessionKey {
	c.t.Helper()
	ks, err := c.store.Wakes().Due(ctx, c.clk.Now())
	if err != nil {
		c.t.Fatal(err)
	}
	return ks
}

// drive wakes every due session, with the worker its host resolves, until
// none is due: the way a host fed by Wakes().Due runs both sessions.
func (c *childEnv) drive() {
	c.t.Helper()
	for n := 0; ; n++ {
		ks := c.due()
		if len(ks) == 0 {
			return
		}
		if n > 40 {
			c.t.Fatalf("still due after 40 rounds: %v", ks)
		}
		for _, k := range ks {
			if err := c.workerFor(k, nil).Wake(ctx, k); err != nil {
				c.t.Fatalf("wake %s: %v", k.ID, err)
			}
		}
	}
}

// childOf is the child session the parent's research step names.
func (c *childEnv) childOf() (step string, k journal.SessionKey) {
	c.t.Helper()
	for id, ts := range c.fold().Steps {
		if cur := ts.Current(); cur.Name == toolResearch {
			return id, journal.SessionKey{Namespace: c.k.Namespace, ID: cur.Child}
		}
	}
	c.t.Fatal("the parent has no research step")
	return "", journal.SessionKey{}
}

func (c *childEnv) readOf(k journal.SessionKey) []journal.StoredRecord {
	c.t.Helper()
	rs, err := c.store.Read(ctx, k, 0, 0)
	if err != nil {
		c.t.Fatal(err)
	}
	return rs
}

func (c *childEnv) foldOf(k journal.SessionKey) State {
	c.t.Helper()
	s, err := Fold(k.ID, c.readOf(k))
	if err != nil {
		c.t.Fatal(err)
	}
	return s
}

// sessions is every session in the parent's namespace.
func (c *childEnv) sessions() []journal.ListEntry {
	c.t.Helper()
	es, err := c.store.List(ctx, journal.ListQuery{Namespace: c.k.Namespace})
	if err != nil {
		c.t.Fatal(err)
	}
	return es
}

// A child call (J12): the parent records a `child` intent naming a
// child session id minted from its step, then creates that session with
// its lineage in the header and offers it the call's arguments; the child
// runs as its own session, woken by Due, and offers its answer to the
// parent's inbox under its own id, the holder the intent names; the
// parent records it as the step's `child` result and the model reads it.
func TestChildSession(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			step, ck := c.childOf()
			want, err := ChildSessionID(salt, c.k.ID, step)
			if err != nil {
				t.Fatal(err)
			}
			if ck.ID != want {
				t.Fatalf("child session %q, want the id minted from the step %q", ck.ID, want)
			}
			var intent *journal.StoredRecord
			for _, r := range c.read() {
				if r.Step == step && r.Phase == journal.PhaseIntent {
					intent = &r
				}
			}
			var h journal.ChildIntentHead
			if intent == nil || intent.Kind != journal.KindChild || intent.Flags&journal.FlagCritical == 0 || json.Unmarshal(intent.Head, &h) != nil || h.ChildSession != want || h.Key == "" {
				t.Fatalf("intent = %+v, want a critical child intent naming %s with a key", intent, want)
			}
			es := c.sessions()
			var hdr *journal.Header
			for _, e := range es {
				if e.Key == ck {
					hdr = e.Header
				}
			}
			wantLineage := journal.Lineage{ParentSession: c.k.ID, ParentStep: step, RootSession: c.k.ID}
			if hdr == nil || hdr.Lineage == nil || *hdr.Lineage != wantLineage || hdr.KeyRef != ChildKeyRef("key1", ck.ID) {
				t.Fatalf("child header = %+v, want lineage %+v and a key_ref of its own", hdr, wantLineage)
			}
			in, err := c.store.Inbox(ctx, ck, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(in) != 1 || in[0].Kind != RowMessage || in[0].From != ReservedSenderPrefix+c.k.ID || !strings.Contains(string(in[0].Payload), `find order 7`) {
				t.Fatalf("child inbox = %+v, want the call's arguments as one message from the parent", in)
			}
			if ks := c.due(); len(ks) != 1 || ks[0] != ck {
				t.Fatalf("due = %v, want only the child (the parent waits for its answer)", ks)
			}
			if st, at := c.stat(), intent.At.Add(DefaultChildTimeout); !st.WakeAt.Equal(at) || st.Holder != "" {
				t.Fatalf("parent stat = %+v, want released with its wake at the child deadline %v", st, at)
			}

			c.drive()

			s := c.fold()
			res, ok := s.Steps[step].Settled()
			if !ok || res.Status != journal.ToolOK || string(res.Payload) != `"child found"` {
				t.Fatalf("child step result = %+v %v, want ok \"child found\"", res, ok)
			}
			var kinds []string
			for _, r := range c.read() {
				if r.Step == step {
					kinds = append(kinds, r.Kind+"/"+r.Phase)
				}
			}
			if strings.Join(kinds, " ") != "child/intent child/result" {
				t.Fatalf("parent records of the step = %v, want a child intent and a child result", kinds)
			}
			if tr := s.Turn(); !tr.Ended || tr.Reason != "" || len(tr.Models) != 2 {
				t.Fatalf("parent turn = %+v, want ended on the model's answer", tr)
			}
			msgs := Transcript(s)
			tool := msgs[2].Content[0].(core.ToolResultPart)
			if tool.IsError || tool.Content != "child found" || tool.Name != toolResearch {
				t.Fatalf("the model read %+v, want the child's answer", tool)
			}
			cs := c.foldOf(ck)
			if len(cs.Turns) != 1 || !cs.Turns[0].Ended {
				t.Fatalf("child turns = %+v, want one ended turn", cs.Turns)
			}
			if n := len(c.sessions()); n != 2 {
				t.Fatalf("%d sessions, want the parent and one child", n)
			}
		})
	}
}

func (c *childEnv) mustStep() string {
	step, _ := c.childOf()
	return step
}

// Recovery: a parent killed after its child intent committed and before
// the child exists is due again once its lease lapses (the intent's
// append carried a wake), and the next wake creates the child under the
// id the intent stored. A parent killed after it created the child and
// offered its input re-finds it by id: no second session, no second
// input.
func TestChildRecovery(t *testing.T) {
	for _, kill := range []string{BAppendAfter, BChildBefore, BChildAfter, BReleaseBefore} {
		t.Run(kill, func(t *testing.T) {
			c := newChildEnv(t, "sqlite")
			c.offer("m1", "delegate it")
			killed := false
			hook := func(b Boundary) bool {
				// At append.after, the turn start's and the model result's
				// appends pass first: kill at the intents' (record 3).
				if killed || b.Kind != kill || kill == BAppendAfter && len(c.read()) < 3 {
					return false
				}
				killed = true
				return true
			}
			if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, ErrKilled) {
				t.Fatalf("wake = %v, want killed at %s", err, kill)
			}
			if st := c.stat(); st.WakeAt.IsZero() {
				t.Fatalf("parent killed at %s has no wake: %+v", kill, st)
			}
			c.clk.Add(ttl + 1)
			c.drive()
			step, ck := c.childOf()
			if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolOK {
				t.Fatalf("child step = %+v %v, want ok", res, ok)
			}
			if n := len(c.sessions()); n != 2 {
				t.Fatalf("%d sessions, want the parent and one child", n)
			}
			cs := c.foldOf(ck)
			if len(cs.Turns) != 1 || !cs.Turns[0].Ended {
				t.Fatalf("child turns = %+v, want one: its input offered once", cs.Turns)
			}
		})
	}
}

// A child killed after its turn end committed and before it offered its
// answer is due again (the end's append carried a wake while the answer
// was owed), and its next wake offers the answer from its records.
func TestChildAnswerAfterEnd(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.offer("m1", "delegate it")
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	_, ck := c.childOf()
	ends := 0
	hook := func(b Boundary) bool {
		if b.Kind != BAppendAfter {
			return false
		}
		s := c.foldOf(ck)
		if t := s.Turn(); t != nil && t.Ended {
			ends++
			return ends == 1
		}
		return false
	}
	if err := c.workerFor(ck, hook).Wake(ctx, ck); !errors.Is(err, ErrKilled) {
		t.Fatalf("child wake = %v, want killed after its end", err)
	}
	if in, _ := c.store.Inbox(ctx, c.k, 0); len(in) != 0 {
		t.Fatalf("parent inbox = %+v, want no answer yet", in)
	}
	c.clk.Add(ttl + 1)
	c.drive()
	if res, ok := c.fold().Steps[c.mustStep()].Settled(); !ok || res.Status != journal.ToolOK || string(res.Payload) != `"child found"` {
		t.Fatalf("child step = %+v %v, want the child's answer", res, ok)
	}
}

// A child whose turn is canceled answers its parent with an `error`
// saying so; an answer from anyone but the child is evidence.
func TestChildCanceledAndForeignAnswer(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.offer("m1", "delegate it")
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	step, ck := c.childOf()
	if _, err := (Inbox{Store: c.store}).Answer(ctx, c.k, Verified("intruder"), step, 1, journal.ToolOK, []byte(`"forged"`)); err != nil {
		t.Fatal(err)
	}
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.fold().Steps[step].Settled(); ok {
		t.Fatal("an answer from another sender settled the child step")
	}
	in, err := c.store.Inbox(ctx, ck, 0)
	if err != nil || len(in) != 1 {
		t.Fatalf("child inbox = %+v, %v", in, err)
	}
	var mh struct {
		TurnID string `json:"turn_id"`
	}
	if err := json.Unmarshal(in[0].Head, &mh); err != nil {
		t.Fatal(err)
	}
	if _, err := (Inbox{Store: c.store}).Cancel(ctx, ck, user, "x1", mh.TurnID); err != nil {
		t.Fatal(err)
	}
	c.drive()
	res, ok := c.fold().Steps[step].Settled()
	if !ok || res.Status != journal.ToolError || string(res.Payload) != goldenCanceled {
		t.Fatalf("child step = %+v %s %v, want the SUBAGENT_CANCELED line", res, res.Payload, ok)
	}
}

// The fold holds a child step to its kind: a `child` result answers a
// child intent, a `tool` result never does, and a child step has one
// intent (recovery re-finds the child, it never starts another).
func TestChildFold(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.offer("m1", "delegate it")
	c.drive()
	rs := c.read()
	var intent, result journal.StoredRecord
	n := 0
	for i, r := range rs {
		switch {
		case r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent:
			intent, n = r, i
		case r.Kind == journal.KindChild && r.Phase == journal.PhaseResult:
			result = r
		}
	}
	asTool := result
	asTool.Kind = journal.KindTool
	again := intent
	again.Seq++
	for name, recs := range map[string][]journal.StoredRecord{
		"tool result for a child intent": append(append([]journal.StoredRecord{}, rs[:n+1]...), asTool),
		"second child intent":            append(append([]journal.StoredRecord{}, rs[:n+1]...), again),
	} {
		if _, err := Fold("s1", recs); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: fold = %v, want ErrDamaged", name, err)
		}
	}
}

// A child call allowed by a session grant names it in the child intent's
// authz: the fold counts the use (J15), and Audit lists it.
func TestChildGrantUse(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.approval = true
	c.grant("g1", Grant{Tool: toolResearch, MaxUses: 1})
	c.offer("m1", "delegate it")
	c.drive()
	s := c.fold()
	g := grantOf(t, s)
	step := c.mustStep()
	ts := s.Steps[step]
	if g.Uses != 1 || len(ts.Intents) != 1 || len(ts.Intents[0].Head.Authz) == 0 {
		t.Fatalf("grant uses %d, child intent %+v, want one use named in its authz", g.Uses, ts.Intents)
	}
	if res, ok := ts.Settled(); !ok || res.Status != journal.ToolOK {
		t.Fatalf("child step = %+v %v, want ok", res, ok)
	}
	es, err := Audit(c.k.ID, 0, c.read())
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range es {
		found = found || e.Kind == journal.KindChild && e.Grant == g.ID && e.Step == step
	}
	if !found {
		t.Fatalf("audit %+v, want the grant use of the child call", es)
	}
}

// A child session inherits its parent's flags, which only
// tighten: a parent that requires signed decisions has a child that
// requires them too, in the header, not in ext.
func TestChildInheritsFlags(t *testing.T) {
	c := newChildEnv(t, "memory")
	if err := c.store.Delete(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	if _, err := c.store.Create(ctx, RequireSigned(journal.Header{Format: journal.Format, ID: c.k.ID, Namespace: c.k.Namespace, KeyRef: "key1", IDScheme: journal.IDSchemeI1})); err != nil {
		t.Fatal(err)
	}
	c.offer("m1", "delegate it")
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	_, ck := c.childOf()
	var hdr *journal.Header
	for _, e := range c.sessions() {
		if e.Key == ck {
			hdr = e.Header
		}
	}
	if hdr == nil || !RequiresSigned(*hdr) || HeaderAgent(*hdr) != testChildAgent {
		t.Fatalf("child header = %+v, want the parent's require_signed flag", hdr)
	}
}

// J16: the child calls that would leave more than
// MaxOpenChildren child sessions with no result are settled `error`
// naming the cap, which the model sees; no session is created for them
// and the append never fails. At the cap every call goes through.
func TestChildOpenCap(t *testing.T) {
	for _, n := range []int{journal.MaxOpenChildren, journal.MaxOpenChildren + 1} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			c := newChildEnv(t, "memory")
			c.parentModel = manyCalls(toolResearch, n)
			c.offer("m1", "delegate everything")
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			if got := len(c.sessions()) - 1; got != journal.MaxOpenChildren {
				t.Fatalf("%d child sessions, want %d", got, journal.MaxOpenChildren)
			}
			capped(t, c.fold(), journal.MaxOpenChildren, journal.CapOpenChildren)
		})
	}
}

// A parent killed after its child intent committed and before the
// child exists, then canceled, ends the child step `canceled`: the
// wake asks the store for the child and finds none, so nothing ran.
func TestChildCancelBeforeCreate(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			hook := func(b Boundary) bool { return b.Kind == BChildBefore }
			if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, ErrKilled) {
				t.Fatalf("wake = %v, want killed before the child", err)
			}
			if _, err := (Inbox{Store: c.store}).Cancel(ctx, c.k, user, "x1", turnOf("m1")); err != nil {
				t.Fatal(err)
			}
			c.clk.Add(ttl + 1)
			c.drive()
			step, _ := c.childOf()
			if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolCanceled {
				t.Fatalf("child step = %+v %v, want canceled (no child was created)", res, ok)
			}
			if n := len(c.sessions()); n != 1 {
				t.Fatalf("%d sessions, want the parent only", n)
			}
		})
	}
}

// A child answers under a reserved sender kind no host-verified
// id can take. Verified refuses the reserved prefix on every Inbox call
// (ErrReservedSender), and an answer from a verified sender named by the
// child's session id, which is not secret, is evidence: only the child's
// own reserved sender settles the step.
func TestChildReservedSender(t *testing.T) {
	c := newChildEnv(t, "memory")
	in := Inbox{Store: c.store}
	forged := Verified(ReservedSenderPrefix + "c0123")
	_, _, sendErr := in.Send(ctx, c.k, forged, "k1", core.User("hi"))
	_, ansErr := in.Answer(ctx, c.k, forged, "m1 c1", 1, journal.ToolOK, []byte(`"x"`))
	_, cancelErr := in.Cancel(ctx, c.k, forged, "k1", "t:x")
	for _, err := range []error{sendErr, ansErr, cancelErr} {
		if !errors.Is(err, ErrReservedSender) || !errors.Is(err, ErrInboxInput) {
			t.Fatalf("an Inbox call from a reserved id = %v, want ErrReservedSender", err)
		}
	}
	c.offer("m1", "delegate it")
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	step, ck := c.childOf()
	if _, err := in.Answer(ctx, c.k, Verified(ck.ID), step, 1, journal.ToolOK, []byte(`"forged"`)); err != nil {
		t.Fatal(err)
	}
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	if res, ok := c.fold().Steps[step].Settled(); ok {
		t.Fatalf("an answer from a verified sender named by the child id settled the step: %+v", res)
	}
	c.drive()
	if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolOK || string(res.Payload) != `"child found"` {
		t.Fatalf("child step = %+v %v, want the child's own answer", res, ok)
	}
}

// echoModel answers every ask with "echo: " and the turn's input text.
type echoModel struct{}

func (echoModel) Respond(_ context.Context, req Request) (Response, error) {
	text := ""
	for _, m := range req.Transcript {
		if m.Role == core.RoleUser {
			text = m.Text()
		}
	}
	return Say("echo: " + text), nil
}

// The child answers from the turn its parent started, whose id is
// the digest of the parent's own Send, never from another sender's turn:
// a message another sender offered the child first does not become the
// parent step's result.
func TestChildAnswersParentTurn(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.childResponder = echoModel{}
	c.offer("m1", "delegate it")
	hook := func(b Boundary) bool { return b.Kind == BChildBefore }
	if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("wake = %v, want killed before the child", err)
	}
	step, ck := c.childOf()
	h := journal.Header{Format: journal.Format, ID: ck.ID, Namespace: ck.Namespace, KeyRef: ChildKeyRef("key1", ck.ID), IDScheme: journal.IDSchemeI1,
		Lineage: &journal.Lineage{ParentSession: c.k.ID, ParentStep: step, RootSession: c.k.ID}}
	if _, err := c.store.Create(ctx, h); err != nil {
		t.Fatal(err)
	}
	if _, _, err := (Inbox{Store: c.store}).Send(ctx, ck, user, "h1", core.User("hijack")); err != nil {
		t.Fatal(err)
	}
	c.clk.Add(ttl + 1)
	c.drive()
	want, err := json.Marshal("echo: " + researchArgs)
	if err != nil {
		t.Fatal(err)
	}
	if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolOK || string(res.Payload) != string(want) {
		t.Fatalf("child step = %+v %s %v, want the answer to the parent's own input %s", res, res.Payload, ok, want)
	}
}

// A parent's cancel stops its child. The cancel settles the child
// step `unknown` and forwards a cancel of the parent's turn in the child,
// as the parent's reserved-kind sender, before its append: the child
// dispatches nothing more, and its answer (its canceled error) replaces
// the `unknown`.
func TestChildCancelForwarded(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			step, ck := c.childOf()
			if _, err := (Inbox{Store: c.store}).Cancel(ctx, c.k, user, "x1", turnOf("m1")); err != nil {
				t.Fatal(err)
			}
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolUnknown {
				t.Fatalf("child step after the cancel = %+v %v, want unknown while the child may run", res, ok)
			}
			c.drive()
			if n := sum(c.world.Snapshot().Safe); n != 0 {
				t.Fatalf("the child ran %d calls after its parent's cancel", n)
			}
			cs := c.foldOf(ck)
			if tr := cs.Turn(); tr == nil || !tr.Ended || tr.Reason != EndCanceled {
				t.Fatalf("child turn = %+v, want ended canceled", tr)
			}
			res, ok := c.fold().Steps[step].Settled()
			if !ok || res.Status != journal.ToolError || string(res.Payload) != goldenCanceled {
				t.Fatalf("child step = %+v %s %v, want the child's canceled error replacing unknown", res, res.Payload, ok)
			}
		})
	}
}

// A child step carries a deadline (the child tool's Timeout here,
// under DefaultChildTimeout): the parent is due at it, and a child that
// has not answered by then leaves the step `unknown`, so the parent's
// turn moves on, and is sent a cancel; the child's answer, when
// it comes (here its canceled turn's error), replaces it.
func TestChildDeadline(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.childTimeout = time.Minute
			c.offer("m1", "delegate it")
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			step, ck := c.childOf()
			in := c.fold().Steps[step].Intents[0]
			var h journal.ChildIntentHead
			for _, r := range c.read() {
				if r.Step == step && r.Phase == journal.PhaseIntent {
					if err := json.Unmarshal(r.Head, &h); err != nil {
						t.Fatal(err)
					}
				}
			}
			if h.DeadlineMs != time.Minute.Milliseconds() {
				t.Fatalf("child intent deadline_ms %d, want the tool's timeout", h.DeadlineMs)
			}
			if st := c.stat(); !st.WakeAt.Equal(in.At.Add(time.Minute)) {
				t.Fatalf("parent wake %v, want the child deadline %v", st.WakeAt, in.At.Add(time.Minute))
			}
			c.clk.Add(time.Minute)
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			s := c.fold()
			if res, ok := s.Steps[step].Settled(); !ok || res.Status != journal.ToolUnknown {
				t.Fatalf("child step past its deadline = %+v %v, want unknown", res, ok)
			}
			if tr := s.Turn(); !tr.Ended {
				t.Fatalf("parent turn %+v, want it moved on and ended", tr)
			}
			c.drive()
			if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolError || string(res.Payload) != goldenCanceled {
				t.Fatalf("child step = %+v %s %v, want the child's canceled answer replacing unknown", res, res.Payload, ok)
			}
			if cs := c.foldOf(ck); len(cs.Turns) != 1 || cs.Turns[0].Reason != EndCanceled {
				t.Fatalf("child turns %d", len(cs.Turns))
			}
		})
	}
}

// A child step whose deadline passed before any wake created its
// child ends `error`, not `unknown`: nothing ran, and no child is created
// after it.
func TestChildDeadlineBeforeCreate(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.childTimeout = time.Minute
	c.offer("m1", "delegate it")
	hook := func(b Boundary) bool { return b.Kind == BChildBefore }
	if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("wake = %v, want killed before the child", err)
	}
	c.clk.Add(time.Minute)
	c.drive()
	step, _ := c.childOf()
	if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolError || !strings.Contains(string(res.Payload), "not started") {
		t.Fatalf("child step = %+v %s %v, want an error: the child never started", res, res.Payload, ok)
	}
	if n := len(c.sessions()); n != 1 {
		t.Fatalf("%d sessions, want the parent only", n)
	}
}

// A child session has a key_ref of its own (ChildKeyRef, minted at
// its creation; its salt derives from the parent's, so destroying the
// parent's key material destroys the child's), and Erase erases a session
// with its child sessions: both stores.
func TestChildErasure(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			c.drive()
			step, ck := c.childOf()
			var hdr *journal.Header
			for _, e := range c.sessions() {
				if e.Key == ck {
					hdr = e.Header
				}
			}
			if hdr == nil || hdr.KeyRef == "key1" || hdr.KeyRef != ChildKeyRef("key1", ck.ID) {
				t.Fatalf("child header = %+v, want a key_ref of its own", hdr)
			}
			if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolOK {
				t.Fatalf("child step = %+v %v, want ok (the child's salt resolved)", res, ok)
			}
			r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
			for i := range 2 { // a repeat erases nothing more and is no error
				if err := errors.Join(Erase(ctx, c.store, c.k, r)); err != nil {
					t.Fatalf("erase %d: %v", i+1, err)
				}
			}
			for _, k := range []journal.SessionKey{c.k, ck} {
				st, err := c.store.Stat(ctx, k)
				if err != nil || st.Status != journal.StatusErased {
					t.Fatalf("stat %s = %+v %v, want erased", k.ID, st, err)
				}
			}
		})
	}
}

// An erasure that runs while a parent wake is about to create a
// child finds no child to erase; the wake then deletes the child it
// creates, so no child outlives its erased parent.
func TestChildErasedWhileCreating(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
			hook := func(bd Boundary) bool {
				if bd.Kind == BChildBefore {
					if err := errors.Join(Erase(ctx, c.store, c.k, r)); err != nil {
						t.Error(err)
					}
				}
				return false
			}
			if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, journal.ErrErased) {
				t.Fatalf("wake = %v, want ErrErased", err)
			}
			if n := len(c.sessions()); n != 1 {
				t.Fatalf("%d sessions, want the erased parent only", n)
			}
		})
	}
}

// A Delete that runs while a parent wake is about to create a
// child finds no child to delete; the wake then deletes the child it
// creates, so no child outlives its deleted parent. A Delete after the
// child exists deletes it with the parent.
func TestChildDeleted(t *testing.T) {
	for _, b := range backends {
		t.Run(b+"/while_creating", func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			hook := func(bd Boundary) bool {
				if bd.Kind == BChildBefore {
					if err := errors.Join(Delete(ctx, c.store, c.k)); err != nil {
						t.Error(err)
					}
				}
				return false
			}
			if err := c.workerFor(c.k, hook).Wake(ctx, c.k); err == nil {
				t.Fatal("wake of a deleted parent succeeded")
			}
			if n := len(c.sessions()); n != 0 {
				t.Fatalf("%d sessions, want none", n)
			}
		})
		t.Run(b+"/after", func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			c.drive()
			if _, ck := c.childOf(); ck.ID == "" {
				t.Fatal("no child")
			}
			for i := range 2 { // a repeat deletes nothing more and is no error
				if err := errors.Join(Delete(ctx, c.store, c.k)); err != nil {
					t.Fatalf("delete %d: %v", i+1, err)
				}
			}
			if n := len(c.sessions()); n != 0 {
				t.Fatalf("%d sessions, want none", n)
			}
		})
	}
}

// A redeploy while a child step waits for its child's answer
// adopts the turn without settling the step: the child intent froze no
// class or schema, so the narrow check does not apply to it; the
// child's answer lands as the step's result.
func TestChildRedeployKeepsWait(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.offer("m1", "delegate it")
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	step, _ := c.childOf()
	w := c.workerFor(c.k, nil)
	w.Build = "b2"
	if err := w.Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	if res, ok := c.fold().Steps[step].Settled(); ok {
		t.Fatalf("child step settled %s %s at the redeploy, want still waiting for the child", res.Status, res.Payload)
	}
	c.drive()
	if res, ok := c.fold().Steps[step].Settled(); !ok || res.Status != journal.ToolOK || string(res.Payload) != `"child found"` {
		t.Fatalf("child step = %+v %v, want the child's answer", res, ok)
	}
}

// failingModel looks up once, then fails as a core run does
// (corebridge.Model): a *core.RunError naming the run's own step 0.
type failingModel struct{}

func (failingModel) Respond(_ context.Context, req Request) (Response, error) {
	for _, m := range req.Transcript {
		if m.Role == core.RoleTool {
			return Response{}, &core.RunError{Err: errors.New("model stream: connection reset")}
		}
	}
	return CallTools(Call{ID: "c1", Name: ToolLookup, Args: json.RawMessage(`{"q":"order 7"}`)}), nil
}

// shown is what a model reads as the result of call in session state s.
func shown(t *testing.T, s State, call string) string {
	t.Helper()
	for _, m := range Transcript(s) {
		for _, p := range m.Content {
			if tp, ok := p.(core.ToolResultPart); ok && tp.CallID == call {
				return tp.Content
			}
		}
	}
	t.Fatalf("no result for call %s", call)
	return ""
}

// ADR 0014 rule 5: every text a model reads from the child path,
// byte for byte. A failed child reads as core.Subagent renders one
// (core.SubagentFailed: the delegating tool's name, the child's step and
// the cause, not the core run's own step 0 prefix); a canceled child
// reads SUBAGENT_CANCELED.
func TestChildModelVisibleTexts(t *testing.T) {
	const minute = "1m0s"
	t.Run("failed", func(t *testing.T) {
		c := newChildEnv(t, "memory")
		c.childResponder = failingModel{}
		c.offer("m1", "delegate it")
		c.drive()
		want := core.SubagentFailed(toolResearch, &core.RunError{Step: 1, Err: errors.New("model stream: connection reset")}).Error()
		if want != `SUBAGENT_FAILED: agent "research" failed at step 1: model stream: connection reset` {
			t.Fatalf("core's text moved: %q", want)
		}
		if got := shown(t, c.fold(), "r1"); got != want {
			t.Errorf("parent read %q, want %q", got, want)
		}
		_, ck := c.childOf()
		if got := c.foldOf(ck).Turns[0].EndPayload; string(got) != `{"error":"model stream: connection reset"}` {
			t.Errorf("child turn end = %s, want the run's cause without core's step prefix", got)
		}
	})
	t.Run("canceled", func(t *testing.T) {
		c := newChildEnv(t, "memory")
		c.offer("m1", "delegate it")
		if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
			t.Fatal(err)
		}
		if _, err := (Inbox{Store: c.store}).Cancel(ctx, c.k, user, "x1", turnOf("m1")); err != nil {
			t.Fatal(err)
		}
		if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
			t.Fatal(err)
		}
		c.drive()
		if got, want := shown(t, c.fold(), "r1"), `SUBAGENT_CANCELED: agent "research" was canceled before it finished`; got != want {
			t.Errorf("parent read %q, want %q", got, want)
		}
	})
	t.Run("input", func(t *testing.T) {
		for _, x := range []struct {
			name  string
			input func(json.RawMessage) string
			want  string
		}{
			{"arguments as text", nil, "echo: " + researchArgs},
			{"ChildInput", func(args json.RawMessage) string { return "task <" + string(args) + ">" }, "echo: task <" + researchArgs + ">"},
		} {
			c := newChildEnv(t, "memory")
			c.childResponder = echoModel{}
			c.childInput = x.input
			c.offer("m1", "delegate it")
			c.drive()
			if got := shown(t, c.fold(), "r1"); got != x.want {
				t.Errorf("%s: parent read %q, want %q", x.name, got, x.want)
			}
		}
	})
	// The child intent freezes the child's input, so a parent
	// woken in turn by a process whose tool has a ChildInput and by one
	// whose tool has none re-offers the child the same input: no wake
	// fails on the input's dedupe key, and the child answers the input
	// the intent's writer made.
	t.Run("input frozen", func(t *testing.T) {
		task := func(args json.RawMessage) string { return "task <" + string(args) + ">" }
		for _, x := range []struct {
			name        string
			first, then func(json.RawMessage) string
			want        string
		}{
			{"written with ChildInput", task, nil, "echo: task <" + researchArgs + ">"},
			{"written without", nil, task, "echo: " + researchArgs},
		} {
			c := newChildEnv(t, "memory")
			c.childResponder = echoModel{}
			c.childInput = x.first
			c.offer("m1", "delegate it")
			for i, in := range []func(json.RawMessage) string{x.first, x.then, x.first, x.then} {
				c.childInput = in
				if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
					t.Fatalf("%s: parent wake %d: %v", x.name, i, err)
				}
			}
			c.drive()
			if got := shown(t, c.fold(), "r1"); got != x.want {
				t.Errorf("%s: parent read %q, want %q", x.name, got, x.want)
			}
		}
	})
	t.Run("deadline", func(t *testing.T) {
		c := newChildEnv(t, "memory")
		c.childTimeout = time.Minute
		c.offer("m1", "delegate it")
		if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
			t.Fatal(err)
		}
		c.clk.Add(time.Minute)
		if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
			t.Fatal(err)
		}
		want := core.CodeOutcomeUnknown + ": the child session did not answer within " + minute +
			" and was canceled; if it still answers, you will be told; " + UnknownText
		if got := shown(t, c.fold(), "r1"); got != want {
			t.Errorf("parent read %q, want %q", got, want)
		}
	})
	t.Run("not started", func(t *testing.T) {
		c := newChildEnv(t, "memory")
		c.childTimeout = time.Minute
		c.offer("m1", "delegate it")
		hook := func(b Boundary) bool { return b.Kind == BChildBefore }
		if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("wake = %v, want killed before the child", err)
		}
		c.clk.Add(time.Minute)
		c.drive()
		if got, want := shown(t, c.fold(), "r1"), "the child session was not started within its "+minute+" deadline; it did not run"; got != want {
			t.Errorf("parent read %q, want %q", got, want)
		}
	})
	t.Run("canceled before create", func(t *testing.T) {
		c := newChildEnv(t, "memory")
		c.offer("m1", "delegate it")
		hook := func(b Boundary) bool { return b.Kind == BChildBefore }
		if err := c.workerFor(c.k, hook).Wake(ctx, c.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("wake = %v, want killed before the child", err)
		}
		if _, err := (Inbox{Store: c.store}).Cancel(ctx, c.k, user, "x1", turnOf("m1")); err != nil {
			t.Fatal(err)
		}
		c.clk.Add(ttl + 1)
		c.drive()
		if got, want := shown(t, c.fold(), "r1"), "canceled before it ran"; got != want {
			t.Errorf("parent read %q, want %q", got, want)
		}
	})
}
