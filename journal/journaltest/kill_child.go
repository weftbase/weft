package journaltest

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// The child-session rows of the kill harness: a parent session
// delegates one call to a child session, which runs scenario A (a Safe, a
// Keyed and a Never call) and answers; the parent records the answer and
// answers itself. Both sessions are woken only when Wakes().Due names
// them, each with the worker its host resolves.

// toolResearch is the parent's child tool.
const toolResearch = "research"

// childFinal is the child's answer (scenario A's), the parent step's
// result once the parent records it.
const childFinal = `"done"`

// parentScript delegates once, then answers.
func parentScript(pos, _ int) engine.Response {
	if pos > 0 {
		return enginetest.Say("parent done")
	}
	return enginetest.CallTools(engine.Call{ID: "r1", Name: toolResearch, Args: json.RawMessage(`{"task":"refund order 7"}`)})
}

// childRun is one parent session and its child in a fresh backing store.
// Each session has a run of its own (its world, its boundary names, its
// I1–I9 check); the boundaries of both are named in one sequence, each
// label prefixed with its session's role ("parent/", "child/").
type childRun struct {
	t      *testing.T
	b      backend
	parent *run

	// on, when set, is called at every boundary; true kills the worker.
	on func(id ident) bool

	mu       sync.Mutex
	child    *run
	events   []event
	nworkers int
}

func newChildRun(t *testing.T, b backend) *childRun {
	t.Helper()
	return &childRun{t: t, b: b, parent: newRun(t, b, path{name: "child-parent"})}
}

// childKey is the parent's child session, once the parent's research
// step names one; ok false before.
func (c *childRun) childKey() (journal.SessionKey, bool) {
	for _, ts := range c.parent.fold().Steps {
		if cur := ts.Current(); cur.Child != "" {
			return journal.SessionKey{Namespace: c.parent.k.Namespace, ID: cur.Child}, true
		}
	}
	return journal.SessionKey{}, false
}

// runOf is the run of session k, making the child's on first sight from
// its stored header.
func (c *childRun) runOf(k journal.SessionKey) *run {
	c.t.Helper()
	if k == c.parent.k {
		return c.parent
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.child != nil {
		return c.child
	}
	es, err := c.parent.store.List(ctx, journal.ListQuery{Namespace: k.Namespace})
	if err != nil {
		c.t.Fatal(err)
	}
	var h *journal.Header
	for _, e := range es {
		if e.Key == k {
			h = e.Header
		}
	}
	if h == nil {
		c.t.Fatalf("session %s is due and not listed: %+v", k.ID, es)
	}
	p := c.parent
	c.child = &run{t: c.t, b: c.b, p: path{name: "child-child"}, open: p.open, store: p.store, ws: p.ws, clk: p.clk, hdr: *h, k: k,
		world: enginetest.NewWorld(), ids: newBoundaryIDs(p.store, k), zombies: map[string]bool{}, answered: map[string]bool{}, rows: map[string]uint64{}}
	return c.child
}

// worker is the worker a host resolves for session k on store s: the
// parent's (research, a child tool) or the child's (scenario A).
func (c *childRun) worker(s journal.Store, k journal.SessionKey) engine.Worker {
	r := c.runOf(k)
	c.mu.Lock()
	c.nworkers++
	name := fmt.Sprintf("w%d", c.nworkers)
	c.mu.Unlock()
	role, tools, script := "parent", []engine.Tool{engine.ChildTool(toolResearch, []byte(`{"type":"object"}`), engine.RunsAgent("researcher"))}, parentScript
	if r != c.parent {
		role, tools, script = "child", enginetest.ScenarioATools(r.world), enginetest.ScenarioA
		for i := range tools {
			tools[i] = r.watchTool(name, tools[i])
		}
	}
	w := newWorker(r.p, name, s, tools, watchModel{r: r, worker: name, m: enginetest.ScriptedModel{World: r.world, Script: script}})
	if r == c.parent {
		// A child call's Timeout is its deadline (DefaultChildTimeout):
		// newWorker's second would pass in every kill row.
		w.Tools[0].Timeout = 0
	}
	w.Hook = func(b engine.Boundary) bool { return c.boundary(r, role, name, b) }
	return w
}

// boundary names b in the run's sequence and moves the store clock past a
// model call, as the single-session harness does.
func (c *childRun) boundary(r *run, role, worker string, b engine.Boundary) bool {
	id, err := r.ids.ident(b)
	if err != nil {
		c.t.Error(err)
	}
	id.Label = role + "/" + id.Label
	c.mu.Lock()
	c.events = append(c.events, event{worker: worker, id: id})
	on := c.on
	c.mu.Unlock()
	if b.Kind == engine.BModelAfter {
		r.clk.Add(modelLatency)
	}
	return on != nil && on(id)
}

// sessions is the parent and, once it exists, the child (the parent may
// have named it and died before creating it).
func (c *childRun) sessions() []*run {
	out := []*run{c.parent}
	k, ok := c.childKey()
	if !ok {
		return out
	}
	_, err := c.parent.store.Stat(ctx, k)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return out
	case err != nil:
		c.t.Fatal(err)
	}
	return append(out, c.runOf(k))
}

// done reports both sessions finished (each turn ended, nothing
// unconsumed, no live lease) and the child existing.
func (c *childRun) done() bool {
	rs := c.sessions()
	if len(rs) < 2 {
		return false
	}
	for _, r := range rs {
		if !r.finished(r.fold()) {
			return false
		}
	}
	return true
}

// drive runs both sessions to their end with new worker values on store
// s, waking only what Wakes().Due names. I7 is
// checked before every round: a session with an unconsumed row is due.
// After a worker dies the clock moves past its lease.
func (c *childRun) drive(s journal.Store) {
	c.t.Helper()
	for n := 0; ; n++ {
		if n > 80 {
			c.t.Fatalf("no end after 80 rounds\n%s", c.trace())
		}
		if c.done() {
			return
		}
		ks, err := c.parent.store.Wakes().Due(ctx, c.parent.clk.Now())
		if err != nil {
			c.t.Fatal(err)
		}
		due := map[journal.SessionKey]bool{}
		for _, k := range ks {
			due[k] = true
		}
		for _, r := range c.sessions() {
			if len(r.inbox()) > 0 && !due[r.k] {
				r.violate("I7: unconsumed inbox row and no wake pending (stat %+v)", r.stat())
				return
			}
		}
		if len(ks) == 0 {
			c.parent.violate("I7: the sessions neither ended nor are due\n%s", c.trace())
			return
		}
		for _, k := range ks {
			r := c.runOf(k)
			r.wakes++
			err := c.worker(s, k).Wake(ctx, k)
			switch {
			case err == nil:
			case errors.Is(err, journal.ErrFenced), errors.Is(err, journal.ErrConflict):
				r.fenced++
				r.clk.Add(ttl + time.Second)
			case errors.Is(err, engine.ErrKilled):
				r.clk.Add(ttl + time.Second) // the dead worker's lease runs out
			default:
				c.t.Fatalf("wake %s: %v\n%s", k.ID, err, c.trace())
			}
		}
	}
}

func (c *childRun) idents() []ident {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ident, len(c.events))
	for i, e := range c.events {
		out[i] = e.id
	}
	return out
}

func (c *childRun) trace() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var b strings.Builder
	for i, e := range c.events {
		fmt.Fprintf(&b, "  %3d %s %s\n", i+1, e.worker, e.id)
	}
	return b.String()
}

// childOutcome is what the child rows compare with the clean run: each
// session's outcome (I8).
type childOutcome struct{ parent, child outcome }

// expect checks I1–I9 on both sessions, then what the child rows add:
// one child session, with its lineage, one child intent, and the parent
// step settled `ok` with the child's answer (a child step is never
// `unknown`: the child is re-found, never given up on).
func (c *childRun) expect(where string, want *childOutcome) {
	c.t.Helper()
	c.b.counts.add("ChildKill " + strings.SplitN(where, " at ", 2)[0])
	var wp, wc *outcome
	if want != nil {
		wp, wc = &want.parent, &want.child
	}
	v := c.parent.check(wp)
	ck, ok := c.childKey()
	if !ok {
		v = append(v, "child: the parent has no child step")
	} else {
		cr := c.runOf(ck)
		v = append(v, cr.check(wc)...)
		wantL := journal.Lineage{ParentSession: c.parent.k.ID, RootSession: c.parent.k.ID}
		for id, ts := range c.parent.fold().Steps {
			if ts.Current().Child == "" {
				continue
			}
			wantL.ParentStep = id
			res, settled := ts.Settled()
			if !settled || res.Status != journal.ToolOK || string(res.Payload) != childFinal || len(ts.Intents) != 1 {
				v = append(v, fmt.Sprintf("child: parent step %s = %+v (%d intents), want one intent and ok %s", id, res, len(ts.Intents), childFinal))
			}
		}
		if l := cr.hdr.Lineage; l == nil || *l != wantL {
			v = append(v, fmt.Sprintf("child: lineage %+v, want %+v", l, wantL))
		}
	}
	es, err := c.parent.store.List(ctx, journal.ListQuery{Namespace: c.parent.k.Namespace})
	if err != nil {
		c.t.Fatal(err)
	}
	if len(es) != 2 {
		v = append(v, fmt.Sprintf("child: %d sessions, want the parent and one child", len(es)))
	}
	if len(v) > 0 {
		c.t.Errorf("%s: %d violation(s):\n  %s\ntrace:\n%s", where, len(v), strings.Join(v, "\n  "), c.trace())
	}
}

// cleanChild runs the child rows with no fault and returns their boundary
// identities and both outcomes.
func cleanChild(t *testing.T, b backend) ([]ident, childOutcome) {
	t.Helper()
	c := newChildRun(t, b)
	c.drive(c.parent.ws)
	c.expect("clean run", nil)
	ck, _ := c.childKey()
	return c.idents(), childOutcome{parent: outcomeOf(c.parent.fold()), child: outcomeOf(c.runOf(ck).fold())}
}

// killChildAt runs the child rows and kills the first worker that passes
// target, then drives both sessions to their end.
func killChildAt(t *testing.T, b backend, target ident, want childOutcome) {
	t.Helper()
	c := newChildRun(t, b)
	killed := false
	c.on = func(id ident) bool {
		if !killed && id == target {
			killed = true
			return true
		}
		return false
	}
	c.drive(c.parent.ws)
	if !killed {
		t.Fatalf("boundary %s never reached\n%s", target, c.trace())
	}
	c.expect("kill at "+target.String(), &want)
}

// childKill, row ChildKill: count the boundaries of a clean
// child run over both sessions, then kill at each in turn and drive both
// sessions to their end; I1–I9 hold on each session, the parent step ends
// `ok` with the child's answer, and there is one child. The rows include
// a parent killed after its child intent committed (parent append.after
// of the intent batch, child.before), a child killed mid-turn (every child
// boundary), and the child's answer arriving after the parent's lease
// moved (the parent killed at release.before, holding its lease, the
// child woken first: the answer lands while the dead worker's lease
// stands and is recorded by the next worker that claims the parent).
func childKill(t *testing.T, b backend) {
	ids, want := cleanChild(t, b)
	t.Logf("%s child rows: N=%d (%s)", b.name, len(ids), kindsOf(ids))
	need := map[string]bool{"parent/research": false, "child/model": false, "parent/": false}
	for _, id := range ids {
		switch {
		case id.Kind == engine.BChildBefore:
			need["parent/research"] = true
		case id.Kind == engine.BModelBefore && id.Label == "child/model":
			need["child/model"] = true
		case id.Kind == engine.BReleaseBefore && id.Label == "parent/":
			need["parent/"] = true
		}
	}
	for k, ok := range need {
		if !ok {
			t.Fatalf("the clean run passes no %s boundary the rows need\n%v", k, ids)
		}
	}
	for i, id := range ids {
		t.Run(fmt.Sprintf("%02d_%s", i+1, id), func(t *testing.T) {
			t.Parallel()
			killChildAt(t, b, id, want)
		})
	}
	t.Run("answer_after_lease_moved", func(t *testing.T) {
		t.Parallel()
		ck := ident{Kind: engine.BReleaseBefore, Label: "parent/", Occ: 1}
		c := newChildRun(t, b)
		killed := false
		c.on = func(id ident) bool {
			if !killed && id == ck {
				killed = true
				return true
			}
			return false
		}
		first := c.worker(c.parent.ws, c.parent.k)
		if err := first.Wake(ctx, c.parent.k); !errors.Is(err, engine.ErrKilled) {
			t.Fatalf("parent wake = %v, want killed at %s", err, ck)
		}
		k, ok := c.childKey()
		if !ok {
			t.Fatal("no child after the parent's first wake")
		}
		if err := c.worker(c.parent.ws, k).Wake(ctx, k); err != nil {
			t.Fatal(err)
		}
		st := c.parent.stat()
		if st.Holder != first.Holder || !st.LeaseUntil.After(c.parent.clk.Now()) {
			t.Fatalf("parent stat = %+v, want the dead worker %s still holding its lease", st, first.Holder)
		}
		if in := c.parent.inbox(); len(in) != 1 || in[0].From != engine.ReservedSenderPrefix+k.ID {
			t.Fatalf("parent inbox = %+v, want the child's answer from its reserved sender %s", in, engine.ReservedSenderPrefix+k.ID)
		}
		c.parent.clk.Add(ttl + time.Second)
		c.drive(c.parent.ws)
		if st := c.parent.stat(); st.Epoch < 2 {
			t.Fatalf("parent epoch %d: the lease never moved", st.Epoch)
		}
		c.expect("answer after the parent's lease moved", &want)
	})
}
