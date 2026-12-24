package engine_test

import (
	"context"
	"sync"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// The session records of the tree, the busy policies, compaction and
// fork (record contract §4, kind thread; the compaction marker), each
// derived from the records a wake commits: a navigation (branch,
// uncompact, rewind), a label, a pin, an interrupt, a busy receipt, a
// fork and the session title.

// obsRun wakes the tree env's echo worker under o.
func (e *treeEnv) obsRun(o *Observer) {
	e.t.Helper()
	w := e.worker(nil, nil)
	w.Model = e.m
	w.Observe = o
	e.wake(w)
}

// obsTurn sends text under key and runs it under o.
func (e *treeEnv) obsTurn(o *Observer, key, text string) {
	e.t.Helper()
	e.offer(key, text)
	e.obsRun(o)
}

// busyObserved is busyRun with the worker under o.
func busyObserved(t *testing.T, e *env, in Inbox, o *Observer) (turnID string, release func(), done chan error) {
	t.Helper()
	turnID, _, err := in.Send(ctx, e.k, alice, "m1", core.User("refund order 7"))
	if err != nil {
		t.Fatal(err)
	}
	w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
	w.Model = &steerModel{}
	w.Observe = o
	g := e.world.Block(ToolLookup)
	done = make(chan error, 1)
	go func() { done <- w.Wake(ctx, e.k) }()
	recv(t, g.Entered, "lookup's start")
	return turnID, g.Release, done
}

// lastOf is the id of the last record of kind and phase.
func lastOf(t *testing.T, rs []journal.StoredRecord, kind, phase string) string {
	t.Helper()
	for i := len(rs) - 1; i >= 0; i-- {
		if rs[i].Kind == kind && rs[i].Phase == phase {
			return rs[i].ID
		}
	}
	t.Fatalf("no %s/%s in %v", kind, phase, shape(rs))
	return ""
}

// TestObserveBranchRecords: a Branch is weft.thread.branch, filed under
// the run on the line it leaves: the leaf record, the leaf it left and
// the record it moved to; with SummarizeLeft also the summary record,
// the point the left branch grew from and the summary under content.
func TestObserveBranchRecords(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newTreeEnv(t)
	e.obsTurn(o, "m1", "one")
	e.obsTurn(o, "m2", "two")
	rs := e.read()
	first := nth(t, rs, journal.KindModel, journal.PhaseResult, 1)
	left := rs[len(rs)-1].ID
	if _, err := e.in.Branch(ctx, e.k, user, "b1", first); err != nil {
		t.Fatal(err)
	}
	e.obsRun(o)
	leaf := lastOf(t, e.read(), journal.KindLeaf, "")
	e.obsTurn(o, "m3", "three")
	sum := SummarizeLeft(func(context.Context, []core.Message) (string, error) { return "they asked three", nil })
	left2 := e.fold().Leaf
	if _, err := e.in.Branch(ctx, e.k, user, "b2", first, sum); err != nil {
		t.Fatal(err)
	}
	e.obsRun(o)
	flush(t, o)

	rs = e.read()
	bs := lp.events("weft.thread.branch")
	if len(bs) != 2 {
		t.Fatalf("branch records %d, want 2", len(bs))
	}
	wantAttrs(t, bs[0], map[string]string{"weft.run.id": turnOf("m2"), "weft.turn": "2", "weft.session.id": "s1", "weft.content": "none"})
	wantBody(t, bs[0], map[string]any{"kind": "branch", "entry": leaf, "from_entry": left, "to_entry": first,
		"summarized": false, "summary_entry": nil, "content": nil})
	wantAttrs(t, bs[1], map[string]string{"weft.run.id": turnOf("m3"), "weft.turn": "3", "weft.content": "full"})
	wantBody(t, bs[1], map[string]any{"entry": lastOf(t, rs, journal.KindLeaf, ""), "from_entry": left2, "to_entry": first,
		"summarized": true, "summary_entry": lastOf(t, rs, journal.KindBranchSummary, ""), "branch_from": first})
	if c, _ := bs[1].body["content"].(map[string]any); c["summary"] != "they asked three" {
		t.Errorf("branch content %v", bs[1].body["content"])
	}
	if n := len(lp.events("weft.thread.uncompact")) + len(lp.events("weft.thread.rewind")); n != 0 {
		t.Errorf("a branch also read as %d other navigations", n)
	}
}

// TestObserveLabelPinAndTitle: a label is weft.thread.label (its name is
// metadata, never content), a pin weft.thread.pin, each filed under the
// run on the line; the session title (an info record's) rides every
// record decided after it, and every call's context, as
// weft.session.title.
func TestObserveLabelPinAndTitle(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, false)
	e := newTreeEnv(t)
	e.obsTurn(o, "m1", "one")
	start := nth(t, e.read(), journal.KindTurn, journal.PhaseStart, 1)
	model := nth(t, e.read(), journal.KindModel, journal.PhaseResult, 1)
	if _, err := e.in.Label(ctx, e.k, user, "l1", start, "first"); err != nil {
		t.Fatal(err)
	}
	if _, err := e.in.SetInfo(ctx, e.k, user, "i1", "Refunds", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.in.Pin(ctx, e.k, user, "p1", model); err != nil {
		t.Fatal(err)
	}
	e.obsRun(o)
	var mu sync.Mutex
	var mds []map[string]string
	e.offer("m2", "two")
	w := e.worker(nil, nil)
	w.Model = mdModel{Model: e.m, mu: &mu, mds: &mds}
	w.Observe = o
	e.wake(w)
	flush(t, o)

	rs := e.read()
	run := map[string]string{"weft.run.id": turnOf("m1"), "weft.turn": "1", "weft.session.id": "s1", "weft.content": "none"}
	l := lp.one(t, "weft.thread.label")
	wantAttrs(t, l, run)
	wantAttrs(t, l, map[string]string{"weft.session.title": ""})
	wantBody(t, l, map[string]any{"kind": "label", "entry": lastOf(t, rs, journal.KindLabel, ""), "target": start, "name": "first", "content": nil})
	p := lp.one(t, "weft.thread.pin")
	wantAttrs(t, p, run)
	wantAttrs(t, p, map[string]string{"weft.session.title": "Refunds"})
	wantBody(t, p, map[string]any{"kind": "pin", "entry": lastOf(t, rs, journal.KindPin, ""), "target": model})
	if len(mds) == 0 || mds[0]["weft.session.title"] != "Refunds" || mds[0]["weft.turn"] != "2" {
		t.Errorf("call metadata %v, want the title on turn 2's calls", mds)
	}
}

// TestObserveCompactionAndUncompact: a compaction record is the
// session's compaction marker (weft.compaction), filed under the run
// that produced the compacted context, its counts and summarizer in the
// body; Uncompact is weft.thread.uncompact naming the compaction it
// undid, not a branch.
func TestObserveCompactionAndUncompact(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newCompactEnv(t)
	run := func() {
		w := e.worker()
		w.Observe = o
		e.wake(w)
	}
	for i, text := range []string{"one", "two", "three"} {
		e.offer("m"+string(rune('0'+i)), text)
		run()
	}
	if _, _, err := e.in.Compact(ctx, e.k, user, "c1", e.cfg); err != nil {
		t.Fatal(err)
	}
	run()
	rs := e.read()
	comp := lastOf(t, rs, journal.KindCompaction, "")
	parent := rs[len(rs)-2].ID
	e.offer("m9", "four")
	run()
	left := e.fold().Leaf
	if _, err := e.in.Uncompact(ctx, e.k, user, "u1"); err != nil {
		t.Fatal(err)
	}
	run()
	flush(t, o)

	m := lp.one(t, "weft.compaction")
	wantAttrs(t, m, map[string]string{"weft.record": "compaction", "weft.run.id": turnOf("m2"), "weft.turn": "3",
		"weft.session.id": "s1", "weft.compaction.scope": "session", "weft.content": "none", "gen_ai.agent.name": "support"})
	if m.scope != ObserveScope {
		t.Errorf("marker scope %q", m.scope)
	}
	wantBody(t, m, map[string]any{"scope": "session", "entry": comp, "reason": journal.CompactManual, "held": nil})
	if h, _ := m.body["hash"].(string); len(h) != 64 || m.attrs["weft.compaction.hash"] != h {
		t.Errorf("marker hash %q, attribute %q", h, m.attrs["weft.compaction.hash"])
	}
	before, _ := m.body["messages_before"].(float64)
	after, _ := m.body["messages_after"].(float64)
	replaced, _ := m.body["replaced"].(float64)
	if before <= after || replaced == 0 || m.body["tokens_after"] == float64(0) {
		t.Errorf("marker counts %v", m.body)
	}
	if sm, _ := m.body["summarizer_model"].(map[string]any); sm["provider"] != "p" || sm["name"] != "cheap" {
		t.Errorf("summarizer_model %v", m.body["summarizer_model"])
	}
	if su, _ := m.body["summarizer_usage"].(map[string]any); su == nil {
		t.Errorf("summarizer_usage absent: %v", m.body)
	}

	u := lp.one(t, "weft.thread.uncompact")
	wantAttrs(t, u, map[string]string{"weft.run.id": turnOf("m9"), "weft.turn": "4"})
	wantBody(t, u, map[string]any{"kind": "uncompact", "entry": lastOf(t, e.read(), journal.KindLeaf, ""),
		"from_entry": left, "to_entry": parent, "compaction": comp})
	if n := len(lp.events("weft.thread.branch")); n != 0 {
		t.Errorf("an uncompact also read as %d branches", n)
	}
}

// TestObserveRollbackRecords: a BusyRollback message that fells a
// running turn is weft.thread.interrupt (policy rollback, target run,
// the follow-up's turn) and weft.thread.rewind (reason rollback), both
// filed under the felled turn.
func TestObserveRollbackRecords(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	in := Inbox{Store: e.store}
	busy, release, done := busyObserved(t, e, in, o)
	next, _, err := in.SendAs(ctx, e.k, alice, "m2", core.User("stop, new question"), BusyRollback)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	flush(t, o)

	rs := e.read()
	felled := map[string]string{"weft.run.id": busy, "weft.turn": "1", "weft.session.id": "s1"}
	i := lp.one(t, "weft.thread.interrupt")
	wantAttrs(t, i, felled)
	wantBody(t, i, map[string]any{"kind": "interrupt", "policy": "rollback", "target": "run", "by_run": next,
		"by_turn": float64(2), "denied_calls": nil})
	r := lp.one(t, "weft.thread.rewind")
	wantAttrs(t, r, felled)
	wantBody(t, r, map[string]any{"kind": "rewind", "entry": lastOf(t, rs, journal.KindLeaf, ""),
		"from_entry": nth(t, rs, journal.KindTurn, journal.PhaseEnd, 1), "to_entry": nil, "reason": "rollback"})
	if n := len(lp.events("weft.thread.branch")); n != 0 {
		t.Errorf("a rollback also read as %d branches", n)
	}
}

// TestObserveInterruptAtBoundary: a BusyInterrupt message that fells a
// parked turn is weft.thread.interrupt with target boundary and the
// calls it denied, filed under the parked turn; no rewind.
func TestObserveInterruptAtBoundary(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, false)
	e := newEnv(t)
	parkB(t, e, nil)
	next, _, err := (Inbox{Store: e.store}).SendAs(ctx, e.k, user, "m2", core.User("never mind, check order 8"), BusyInterrupt)
	if err != nil {
		t.Fatal(err)
	}
	w := e.workerB(nil)
	w.Model = &queueModel{ScriptedModel: ScriptedModel{World: e.world, Script: ScenarioB}}
	w.Observe = o
	e.wake(w)
	flush(t, o)

	i := lp.one(t, "weft.thread.interrupt")
	wantAttrs(t, i, map[string]string{"weft.run.id": turnOf("msg1"), "weft.turn": "1"})
	wantBody(t, i, map[string]any{"policy": "interrupt", "target": "boundary", "by_run": next, "by_turn": float64(2),
		"denied_calls": float64(1)})
	if n := len(lp.events("weft.thread.rewind")); n != 0 {
		t.Errorf("an interrupt wrote %d rewinds", n)
	}
}

// TestObserveReceipts: the busy receipts are weft.thread.receipt — a
// send queued behind the open turn (accepted, the turn it was minted
// as), a steer delivered into it (its text under content), a queued
// send cleared before it ran (dropped) — filed under the turn in
// flight, a delivered steer under the turn that drained it.
func TestObserveReceipts(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	in := Inbox{Store: e.store}
	busy, release, done := busyObserved(t, e, in, o)
	queued, _, err := in.Send(ctx, e.k, alice, "m2", core.User("two"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dropAll(in, e.k, alice); err != nil {
		t.Fatal(err)
	}
	if _, _, err := in.SendAs(ctx, e.k, alice, "m3", core.User("only the blue one"), BusySteer); err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	flush(t, o)

	rs := e.read()
	got := map[string]capturedRec{}
	for _, r := range lp.events("weft.thread.receipt") {
		got[r.body["state"].(string)] = r
	}
	if len(got) != 3 {
		t.Fatalf("receipts %v, want accepted, delivered and dropped", got)
	}
	first := map[string]string{"weft.run.id": busy, "weft.turn": "1"}
	acc := got["accepted"]
	wantAttrs(t, acc, first)
	wantBody(t, acc, map[string]any{"kind": "receipt", "input": "send", "minted_run": queued,
		"entry": lastOf(t, rs, journal.KindTurn, journal.PhaseQueued), "receipt_id": lastOf(t, rs, journal.KindTurn, journal.PhaseQueued)})
	del := got["delivered"]
	wantAttrs(t, del, first)
	wantAttrs(t, del, map[string]string{"weft.content": "full"})
	wantBody(t, del, map[string]any{"input": "steer", "entry": lastOf(t, rs, journal.KindSteer, "")})
	if c, _ := del.body["content"].(map[string]any); c["text"] != "only the blue one" {
		t.Errorf("steer receipt content %v", del.body["content"])
	}
	drop := got["dropped"]
	wantAttrs(t, drop, map[string]string{"weft.run.id": queued, "weft.turn": "2"})
	wantBody(t, drop, map[string]any{"input": "send", "minted_run": queued, "entry": lastOf(t, rs, journal.KindLeaf, ""),
		"receipt_id": lastOf(t, rs, journal.KindTurn, journal.PhaseQueued)})
}

// TestObserveFork: a fork is weft.thread.fork on the origin — the
// origin's entry it was taken at and the new session — filed under the
// origin's run on that entry's line, reported once, by the fork's first
// committed append.
func TestObserveFork(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, false)
	e := newTreeEnv(t)
	e.turn("m1", "one")
	origin := e.read()
	fk := e.fork(uint64(len(origin)), "f1")
	in := Inbox{Store: e.store}
	for _, key := range []string{"f-m1", "f-m2"} {
		if _, _, err := in.Send(ctx, fk, user, key, core.User("again")); err != nil {
			t.Fatal(err)
		}
		w := forkWorker(e.worker(nil, nil))
		w.Model = e.m
		w.Observe = o
		if err := w.Wake(ctx, fk); err != nil {
			t.Fatal(err)
		}
	}
	flush(t, o)

	f := lp.one(t, "weft.thread.fork")
	wantAttrs(t, f, map[string]string{"weft.session.id": "s1", "weft.session.namespace": "ns", "weft.run.id": turnOf("m1"),
		"weft.turn": "1", "weft.session.forked_from": ""})
	wantBody(t, f, map[string]any{"kind": "fork", "session": "s1", "entry": origin[len(origin)-1].ID, "new_session": "f1"})
}
