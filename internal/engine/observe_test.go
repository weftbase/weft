package engine_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/journal"
)

// The session records ported from thread's threadrec and identity tests
// (record contract §4, kind thread): the engine reports its state log
// from the records it commits, filed under the turn, with the session's
// identity on every record and on the context of every model and tool
// call.

// logCapture is a Logs API provider that keeps every record emitted
// through it, with its scope.
type logCapture struct {
	embedded.LoggerProvider

	mu      sync.Mutex
	records []capturedRec
	panics  bool // Emit panics: a broken provider
}

type capturedRec struct {
	scope string
	event string
	sev   log.Severity
	body  map[string]any
	attrs map[string]string
}

func (p *logCapture) Logger(name string, _ ...log.LoggerOption) log.Logger {
	return &captureLogger{p: p, scope: name}
}

type captureLogger struct {
	embedded.Logger

	p     *logCapture
	scope string
}

func (l *captureLogger) Emit(_ context.Context, r log.Record) {
	if l.p.panics {
		panic("broken provider")
	}
	c := capturedRec{scope: l.scope, event: r.EventName(), sev: r.Severity(), attrs: map[string]string{}}
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		c.attrs[string(kv.Key)] = kv.Value.String()
		return true
	})
	_ = json.Unmarshal([]byte(r.Body().AsString()), &c.body)
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	l.p.records = append(l.p.records, c)
}

func (l *captureLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }

// events returns the records with the given event name, in order.
func (p *logCapture) events(name string) []capturedRec {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []capturedRec
	for _, r := range p.records {
		if r.event == name {
			out = append(out, r)
		}
	}
	return out
}

// one returns the only record with the given event name.
func (p *logCapture) one(t *testing.T, name string) capturedRec {
	t.Helper()
	rs := p.events(name)
	if len(rs) != 1 {
		t.Fatalf("%s records %d, want 1: %+v", name, len(rs), p.records)
	}
	return rs[0]
}

// observer is the test Observer: agent "support", content captured or
// not.
func observer(lp *logCapture, content bool) *Observer {
	return &Observer{Logs: lp, Agent: "support", Content: &content}
}

// setTenant stores the session's metadata tenant=acme, which every
// record and call of its wakes carries (RunMetadata).
func (e *env) setTenant(t *testing.T) {
	t.Helper()
	if _, err := (Inbox{Store: e.store}).SetInfo(ctx, e.k, user, "tenant", "", map[string]string{"tenant": "acme"}); err != nil {
		t.Fatal(err)
	}
}

func flush(t *testing.T, o *Observer) {
	t.Helper()
	recv(t, o.Idle(), "the emitter to finish")
}

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// wantAttrs checks the record's attributes hold want; "" means absent.
func wantAttrs(t *testing.T, r capturedRec, want map[string]string) {
	t.Helper()
	for k, v := range want {
		got, ok := r.attrs[k]
		if v == "" {
			if ok {
				t.Errorf("%s: %s = %q, want absent", r.event, k, got)
			}
			continue
		}
		if got != v {
			t.Errorf("%s: %s = %q, want %q", r.event, k, got, v)
		}
	}
}

// wantBody checks the record's body fields hold want (JSON numbers as
// float64); nil means absent.
func wantBody(t *testing.T, r capturedRec, want map[string]any) {
	t.Helper()
	for k, v := range want {
		got, ok := r.body[k]
		if v == nil {
			if ok {
				t.Errorf("%s body: %s = %v, want absent", r.event, k, got)
			}
			continue
		}
		if !ok || got != v {
			t.Errorf("%s body: %s = %v (present %v), want %v", r.event, k, got, ok, v)
		}
	}
}

// TestObserveApprovalRecords: a parked call and its decision are
// weft.thread.approval.request and .decision records, filed under the
// turn (weft.run.id = turn id) with the session identity, the agent and
// the session's stored metadata (no public id: absent), ids and enums
// in the body and who decided under content.
func TestObserveApprovalRecords(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, true)
	e := newEnv(t)
	e.setTenant(t)
	w := e.workerB(nil)
	w.Observe = o
	e.offer("msg1", "refund order 7")
	e.wake(w)
	email := stepByName(t, e.fold(), ToolEmail)
	e.decide("d1", email.Wait, OutcomeApprove)
	w = e.workerB(nil)
	w.Observe = o
	e.wake(w)
	flush(t, o)

	identity := map[string]string{
		"weft.record": "thread", "weft.run.id": turnOf("msg1"), "weft.session.id": "s1",
		"weft.session.namespace": "ns", "weft.turn": "1", "gen_ai.agent.name": "support",
		"tenant": "acme", PublicIDKey: "",
	}
	req := lp.one(t, "weft.thread.approval.request")
	if req.scope != ObserveScope || req.sev != log.SeverityInfo {
		t.Errorf("request scope %q severity %v", req.scope, req.sev)
	}
	wantAttrs(t, req, identity)
	wantAttrs(t, req, map[string]string{"weft.content": "none"})
	wantBody(t, req, map[string]any{
		"kind": "approval.request", "session": "s1", "call_id": "c3", "tool": ToolEmail,
		"args_sha256": sha(emailArgs), "wait_id": email.Wait.Head.WaitID, "quorum": nil, "recovery": nil,
		"expiry": email.Wait.At.Add(deadline).UTC().Format(time.RFC3339Nano),
	})
	if req.body["entry"] == "" || req.body["at"] == nil {
		t.Errorf("request body %v: no entry or at", req.body)
	}

	dec := lp.one(t, "weft.thread.approval.decision")
	wantAttrs(t, dec, identity)
	wantAttrs(t, dec, map[string]string{"weft.content": "full"})
	wantBody(t, dec, map[string]any{
		"kind": "approval.decision", "call_id": "c3", "outcome": OutcomeApprove, "via": "signed",
		"key_id": "dk1", "wait_id": email.Wait.Head.WaitID, "always": nil,
	})
	if c, _ := dec.body["content"].(map[string]any); c["who"] != "dk1" {
		t.Errorf("decision content %v, want who dk1", dec.body["content"])
	}
}

// TestObserveGrantRecords: a grant minted before any turn is filed under
// no run (no weft.run.id, no weft.turn; keyed by the session); its use
// and its lapse at MaxUses are filed under the turn whose call used it;
// a revocation under the last turn. Content off: no content object,
// weft.content none, the ids and counts intact.
func TestObserveGrantRecords(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, false)
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail, Args: []Arg{ArgPrefix("/to", "a@")}, MaxUses: 1, Reason: "standing"})
	w := e.workerB(nil)
	w.Observe = o
	e.offer("msg1", "refund order 7")
	e.wake(w)
	g := grantOf(t, e.fold())
	if _, err := (Inbox{Store: e.store}).Revoke(ctx, e.k, user, "r1", g.ID); err != nil {
		t.Fatal(err)
	}
	w = e.workerB(nil)
	w.Observe = o
	e.wake(w)
	flush(t, o)

	mint := lp.one(t, "weft.thread.grant.mint")
	wantAttrs(t, mint, map[string]string{"weft.session.id": "s1", "weft.run.id": "", "weft.turn": "", "weft.content": "none"})
	wantBody(t, mint, map[string]any{
		"kind": "grant.mint", "entry": g.ID, "grant_id": g.ID, "tool": ToolEmail, "scope": "session",
		"args": float64(1), "max_uses": float64(1), "via": ViaUser, "content": nil, "deny": nil,
	})
	run := map[string]string{"weft.run.id": turnOf("msg1"), "weft.turn": "1", "weft.session.id": "s1"}
	use := lp.one(t, "weft.thread.grant.use")
	wantAttrs(t, use, run)
	wantBody(t, use, map[string]any{
		"grant_id": g.ID, "call_id": "c3", "outcome": "approved", "scope": "session",
		"uses": float64(1), "max_uses": float64(1),
	})
	exp := lp.one(t, "weft.thread.grant.expire")
	wantAttrs(t, exp, run)
	wantBody(t, exp, map[string]any{"grant_id": g.ID, "tool": ToolEmail, "reason": "max_uses", "uses": float64(1)})
	rev := lp.one(t, "weft.thread.grant.revoke")
	wantAttrs(t, rev, run)
	wantBody(t, rev, map[string]any{"grant_id": g.ID, "tool": ToolEmail, "uses": float64(1)})
}

// mdModel records the metadata on the context of every model call.
type mdModel struct {
	Model
	mu  *sync.Mutex
	mds *[]map[string]string
}

func (m mdModel) Respond(ctx context.Context, req Request) (Response, error) {
	m.mu.Lock()
	*m.mds = append(*m.mds, core.MetadataFromContext(ctx))
	m.mu.Unlock()
	return m.Model.Respond(ctx, req)
}

// TestObserveRunIdentityOnCalls: every model and tool call of a turn
// runs under the session's identity (core.WithMetadata): weft.session.id
// and weft.turn — the turn's place in the session, 1-based — beside
// the session's stored metadata (no public id: it has none), so the
// core's spans and records under the bridge carry them.
func TestObserveRunIdentityOnCalls(t *testing.T) {
	e := newEnv(t)
	e.setTenant(t)
	var mu sync.Mutex
	var models, tools []map[string]string
	ts := ScenarioATools(e.world)
	for i := range ts {
		run := ts[i].Run
		ts[i].Run = func(ctx context.Context, c ToolCall) (json.RawMessage, error) {
			mu.Lock()
			tools = append(tools, core.MetadataFromContext(ctx))
			mu.Unlock()
			return run(ctx, c)
		}
	}
	for i, key := range []string{"m1", "m2"} {
		e.offer(key, "question "+strconv.Itoa(i))
		w := e.worker(ts, nil)
		w.Model = mdModel{Model: ScriptedModel{World: e.world, Script: ScenarioA}, mu: &mu, mds: &models}
		w.Observe = observer(&logCapture{}, false)
		e.wake(w)
	}
	if len(models) != 4 || len(tools) != 6 {
		t.Fatalf("model calls %d, tool calls %d; want 4 and 6", len(models), len(tools))
	}
	for i, md := range append(models, tools...) {
		turn := "1"
		if (i >= 2 && i < 4) || i >= 7 {
			turn = "2"
		}
		want := map[string]string{"weft.session.id": "s1", "weft.session.namespace": "ns", "weft.turn": turn,
			"tenant": "acme", PublicIDKey: ""}
		for k, v := range want {
			if md[k] != v {
				t.Errorf("call %d: %s = %q, want %q (%v)", i, k, md[k], v, md)
			}
		}
	}
}

// TestObservePanickingProviderChangesNothing: observation only — a
// provider that panics drops the record and the session goes on.
func TestObservePanickingProviderChangesNothing(t *testing.T) {
	lp := &logCapture{panics: true}
	o := observer(lp, true)
	e := newEnv(t)
	w := e.workerB(nil)
	w.Observe = o
	e.offer("msg1", "refund order 7")
	e.wake(w)
	flush(t, o)
	if stepByName(t, e.fold(), ToolEmail).Wait == nil {
		t.Fatal("the call did not park")
	}
}

// blockingLogs is a provider whose Emit signals started, then blocks
// until release is closed; it counts what it emitted.
type blockingLogs struct {
	embedded.LoggerProvider
	started chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	n       int
}

func (p *blockingLogs) Logger(string, ...log.LoggerOption) log.Logger { return &blockingLogger{p: p} }

type blockingLogger struct {
	embedded.Logger
	p *blockingLogs
}

func (l *blockingLogger) Emit(context.Context, log.Record) {
	l.p.once.Do(func() { close(l.p.started) })
	<-l.p.release
	l.p.mu.Lock()
	l.p.n++
	l.p.mu.Unlock()
}

func (l *blockingLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }

// The Observer's queue is bounded (MaxQueue): while a slow
// exporter holds the emitter, records past the bound are dropped and
// counted in a Warn line, never queued without end.
func TestObserveQueueBounded(t *testing.T) {
	lp := &blockingLogs{started: make(chan struct{}), release: make(chan struct{})}
	var line strings.Builder
	o := &Observer{Logs: lp, MaxQueue: 4, Logger: slog.New(slog.NewTextHandler(&line, nil))}
	o.EnqueueLabels(1)
	recv(t, lp.started, "the first emit")
	o.EnqueueLabels(10)
	if !strings.Contains(line.String(), "dropped=6 max_queue=4 total_dropped=6") {
		t.Fatalf("logged %q, want 6 dropped past a bound of 4", line.String())
	}
	close(lp.release)
	flush(t, o)
	if lp.n != 5 {
		t.Fatalf("emitted %d, want 5", lp.n)
	}
}

// Drop takes a session's records out of the queue, but the one the provider
// is being given; a wake that ended because its session is gone queues none.
func TestObserverDrop(t *testing.T) {
	lp := &blockingLogs{started: make(chan struct{}), release: make(chan struct{})}
	o := &Observer{Logs: lp}
	o.EnqueueLabels(5)
	recv(t, lp.started, "the first emit")
	o.Drop(journal.SessionKey{ID: "another"})
	o.EnqueueLabels(1)
	o.Drop(journal.SessionKey{}) // the labels' session
	for _, cause := range []error{journal.ErrErased, journal.ErrNotFound} {
		gone, cancel := context.WithCancelCause(context.Background())
		cancel(cause)
		o.EnqueueLabelsUnder(gone, 1)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	o.EnqueueLabelsUnder(canceled, 1) // its session goes on
	close(lp.release)
	flush(t, o)
	if lp.n != 2 {
		t.Fatalf("emitted %d, want 2: the first and the last", lp.n)
	}
}

// exitingLogs is a LoggerProvider that ends the goroutine it is called on,
// every time.
type exitingLogs struct {
	embedded.LoggerProvider
	given atomic.Int64
}

func (p *exitingLogs) Logger(string, ...log.LoggerOption) log.Logger {
	p.given.Add(1)
	runtime.Goexit()
	return nil
}

// A provider that ends its goroutine is given every record once, and each
// has then left the queue.
func TestObserverProviderEndsItsGoroutine(t *testing.T) {
	lp := &exitingLogs{}
	o := &Observer{Logs: lp}
	var left atomic.Int64
	o.EnqueueLabelsUnder(seam.WithRunning(context.Background(), func() func() {
		left.Add(1)
		return func() { left.Add(-1) }
	}), 5)
	flush(t, o)
	if lp.given.Load() != 5 || left.Load() != 0 {
		t.Fatalf("given %d records, %d still count; want 5, 0", lp.given.Load(), left.Load())
	}
}

// TestObserveSubagentRecords: each subagent call's child named is a
// subagent.call record, each child's result a subagent.result record, under
// the turn that made the call.
func TestObserveSubagentRecords(t *testing.T) {
	lp := &logCapture{}
	p := newDelegEnv(t, "memory")
	p.observe = observer(lp, true)
	p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), RunsAgent(testChildAgent))}
	p.parentModel = threeDelegations
	p.offer("m1", "delegate it")
	p.drive()
	flush(t, p.observe)
	calls, results := lp.events("weft.thread.subagent.call"), lp.events("weft.thread.subagent.result")
	if len(calls) != 3 || len(results) != 3 {
		t.Fatalf("subagent.call %d, subagent.result %d records; want 3 each", len(calls), len(results))
	}
	byCall := map[any]capturedRec{}
	for _, r := range results {
		wantBody(t, r, map[string]any{"kind": "subagent.result", "state": "answered"})
		byCall[r.body["call_id"]] = r
	}
	for _, r := range calls {
		wantBody(t, r, map[string]any{"kind": "subagent.call", "state": "accepted"})
		res, ok := byCall[r.body["call_id"]]
		if r.body["child_session"] == "" || !ok || r.body["receipt_id"] != res.body["receipt_id"] || r.body["child_session"] != res.body["child_session"] {
			t.Errorf("subagent.call %v, subagent.result %v: want the child, the call and one receipt id", r.body, res.body)
		}
	}
}

// TestObserveDeliveryRecord: a delivered answer is a subagent.result
// record saying how it was delivered (a turn, at rest), beside the
// receipt's; an Async call without delivery adds none.
func TestObserveDeliveryRecord(t *testing.T) {
	for _, deliver := range []bool{false, true} {
		lp := &logCapture{}
		p := deliverEnv(t, "memory", deliver)
		p.observe = observer(lp, true)
		_, ck := p.started()
		p.drive()
		flush(t, p.observe)
		var got []capturedRec
		for _, r := range lp.events("weft.thread.subagent.result") {
			if r.body["delivery"] != nil {
				got = append(got, r)
			}
		}
		if !deliver {
			if len(got) != 0 {
				t.Fatalf("without delivery: %d delivery records", len(got))
			}
			continue
		}
		if len(got) != 1 {
			t.Fatalf("delivery records %d, want 1", len(got))
		}
		wantBody(t, got[0], map[string]any{"kind": "subagent.result", "state": "answered", "delivery": "turn", "child_session": ck.ID})
	}
}

// TestObserveDeliveryRecordState: a delivered answer's subagent.result
// says what became of the child: a canceled child reads canceled, not
// answered.
func TestObserveDeliveryRecordState(t *testing.T) {
	lp := &logCapture{}
	p := deliverEnv(t, "memory", true)
	p.observe = observer(lp, true)
	step, ck := p.started()
	turn, err := ChildTurnID(p.k.ID, step)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (Inbox{Store: p.store}).Cancel(ctx, ck, user, "x1", turn); err != nil {
		t.Fatal(err)
	}
	p.drive()
	flush(t, p.observe)
	var got []capturedRec
	for _, r := range lp.events("weft.thread.subagent.result") {
		if r.body["delivery"] != nil {
			got = append(got, r)
		}
	}
	if len(got) != 1 {
		t.Fatalf("delivery records %d, want 1", len(got))
	}
	wantBody(t, got[0], map[string]any{"kind": "subagent.result", "state": "canceled", "delivery": "turn", "child_session": ck.ID})
}

// TestObserveWaitingCallCanceled: a waiting call a cancel closes has an
// approval.decision record saying so, though no decision was made.
func TestObserveWaitingCallCanceled(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, false)
	e := newEnv(t)
	w := e.workerB(nil)
	w.Observe = o
	e.offer("msg1", "refund order 7")
	e.wake(w)
	email := stepByName(t, e.fold(), ToolEmail)
	if _, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "x1", turnOf("msg1")); err != nil {
		t.Fatal(err)
	}
	w = e.workerB(nil)
	w.Observe = o
	e.wake(w)
	flush(t, o)
	wantBody(t, lp.one(t, "weft.thread.approval.decision"), map[string]any{
		"call_id": "c3", "wait_id": email.Wait.Head.WaitID, "outcome": ApprovalCanceled, "via": ViaCancel, "key_id": nil,
	})
}

// TestObserveDenyGrantUse: a call a deny grant refused is not logged as
// approved.
func TestObserveDenyGrantUse(t *testing.T) {
	lp := &logCapture{}
	o := observer(lp, false)
	e := newEnv(t)
	e.grant("g1", Grant{Tool: ToolEmail, Deny: true})
	w := e.workerB(nil)
	w.Observe = o
	e.offer("msg1", "refund order 7")
	e.wake(w)
	flush(t, o)
	wantBody(t, lp.one(t, "weft.thread.grant.use"), map[string]any{"call_id": "c3", "outcome": "denied", "uses": float64(1)})
}
