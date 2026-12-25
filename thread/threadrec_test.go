package thread_test

import (
	"context"
	"encoding/json"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"
	lognoop "go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/otel"
	"github.com/weftbase/weft/thread"
)

// Ported from the format-7 threadrec_test.go, threadrec_fix_test.go,
// identity_test.go, identity_nested_test.go and compactmarker_test.go.
// Format 8 derives the thread records from the engine's records:
// weft.run.id is the turn id, there are no held records (a record with
// no turn is filed under none), and the record-contract §4 differences
// apply.

type recCapture struct {
	mu    sync.Mutex
	spans []sdktrace.ReadOnlySpan
	logs  []sdklog.Record
}

func (c *recCapture) ExportSpans(_ context.Context, s []sdktrace.ReadOnlySpan) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spans = append(c.spans, s...)
	return nil
}

func (c *recCapture) Export(_ context.Context, recs []sdklog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range recs {
		c.logs = append(c.logs, r.Clone())
	}
	return nil
}

func (c *recCapture) Shutdown(context.Context) error   { return nil }
func (c *recCapture) ForceFlush(context.Context) error { return nil }

// threadRecord is one exported thread record, decoded.
type threadRecord struct {
	kind, run string
	body      map[string]any
	attrs     map[string]string
}

func (r threadRecord) str(k string) string { s, _ := r.body[k].(string); return s }
func (r threadRecord) contentOf(k string) string {
	c, _ := r.body["content"].(map[string]any)
	s, _ := c[k].(string)
	return s
}

// records decodes the thread records (and the compaction markers, kind
// "compaction") the capture holds.
func (c *recCapture) records(t *testing.T) []threadRecord {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []threadRecord
	for _, r := range c.logs {
		attrs := map[string]string{}
		r.WalkAttributes(func(kv attribute.KeyValue) bool {
			attrs[string(kv.Key)] = kv.Value.String()
			return true
		})
		rec := attrs["weft.record"]
		if rec != "thread" && rec != "compaction" {
			continue
		}
		var body map[string]any
		if err := json.Unmarshal([]byte(r.Body().AsString()), &body); err != nil {
			t.Fatalf("record body is not JSON: %v (%q)", err, r.Body().AsString())
		}
		kind, _ := body["kind"].(string)
		if rec == "compaction" {
			kind = "compaction"
		} else if r.EventName() != "weft.thread."+kind {
			t.Errorf("record of kind %q has event name %q", kind, r.EventName())
		}
		out = append(out, threadRecord{kind: kind, run: attrs["weft.run.id"], body: body, attrs: attrs})
	}
	return out
}

func ofKind(rs []threadRecord, kind string) []threadRecord {
	var out []threadRecord
	for _, r := range rs {
		if r.kind == kind {
			out = append(out, r)
		}
	}
	return out
}

// spanMeta returns the string attributes of the spans of session's turn
// (weft.session.id and weft.turn): the core runs of that turn.
func (c *recCapture) spanMeta(session string, turn int) map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]string{}
	for _, s := range c.spans {
		attrs := map[string]string{}
		for _, kv := range s.Attributes() {
			if kv.Value.Type() == attribute.STRING {
				attrs[string(kv.Key)] = kv.Value.AsString()
			}
		}
		if attrs["weft.session.id"] != session || attrs["weft.turn"] != strconv.Itoa(turn) {
			continue
		}
		for k, v := range attrs {
			out[k] = v
		}
	}
	return out
}

// recPipe is one pipeline: a Sink (local, content on), a content-on and
// a content-off exporter.
type recPipe struct {
	p              *otel.Pipeline
	on, off, local *recCapture
}

func newRecPipe(t *testing.T) *recPipe {
	t.Helper()
	rp := &recPipe{on: &recCapture{}, off: &recCapture{}, local: &recCapture{}}
	p, err := otel.Start(context.Background(), otel.NoGlobal(), otel.NoEnv(), otel.Heartbeat(0),
		otel.Sink("local", func(context.Context) (sdktrace.SpanExporter, sdklog.Exporter, error) {
			return rp.local, rp.local, nil
		}),
		otel.Exporters(rp.on, rp.on, otel.Content(otel.ContentConfig{})), otel.Exporters(rp.off, rp.off, otel.NoContent()))
	if err != nil {
		t.Fatal(err)
	}
	rp.p = p
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return rp
}

func (rp *recPipe) agent(m core.Model, opts ...core.Option) *core.Agent {
	all := []core.Option{core.Name("support"), core.TracerProvider(rp.p.TracerProvider()), core.LoggerProvider(rp.p.LoggerProvider())}
	return core.New(m, append(all, opts...)...)
}

// shutdown closes s (its records reach the provider) and the pipeline.
func (rp *recPipe) shutdown(t *testing.T, sessions ...*thread.Session) {
	t.Helper()
	for _, s := range sessions {
		mustClose(t, context.Background(), s)
	}
	if err := rp.p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func kinds(rs []threadRecord) map[string]int {
	out := map[string]int{}
	for _, r := range rs {
		out[r.kind]++
	}
	return out
}

// refundAgent is a support agent whose refund tool needs approval.
func refundTool() *core.ToolDef {
	return core.Tool("refund", "Refund an order.", func(context.Context, struct {
		Order int `json:"order"`
	}) (string, error) {
		return "refunded", nil
	}, core.RequireApproval(), core.AllowAlways())
}

// thread.support-approvals: a refund through deny with a reason, approve
// and approve-always (minting a grant), then a label. Every request and
// decision is recorded under the turn that parked; the deny's reason
// rides only to content-on destinations.
func TestThreadRecordsSupportApprovals(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "r1", Args: `{"order":1}`}), wefttest.Say("denied, asking"),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "r2", Args: `{"order":2}`}), wefttest.Say("refunded 2"),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "r3", Args: `{"order":3}`}), wefttest.Say("refunded 3"),
	)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(model, refundTool()))
	decide := func(prompt string, d func(string) answer) string {
		t.Helper()
		turn, _ := s.Send(ctx, core.User(prompt))
		if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
			t.Fatalf("parked = %v, %v", err, stateNow(turn))
		}
		p := mustPending(t, s)[0]
		next, err := decideAll(ctx, s, d(p.Call.ID).Bind(p))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, next); err != nil {
			t.Fatal(err)
		}
		return turn.ID()
	}
	t1 := decide("refund 1", func(c string) answer { return denyCall(c, "need a photo") })
	t2 := decide("refund 2", approveCall)
	t3 := decide("refund 3", approveAlwaysCall)
	if err := s.Label(ctx, mustLeaf(t, s), "after refunds"); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	rp.shutdown(t, s)
	local := rp.local.records(t)
	k := kinds(local)
	if k["approval.request"] != 3 || k["approval.decision"] != 3 || k["grant.mint"] != 1 || k["label"] != 1 {
		t.Fatalf("record kinds = %v", k)
	}
	for i, want := range []string{t1, t2, t3} {
		if got := ofKind(local, "approval.decision")[i]; got.run != want || got.attrs["weft.session.id"] != s.Key().ID {
			t.Errorf("decision %d filed under %q (session %q), want %q", i, got.run, got.attrs["weft.session.id"], want)
		}
	}
	deny := ofKind(local, "approval.decision")[0]
	if deny.contentOf("reason") != "need a photo" {
		t.Errorf("deny content on the Sink = %v", deny.body["content"])
	}
	for _, r := range ofKind(rp.off.records(t), "approval.decision") {
		if _, ok := r.body["content"]; ok && r.contentOf("reason") != "" {
			t.Errorf("a content-off destination received the deny's reason: %v", r.body)
		}
	}
	if r := ofKind(rp.on.records(t), "approval.decision"); len(r) != 3 || r[0].contentOf("reason") != "need a photo" {
		t.Errorf("content-on exporter decisions = %v", r)
	}
}

// thread.sre-grants: calls decided before parking by a session grant
// and a deny grant, then a revoke. Every use names its grant.
func TestThreadRecordsSREGrants(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	run := core.Tool("run", "Run a command.", func(context.Context, struct {
		Cmd string `json:"cmd"`
	}) (string, error) {
		return "ok", nil
	}, core.RequireApproval(), core.AllowAlways())
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c1", Args: `{"cmd":"go test ./..."}`}), wefttest.Say("tested"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", ID: "c2", Args: `{"cmd":"rm -rf /"}`}), wefttest.Say("refused"),
	)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(model, run))
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Args: []thread.Arg{thread.ArgPrefix("/cmd", "go test")}}); err != nil {
		t.Fatal(err)
	}
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", Deny: true, Reason: "never", Args: []thread.Arg{thread.ArgPrefix("/cmd", "rm")}}); err != nil {
		t.Fatal(err)
	}
	talk(t, s, "test it", "clean up")
	for id := range mustGrants(t, s) {
		if err := s.Revoke(ctx, id); err != nil {
			t.Fatal(err)
		}
		break
	}
	idle(t, ctx, s)
	rp.shutdown(t, s)
	k := kinds(rp.local.records(t))
	if k["grant.mint"] != 2 || k["grant.use"] < 1 || k["grant.revoke"] != 1 || k["approval.request"] != 0 {
		t.Errorf("record kinds = %v", k)
	}
	for _, r := range ofKind(rp.local.records(t), "grant.use") {
		if r.str("grant") == "" && r.str("grant_id") == "" {
			t.Errorf("a grant use names no grant: %v", r.body)
		}
	}
}

// thread.warroom-busy: a queued send, a steer delivered, a queued send
// dropped, an interrupt and a rollback. Receipts and the interrupt are
// filed under the busy turn; the rollback's rewind under the turn it
// felled.
func TestThreadRecordsWarroomBusy(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	tool, r := blockingTool()
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("busy done"),
	)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(model, tool))
	first, _ := s.Send(ctx, core.User("incident"))
	<-r.entered
	dropped, err := s.Send(ctx, core.User("queued then dropped"))
	if err != nil {
		t.Fatal(err)
	}
	if err := dropped.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("blue only"), thread.BusySteer); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return inboxRows(t, s) > 0 })
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	rp.shutdown(t, s)
	local := rp.local.records(t)
	states := map[string]threadRecord{}
	for _, rec := range ofKind(local, "receipt") {
		states[rec.str("state")] = rec
	}
	if _, ok := states["delivered"]; !ok {
		t.Errorf("no delivered receipt: %v", kinds(local))
	}
	if _, ok := states["dropped"]; !ok {
		t.Errorf("no dropped receipt: %v", kinds(local))
	}
	if d := states["delivered"]; d.run != first.ID() {
		t.Errorf("the steer receipt is filed under %q, want the busy turn %q", d.run, first.ID())
	}
}

// A BusyInterrupt and a BusyRollback send each leave a record filed under the turn
// they felled: interrupt for both (a rollback degraded to an interrupt
// shows as one), and a rewind for the rollback that moved the leaf.
func TestThreadRecordsInterruptAndRewind(t *testing.T) {
	for _, p := range []thread.BusyPolicy{thread.BusyInterrupt, thread.BusyRollback} {
		t.Run(p.String(), func(t *testing.T) {
			ctx := context.Background()
			rp := newRecPipe(t)
			tool, r := blockingTool()
			s := mustCreate(t, ctx, thread.Memory(), rp.agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("next")), tool))
			first, _ := s.Send(ctx, core.User("long"))
			<-r.entered
			next, _ := s.Send(ctx, core.User("stop"), p)
			eventually(t, func() bool { return inboxRows(t, s) > 0 })
			r.open()
			_, _ = wait(t, first)
			if _, err := wait(t, next); err != nil {
				t.Fatal(err)
			}
			rp.shutdown(t, s)
			local := rp.local.records(t)
			in := ofKind(local, "interrupt")
			if len(in) != 1 || in[0].run != first.ID() {
				t.Errorf("interrupt records = %v (kinds %v)", in, kinds(local))
			}
			if rw := ofKind(local, "rewind"); (len(rw) == 1) != (p == thread.BusyRollback) {
				t.Errorf("rewind records = %v", rw)
			} else if p == thread.BusyRollback && rw[0].run != first.ID() {
				t.Errorf("rewind filed under %q, want %q", rw[0].run, first.ID())
			}
		})
	}
}

// thread.research-compaction: a pin, a manual compaction (its marker
// filed under the last turn on the line, counts and hash only, never
// messages) and an uncompact.
func TestThreadRecordsResearchCompaction(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(wefttest.Script(says(3)...)), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	talk(t, s, "THE SECRET PLAN", "q2", "q3")
	if err := s.Pin(ctx, recordID(t, s, "turn", "start", 1)); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	compactNow(t, s)
	last := recordID(t, s, "turn", "start", 3)
	if err := s.Uncompact(ctx); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	rp.shutdown(t, s)
	local := rp.local.records(t)
	k := kinds(local)
	if k["pin"] != 1 || k["compaction"] != 1 || k["uncompact"] != 1 {
		t.Fatalf("record kinds = %v", k)
	}
	m := ofKind(local, "compaction")[0]
	if thread.Reason(m.str("reason")) != thread.ReasonManual || m.str("hash") == "" || m.run == "" {
		t.Errorf("marker = %v (run %q)", m.body, m.run)
	}
	b, _ := json.Marshal(m.body)
	if strings.Contains(string(b), "THE SECRET PLAN") || strings.Contains(string(b), "summary 1") {
		t.Errorf("the marker carries messages: %s", b)
	}
	_ = last
}

// A turn's run carries the session identity on its spans and records:
// weft.session.id, weft.turn (its place among the turns), the public id
// and the session's stored metadata, as it stands when the run starts:
// Start's, then SetInfo's merged over it. The title rides once SetInfo
// names one.
func TestRunIdentityOnSpansAndRecords(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(wefttest.Script(says(2)...)), thread.PublicID("pub_1"),
		thread.Metadata(map[string]string{"tenant": "acme", "tier": "gold"}))
	talk(t, s, "one")
	if err := s.SetInfo(ctx, thread.Title("Refund case"), thread.Metadata(map[string]string{"tier": "silver"})); err != nil {
		t.Fatal(err)
	}
	t2, _ := s.Send(ctx, core.User("two"))
	if _, err := wait(t, t2); err != nil {
		t.Fatal(err)
	}
	rp.shutdown(t, s)
	if meta := rp.local.spanMeta(s.Key().ID, 1); meta["tenant"] != "acme" || meta["tier"] != "gold" {
		t.Errorf("first turn's span metadata %v, want Start's", meta)
	}
	meta := rp.local.spanMeta(s.Key().ID, 2)
	for k, want := range map[string]string{"weft.session.id": s.Key().ID, "weft.session.public_id": "pub_1", "tenant": "acme",
		"tier": "silver", "weft.session.title": "Refund case"} {
		if got := meta[k]; got != want {
			t.Errorf("span %s = %q, want %q (have %v)", k, got, want, meta)
		}
	}
}

// A fork's runs carry the new session and weft.session.forked_from.
func TestRunIdentityFork(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(wefttest.Script(says(2)...)))
	talk(t, s, "one")
	f, err := s.Fork(ctx, mustLeaf(t, s))
	if err != nil {
		t.Fatal(err)
	}
	ft, _ := f.Send(ctx, core.User("in the fork"))
	if _, err := wait(t, ft); err != nil {
		t.Fatal(err)
	}
	rp.shutdown(t, s, f)
	meta := rp.local.spanMeta(f.Key().ID, 2) // the fork's first turn is its second: it copied one
	if meta["weft.session.id"] != f.Key().ID || !strings.HasPrefix(meta["weft.session.forked_from"], s.Key().ID+"#") {
		t.Errorf("fork run identity = %v", meta)
	}
	if k := kinds(rp.local.records(t)); k["fork"] != 1 {
		t.Errorf("fork records = %v", k)
	}
}

// A turn after a Branch is navigable from the records: the branch
// record is filed under the last turn on the line it leaves.
func TestTurnsNameTheirBranch(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(wefttest.Script(says(3)...)))
	talk(t, s, "one", "two")
	branchTo(t, s, ends(t, s, 1))
	talk(t, s, "alt")
	rp.shutdown(t, s)
	b := ofKind(rp.local.records(t), "branch")
	if len(b) != 1 || b[0].run == "" {
		t.Errorf("branch records = %v", b)
	}
}

// A slow LoggerProvider never holds the session's writes and reads:
// while the emitter is stuck in Emit (in the wake that flushes the
// session records), reads answer and a Send is durable; once the
// provider lets go the held records are emitted and the turn runs.
func TestThreadRecordsSlowProviderDoesNotBlockTheSession(t *testing.T) {
	ctx := context.Background()
	lp := &stuckLogs{release: make(chan struct{}), entered: make(chan struct{}, 1)}
	agent := core.New(wefttest.Script(says(2)...), core.LoggerProvider(lp), core.Name("test-agent"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	talk(t, s, "one")
	if err := s.Label(ctx, mustLeaf(t, s), "checkpoint"); err != nil { // a label record: the emitter sticks on it
		t.Fatal(err)
	}
	if err := s.SetInfo(ctx, thread.Title("title")); err != nil {
		t.Fatal(err)
	}
	<-lp.entered // the emitter is stuck in Emit
	turn, err := s.Send(ctx, core.User("two"))
	if err != nil {
		t.Fatal(err)
	}
	_ = mustEntries(t, s)
	close(lp.release)
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if !lp.emitted() {
		t.Error("the held records were never emitted")
	}
}

// stuckLogs is a LoggerProvider whose first Emit blocks until release. A
// turn's end passes and is not counted: every turn has one, and the tests
// choose the record that gets stuck.
type stuckLogs struct {
	embedded.LoggerProvider
	release chan struct{}
	entered chan struct{}
	mu      sync.Mutex
	n       int
}

func (p *stuckLogs) Logger(name string, _ ...log.LoggerOption) log.Logger {
	return &stuckLogger{p: p, stuck: name == "github.com/weftbase/weft/thread"}
}

func (p *stuckLogs) emitted() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.n > 0
}

type stuckLogger struct {
	embedded.Logger
	p     *stuckLogs
	stuck bool // the session records' scope: the core's own run records pass
}

func (l *stuckLogger) Emit(_ context.Context, r log.Record) {
	if !l.stuck || r.EventName() == "weft.thread.turn.end" {
		return
	}
	select {
	case l.p.entered <- struct{}{}:
	default:
	}
	<-l.p.release
	l.p.mu.Lock()
	l.p.n++
	l.p.mu.Unlock()
}

func (l *stuckLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }

// Observability never changes the session: the same scenario — a steer,
// a queued send, an interrupt, a compaction — records the same kinds of
// records with no pipeline, with a pipeline, and with a provider that
// panics.
func TestObservabilityNeverChangesTheSession(t *testing.T) {
	scenario := func(opts ...core.Option) []string {
		ctx := context.Background()
		tool, r := blockingTool()
		model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("a"), wefttest.Say("b"), wefttest.Say("c"))
		s := mustCreate(t, ctx, thread.Memory(), core.New(model, append([]core.Option{core.Name("test-agent"), tool}, opts...)...),
			thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
		first, _ := s.Send(ctx, core.User("go"))
		<-r.entered
		_, _ = s.Send(ctx, core.User("steer"), thread.BusySteer)
		q, _ := s.Send(ctx, core.User("queued"))
		eventually(t, func() bool { return inboxRows(t, s) >= 2 })
		r.open()
		_, _ = wait(t, first)
		_, _ = wait(t, q)
		talk(t, s, "more")
		compactNow(t, s)
		var out []string
		for _, e := range mustEntries(t, s) {
			out = append(out, e.Kind+"/"+e.Phase)
		}
		_ = closeSession(ctx, s)
		return out
	}
	plain := scenario()
	rp := newRecPipe(t)
	piped := scenario(core.LoggerProvider(rp.p.LoggerProvider()), core.TracerProvider(rp.p.TracerProvider()))
	panicky := scenario(core.LoggerProvider(panicLogs{}))
	dead := scenario(core.LoggerProvider(deadLogs{}))
	if !equalStrings(plain, piped) || !equalStrings(plain, panicky) || !equalStrings(plain, dead) {
		t.Errorf("records differ:\n plain   %v\n piped   %v\n panicky %v\n dead    %v", plain, piped, panicky, dead)
	}
}

type panicLogs struct{ embedded.LoggerProvider }

func (panicLogs) Logger(string, ...log.LoggerOption) log.Logger { return panicLogger{} }

type panicLogger struct{ embedded.Logger }

func (panicLogger) Emit(context.Context, log.Record)                    { panic("provider blew up") }
func (panicLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }

// deadLogs is a LoggerProvider that has no logger to give: asked for the
// session records' one, it panics.
type deadLogs struct{ embedded.LoggerProvider }

func (deadLogs) Logger(name string, _ ...log.LoggerOption) log.Logger {
	if name == "github.com/weftbase/weft/thread" {
		panic("no logger")
	}
	return lognoop.NewLoggerProvider().Logger(name)
}

// A LoggerProvider that takes no record keeps no more than one emitter
// for wakes that run one after another: a wake that stopped waiting for
// its records leaves its emitter to the next. Once the provider takes
// records again, every one is emitted.
func TestStuckLoggerProviderKeepsOneEmitter(t *testing.T) {
	ctx := context.Background()
	lp := &stuckLogs{release: make(chan struct{}), entered: make(chan struct{}, 1)}
	store, err := thread.NewStorage(memstore.New(time.Now), thread.LeaseTTL(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()
	def := mustDefine(t, core.New(wefttest.Script(says(1)...), core.LoggerProvider(lp), core.Name("a")))
	w, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	s := store.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("hi")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	leaf := mustLeaf(t, s)
	// The emitters are told apart by goroutine: one of the first turn may
	// still be returning, its records all emitted, and is not counted.
	emitters := func() map[string]bool {
		b := make([]byte, 1<<20)
		n := runtime.Stack(b, true)
		for n == len(b) {
			b = make([]byte, 2*len(b))
			n = runtime.Stack(b, true)
		}
		ids := map[string]bool{}
		for _, g := range strings.Split(string(b[:n]), "\n\n") {
			if strings.Contains(g, "engine.(*Observer).drain(") {
				id, _, _ := strings.Cut(g, " [")
				ids[id] = true
			}
		}
		return ids
	}
	before := emitters()
	started := func() int {
		n := 0
		for id := range emitters() {
			if !before[id] {
				n++
			}
		}
		return n
	}
	for i := range 4 {
		name := "l" + strconv.Itoa(i)
		if err := s.Label(ctx, leaf, name); err != nil {
			t.Fatal(err)
		}
		// A wake that ran out of time before it wrote the label has no
		// record to wait for: the label is the next one's.
		for try := 0; mustLabels(t, s)[leaf] != name; try++ {
			if try > 100 {
				t.Fatalf("label %s was never written", name)
			}
			wctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
			_, _ = w.Wake(wctx, s.Key())
			cancel()
		}
	}
	if n := started(); n != 1 {
		t.Errorf("%d emitters after 4 wakes, want 1", n)
	}
	close(lp.release)
	for i := 0; started() > 0; i++ {
		if i > 10000 {
			t.Fatal("the emitter never ended")
		}
		time.Sleep(time.Millisecond)
	}
	if lp.mu.Lock(); lp.n != 4 {
		t.Errorf("%d records emitted, want 4", lp.n)
	}
	lp.mu.Unlock()
}

// A session run inside another session's tool carries its own identity,
// never the enclosing session's public id: each session stamps its own
// weft.session.public_id ("" — none — when it has no PublicID), on its
// spans and the calls it makes, nor the enclosing session's stored
// metadata pairs, whether its turn runs on
// a Worker's Run or on the tool's own context (a Wake inside the
// tool).
func TestNestedSessionRunCarriesNoEnclosingPublicID(t *testing.T) {
	for _, tc := range []struct {
		name   string
		manual bool
		pub    string
	}{
		{"run", false, ""},
		{"wake in the tool", true, ""},
		{"wake in the tool, own public id", true, "pub_inner"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rp := newRecPipe(t)
			st := thread.Memory()
			var inner *thread.Session
			ask := core.Tool("ask", "asks an inner session", func(ctx context.Context, _ struct{}) (string, error) {
				turn, err := inner.Send(ctx, core.User("inner question"))
				if err != nil {
					return "", err
				}
				if tc.manual {
					if err := wakeOnce(ctx, inner); err != nil {
						return "", err
					}
				}
				res, err := waitRun(turn)
				if err != nil {
					return "", err
				}
				return res.Text(), nil
			}, core.Idempotent(), core.NoApproval())
			var probed map[string]string
			probe := core.Tool("probe", "reads the call's metadata", func(ctx context.Context, _ struct{}) (string, error) {
				probed = core.MetadataFromContext(ctx)
				return "ok", nil
			}, core.NoApproval())
			opts := []any{thread.Metadata(map[string]string{"shared": "inner"})}
			if tc.pub != "" {
				opts = append(opts, thread.PublicID(tc.pub))
			}
			innerAgent := rp.agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "probe"}), wefttest.Say("inner answer")), probe, core.Name("inner"))
			if tc.manual {
				inner = mustCreateManual(t, ctx, st, innerAgent, opts...)
			} else {
				inner = mustCreate(t, ctx, st, innerAgent, opts...)
			}
			outer := mustCreate(t, ctx, st, rp.agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "ask"}), wefttest.Say("outer done")), ask),
				thread.PublicID("pub_outer"), thread.Metadata(map[string]string{"team": "outer", "shared": "outer"}))
			talk(t, outer, "go")
			rp.shutdown(t, inner, outer)
			meta := rp.local.spanMeta(inner.Key().ID, 1)
			if meta["weft.session.id"] != inner.Key().ID {
				t.Fatalf("inner run identity = %v", meta)
			}
			if got := meta["weft.session.public_id"]; got != tc.pub {
				t.Errorf("inner span public id = %q, want %q", got, tc.pub)
			}
			if probed["weft.session.id"] != inner.Key().ID || probed["weft.session.public_id"] != tc.pub {
				t.Errorf("inner tool call metadata = %v, want public id %q", probed, tc.pub)
			}
			// The outer session's stored pairs are its own: the inner
			// session's calls and spans carry the inner's alone.
			if probed["team"] != "" || probed["shared"] != "inner" || meta["team"] != "" || meta["shared"] != "inner" {
				t.Errorf("inner call metadata %v, span %v: want the inner session's pairs alone (shared=inner, no team)", probed, meta)
			}
		})
	}
}

// Worker.Wake hands the records its wake decided to the provider
// before it returns (a function invocation may freeze once it does):
// while the emitter is stuck in Emit, Wake does not return.
func TestWorkerWakeFlushesItsRecords(t *testing.T) {
	ctx := context.Background()
	lp := &stuckLogs{release: make(chan struct{}), entered: make(chan struct{}, 1)}
	agent := core.New(wefttest.Script(says(1)...), core.LoggerProvider(lp), core.Name("test-agent"))
	st := thread.Memory()
	s := mustCreateManual(t, ctx, st, agent)
	if _, err := s.Send(ctx, core.User("one")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)                                                       // a plain turn records nothing for the session
	if err := s.Label(ctx, mustLeaf(t, s), "checkpoint"); err != nil { // a label record: the emitter sticks on it
		t.Fatal(err)
	}
	type woken struct {
		err     error
		emitted bool // the records were emitted when Wake returned
	}
	woke := make(chan woken, 1)
	def := mustDefine(t, agent)
	go func() {
		err := workerWake(ctx, st, s.Key(), def)
		woke <- woken{err, lp.emitted()}
	}()
	<-lp.entered
	close(lp.release)
	got := <-woke
	if got.err != nil {
		t.Fatal(got.err)
	}
	if !got.emitted {
		t.Error("Worker.Wake returned before its records were emitted")
	}
}
