package corebridge_test

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
)

// idLogs keeps the attributes of every record emitted through it.
type idLogs struct {
	embedded.LoggerProvider

	mu   sync.Mutex
	recs []map[string]string
}

func (p *idLogs) Logger(string, ...log.LoggerOption) log.Logger { return &idLogger{p: p} }

type idLogger struct {
	embedded.Logger

	p *idLogs
}

func (l *idLogger) Emit(_ context.Context, r log.Record) {
	m := map[string]string{"event": r.EventName()}
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		m[string(kv.Key)] = kv.Value.String()
		return true
	})
	l.p.mu.Lock()
	defer l.p.mu.Unlock()
	l.p.recs = append(l.p.recs, m)
}

func (l *idLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }

func (p *idLogs) where(f func(map[string]string) bool) []map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []map[string]string
	for _, r := range p.recs {
		if f(r) {
			out = append(out, r)
		}
	}
	return out
}

// TestRunIdentityOnCoreRecords (thread's TestRunIdentityOnSpansAndRecords
// at engine level): every core run the bridge makes for a turn — each
// model step a run of its own — and every served call carries the
// session identity on its records (a served call on its context):
// weft.session.id, weft.turn (the
// turn's place in the session) and the session's stored metadata;
// the turn's session records (a parked call, its
// decision) go through the agent's provider under the turn's id.
func TestRunIdentityOnCoreRecords(t *testing.T) {
	lp := &idLogs{}
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) {
		return "refunded", nil
	}, core.RequireApproval(), core.IdempotentByKey())
	model := wefttest.Script(
		wefttest.Say("hello"),
		wefttest.ToolCalls(wefttest.Call{Name: "refund"}), wefttest.Say("done"))
	var mu sync.Mutex
	var served []map[string]string // the metadata on each served call's ToolStart
	tap := core.Tap(func(ctx context.Context, ev core.Event) {
		if _, ok := ev.(core.ToolStart); ok {
			mu.Lock()
			served = append(served, core.MetadataFromContext(ctx))
			mu.Unlock()
		}
	})
	agent := core.New(model, refund, core.Name("support"), core.LoggerProvider(lp), tap)
	r := newRig(t, agent)
	obs := corebridge.Observer(agent)
	if _, err := (engine.Inbox{Store: r.store}).SetInfo(ctx, r.k, user, "i1", "", map[string]string{"tenant": "acme"}); err != nil {
		t.Fatal(err)
	}
	wake := func() {
		t.Helper()
		w := r.worker()
		w.Observe = obs
		if err := w.Wake(ctx, r.k); err != nil {
			t.Fatal(err)
		}
	}
	r.send("m1", core.User("hi"))
	wake()
	r.send("m2", core.User("refund it"))
	wake()
	var wait *engine.Wait
	for _, ts := range r.fold().Steps {
		if ts.Open() {
			wait = ts.Wait
		}
	}
	if wait == nil {
		t.Fatal("no open wait")
	}
	if _, err := (engine.Inbox{Store: r.store}).Decide(ctx, r.k, user, "d1", engine.DecisionFor(wait, engine.OutcomeApprove),
		engine.SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	wake()
	<-obs.Idle()

	starts := lp.where(func(m map[string]string) bool { return m["weft.event.type"] == "run_start" })
	if len(starts) != 3 {
		t.Fatalf("run_start records %d, want one per model step (3)", len(starts))
	}
	for i, want := range []string{"1", "2", "2"} {
		if starts[i]["weft.turn"] != want {
			t.Errorf("run_start %d: weft.turn %q, want %q", i, starts[i]["weft.turn"], want)
		}
	}
	coreRecs := lp.where(func(m map[string]string) bool { return m["weft.record"] != "thread" })
	if len(coreRecs) == 0 {
		t.Fatal("no core records")
	}
	for _, m := range coreRecs {
		if m["weft.session.id"] != "s1" || m["tenant"] != "acme" {
			t.Errorf("core record %v: no session identity", m)
		}
	}
	mu.Lock()
	if len(served) != 1 || served[0]["weft.turn"] != "2" || served[0]["weft.session.id"] != "s1" {
		t.Errorf("served calls' metadata %v, want one under turn 2", served)
	}
	mu.Unlock()
	turn2 := r.fold().Turns[1].ID
	for _, ev := range []string{"weft.thread.approval.request", "weft.thread.approval.decision"} {
		got := lp.where(func(m map[string]string) bool { return m["event"] == ev })
		if len(got) != 1 {
			t.Fatalf("%s records %d", ev, len(got))
		}
		m := got[0]
		if m["weft.run.id"] != turn2 || m["weft.turn"] != strconv.Itoa(2) || m["gen_ai.agent.name"] != "support" ||
			m["weft.session.id"] != "s1" || m["tenant"] != "acme" {
			t.Errorf("%s attributes %v", ev, m)
		}
	}
}
