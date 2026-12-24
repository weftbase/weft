package otel_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/otel"
	"github.com/weftbase/weft/wefttest"
)

// The journal engine's session records (engine.Observer) keep the
// thread record shape this package redacts: weft.record thread, the
// content strings under the body's "content" object. A content-on
// destination redacts them with ContentThread — here the deny's reason
// and the decider — and the ids and enums ride as they are.
func TestEngineThreadRecordsAreRedacted(t *testing.T) {
	var mu sync.Mutex
	var saw []string
	redact := func(kind weft.ContentKind, s string) string {
		if kind == otel.ContentThread {
			mu.Lock()
			saw = append(saw, s)
			mu.Unlock()
			return strings.ToUpper(s)
		}
		return s
	}
	ctx := context.Background()
	logs := &memLogs{}
	p, err := otel.Start(ctx, otel.NoGlobal(), otel.NoEnv(), otel.Heartbeat(0),
		otel.Exporters(nil, logs, otel.FirstParty()), otel.ContentLimits(otel.ContentConfig{Redact: redact}))
	if err != nil {
		t.Fatal(err)
	}
	refund := weft.Tool("refund", "Refund an order.", func(context.Context, struct{}) (string, error) {
		return "refunded", nil
	}, weft.RequireApproval())
	agt := weft.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "r1"}),
		wefttest.Say("I need a photo first."),
	), refund, weft.LoggerProvider(p.LoggerProvider()), weft.TracerProvider(p.TracerProvider()))

	store := memstore.New(time.Now)
	h, err := store.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", KeyRef: "k", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{ID: h.ID}
	set, err := seam.ReadTools(agt)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := corebridge.Tools(agt, set)
	if err != nil {
		t.Fatal(err)
	}
	obs := corebridge.Observer(agt)
	w := engine.Worker{Store: store, Model: corebridge.Model{Agent: agt, Tools: set}, Tools: tools, Keyring: map[string][]byte{"k": []byte("salt")},
		Holder: "w1", TTL: time.Minute, Observe: obs}
	in := engine.Inbox{Store: store}
	if _, _, err := in.Send(ctx, k, engine.Verified("agent-7"), "m1", weft.User("refund it")); err != nil {
		t.Fatal(err)
	}
	if err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	recs, err := store.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := engine.Fold(k.ID, recs)
	if err != nil {
		t.Fatal(err)
	}
	var wait *engine.Wait
	for _, ts := range st.Steps {
		if ts.Open() {
			wait = ts.Wait
		}
	}
	if wait == nil {
		t.Fatal("no open wait")
	}
	d := engine.DecisionFor(wait, engine.OutcomeDeny)
	d.Reason = "need a photo"
	if _, err := in.Decide(ctx, k, engine.Verified("agent-7"), "d1", d, engine.SigningKey{}); err != nil {
		t.Fatal(err)
	}
	if err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	<-obs.Idle()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	logs.mu.Lock()
	defer logs.mu.Unlock()
	var body map[string]any
	for _, r := range logs.recs {
		if r.EventName() == "weft.thread.approval.decision" {
			if attr(r, "weft.record") != "thread" || attr(r, "weft.content") != "full" {
				t.Errorf("decision attributes: record %q content %q", attr(r, "weft.record"), attr(r, "weft.content"))
			}
			if err := json.Unmarshal([]byte(r.Body().AsString()), &body); err != nil {
				t.Fatal(err)
			}
		}
	}
	c, _ := body["content"].(map[string]any)
	if body["outcome"] != "deny" || body["call_id"] != "r1" || c["reason"] != "NEED A PHOTO" || c["who"] != "AGENT-7" {
		t.Fatalf("decision body %v", body)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(saw) != 2 {
		t.Errorf("Redact saw %q, want the reason and the decider", saw)
	}
}
