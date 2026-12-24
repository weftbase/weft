package otel_test

import (
	"context"
	"fmt"
	"log"
	"slices"
	"sync"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/otel"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// ContentThread is the kind Redact sees for a weft/thread session
// record's content fields — who decided, a deny reason, a steer's text
// (record contract §4, kind thread). Here a content-on destination
// redacts the decider's name; a content-off destination would receive
// the decision without either field, its ids and enums intact.
func ExampleContentThread() {
	var mu sync.Mutex
	var saw []string
	redact := func(kind weft.ContentKind, s string) string {
		if kind == otel.ContentThread {
			mu.Lock()
			saw = append(saw, s)
			mu.Unlock()
			if s == "agent-7" {
				return "[who]"
			}
		}
		return s
	}
	ctx := context.Background()
	p, err := otel.Start(ctx, otel.NoGlobal(), otel.NoEnv(), otel.Heartbeat(0),
		otel.Exporters(nil, &memLogs{}, otel.FirstParty()), otel.ContentLimits(otel.ContentConfig{Redact: redact}))
	if err != nil {
		log.Fatal(err)
	}
	refund := weft.Tool("refund", "Refund an order.", func(context.Context, struct{}) (string, error) {
		return "refunded", nil
	}, weft.RequireApproval())
	agt := weft.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "r1"}),
		wefttest.Say("I need a photo first."),
	), refund, weft.Name("support"), weft.LoggerProvider(p.LoggerProvider()), weft.TracerProvider(p.TracerProvider()))
	support, err := thread.Define("support", agt)
	if err != nil {
		log.Fatal(err)
	}
	store := thread.Memory()
	worker, err := thread.NewWorker(store, support)
	if err != nil {
		log.Fatal(err)
	}
	s := store.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, support); err != nil {
		log.Fatal(err)
	}
	_, _ = s.Send(ctx, weft.User("refund it"))
	_, _ = worker.Wake(ctx, s.Key()) // the turn parks at the refund
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if err := store.ToolApproval(open[0].ID).Deny(ctx, "need a photo", thread.Actor("agent-7")); err != nil {
		log.Fatal(err)
	}
	_, _ = worker.Wake(ctx, s.Key()) // the wake that applies the decision
	_ = p.Shutdown(ctx)
	slices.Sort(saw)
	fmt.Println(saw)
	// Output: [agent-7 need a photo]
}
