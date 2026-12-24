package core_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// ServeCallAs with a RunID reports the call as the loop does (rule 3): a
// ToolStart, then its ToolFinish with the returned text, and an
// execute_tool span carrying the run id; a call that did not run for
// want of an approval gets its ToolStart and no ToolFinish; with no
// RunID the call is silent.
func TestServeCallAsReportsACallWithARunID(t *testing.T) {
	var events []core.Event
	tp := newRecProvider()
	echo := core.Tool("echo", "Echoes.", func(context.Context, struct{}) (string, error) { return "", errors.New("echo failed") }, core.NoApproval())
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	agt := core.New(wefttest.Script(), echo, refund, core.TracerProvider(tp),
		core.Tap(func(_ context.Context, ev core.Event) { events = append(events, ev) }))
	ctx := context.Background()

	if _, err := seam.ServeCallAs(ctx, agt, core.ToolCallPart{ID: "c0", Name: "echo"}, core.Call{}); err == nil || len(events) != 0 {
		t.Fatalf("no RunID: err %v, events %+v", err, events)
	}
	if _, err := seam.ServeCallAs(ctx, agt, core.ToolCallPart{ID: "c1", Name: "echo"}, core.Call{RunID: "s1"}); err == nil {
		t.Fatal("echo did not fail")
	}
	want := []core.Event{
		core.ToolStart{RunID: "s1", Seq: 1, CallID: "c1", Name: "echo"},
		core.ToolFinish{RunID: "s1", Seq: 2, CallID: "c1", Name: "echo", Content: "echo failed", IsError: true},
	}
	if !reflect.DeepEqual(events, want) {
		t.Fatalf("events\n got %+v\nwant %+v", events, want)
	}
	span := tp.find(t, "execute_tool echo")
	if ended, _, _, _ := span.state(); !ended || span.attrsMap()["weft.run.id"] != "s1" {
		t.Fatalf("span ended %v, attrs %v", ended, span.attrsMap())
	}

	events = nil
	if _, err := seam.ServeCallAs(ctx, agt, core.ToolCallPart{ID: "c2", Name: "refund"}, core.Call{RunID: "s2"}); !errors.Is(err, core.ErrApprovalRequired) {
		t.Fatalf("refund: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("parked call events %+v, want its ToolStart alone", events)
	}
	span = tp.find(t, "execute_tool refund")
	if ended, _, _, _ := span.state(); !ended || span.attrsMap()["weft.tool.pending.source"] != "approval" {
		t.Fatalf("parked span ended %v, attrs %v", ended, span.attrsMap())
	}
}
