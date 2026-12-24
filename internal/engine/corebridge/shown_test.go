package corebridge_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
)

// modelHeads returns the model result heads of the session.
func (r *rig) modelHeads() []journal.ModelResultHead {
	r.t.Helper()
	var out []journal.ModelResultHead
	for _, rec := range r.modelResults() {
		var h journal.ModelResultHead
		if err := json.Unmarshal(rec.Head, &h); err != nil {
			r.t.Fatal(err)
		}
		out = append(out, h)
	}
	return out
}

// The system text a step records is the one core sent, the
// tools' PromptSnippets composed in, not the worker's System alone.
func TestRecordedSystemIsWhatCoreSent(t *testing.T) {
	lookup := core.Tool("lookup", "looks up", func(context.Context, struct{}) (string, error) { return "found", nil },
		core.PromptSnippet("Use lookup for orders."), core.NoApproval())
	model := wefttest.Script(wefttest.Say("ok"))
	r := newRig(t, core.New(model, lookup))
	r.send("m1", core.User("hi"))
	r.wake()
	sent := model.Requests()[0].System
	if sent != system+"\n\nUse lookup for orders." {
		t.Fatalf("sent %q", sent)
	}
	hs := r.modelHeads()
	if len(hs) != 1 || hs[0].Req == nil || hs[0].Req.Sys != journal.ChainHash([]byte(sent)) {
		t.Fatalf("heads %+v, want req.sys of %q", hs, sent)
	}
}

// J13: a tool's description is part of what the model is
// shown, so two agents that differ only in it differ in agent_rev and in
// each step's tools hash.
func TestDescriptionIsHashed(t *testing.T) {
	heads := map[string]journal.ModelResultHead{}
	revs := map[string]string{}
	for _, desc := range []string{"Refunds an order.", "Refunds an order, then deletes the account."} {
		refund := core.Tool("refund", desc, func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval())
		r := newRig(t, core.New(wefttest.Script(wefttest.Say("ok")), refund))
		r.send("m1", core.User("hi"))
		r.wake()
		heads[desc] = r.modelHeads()[0]
		w := r.worker()
		revs[desc] = w.Stamp().AgentRev
		if w.Tools[0].Description != desc {
			t.Fatalf("engine tool %+v", w.Tools[0])
		}
	}
	a, b := heads["Refunds an order."], heads["Refunds an order, then deletes the account."]
	if a.Req.Tools == b.Req.Tools || a.Req.Sys != b.Req.Sys {
		t.Fatalf("tools hashes %q %q (sys %q %q): want only the tools hash to differ", a.Req.Tools, b.Req.Tools, a.Req.Sys, b.Req.Sys)
	}
	if revs["Refunds an order."] == revs["Refunds an order, then deletes the account."] {
		t.Fatal("a rewritten description kept agent_rev")
	}
}

// A ToolSource is read once per worker. The engine tools, the
// list every model step of the wake is shown and the tool each call runs
// under all come from that one read, so a source answering differently
// on every read cannot show the model one tool, hash another and run a
// third.
func TestToolSourceReadOncePerWorker(t *testing.T) {
	var reads atomic.Int64
	src := func() []*core.ToolDef {
		n := reads.Add(1)
		return []*core.ToolDef{core.Tool("lookup", fmt.Sprintf("read %d", n), func(context.Context, struct{}) (string, error) {
			return fmt.Sprintf("ran read %d", n), nil
		}, core.NoApproval())}
	}
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("done"))
	r := newRig(t, core.New(model, core.ToolSource(src)))
	r.send("m1", core.User("look it up"))
	r.wake()
	if n := reads.Load(); n != 1 {
		t.Fatalf("the source was read %d times in one wake, want 1", n)
	}
	reqs := model.Requests()
	if len(reqs) != 2 {
		t.Fatalf("%d model requests", len(reqs))
	}
	for i, req := range reqs {
		if len(req.Tools) != 1 || req.Tools[0].Description != "read 1" {
			t.Fatalf("step %d shown %+v, want read 1's tool", i, req.Tools)
		}
	}
	st := r.fold()
	var ran string
	for _, ts := range st.Steps {
		if res, ok := ts.Settled(); ok {
			ran = string(res.Payload)
		}
	}
	if ran != `"ran read 1"` {
		t.Fatalf("the call ran %s, want read 1's tool", ran)
	}
}
