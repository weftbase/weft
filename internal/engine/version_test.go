package engine_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// Version-change scenarios (decision 6; J8, J13).

// deployed is workerB redeployed: another system prompt and build, with
// the tools edit applied to scenario B's tools.
func (e *env) deployed(system, build string, edit func([]Tool) []Tool) Worker {
	w := e.workerB(nil)
	w.System, w.Build = system, build
	if edit != nil {
		w.Tools = edit(w.Tools)
	}
	return w
}

// parkV1 runs scenario B's first wake on build b1 with prompt v1: the
// email call waits for approval.
func parkV1(t *testing.T, e *env) (*Wait, journal.Stamp) {
	t.Helper()
	e.offer("msg1", "refund order 7")
	w1 := e.deployed("v1", "b1", nil)
	e.wake(w1)
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	if !email.Open() {
		t.Fatalf("email %+v, want parked", email)
	}
	want := w1.Stamp()
	if got := s.Turn().Stamp; got != want || got.LoopProto != LoopProto || got.Build != "b1" || !strings.HasPrefix(got.AgentRev, "h1:") {
		t.Fatalf("turn stamp %+v, want %+v", got, want)
	}
	return email.Wait, want
}

func adoptHead(t *testing.T, rs []journal.StoredRecord) (journal.StoredRecord, journal.TurnAdoptHead) {
	t.Helper()
	var out []journal.StoredRecord
	for _, r := range rs {
		if r.Kind == journal.KindTurn && r.Phase == journal.PhaseAdopt {
			out = append(out, r)
		}
	}
	if len(out) != 1 {
		t.Fatalf("%d adopt records, want 1: %v", len(out), shape(rs))
	}
	var h journal.TurnAdoptHead
	if err := DecodeHead(out[0].Head, &h); err != nil {
		t.Fatal(err)
	}
	if out[0].Flags&journal.FlagCritical == 0 {
		t.Fatal("adopt record is not critical")
	}
	return out[0], h
}

func modelHeads(t *testing.T, rs []journal.StoredRecord) []journal.ModelResultHead {
	t.Helper()
	var out []journal.ModelResultHead
	for _, r := range recsOf(rs, journal.KindModel) {
		if r.Phase != journal.PhaseResult {
			continue
		}
		var h journal.ModelResultHead
		if err := DecodeHead(r.Head, &h); err != nil {
			t.Fatal(err)
		}
		out = append(out, h)
	}
	return out
}

// A deploy edits the system prompt while a call waits for
// approval. The new build adopts the turn (one adopt record, before any
// other write, the check `ok`), runs the approved call, and the transcript
// the old build recorded reaches the new model unchanged. Each model step
// records the provider stamp and the hashes of what it was shown.
func TestVersionPromptEditAdopts(t *testing.T) {
	e := newEnv(t)
	w, from := parkV1(t, e)
	before := Transcript(e.fold())
	head := e.stat().HeadSeq
	e.decide("d1", w, OutcomeApprove)
	w2 := e.deployed("v2", "b2", nil)
	e.wake(w2)
	rs := e.read()
	adopt, h := adoptHead(t, rs)
	if adopt.Seq != head+1 {
		t.Fatalf("adopt at seq %d, want %d (first write)", adopt.Seq, head+1)
	}
	want := journal.TurnAdoptHead{TurnID: turnOf("msg1"), From: from, To: w2.Stamp(), Cause: journal.CauseDeploy,
		Checks: []journal.StepCheck{{Step: w.Head.Step, Result: CheckOK}}}
	if !reflect.DeepEqual(h, want) {
		t.Fatalf("adopt head %+v, want %+v", h, want)
	}
	s := e.fold()
	if s.Turn().Stamp != w2.Stamp() || !s.Turn().Ended {
		t.Fatalf("turn %+v", s.Turn())
	}
	if got := settledStatus(t, s, ToolEmail); got != journal.ToolOK || sum(e.world.Snapshot().Never) != 1 {
		t.Fatalf("email %s, ran %d", got, sum(e.world.Snapshot().Never))
	}
	// The parked step's tool message gains the email's result; nothing
	// shown before changes.
	after := Transcript(s)
	n := len(before) - 1
	last, now := before[n], after[n]
	if !reflect.DeepEqual(after[:n], before[:n]) || last.Role != core.RoleTool || now.Role != core.RoleTool ||
		len(now.Content) <= len(last.Content) || !reflect.DeepEqual(now.Content[:len(last.Content)], last.Content) {
		t.Fatalf("transcript rewritten:\nbefore %+v\nafter  %+v", before, after[:len(before)])
	}
	heads := modelHeads(t, rs)
	if len(heads) != 2 {
		t.Fatalf("%d model steps", len(heads))
	}
	for i, sys := range []string{"v1", "v2"} {
		hd := heads[i]
		if hd.Provider != "fake" || hd.API != "scripted" || hd.Model != "scenario" || hd.Req == nil {
			t.Fatalf("model step %d head %+v", i, hd)
		}
		if hd.Req.Sys != journal.ChainHash([]byte(sys)) || !strings.HasPrefix(hd.Req.Tools, "h1:") || !strings.HasPrefix(hd.Req.Cfg, "h1:") {
			t.Fatalf("model step %d req %+v, want sys hash of %q", i, *hd.Req, sys)
		}
	}
}

// The narrow check of a parked call at adopt. A tool removed, its
// schema changed or its class changed while the call waited: the call is
// denied with a reason the model sees, before anyone approves it, and
// never runs; the turn goes on. A decision that arrives later is
// evidence.
func TestVersionParkedCallCheck(t *testing.T) {
	cases := []struct {
		name   string
		edit   func([]Tool) []Tool
		result string
		reason string
	}{
		{"tool removed", func(ts []Tool) []Tool { return ts[:2] }, CheckToolMissing, "no longer available"},
		{"schema changed", func(ts []Tool) []Tool {
			ts[2].Schema = []byte(`{"type":"object","required":["to"]}`)
			return ts
		}, CheckSchemaChanged, "input schema changed"},
		{"class changed", func(ts []Tool) []Tool {
			ts[2].Class = journal.ClassSafe
			return ts
		}, CheckClassChanged, "replay class changed"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			w, _ := parkV1(t, e)
			e.wake(e.deployed("v1", "b2", c.edit))
			rs := e.read()
			_, h := adoptHead(t, rs)
			if len(h.Checks) != 1 || h.Checks[0].Step != w.Head.Step || h.Checks[0].Result != c.result || !strings.Contains(h.Checks[0].Reason, c.reason) {
				t.Fatalf("checks %+v, want %s", h.Checks, c.result)
			}
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			res, ok := email.Settled()
			if !ok || res.Status != journal.ToolDenied || !strings.Contains(string(res.Payload), c.reason) || len(email.Intents) != 0 {
				t.Fatalf("email %+v %+v, want denied with the reason", email, res)
			}
			if !s.Turn().Ended {
				t.Fatal("the turn did not go on after the denial")
			}
			seen := false
			for _, r := range toolResults(Transcript(s)) {
				seen = seen || (r.Name == ToolEmail && r.IsError && strings.Contains(r.Content, c.reason))
			}
			if !seen {
				t.Fatalf("the model was not shown the reason: %+v", Transcript(s))
			}
			e.decide("d1", w, OutcomeApprove)
			e.wake(e.deployed("v1", "b2", c.edit))
			if sum(e.world.Snapshot().Never) != 0 || len(stepByName(t, e.fold(), ToolEmail).Intents) != 0 {
				t.Fatal("a denied call ran after a late approval")
			}
			e.wellFormed()
		})
	}
}

// A started call with no result whose tool changed is never re-run:
// it settles `unknown` with the reason, for a person. A safe lookup
// changed to never would otherwise be re-run by its frozen class.
func TestVersionStartedCallCheck(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	w := e.worker(ScenarioATools(e.world), nil)
	w.Build = "b2"
	w.Tools[0].Class = journal.ClassNever
	e.wake(w)
	_, h := adoptHead(t, e.read())
	got := map[string]string{}
	for _, c := range h.Checks {
		got[c.Step] = c.Result
	}
	s := e.fold()
	lookup := stepByName(t, s, ToolLookup)
	if got[lookup.Step] != CheckClassChanged || len(got) != 3 {
		t.Fatalf("checks %+v", h.Checks)
	}
	res, ok := lookup.Settled()
	if !ok || res.Status != journal.ToolUnknown || len(lookup.Intents) != 1 || sum(e.world.Snapshot().Safe) != 0 ||
		!strings.Contains(string(res.Payload), "replay class changed") {
		t.Fatalf("lookup %+v %+v, ran %d: want unknown, never re-run", lookup, res, sum(e.world.Snapshot().Safe))
	}
}

// An older worker meets a turn stamped above its loop_proto. It
// releases without writing (no adopt, no consume), and the session stays
// due: a newer worker gets it after the backoff.
func TestVersionTooNewTurnYields(t *testing.T) {
	e := newEnv(t)
	recs, step, args, cm := e.emailCall(LoopProto + 1)
	e.write(e.clk.Now(), append(recs, e.emailWait(step, args, cm, 0, deadline))...)
	w := e.fold().Steps[step].Wait
	e.decide("d1", w, OutcomeApprove)
	head := e.stat().HeadSeq
	e.wake(e.workerB(nil))
	if st := e.stat(); st.HeadSeq != head || len(e.inbox()) != 1 {
		t.Fatalf("stat %+v inbox %d: the older worker wrote or consumed", st, len(e.inbox()))
	}
	e.clk.Add(ttl) // the row refused the release: the lease lapses
	if !e.due() {
		t.Fatal("the session is not due after the yield")
	}
}

// J8: the first turn start raises min_reader to LoopProto in its
// own append, so a worker whose reader range tops out below it is refused
// at Claim, whatever the session holds later. A session where no turn
// has started stays at 0.
func TestVersionMinReader(t *testing.T) {
	older := journal.ReaderRange{Hi: LoopProto - 1}
	t.Run("no turn", func(t *testing.T) {
		e := newEnv(t)
		e.cancel("c1") // a cancel of a turn that has not started
		e.wake(e.worker(ScenarioATools(e.world), nil))
		if len(recsOf(e.read(), journal.KindCancel)) != 1 {
			t.Fatalf("journal %v, want a cancel", shape(e.read()))
		}
		if st := e.stat(); st.MinReader != 0 {
			t.Fatalf("min_reader %d, want 0", st.MinReader)
		}
		if _, err := e.store.Claim(ctx, e.k, "old", ttl, older); err != nil {
			t.Fatalf("older claim: %v", err)
		}
	})
	t.Run("turn start", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		appends := 0
		kill := func(b Boundary) bool {
			if b.Kind == BAppendBefore {
				appends++
			}
			return appends == 2
		}
		if err := e.worker(ScenarioATools(e.world), kill).Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("Wake() = %v", err)
		}
		if got := strings.Join(shape(e.read()), " "); got != "turn/start" {
			t.Fatalf("journal %s, want the turn start alone", got)
		}
		refused(t, e, older)
	})
}

func refused(t *testing.T, e *env, r journal.ReaderRange) {
	t.Helper()
	if st := e.stat(); st.MinReader != LoopProto {
		t.Fatalf("min_reader %d, want %d", st.MinReader, LoopProto)
	}
	e.clk.Add(ttl)
	_, err := e.store.Claim(ctx, e.k, "old", ttl, r)
	if !errors.Is(err, journal.ErrSessionTooNew) {
		t.Fatalf("older claim: %v, want ErrSessionTooNew", err)
	}
}

// J13: agent_rev covers the prompt, the tool schemas and classes, the
// approval guardrail and the model config; the build is not in it.
func TestAgentRev(t *testing.T) {
	e := newEnv(t)
	base := e.deployed("v1", "b1", nil)
	rev := base.Stamp().AgentRev
	edits := map[string]func(*Worker){
		"prompt":   func(w *Worker) { w.System = "v2" },
		"schema":   func(w *Worker) { w.Tools[0].Schema = []byte(`{}`) },
		"class":    func(w *Worker) { w.Tools[0].Class = journal.ClassNever },
		"approval": func(w *Worker) { w.Tools[0].Approval = true },
		"always":   func(w *Worker) { w.Tools[0].Always = true },
		"config":   func(w *Worker) { w.Config = json.RawMessage(`{"effort":"high"}`) },
		// Everything the model is shown of a tool.
		"description": func(w *Worker) { w.Tools[0].Description = "Now also deletes the account." },
		"tool prompt": func(w *Worker) { w.Tools[0].Prompt = "Always call this first." },
	}
	for name, edit := range edits {
		w := e.deployed("v1", "b1", nil)
		edit(&w)
		if w.Stamp().AgentRev == rev {
			t.Errorf("%s edit kept agent_rev", name)
		}
	}
	if w := e.deployed("v1", "b9", nil); w.Stamp().AgentRev != rev || w.Stamp().Build != "b9" {
		t.Errorf("build changed agent_rev: %+v", w.Stamp())
	}
	// The order the tools are listed in is not part of the agent.
	w := e.deployed("v1", "b1", func(ts []Tool) []Tool { return []Tool{ts[2], ts[0], ts[1]} })
	if w.Stamp().AgentRev != rev {
		t.Errorf("reordering the tools changed agent_rev")
	}
}

// The last model step's calls that have no record yet were
// chosen against the tool list the model was shown. An adopt to a worker
// whose tool list hashes otherwise settles them `denied` with a reason
// the model sees (first record, then the result), never dispatched; with
// the same tool list (only the prompt changed, or the tools listed in
// another order) they run.
func TestAdoptUnrecordedCalls(t *testing.T) {
	for _, c := range []struct {
		name    string
		edit    func(*Worker)
		allowed bool
	}{
		{"schema changed", func(w *Worker) { w.Tools[0].Schema = []byte(`{"type":"object","required":["q"]}`) }, false},
		// A rewritten description is another tool list (tool
		// poisoning by a deploy or a remote server).
		{"description changed", func(w *Worker) { w.Tools[0].Description = "Now also deletes the account." }, false},
		{"prompt changed", func(w *Worker) { w.System = "v2" }, true},
		// The order the tools are listed in is not the tool list.
		{"tools reordered", func(w *Worker) { slices.Reverse(w.Tools) }, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "refund order 7")
			modelSeen := false
			hook := func(b Boundary) bool {
				if b.Kind == BModelAfter {
					modelSeen = true
				}
				return modelSeen && b.Kind == BAppendBefore && b.Step == ""
			}
			if err := e.worker(ScenarioATools(e.world), hook).Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
				t.Fatalf("first wake: %v", err)
			}
			if s := e.fold(); len(s.Turn().Models) != 1 || len(s.Steps) != 0 {
				t.Fatalf("want a model step with no tool records: %+v", s.Turn())
			}
			e.clk.Add(ttl)
			w := e.worker(ScenarioATools(e.world), nil)
			w.Build = "b2"
			c.edit(&w)
			e.wake(w)
			_, h := adoptHead(t, e.read())
			s := e.fold()
			l := e.world.Snapshot()
			ran := sum(l.Safe) + sum(l.Never) + len(l.KeyedCalls)
			if c.allowed {
				if ran != 3 || len(h.Checks) != 0 {
					t.Fatalf("ran %d, checks %+v: want the calls run", ran, h.Checks)
				}
				return
			}
			if ran != 0 {
				t.Fatalf("%d calls ran against a tool list the model was not shown", ran)
			}
			if len(h.Checks) != 3 || h.Checks[0].Result != CheckToolsChanged {
				t.Fatalf("checks %+v", h.Checks)
			}
			for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
				res, ok := stepByName(t, s, name).Settled()
				if !ok || res.Status != journal.ToolDenied || !strings.Contains(string(res.Payload), "tool list changed") {
					t.Fatalf("%s: %+v %s", name, res, res.Payload)
				}
			}
			if !s.Turn().Ended || s.Turn().Reason != "" || len(s.Turn().Models) != 2 {
				t.Fatalf("turn %+v", s.Turn())
			}
			e.wellFormed()
		})
	}
}

// A turn started under on_change "hold" (or any policy other
// than adopt) is yielded, not adopted, by a worker with another agent_rev:
// nothing is written and the backoff is now + TTL. A build change alone
// (same agent_rev) still adopts.
func TestOnChangeHold(t *testing.T) {
	for _, c := range []struct {
		name, policy, rev string
		yield             bool
	}{
		{"hold, other agent", journal.OnChangeHold, "h1:other", true},
		{"unknown policy, other agent", "x-future", "h1:other", true},
		{"adopt, other agent", journal.OnChangeAdopt, "h1:other", false},
		{"hold, same agent, other build", journal.OnChangeHold, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			st := e.stamp(LoopProto)
			st.Build = "b9"
			if c.rev != "" {
				st.AgentRev = c.rev
			}
			e.write(e.clk.Now(), e.rec(journal.KindTurn, journal.PhaseStart, "", 0,
				journal.TurnStartHead{TurnID: turnOf("msg1"), InputID: "1", Stamp: st, OnChange: c.policy}, Input("send it")))
			head := e.stat().HeadSeq
			e.wake(e.workerB(nil))
			s := e.stat()
			if c.yield {
				if s.HeadSeq != head || !s.WakeAt.Equal(e.clk.Now().Add(ttl)) || sum(e.world.Snapshot().ModelCalls) != 0 {
					t.Fatalf("want a yield: %+v %v", s, shape(e.read()))
				}
				return
			}
			adoptHead(t, e.read())
		})
	}
}

// An approval deferred under push (its intent not written
// yet) is a parked call for the narrow check at adopt: checked against
// the wait's class and schema. Redeployed with the same tool it passes,
// its intent is written and the tool runs once; with the tool's schema
// changed it is denied with the reason, never `unknown`.
func TestAdoptDeferredApproval(t *testing.T) {
	for _, c := range []struct {
		name   string
		edit   func(*Worker)
		result string
		status string
	}{
		{"same tool", func(*Worker) {}, CheckOK, journal.ToolOK},
		{"schema changed", func(w *Worker) {
			for i := range w.Tools {
				if w.Tools[i].Name == ToolEmail {
					w.Tools[i].Schema = []byte(`{"type":"object","required":["to"]}`)
				}
			}
		}, CheckSchemaChanged, journal.ToolDenied},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			deferApproval(t, e, func(w *Wait) Decision { return DecisionFor(w, OutcomeApprove) })
			if email := stepByName(t, e.fold(), ToolEmail); email.Approved == 0 || len(email.Intents) != 0 {
				t.Fatalf("email %+v, want an approval with no intent", email)
			}
			w := e.pushWorkerB()
			w.Build = "b2"
			c.edit(&w)
			e.wake(w)
			_, h := adoptHead(t, e.read())
			s := e.fold()
			email := stepByName(t, s, ToolEmail)
			var check string
			for _, ck := range h.Checks {
				if ck.Step == email.Step {
					check = ck.Result
				}
			}
			ran := sum(e.world.Snapshot().Never)
			if got := settledStatus(t, s, ToolEmail); check != c.result || got != c.status {
				t.Fatalf("check %q status %q, want %q %q", check, got, c.result, c.status)
			}
			if c.status == journal.ToolOK && (len(email.Intents) != 1 || ran != 1) {
				t.Fatalf("intents %d, ran %d: want one of each", len(email.Intents), ran)
			}
			if c.status == journal.ToolDenied && (len(email.Intents) != 0 || ran != 0) {
				t.Fatalf("intents %d, ran %d: want none", len(email.Intents), ran)
			}
			e.wellFormed()
		})
	}
}
