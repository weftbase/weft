package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// fakePrompt is a Worker.Prompt: text with {name} for each declared
// value. declared holds each name's type ("string", "number", "bool"); a
// name with no default is required.
type fakePrompt struct {
	version, text string
	declared      map[string]string
	defaults      Values
	calls         int // texts made
}

func kindOf(v json.RawMessage) string {
	switch v[0] {
	case '"':
		return "string"
	case 't', 'f':
		return "bool"
	}
	return "number"
}

func (f *fakePrompt) prompt() *RunPrompt {
	return &RunPrompt{Name: "support", Version: f.version, Make: f.make, Takes: func(name string, v json.RawMessage) error {
		if typ, ok := f.declared[name]; ok && kindOf(v) != typ {
			return fmt.Errorf("value %q must be a %s", name, typ)
		}
		return nil
	}}
}

func (f *fakePrompt) make(set Values, _ []string) (PromptText, error) {
	f.calls++
	out := PromptText{System: f.text, Defaults: Values{}}
	var missing []string
	for _, name := range slices.Sorted(maps.Keys(f.declared)) {
		v, ok := set[name]
		if !ok {
			if v, ok = f.defaults[name]; !ok {
				missing = append(missing, name)
				continue
			}
			out.Defaults[name] = v
		}
		out.System = strings.ReplaceAll(out.System, "{"+name+"}", strings.Trim(string(v), `"`))
	}
	for _, name := range slices.Sorted(maps.Keys(set)) {
		if _, ok := f.declared[name]; !ok {
			out.Unused = append(out.Unused, name)
		}
	}
	if len(missing) > 0 {
		return PromptText{}, fmt.Errorf("prompt support: missing %q", missing)
	}
	return out, nil
}

// supportV1 and supportV2 are two versions of one prompt.
func supportV1() *fakePrompt {
	return &fakePrompt{version: "p1:v1", text: "v1 helps {customer}, vip {vip}, {tone}.",
		declared: map[string]string{"customer": "string", "vip": "bool", "tone": "string"}, defaults: Values{"vip": raw(`false`), "tone": raw(`"friendly"`)}}
}

func supportV2() *fakePrompt {
	p := supportV1()
	p.version, p.text = "p1:v2", "v2 serves {customer}, vip {vip}, {tone}!"
	return p
}

func raw(s string) json.RawMessage { return json.RawMessage(s) }

// asked is one model call a promptEnv's model got: the text of the
// turn's first message and the instructions.
type asked struct{ input, system string }

// promptEnv is an env whose worker has a prompt and whose model logs the
// instructions of every call.
type promptEnv struct {
	*env
	prompt *fakePrompt // nil: a worker with no prompt
	system string      // Worker.System
	tools  []Tool
	model  Model // what answers, under the log; nil: "ok"
	asks   []asked
	unused [][]string
}

func newPromptEnv(t *testing.T, backend string) *promptEnv {
	return &promptEnv{env: newEnvOn(t, backend), prompt: supportV1()}
}

func (e *promptEnv) worker(hook func(Boundary) bool) Worker {
	w := e.env.worker(e.tools, hook)
	inner := e.model
	if inner == nil {
		inner = modelFunc(func(context.Context, Request) (Response, error) { return Say("ok"), nil })
	}
	w.Model = modelFunc(func(c context.Context, req Request) (Response, error) {
		s, err := FoldSession(e.headerOf(e.k), e.read())
		if err != nil {
			return Response{}, err
		}
		e.asks = append(e.asks, asked{s.Turn().Input.Text(), req.System})
		return inner.Respond(c, req)
	})
	w.System, w.Parallelism = e.system, 1
	if e.prompt != nil {
		w.Prompt = e.prompt.prompt()
		w.PromptUnused = func(_, _ string, names []string) { e.unused = append(e.unused, names) }
	}
	return w
}

func (e *promptEnv) wake() {
	e.t.Helper()
	e.env.wake(e.worker(nil))
}

func (e *promptEnv) send(key, text string, v Values, b Busy) string {
	e.t.Helper()
	id, _, err := (Inbox{Store: e.store}).SendValues(ctx, e.k, user, key, core.User(text), v, b)
	if err != nil {
		e.t.Fatal(err)
	}
	return id
}

// run sends text with v and wakes.
func (e *promptEnv) run(key, text string, v Values) {
	e.t.Helper()
	e.send(key, text, v, BusyQueue)
	e.wake()
}

// wantAsks checks every model call so far, in order.
func (e *promptEnv) wantAsks(want ...asked) {
	e.t.Helper()
	if !slices.Equal(e.asks, want) {
		e.t.Fatalf("the model was asked\n%q\nwant\n%q", e.asks, want)
	}
}

// wantSet checks the values set for the next run.
func (e *promptEnv) wantSet(want Values) {
	e.t.Helper()
	s := e.fold()
	if got := SetValues(&s); !sameValues(got, want) {
		e.t.Fatalf("set values %s, want %s", got, want)
	}
}

func sameValues(a, b Values) bool {
	return maps.EqualFunc(a, b, func(x, y json.RawMessage) bool { return bytes.Equal(x, y) })
}

// wantFailed checks that turn id started and ended in one append, with
// no model call, and that its end names ErrPrompt.
func (e *promptEnv) wantFailed(id string) {
	e.t.Helper()
	s := e.fold()
	for i := range s.Turns {
		tu := &s.Turns[i]
		if tu.ID != id {
			continue
		}
		if !tu.Ended || tu.Reason != EndModelError || tu.Called || tu.EndSeq != tu.StartSeq+1 || !errors.Is(tu.Cause(), ErrPrompt) || !slices.Equal(tu.Causes, []string{"prompt"}) {
			e.t.Fatalf("turn %+v: want it ended failed by ErrPrompt beside its start", tu)
		}
		rs := e.read()
		if rs[tu.StartSeq-1].End || !rs[tu.EndSeq-1].End {
			e.t.Fatal("the start and the end are not one append")
		}
		if h := string(rs[tu.EndSeq-1].Head); h != `{"causes":["prompt"],"prompt":{"name":"support","version":"`+tu.PromptFailed.Version+`"},"reason":"model_error","turn_id":"`+id+`"}` {
			e.t.Fatalf("end head %s", h)
		}
		if tu.Prompt != nil || tu.System != "" {
			e.t.Fatalf("a failed start names a prompt: %+v", tu.Prompt)
		}
		return
	}
	e.t.Fatalf("no turn %s", id)
}

// The stored bytes of a start with a prompt, of the row and queued and
// steer records that carry values, and of the model results under it.
func TestPromptStoredBytes(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnv(t, b)
			id := e.send("m1", "Where is <it>?", Values{"vip": raw(`true`), "customer": raw(`"Acme"`)}, BusyQueue)
			e.send("m2", "queued", Values{"vip": raw(`null`)}, BusyQueue)
			e.send("m3", "steered", Values{"tone": raw(`"dry"`)}, BusySteer)
			if rows := e.inbox(); string(rows[0].Payload) != `{"content":[{"type":"text","text":"Where is <it>?"}],"role":"user","values":{"customer":"Acme","vip":true}}` {
				t.Fatalf("row payload %s", rows[0].Payload)
			}
			e.wake()
			rs := e.read()
			st := rs[0]
			if want := `{"content":[{"type":"text","text":"Where is <it>?"}],"defaults":{"tone":"friendly"},"role":"user","system":"v1 helps Acme, vip true, friendly.","values":{"customer":"Acme","vip":true}}`; string(st.Payload.Inline) != want {
				t.Fatalf("start payload\n%s\nwant\n%s", st.Payload.Inline, want)
			}
			w := e.worker(nil)
			rev := w.StampFor(&journal.PromptRef{Name: "support", Version: "p1:v1"}).AgentRev
			if want := `{"agent_rev":"` + rev + `","input_id":"` + first(st) + `","loop_proto":1,"prompt":{"name":"support","version":"p1:v1"},"turn_id":"` + id + `"}`; string(st.Head) != want {
				t.Fatalf("start head\n%s\nwant\n%s", st.Head, want)
			}
			if want := `{"content":[{"type":"text","text":"queued"}],"role":"user","values":{"vip":null}}`; string(rs[1].Payload.Inline) != want || rs[1].Phase != journal.PhaseQueued {
				t.Fatalf("queued payload %s", rs[1].Payload.Inline)
			}
			if want := `{"content":[{"type":"text","text":"steered"}],"role":"user","values":{"tone":"dry"}}`; string(rs[2].Payload.Inline) != want || rs[2].Kind != journal.KindSteer {
				t.Fatalf("steer payload %s", rs[2].Payload.Inline)
			}
			s := e.fold()
			tu := s.Turns[0]
			if *tu.Prompt != (journal.PromptRef{Name: "support", Version: "p1:v1"}) || tu.System != "v1 helps Acme, vip true, friendly." ||
				!sameValues(tu.Values, Values{"customer": raw(`"Acme"`), "vip": raw(`true`)}) || !sameValues(tu.Defaults, Values{"tone": raw(`"friendly"`)}) {
				t.Fatalf("turn %+v", tu)
			}
			// Steered values count from the next run; its null clears.
			e.wantAsks(asked{"Where is <it>?", "v1 helps Acme, vip true, friendly."}, asked{"queued", "v1 helps Acme, vip false, dry."})
			e.wantSet(Values{"customer": raw(`"Acme"`), "tone": raw(`"dry"`)})
			for _, r := range recsOf(rs, journal.KindModel) {
				if r.Phase != journal.PhaseResult {
					continue
				}
				var h journal.ModelResultHead
				_ = DecodeHead(r.Head, &h)
				turn := id
				if r.Seq > s.Turns[1].StartSeq {
					turn = s.Turns[1].ID
				}
				if want := SystemID("p1:v1", turn, nil); h.Req.Sys != want {
					t.Fatalf("req.sys %s, want %s", h.Req.Sys, want)
				}
			}
		})
	}
}

// first is the input_id of a start.
func first(r journal.StoredRecord) string {
	var h journal.TurnStartHead
	_ = DecodeHead(r.Head, &h)
	return h.InputID
}

// A record with a prompt in its head raises the session to PromptProto
// in its own append: a reader below it is refused from then on. A run
// without one leaves the level alone.
func TestPromptRaisesMinReader(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnv(t, b)
			p := e.prompt
			e.prompt = nil
			e.run("m0", "plain", nil)
			if st := e.stat(); st.MinReader != LoopProto {
				t.Fatalf("min_reader %d before a prompt, want %d", st.MinReader, LoopProto)
			}
			e.prompt = p
			e.send("m1", "hi", Values{"customer": raw(`"Acme"`)}, BusyQueue)
			n := 0
			w := e.worker(func(b Boundary) bool {
				if b.Kind == BAppendAfter {
					n++
				}
				return n == 1 // the start alone is committed
			})
			if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
				t.Fatal(err)
			}
			if st := e.stat(); st.MinReader != PromptProto || PromptProto != 3 {
				t.Fatalf("min_reader %d after the start, want %d", st.MinReader, PromptProto)
			}
			e.clk.Add(ttl)
			if _, err := e.store.Claim(ctx, e.k, "old", ttl, journal.ReaderRange{Lo: LoopProto, Hi: DeliverProto}); !errors.Is(err, journal.ErrSessionTooNew) {
				t.Fatalf("a 0.28 claim = %v, want ErrSessionTooNew", err)
			}
			e.wake()
		})
	}
}

// Killed at every boundary from the offer to the end of the run, the run
// goes on on a new worker whose prompt has another version: every model
// call of it is sent the text its start stored, and nothing is adopted.
func TestPromptSurvivesAKillAndADeploy(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Parallel()
			killed := 0
			for kill := 1; ; kill++ {
				e := newPromptEnv(t, b)
				e.tools = ScenarioATools(e.world)
				e.model = ScriptedModel{World: e.world, Script: ScenarioA, Deterministic: true}
				e.send("m1", "refund order 7", Values{"customer": raw(`"Acme"`)}, BusyQueue)
				rec := &recorder{e: e.env, killI: kill}
				err := e.worker(rec.hook).Wake(ctx, e.k)
				if err == nil {
					break
				}
				if !errors.Is(err, ErrKilled) {
					t.Fatal(err)
				}
				killed++
				want := "v2 serves Acme, vip false, friendly!"
				if len(e.read()) > 0 {
					want = "v1 helps Acme, vip false, friendly."
				}
				e.prompt = supportV2()
				e.clk.Add(ttl)
				e.wake()
				rs := e.read()
				if n := len(starts(rs)); n != 1 {
					t.Fatalf("killed at %+v: %d starts", rec.seen[kill-1], n)
				}
				s := e.fold()
				if tu := s.Turn(); !tu.Ended || tu.Reason != "" || tu.System != want {
					t.Fatalf("killed at %+v: turn %+v, want text %q", rec.seen[kill-1], tu, want)
				}
				if len(e.asks) < 2 {
					t.Fatalf("killed at %+v: asks %v", rec.seen[kill-1], e.asks)
				}
				for _, a := range e.asks {
					if a.system != want {
						t.Fatalf("killed at %+v: the model was sent %q, want %q", rec.seen[kill-1], a.system, want)
					}
				}
				for _, r := range rs {
					if r.Phase == journal.PhaseAdopt {
						t.Fatalf("killed at %+v: a new prompt alone wrote an adopt record", rec.seen[kill-1])
					}
				}
			}
			if killed < 15 {
				t.Fatalf("%d boundaries, want the whole run's", killed)
			}
		})
	}
}

// A run parked over a deploy that removes the prompt, and one that also
// changes a tool: the text stays the run's; the changed tool is adopted,
// under the run's own version.
func TestPromptKeptThroughAnAdopt(t *testing.T) {
	e := newPromptEnv(t, "sqlite")
	e.tools = ScenarioBTools(e.world)
	e.model = ScriptedModel{World: e.world, Script: ScenarioB, Deterministic: true}
	e.run("m1", "refund order 7", Values{"customer": raw(`"Acme"`)})
	before := len(e.read())
	e.prompt, e.system = nil, "You are plain."
	e.wake()
	if n := len(e.read()); n != before {
		t.Fatalf("%d records after a deploy without the prompt, want %d: no adopt", n, before)
	}
	e.prompt = supportV2()
	e.tools[0].Description = "now described"
	e.wake()
	rs := e.read()
	if len(rs) != before+1 || rs[before].Phase != journal.PhaseAdopt {
		t.Fatalf("journal %v, want one adopt for the changed tool", shape(rs))
	}
	var h journal.TurnAdoptHead
	_ = DecodeHead(rs[before].Head, &h)
	w := e.worker(nil)
	ref := &journal.PromptRef{Name: "support", Version: "p1:v1"}
	if h.To != w.StampFor(ref) || h.To == h.From || string(rs[before].Payload.Inline) != `{}` {
		t.Fatalf("adopt %+v payload %s, want to %+v", h, rs[before].Payload.Inline, w.StampFor(ref))
	}
	s := e.fold()
	e.decideUnsigned(stepByName(t, s, ToolEmail).Wait)
	e.wake()
	want := asked{"refund order 7", "v1 helps Acme, vip false, friendly."}
	e.wantAsks(want, want)
}

// decideUnsigned approves w as user.
func (e *env) decideUnsigned(w *Wait) {
	e.t.Helper()
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "ok", DecisionFor(w, OutcomeApprove), SigningKey{}); err != nil {
		e.t.Fatal(err)
	}
}

// agent_rev covers a prompt's name and version in place of the text.
func TestPromptAgentRev(t *testing.T) {
	w := Worker{System: "a"}
	other := Worker{System: "b"}
	ref := journal.PromptRef{Name: "support", Version: "p1:v1"}
	rev := w.StampFor(&ref).AgentRev
	if rev != other.StampFor(&ref).AgentRev {
		t.Error("the program's text is in the agent_rev of a run with a prompt")
	}
	if w.StampFor(nil) != w.Stamp() || rev == w.Stamp().AgentRev {
		t.Error("the stamp with a prompt equals the one without")
	}
	for _, r := range []journal.PromptRef{{Name: "sales", Version: "p1:v1"}, {Name: "support", Version: "p1:v2"}} {
		if w.StampFor(&r).AgentRev == rev {
			t.Errorf("%+v has the agent_rev of %+v", r, ref)
		}
	}
	withTool := Worker{Tools: []Tool{{Name: "x"}}}
	if withTool.StampFor(&ref).AgentRev == rev {
		t.Error("a tool does not change the agent_rev of a run with a prompt")
	}
	id := SystemID("p1:v1", "t:1", []string{"a", "b"})
	for name, o := range map[string]string{"version": SystemID("p1:v2", "t:1", []string{"a", "b"}), "run": SystemID("p1:v1", "t:2", []string{"a", "b"}),
		"snippets": SystemID("p1:v1", "t:1", []string{"ab"}), "order": SystemID("p1:v1", "t:1", []string{"b", "a"})} {
		if o == id || !strings.HasPrefix(o, "h1:") {
			t.Errorf("another %s: id %s", name, o)
		}
	}
	// The id is stored data: these bytes never change.
	if want := journal.ChainHash([]byte(`{"prompt":"p1:v1","run":"t:1","snippets":["a","b"]}`)); id != want {
		t.Errorf("id %s, want %s", id, want)
	}
}

// Two runs of one wake each see their own values, and a run without
// values the ones set before it.
func TestPromptTwoRunsInOneWake(t *testing.T) {
	e := newPromptEnv(t, "sqlite")
	e.send("m1", "one", Values{"customer": raw(`"Acme"`), "vip": raw(`true`)}, BusyQueue)
	e.send("m2", "two", Values{"customer": raw(`"Zeta"`)}, BusyQueue)
	e.send("m3", "three", nil, BusyQueue)
	e.wake()
	e.wantAsks(asked{"one", "v1 helps Acme, vip true, friendly."}, asked{"two", "v1 helps Zeta, vip true, friendly."}, asked{"three", "v1 helps Zeta, vip true, friendly."})
	if e.prompt.calls != 3 {
		t.Fatalf("the prompt was made %d times for 3 runs", e.prompt.calls)
	}
}

// Defaults are never carried: a changed default counts from the next run.
// A set value of a type the new version does not declare counts as not
// set and is kept beside the default used; one it no longer declares stays
// set, unused. Both are found again.
func TestPromptVersionsAndSetValues(t *testing.T) {
	e := newPromptEnv(t, "memory")
	e.run("m1", "one", Values{"customer": raw(`"Acme"`), "vip": raw(`true`)})
	v2 := supportV2()
	v2.text = "v2 {vip} {tone}"
	v2.declared = map[string]string{"vip": "string", "tone": "string"}
	v2.defaults = Values{"vip": raw(`"gold"`), "tone": raw(`"dry"`)}
	e.prompt = v2
	e.run("m2", "two", Values{"extra": raw(`1.50`)})
	if !reflect.DeepEqual(e.unused, [][]string{{"vip"}, {"customer", "extra"}}) {
		t.Fatalf("unused %v", e.unused)
	}
	s := e.fold()
	if tu := s.Turn(); !sameValues(tu.Values, Values{"customer": raw(`"Acme"`), "extra": raw(`1.50`), "vip": raw(`true`)}) || !sameValues(tu.Defaults, Values{"tone": raw(`"dry"`), "vip": raw(`"gold"`)}) {
		t.Fatalf("values %s defaults %s", tu.Values, tu.Defaults)
	}
	e.prompt = supportV1()
	e.run("m3", "three", nil)
	e.wantAsks(asked{"one", "v1 helps Acme, vip true, friendly."}, asked{"two", "v2 gold dry"}, asked{"three", "v1 helps Acme, vip true, friendly."})
}

// during makes the model run fn once, asked for the turn whose input is
// text: a message offered while the run is open.
func (e *promptEnv) during(text string, fn func()) {
	done := false
	e.model = modelFunc(func(_ context.Context, req Request) (Response, error) {
		if !done && e.asks[len(e.asks)-1].input == text {
			done = true
			fn()
		}
		return Say("ok"), nil
	})
}

// A run a background subagent's report starts has the set values and the
// program's current prompt; when its text cannot be made it ends failed,
// the answer kept.
func TestPromptDeliveredRun(t *testing.T) {
	for _, b := range backends {
		for _, bad := range []bool{false, true} {
			t.Run(fmt.Sprint(b, " bad ", bad), func(t *testing.T) {
				p := deliverEnv(t, b, true)
				var systems []string
				model := p.parentResponder
				p.parentResponder = modelFunc(func(c context.Context, req Request) (Response, error) {
					systems = append(systems, req.System)
					return model.Respond(c, req)
				})
				wake := func(f *fakePrompt) {
					t.Helper()
					w := p.workerFor(p.k)
					w.Prompt = f.prompt()
					if err := w.Wake(ctx, p.k); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err := (Inbox{Store: p.store}).SendValues(ctx, p.k, user, "m1", core.User("research it"), Values{"customer": raw(`"Acme"`)}, BusyQueue); err != nil {
					t.Fatal(err)
				}
				wake(supportV1())
				step, ck := p.childOf()
				p.answered(ck)
				v2 := supportV2()
				if bad {
					v2.declared["order"] = "number"
				}
				wake(v2)
				s := p.fold()
				tu := s.Turn()
				if !tu.Delivered || !tu.Ended {
					t.Fatalf("turn %+v", tu)
				}
				if got := noteReasons(p.read(), step); !slices.Equal(got, []string{NoteChild}) {
					t.Fatalf("notes %v", got)
				}
				last := systems[len(systems)-1]
				if bad {
					if !errors.Is(tu.Cause(), ErrPrompt) || tu.Called || last != "v1 helps Acme, vip false, friendly." {
						t.Fatalf("turn %+v, last asked under %q", tu, last)
					}
					return
				}
				if last != "v2 serves Acme, vip false, friendly!" || tu.Prompt.Version != "p1:v2" {
					t.Fatalf("asked under %q", last)
				}
			})
		}
	}
}

// A run whose text cannot be made ends failed beside its start, whichever
// way it starts; the session goes on with the next message. The message's
// good values stay set, one of a wrong type never enters the set.
func TestPromptCannotBeMade(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnv(t, b)
			e.run("m1", "one", Values{"vip": raw(`true`)}) // customer is missing
			e.wantFailed(turnOf("m1"))
			e.wantSet(Values{"vip": raw(`true`)})
			e.run("m2", "two", Values{"vip": raw(`"yes"`), "customer": raw(`"Acme"`), "tone": raw(`3`)})
			e.wantFailed(turnOf("m2"))
			e.wantSet(Values{"vip": raw(`true`), "customer": raw(`"Acme"`)})
			if rs := starts(e.read()); string(rs[1].Payload.Inline) != `{"content":[{"type":"text","text":"two"}],"role":"user","values":{"customer":"Acme"}}` {
				t.Fatalf("failed start %s", rs[1].Payload.Inline)
			}
			if st := e.stat(); st.MinReader != LoopProto {
				t.Fatalf("min_reader %d", st.MinReader)
			}
			// From the queue and by an interrupt.
			e.during("three", func() { e.send("m4", "four", Values{"vip": raw(`1`)}, BusyInterrupt) })
			e.send("m3", "three", nil, BusyQueue)
			e.send("m5", "five", Values{"tone": raw(`1`)}, BusyQueue)
			e.send("m6", "six", Values{"customer": raw(`"Zeta"`)}, BusyQueue)
			e.wake()
			e.wantFailed(turnOf("m4"))
			e.wantFailed(turnOf("m5"))
			e.wantAsks(asked{"three", "v1 helps Acme, vip true, friendly."}, asked{"six", "v1 helps Zeta, vip true, friendly."})
			if st := e.stat(); !st.WakeAt.IsZero() || len(e.inbox()) != 0 {
				t.Fatalf("not at rest: %+v", st)
			}
			for _, r := range e.read() {
				if r.Phase == journal.PhaseEnd && bytes.Contains(r.Payload.Inline, []byte("yes")) {
					t.Fatalf("the end holds a value: %s", r.Payload.Inline)
				}
			}
		})
	}
}

// Text and records over a cap end the run failed, and the session goes on;
// also when the message alone fills a record.
func TestPromptSizes(t *testing.T) {
	big := strings.Repeat("x", journal.MaxInlineBytes-len(Input("")))
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Run("message that fills a record", func(t *testing.T) {
				e := newPromptEnv(t, b)
				e.run("m0", "zero", Values{"customer": raw(`"Acme"`)})
				e.send("m1", big, nil, BusyQueue)
				if n := len(e.inbox()[0].Payload); n != journal.MaxInlineBytes {
					t.Fatalf("row of %d bytes", n)
				}
				e.wake()
				e.wantFailed(turnOf("m1"))
				e.run("m2", "two", nil)
				e.wantAsks(asked{"zero", "v1 helps Acme, vip false, friendly."}, asked{"two", "v1 helps Acme, vip false, friendly."})
			})
			t.Run("message and values that fill a record", func(t *testing.T) {
				e := newPromptEnv(t, b)
				v := Values{"customer": raw(`"Acme"`), "vip": raw(`7`)}
				room := journal.MaxInlineBytes - len(`{"content":[{"type":"text","text":""}],"role":"user","values":{"customer":"Acme","vip":7}}`)
				e.send("m1", strings.Repeat("\u2028", room/6)+strings.Repeat("y", room%6), v, BusyQueue)
				e.wake()
				e.wantFailed(turnOf("m1"))
				e.wantSet(Values{"customer": raw(`"Acme"`)})
			})
			t.Run("text", func(t *testing.T) {
				e := newPromptEnv(t, b)
				for i, n := range []int{MaxPromptBytes, MaxPromptBytes + 1} {
					e.prompt.text, e.prompt.declared = strings.Repeat("t", n), nil
					e.run(fmt.Sprint("m", i), "hi", nil)
				}
				if s := e.fold(); s.Turns[0].Reason != "" || len(s.Turns[0].System) != MaxPromptBytes {
					t.Fatal("a text at the cap is refused")
				}
				e.wantFailed(turnOf("m1"))
			})
			t.Run("a default no reader takes", func(t *testing.T) {
				e := newPromptEnv(t, b)
				e.prompt.defaults["tone"] = raw(`["a"]`)
				e.run("m1", "hi", Values{"customer": raw(`"Acme"`)})
				e.wantFailed(turnOf("m1"))
			})
		})
	}
}

// Values a send cannot carry are refused and nothing is offered; the same
// key with other values is a conflict.
func TestPromptSendValues(t *testing.T) {
	e := newPromptEnv(t, "sqlite")
	in := Inbox{Store: e.store}
	send := func(key string, v Values, b Busy) error {
		_, _, err := in.SendValues(ctx, e.k, user, key, core.User("hi"), v, b)
		return err
	}
	for name, v := range map[string]Values{
		"list": {"a": raw(`[1]`)}, "object": {"a": raw(` {"b":1}`)}, "no JSON": {"a": raw(`x`)}, "empty": {"a": nil}, "no name": {"": raw(`1`)}, "bad name": {"\xff": raw(`1`)},
		"too large": {"a": raw(`"` + strings.Repeat("v", MaxValuesBytes) + `"`)},
	} {
		if err := send("bad", v, BusyQueue); !errors.Is(err, ErrInboxInput) || !errors.Is(err, ErrPrompt) || len(err.Error()) > 300 {
			t.Errorf("%s: %v, want ErrInboxInput and ErrPrompt", name, err)
		}
	}
	if n := len(e.inbox()); n != 0 {
		t.Fatalf("%d rows offered", n)
	}
	acme := Values{"customer": raw(`"Acme"`)}
	for range 2 {
		if err := send("m1", acme, BusyQueue); err != nil {
			t.Fatal(err)
		}
		e.wake()
	}
	for _, v := range []Values{nil, {"customer": raw(`"Zeta"`)}, {"customer": raw(`"Acme"`), "vip": raw(`true`)}} {
		for _, b := range []Busy{BusyQueue, BusyReject} {
			if err := send("m1", v, b); !errors.Is(err, journal.ErrConflict) {
				t.Errorf("the key again with %s under %v: %v, want ErrConflict", v, b, err)
			}
		}
	}
	e.wantAsks(asked{"hi", "v1 helps Acme, vip false, friendly."})
}

// A panic of the hook ends the run failed, and says nothing of what it
// panicked with; a wake cut off while the hook ran writes nothing.
func TestPromptHookPanicAndCutOff(t *testing.T) {
	e := newPromptEnv(t, "sqlite")
	e.send("m1", "one", Values{"customer": raw(`"Acme"`)}, BusyQueue)
	w := e.worker(nil)
	told := 0
	w.Panicked = func(_ string, p any) {
		told++
		if strings.Contains(fmt.Sprint(p), "Acme") {
			t.Errorf("the report holds a value: %v", p)
		}
	}
	w.Prompt.Make = func(set Values, _ []string) (PromptText, error) { panic(string(set["customer"])) }
	e.env.wake(w)
	e.wantFailed(turnOf("m1"))
	if s := e.fold(); told != 1 || strings.Contains(string(s.Turn().EndPayload), "Acme") {
		t.Fatalf("told %d times, end %s", told, s.Turn().EndPayload)
	}
	e.send("m2", "two", nil, BusyQueue)
	n := len(e.read())
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	w = e.worker(nil)
	w.Prompt.Make = func(Values, []string) (PromptText, error) {
		cancel()
		return PromptText{}, errors.New("cut off")
	}
	if err := w.Wake(cut, e.k); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if got := len(e.read()); got != n {
		t.Fatalf("%d records after the cut, want %d", got, n)
	}
	e.clk.Add(time.Second)
	e.wake()
	e.wantAsks(asked{"two", "v1 helps Acme, vip false, friendly."})
}

// An export, its import and a fork keep the text and the values, also in
// the middle of a run: the copy goes on under the stored text on a worker
// whose prompt changed.
func TestPromptExportImportFork(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnv(t, b)
			e.tools = ScenarioBTools(e.world)
			e.model = ScriptedModel{World: e.world, Script: ScenarioB, Deterministic: true}
			e.run("m1", "refund order 7", Values{"customer": raw(`"Acme"`)}) // parked on email
			var buf bytes.Buffer
			if err := journal.Export(ctx, e.store, e.k, &buf); err != nil {
				t.Fatal(err)
			}
			fk := e.fork(e.stat().HeadSeq, "f1")
			x, err := journal.ReadExport(&buf)
			if err != nil {
				t.Fatal(err)
			}
			im := newPromptEnvOn(t, storeEnv(t, b, et0, nil), e.k)
			if _, err := im.store.Import(ctx, x); err != nil {
				t.Fatal(err)
			}
			fo := newPromptEnvOn(t, e.env, fk)
			for name, c := range map[string]*promptEnv{"import": im, "fork": fo} {
				c.prompt, c.tools, c.model = supportV2(), ScenarioBTools(c.world), ScriptedModel{World: c.world, Script: ScenarioB, Deterministic: true}
				if st := c.stat(); st.MinReader != PromptProto {
					t.Fatalf("%s: min_reader %d", name, st.MinReader)
				}
				s := c.foldOf(c.k)
				c.decideUnsigned(stepByName(t, s, ToolEmail).Wait)
				c.env.wake(forkWorker(c.worker(nil)))
				c.send("m2", "next", nil, BusyQueue)
				c.env.wake(forkWorker(c.worker(nil)))
				if len(c.asks) < 2 || c.asks[0] != (asked{"refund order 7", "v1 helps Acme, vip false, friendly."}) || c.asks[1] != (asked{"next", "v2 serves Acme, vip false, friendly!"}) {
					t.Fatalf("%s: asked %q", name, c.asks)
				}
				for _, r := range c.readOf(c.k) {
					if r.Phase == journal.PhaseAdopt {
						t.Fatalf("%s: adopted", name)
					}
				}
			}
		})
	}
}

// newPromptEnvOn is a promptEnv on session k of e's store.
func newPromptEnvOn(t *testing.T, e *env, k journal.SessionKey) *promptEnv {
	c := &env{t: t, store: e.store, handle: e.handle, rawHandle: e.rawHandle, raw: e.raw, clk: e.clk, k: k, world: NewWorld(), file: e.file}
	return &promptEnv{env: c, prompt: supportV1()}
}

// A session weft 0.28.1 wrote is read unchanged: its records fold with no
// prompt and no value, its open run goes on with no adopt for the prompt
// alone, and its next run has one.
func TestPromptOldSession(t *testing.T) {
	x, err := journal.ReadExport(bytes.NewReader(oldSession(t)))
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnvOn(t, storeEnv(t, b, et0, nil), journal.SessionKey{Namespace: "ns", ID: "s1"})
			if _, err := e.store.Import(ctx, x); err != nil {
				t.Fatal(err)
			}
			if st := e.stat(); st.MinReader != LoopProto {
				t.Fatalf("min_reader %d", st.MinReader)
			}
			s := e.fold()
			for _, tu := range s.Turns {
				if tu.Prompt != nil || tu.System != "" || tu.Values != nil || tu.Defaults != nil {
					t.Fatalf("turn %+v holds a prompt", tu)
				}
			}
			e.wantSet(Values{})
			var out bytes.Buffer
			if err := journal.Export(ctx, e.store, e.k, &out); err != nil || !bytes.Equal(out.Bytes(), oldSession(t)) {
				t.Fatalf("exported again it differs (%v)", err)
			}
			n := len(e.read())
			e.tools, e.model = ScenarioBTools(e.world), ScriptedModel{World: e.world, Script: ScenarioB, Deterministic: true}
			e.prompt, e.system = nil, "You are Acme support. <b>&"
			w := e.worker(nil)
			w.Build = "0.28.1"
			e.env.wake(w)
			if got := len(e.read()); got != n {
				t.Fatalf("%d records after a wake of the parked session, want %d", got, n)
			}
			for _, id := range s.Pending() {
				if ts := s.Steps[id]; ts.Open() {
					e.decideUnsigned(ts.Wait)
				}
			}
			e.env.wake(w)
			e.prompt = supportV1()
			e.run("m9", "nine", Values{"customer": raw(`"Acme"`)})
			if len(e.asks) != 2 || e.asks[0] != (asked{"parks", e.system}) || e.asks[1] != (asked{"nine", "v1 helps Acme, vip false, friendly."}) {
				t.Fatalf("asked %q", e.asks)
			}
		})
	}
}
