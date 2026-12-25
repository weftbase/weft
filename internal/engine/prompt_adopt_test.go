package engine_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// plainText is Worker.System of the program a run of these tests begins
// under.
const plainText = "You are plain."

// v1Acme is the text supportV1 makes for the customer Acme alone.
const v1Acme = "v1 helps Acme, vip false, friendly."

// plainEnv is a promptEnv of scenario B's tools, email waiting for an
// approval, whose program has no prompt yet.
func plainEnv(t *testing.T, backend string) *promptEnv {
	e := newPromptEnv(t, backend)
	e.prompt, e.system = nil, plainText
	e.tools = ScenarioBTools(e.world)
	e.model = ScriptedModel{World: e.world, Script: ScenarioB, Deterministic: true}
	return e
}

// parkedRun is a plainEnv with a run that sent v and waits for its approval.
func parkedRun(t *testing.T, backend string, v Values) *promptEnv {
	e := plainEnv(t, backend)
	e.run("m1", "refund order 7", v)
	return e
}

func (e *promptEnv) approve() {
	e.t.Helper()
	s := e.foldOf(e.k)
	for _, id := range s.Pending() {
		if ts := s.Steps[id]; ts.Open() {
			if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "ok "+id, DecisionFor(ts.Wait, OutcomeApprove), SigningKey{}); err != nil {
				e.t.Fatal(err)
			}
			return
		}
	}
	e.t.Fatal("no open wait")
}

// adopts are the session's adopt records.
func (e *promptEnv) adopts() []journal.StoredRecord {
	var out []journal.StoredRecord
	for _, r := range e.readOf(e.k) {
		if r.Phase == journal.PhaseAdopt {
			out = append(out, r)
		}
	}
	return out
}

// wantClosed checks that the last turn ended failed by ErrPrompt with no open
// call and no adopt.
func (e *promptEnv) wantClosed() State {
	e.t.Helper()
	s := e.fold()
	tu := s.Turn()
	if !tu.Ended || tu.Reason != EndModelError || !errors.Is(tu.Cause(), ErrPrompt) || !slices.Equal(tu.Causes, []string{"prompt"}) || tu.Prompt != nil {
		e.t.Fatalf("turn %+v end %s, want it failed by ErrPrompt", tu, tu.EndPayload)
	}
	if p := s.Pending(); len(p) != 0 {
		e.t.Fatalf("calls left open: %v", p)
	}
	for _, m := range tu.Models {
		if len(m.Response.Calls()) != len(m.Tools) {
			e.t.Fatalf("a call with no record: %+v", m)
		}
	}
	if n := len(e.adopts()); n != 0 {
		e.t.Fatalf("%d adopt records", n)
	}
	e.wellFormed()
	return s
}

// The stored bytes of an adopt that brings a text, the level it raises,
// what the fold reads from it, and that it is written once: a later
// version of the prompt, and a program with none, change nothing.
func TestPromptAdoptStoredBytes(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := parkedRun(t, b, Values{"customer": raw(`"Acme"`)})
			s := e.fold()
			from, n := s.Turn().Stamp, len(e.read())
			if st := e.stat(); st.MinReader != LoopProto {
				t.Fatalf("min_reader %d under plain instructions", st.MinReader)
			}
			e.prompt = supportV1()
			e.wake()
			rs := e.read()
			if len(rs) != n+1 || rs[n].Kind != journal.KindTurn || rs[n].Phase != journal.PhaseAdopt {
				t.Fatalf("journal %v, want one adopt", shape(rs))
			}
			ref := journal.PromptRef{Name: "support", Version: "p1:v1"}
			w := e.worker(nil)
			to := w.StampFor(&ref)
			wait := s.Pending()[0]
			if want := fmt.Sprintf(`{"cause":"config","checks":[{"result":"ok","step":%q}],"from":{"agent_rev":%q,"loop_proto":1},"prompt":{"name":"support","version":"p1:v1"},"to":{"agent_rev":%q,"loop_proto":1},"turn_id":%q}`,
				wait, from.AgentRev, to.AgentRev, s.Turn().ID); string(rs[n].Head) != want {
				t.Errorf("head\n%s\nwant\n%s", rs[n].Head, want)
			}
			if want := `{"defaults":{"tone":"friendly","vip":false},"system":"v1 helps Acme, vip false, friendly.","values":{"customer":"Acme"}}`; string(rs[n].Payload.Inline) != want {
				t.Errorf("payload\n%s\nwant\n%s", rs[n].Payload.Inline, want)
			}
			if st := e.stat(); st.MinReader != PromptProto {
				t.Errorf("min_reader %d after the adopt, want %d", st.MinReader, PromptProto)
			}
			s = e.fold()
			tu := s.Turn()
			if tu.Prompt == nil || *tu.Prompt != ref || tu.System != v1Acme || tu.Stamp != to ||
				!sameValues(tu.Values, Values{"customer": raw(`"Acme"`)}) || !sameValues(tu.Defaults, Values{"tone": raw(`"friendly"`), "vip": raw(`false`)}) {
				t.Fatalf("turn %+v", tu)
			}
			for _, p := range []*fakePrompt{supportV2(), nil} {
				e.prompt = p
				e.wake()
			}
			if got := len(e.read()); got != n+1 {
				t.Fatalf("%d records after two more programs, want %d", got, n+1)
			}
			e.approve()
			e.wake() // the program has no prompt again
			e.wantAsks(asked{"refund order 7", plainText}, asked{"refund order 7", v1Acme})
			var h journal.ModelResultHead
			models := recsOf(e.read(), journal.KindModel)
			_ = DecodeHead(models[len(models)-1].Head, &h)
			if want := SystemID("p1:v1", tu.ID, nil); h.Req.Sys != want {
				t.Errorf("req.sys %s, want %s", h.Req.Sys, want)
			}
		})
	}
}

// An adopt that brings no text is the record it was, byte for byte: the
// golden was written before one could bring a text, and is not written
// again.
func TestPlainAdoptKeepsItsBytes(t *testing.T) {
	e := plainEnv(t, "memory")
	seed := &countingRand{}
	work := func() {
		w := e.worker(nil)
		w.Rand, w.Build = seed, "0.28.1"
		e.env.wake(w)
	}
	e.send("m1", "refund order 7", nil, BusyQueue)
	work()
	e.system = "You are other."
	work()
	a := e.adopts()
	if len(a) != 1 {
		t.Fatalf("%d adopts", len(a))
	}
	got := append(prev.ReplaceAll(a[0].Envelope, nil), "\n"+string(a[0].Payload.Inline)+"\n"...)
	const file = "testdata/adopt_plain.golden"
	if os.Getenv("WEFT_ADOPT_GOLDEN") == "write" {
		if err := os.WriteFile(file, got, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
}

// Killed at every boundary of a run under plain instructions, the
// model intent and each dispatch among them, the run goes on under a
// program with a prompt: made once, sent with every later model call, no
// call lost or run twice. A run already answered needs no text and gets
// none.
func TestPromptAdoptAfterAKill(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Parallel()
			adopted, answered := 0, 0
			for kill := 1; ; kill++ {
				e := plainEnv(t, b)
				e.tools = ScenarioATools(e.world)
				e.model = ScriptedModel{World: e.world, Script: ScenarioA, Deterministic: true}
				e.send("m1", "refund order 7", Values{"customer": raw(`"Acme"`)}, BusyQueue)
				rec := &recorder{e: e.env, killI: kill}
				if err := e.worker(rec.hook).Wake(ctx, e.k); err == nil {
					break
				} else if !errors.Is(err, ErrKilled) {
					t.Fatal(err)
				}
				at := fmt.Sprintf("killed at %+v", rec.seen[kill-1])
				before, plain := e.fold(), len(e.asks)
				began := before.Turn() != nil
				ended := began && before.Turn().Ended
				e.prompt = supportV1()
				e.clk.Add(ttl)
				e.wake()
				s := e.fold()
				tu := s.Turn()
				if !tu.Ended || tu.Reason != "" || len(s.Pending()) != 0 {
					t.Fatalf("%s: turn %+v", at, tu)
				}
				e.wellFormed()
				e.world.CheckAttempts()
				for _, a := range e.asks[plain:] {
					if a.system != v1Acme {
						t.Fatalf("%s: then the model was sent %q", at, a.system)
					}
				}
				switch n := len(e.adopts()); {
				case !began || ended:
					if n != 0 {
						t.Fatalf("%s: %d adopts", at, n)
					}
				case len(e.asks) == plain: // it had its answer: nothing to send
					answered++
					if n != 0 || tu.Prompt != nil || e.prompt.calls != 0 {
						t.Fatalf("%s: a run with its answer got a text", at)
					}
				default:
					adopted++
					if n != 1 || tu.System != v1Acme || e.prompt.calls != 1 {
						t.Fatalf("%s: %d adopts, the text %q made %d times", at, n, tu.System, e.prompt.calls)
					}
				}
			}
			if adopted < 10 || answered == 0 {
				t.Fatalf("%d runs adopted, %d found answered", adopted, answered)
			}
		})
	}
}

// The adopt itself killed on each side of its append: before it, the
// next program's version is made and stored; after it, the stored one
// stays.
func TestPromptAdoptKilled(t *testing.T) {
	for _, b := range backends {
		for _, kind := range []string{BAppendBefore, BAppendAfter} {
			t.Run(fmt.Sprint(b, " ", kind), func(t *testing.T) {
				e := parkedRun(t, b, Values{"customer": raw(`"Acme"`)})
				e.prompt = supportV1()
				w := e.worker(func(b Boundary) bool { return b.Kind == kind })
				if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
					t.Fatal(err)
				}
				e.prompt = supportV2()
				e.clk.Add(ttl)
				e.approve()
				e.wake()
				want := v1Acme
				if kind == BAppendBefore {
					want = "v2 serves Acme, vip false, friendly!"
				}
				e.wantAsks(asked{"refund order 7", plainText}, asked{"refund order 7", want})
				if n := len(e.adopts()); n != 1 {
					t.Fatalf("%d adopts", n)
				}
			})
		}
	}
}

// Killed at every boundary of a run under plain instructions, and gone on
// with under a prompt that cannot be made: the run ends failed with
// nothing open, no model call and no handler call after the kill, and a
// call that may have started and has no answer reads unknown, never
// canceled. The session goes on.
func TestPromptAdoptCannotBeMade(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Parallel()
			failed, unknown := 0, 0
			for kill := 1; ; kill++ {
				e := plainEnv(t, b)
				e.tools = ScenarioATools(e.world)
				e.model = ScriptedModel{World: e.world, Script: ScenarioA, Deterministic: true}
				e.send("m1", "refund order 7", Values{"vip": raw(`true`)}, BusyQueue)
				rec := &recorder{e: e.env, killI: kill}
				if err := e.worker(rec.hook).Wake(ctx, e.k); err == nil {
					break
				} else if !errors.Is(err, ErrKilled) {
					t.Fatal(err)
				}
				at := fmt.Sprintf("killed at %+v", rec.seen[kill-1])
				before, plain, ran := e.fold(), len(e.asks), e.ran()
				tu := before.Turn()
				e.prompt = supportV1() // customer is missing
				e.clk.Add(ttl)
				e.wake()
				if len(e.asks) != plain || e.ran() != ran {
					t.Fatalf("%s: %d asks and %d handler calls after the kill", at, len(e.asks)-plain, e.ran()-ran)
				}
				if s := e.fold(); s.Turn().Reason == "" {
					continue // it had its answer
				}
				if tu == nil {
					e.wantFailed(turnOf("m1"))
					continue
				}
				failed++
				s := e.wantClosed()
				for _, id := range before.Pending() {
					cur := before.Steps[id].Current()
					r, _ := s.Steps[id].Settled()
					w := e.world.Snapshot()
					if len(w.KeyedCalls[id])+w.Never[id] > 0 {
						unknown++
						if r.Status != journal.ToolUnknown {
							t.Fatalf("%s: %s ran and reads %s", at, cur.Name, r.Status)
						}
					}
				}
				e.run("m2", "next", Values{"customer": raw(`"Acme"`)})
				if a := e.asks[plain]; a != (asked{"next", "v1 helps Acme, vip true, friendly."}) {
					t.Fatalf("%s: then asked %q", at, a)
				}
			}
			if failed < 10 || unknown == 0 {
				t.Fatalf("%d runs failed, %d calls unknown", failed, unknown)
			}
		})
	}
}

// A run that waits for an approval ends failed under a text that cannot
// be made or is too large: the approval given meanwhile runs nothing.
func TestPromptAdoptFailsParked(t *testing.T) {
	for _, b := range backends {
		for name, p := range map[string]func(*fakePrompt){
			"missing":   func(p *fakePrompt) { p.declared["order"] = "string" },
			"too large": func(p *fakePrompt) { p.text = strings.Repeat("t", MaxPromptBytes+1) },
		} {
			t.Run(b+" "+name, func(t *testing.T) {
				e := parkedRun(t, b, Values{"customer": raw(`"Acme"`)})
				e.prompt = supportV1()
				p(e.prompt)
				e.approve()
				e.wake()
				s := e.wantClosed()
				if r, _ := stepByName(t, s, ToolEmail).Settled(); r.Status != journal.ToolCanceled || e.emailRan() != 0 {
					t.Fatalf("the waiting call reads %s and ran %d times", r.Status, e.emailRan())
				}
				if st := e.stat(); st.MinReader != LoopProto || len(e.inbox()) != 0 {
					t.Fatalf("stat %+v, %d rows", st, len(e.inbox()))
				}
				e.wantSet(Values{"customer": raw(`"Acme"`)})
				e.prompt = supportV1()
				e.run("m2", "next", nil)
				if a := e.asks[len(e.asks)-1]; a != (asked{"next", v1Acme}) {
					t.Fatalf("then asked %q", a)
				}
			})
		}
	}
}

// A run that is canceled or interrupted is not given a text and does not
// fail for one: it ends canceled, before the wake's first plan too.
func TestPromptAdoptCanceled(t *testing.T) {
	for _, b := range backends {
		for _, busy := range []Busy{-1, BusyInterrupt, BusyRollback} {
			t.Run(fmt.Sprint(b, " ", busy), func(t *testing.T) {
				e := parkedRun(t, b, Values{"customer": raw(`7`)}) // no text could be made
				id := e.turn().ID
				e.prompt = supportV1()
				if busy < 0 {
					if _, err := (Inbox{Store: e.store}).Cancel(ctx, e.k, user, "c1", id); err != nil {
						t.Fatal(err)
					}
				} else {
					e.send("m2", "instead", Values{"customer": raw(`"Acme"`)}, busy)
				}
				e.wake()
				s := e.fold()
				if tu := s.Turns[0]; tu.ID != id || tu.Reason != EndCanceled || tu.Prompt != nil {
					t.Fatalf("turn %+v", tu)
				}
				if n := len(e.adopts()); n != 0 {
					t.Fatalf("%d adopts", n)
				}
				if busy >= 0 && s.Turn().System != v1Acme {
					t.Fatalf("the next run %+v", s.Turn())
				}
			})
		}
	}
}

// A run whose policy holds it for its own agent stays held: no text is
// made and nothing is written, whether or not the rest of the agent is
// the same.
func TestPromptAdoptHeld(t *testing.T) {
	for _, same := range []bool{true, false} {
		t.Run(fmt.Sprint("same agent ", same), func(t *testing.T) {
			e := plainEnv(t, "memory")
			w := e.worker(nil)
			st := w.Stamp()
			e.write(e.clk.Now(), e.rec(journal.KindTurn, journal.PhaseStart, "", 0,
				journal.TurnStartHead{TurnID: turnOf("m1"), InputID: "1", Stamp: st, OnChange: journal.OnChangeHold}, Input("send it")))
			if !same {
				e.system = "You are other."
			}
			n := len(e.read())
			e.prompt = supportV1()
			e.wake()
			if len(e.read()) != n || e.prompt.calls != 0 || len(e.asks) != 0 {
				t.Fatalf("%d records, %d texts made, %d asks: want a yield", len(e.read())-n, e.prompt.calls, len(e.asks))
			}
		})
	}
}

// The values an adopt stores stand in the place of its start's: a steer
// before the adopt or after it counts from the next run, a value of
// another type is kept beside the default that wins, and no default is.
func TestPromptAdoptSetValues(t *testing.T) {
	e := plainEnv(t, "sqlite")
	e.run("m0", "zero", Values{"customer": raw(`"Acme"`), "vip": raw(`"old"`), "extra": raw(`1`)})
	e.approve()
	e.wake()
	e.run("m1", "one", Values{"tone": raw(`"dry"`)})
	e.send("m2", "steer", Values{"customer": raw(`"Zeta"`)}, BusySteer)
	e.wake()
	e.prompt = supportV1()
	e.wake()
	e.send("m3", "steer", Values{"tone": raw(`null`)}, BusySteer)
	e.wake()
	s := e.fold()
	if tu := s.Turn(); tu.System != "v1 helps Acme, vip false, dry." || !sameValues(tu.Values, Values{"customer": raw(`"Acme"`), "extra": raw(`1`), "tone": raw(`"dry"`), "vip": raw(`"old"`)}) {
		t.Fatalf("turn %+v values %s", tu, tu.Values)
	}
	if !reflect.DeepEqual(e.unused, [][]string{{"vip"}, {"extra"}}) {
		t.Fatalf("unused %v", e.unused)
	}
	e.wantSet(Values{"customer": raw(`"Zeta"`), "extra": raw(`1`), "vip": raw(`"old"`)})
	e.send("m4", "next", nil, BusyInterrupt)
	e.wake()
	if s := e.fold(); s.Turn().System != "v1 helps Zeta, vip false, friendly." {
		t.Fatalf("the next run has %q", s.Turn().System)
	}
}

// An export, its import and a fork in the middle of an adopted run keep
// its text; one made before the adopt gets a text of its own.
func TestPromptAdoptExportImportFork(t *testing.T) {
	for _, b := range backends {
		for _, before := range []bool{true, false} {
			t.Run(fmt.Sprint(b, " before the adopt ", before), func(t *testing.T) {
				e := parkedRun(t, b, Values{"customer": raw(`"Acme"`)})
				if !before {
					e.prompt = supportV1()
					e.wake()
				}
				var buf bytes.Buffer
				if err := journal.Export(ctx, e.store, e.k, &buf); err != nil {
					t.Fatal(err)
				}
				x, err := journal.ReadExport(&buf)
				if err != nil {
					t.Fatal(err)
				}
				im := newPromptEnvOn(t, storeEnv(t, b, et0, nil), e.k)
				if _, err := im.store.Import(ctx, x); err != nil {
					t.Fatal(err)
				}
				fo := newPromptEnvOn(t, e.env, e.fork(e.stat().HeadSeq, "f1"))
				want := v1Acme
				if before {
					want = "v2 serves Acme, vip false, friendly!"
				}
				for name, c := range map[string]*promptEnv{"import": im, "fork": fo} {
					c.prompt, c.tools, c.model = supportV2(), ScenarioBTools(c.world), ScriptedModel{World: c.world, Script: ScenarioB, Deterministic: true}
					c.approve()
					c.env.wake(forkWorker(c.worker(nil)))
					if !slices.Equal(c.asks, []asked{{"refund order 7", want}}) || len(c.adopts()) != 1 {
						t.Fatalf("%s: asked %q, %d adopts, want %q", name, c.asks, len(c.adopts()), want)
					}
					if st := c.stat(); st.MinReader != PromptProto {
						t.Fatalf("%s: min_reader %d", name, st.MinReader)
					}
				}
			})
		}
	}
}

// An erase removes the text, the values and the defaults of an adopt from
// the store's files; its envelope never held them.
func TestPromptAdoptErase(t *testing.T) {
	e := parkedRun(t, "sqlite", Values{"customer": raw(`"VALUEMARK"`)})
	e.prompt = supportV1()
	e.prompt.text = "TEXTMARK for {customer}, {tone}"
	e.prompt.defaults["tone"] = raw(`"DEFAULTMARK"`)
	e.wake()
	a := e.adopts()
	marks := []string{"TEXTMARK", "DEFAULTMARK", "VALUEMARK"}
	hash := strings.TrimPrefix(journal.ChainHash([]byte("TEXTMARK for VALUEMARK, DEFAULTMARK")), "h1:")
	for _, m := range append(marks, hash) {
		if len(a) != 1 || bytes.Contains(a[0].Envelope, []byte(m)) || m != hash && !bytes.Contains(a[0].Payload.Inline, []byte(m)) {
			t.Fatalf("%s in %+v", m, a)
		}
	}
	r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}
	if err := errors.Join(Erase(ctx, e.store, e.k, r)); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "-wal"} {
		file, err := os.ReadFile(e.file + suffix)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		for _, m := range marks {
			if bytes.Contains(file, []byte(m)) {
				t.Errorf("%s is in the file%s after the erase", m, suffix)
			}
		}
	}
}

// An adopt no reader takes is damage: a prompt with no text, one that
// brings a second text to a run.
func TestPromptAdoptDamaged(t *testing.T) {
	ref := &journal.PromptRef{Name: "support", Version: "p1:v1"}
	for name, c := range map[string]struct {
		start   *journal.PromptRef
		payload string
	}{
		"no text":     {nil, `{}`},
		"null value":  {nil, `{"system":"a","values":{"a":null}}`},
		"second text": {ref, `{"system":"b"}`},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			in := `{"content":[],"role":"user"}`
			if c.start != nil {
				in = `{"content":[],"role":"user","system":"a"}`
			}
			e.write(e.clk.Now(),
				e.rec(journal.KindTurn, journal.PhaseStart, "", 0, journal.TurnStartHead{TurnID: "t:1", Prompt: c.start}, in),
				e.rec(journal.KindTurn, journal.PhaseAdopt, "", 0, journal.TurnAdoptHead{TurnID: "t:1", Prompt: ref}, c.payload))
			if _, err := FoldSession(e.headerOf(e.k), e.read()); !errors.Is(err, ErrDamaged) {
				t.Fatalf("%v, want ErrDamaged", err)
			}
		})
	}
}

// A tool's answer that waits in the inbox when a run ends for want of a
// text is not lost, whatever the call's class: it is recorded first.
func TestPromptAdoptFailureKeepsAnAnswer(t *testing.T) {
	for _, tool := range []string{ToolLookup, ToolCharge, ToolEmail} {
		t.Run(tool, func(t *testing.T) {
			e := plainEnv(t, "sqlite")
			e.tools = ScenarioATools(e.world)
			e.model = ScriptedModel{World: e.world, Script: ScenarioA, Deterministic: true}
			e.send("m1", "refund order 7", nil, BusyQueue)
			w := e.worker(func(b Boundary) bool { return b.Kind == BToolAfter && e.nameOf(b.Step) == tool })
			if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
				t.Fatal(err)
			}
			s := e.fold()
			ts := stepByName(t, s, tool)
			e.late(ts.Step, ts.Current().Attempt, ts.Current().Head.Holder, `"answered"`)
			e.prompt = supportV1()
			e.clk.Add(ttl)
			e.wake()
			s = e.wantClosed()
			if r, _ := s.Steps[ts.Step].Settled(); r.Status != journal.ToolOK || r.Late || string(r.Payload) != `"answered"` {
				t.Fatalf("the call reads %s %s", r.Status, r.Payload)
			}
		})
	}
}

// A run cut off when only its end was missing, after an answer tool, a met
// stop condition or its last allowed step, ends as it would have: no text
// is made for it, so none can fail it.
func TestPromptAdoptNotForAnEndedRun(t *testing.T) {
	for name, c := range map[string]struct {
		reason string
		edit   func(*Worker)
	}{
		"answer tool":    {"", func(w *Worker) { w.Tools = slices.Clone(w.Tools); w.Tools[0].Answer = true }},
		"stop condition": {"", func(w *Worker) { w.Stop = func([]core.StepRecord) bool { return true } }},
		"step budget":    {EndMaxSteps, func(w *Worker) { w.MaxSteps = 1 }},
	} {
		t.Run(name, func(t *testing.T) {
			found := 0
			for kill := 1; ; kill++ {
				e := plainEnv(t, "memory")
				e.tools = ScenarioATools(e.world)
				e.model = ScriptedModel{World: e.world, Script: ScenarioA, Deterministic: true}
				e.send("m1", "refund order 7", nil, BusyQueue)
				rec := &recorder{e: e.env, killI: kill}
				w := e.worker(rec.hook)
				c.edit(&w)
				if err := w.Wake(ctx, e.k); err == nil {
					break
				} else if !errors.Is(err, ErrKilled) {
					t.Fatal(err)
				}
				s := e.fold()
				if tu := s.Turn(); tu == nil || tu.Ended || len(tu.Models) == 0 || len(tu.Models[0].Tools) == 0 || len(s.Pending()) > 0 {
					continue
				}
				found++
				e.prompt = supportV1() // customer is missing
				e.clk.Add(ttl)
				w = e.worker(nil)
				c.edit(&w)
				e.env.wake(w)
				s = e.fold()
				if tu := s.Turn(); !tu.Ended || tu.Reason != c.reason || tu.Prompt != nil || e.prompt.calls != 0 || len(e.adopts()) != 0 {
					t.Fatalf("killed at %+v: turn %+v, %d texts made, want it ended %q", rec.seen[kill-1], tu, e.prompt.calls, c.reason)
				}
			}
			if found == 0 {
				t.Fatal("no kill left only the end to write")
			}
		})
	}
}

// A value of another type counts the same in the message of the open run
// that gets the prompt and in the message of a run that ended before it:
// the value set earlier is used, else the default.
func TestPromptAdoptValueOfAnotherType(t *testing.T) {
	first := Values{"customer": raw(`"Acme"`), "tone": raw(`3`)}
	second := Values{"customer": raw(`5`)}
	const text = "v1 helps Acme, vip false, friendly."
	for _, b := range backends {
		t.Run(b+"/both runs ended", func(t *testing.T) {
			e := plainEnv(t, b)
			for i, v := range []Values{first, second} {
				e.run(fmt.Sprint("m", i), fmt.Sprint("refund order ", i), v)
				e.approve()
				e.wake()
			}
			e.prompt = supportV1()
			e.run("m2", "refund order 7", nil)
			if s := e.fold(); s.Turn().System != text {
				t.Fatalf("the text %q, end %s; want %q", s.Turn().System, s.Turn().EndPayload, text)
			}
		})
		t.Run(b+"/the second waits", func(t *testing.T) {
			e := plainEnv(t, b)
			e.run("m0", "refund order 5", first)
			e.approve()
			e.wake()
			e.run("m1", "refund order 6", second)
			e.prompt = supportV1()
			e.approve()
			e.wake()
			e.wantText(text)
		})
	}
}

// The values of an open run's own message that take the set over its cap
// fail the run under its first prompt: no older value stands in for them,
// and the approved call is not made.
func TestPromptAdoptOwnValuesOverTheCap(t *testing.T) {
	half := big(MaxValuesBytes/2 + 100)
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := plainEnv(t, b)
			e.run("m0", "refund order 5", Values{"customer": raw(`"Acme"`), "a": half})
			e.approve()
			e.wake()
			e.run("m1", "refund order 6", Values{"customer": raw(`"Zeta"`), "b": half})
			asks, ran := len(e.asks), e.ran()
			e.prompt = supportV1()
			e.approve()
			e.wake()
			s := e.wantClosed()
			if want := fmt.Sprintf("would be over %d bytes", MaxValuesBytes); !strings.Contains(string(s.Turn().EndPayload), want) {
				t.Errorf("the run ended with %s, want %q in it", s.Turn().EndPayload, want)
			}
			if len(e.asks) != asks || e.ran() != ran {
				t.Errorf("%d model calls and %d tool calls after the approval, want none", len(e.asks)-asks, e.ran()-ran)
			}
		})
	}
}
