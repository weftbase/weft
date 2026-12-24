package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// kidEnv is a session whose runs have the prompt lead (nil: none) and
// whose child tool's child sessions have the prompt kid. The lead's model
// makes one call of the tool per word of the message it answers.
type kidEnv struct {
	*env
	lead, kid *fakePrompt
	names     []string                                   // what the tool's ChildPrompt declares; nil: the option is not given
	takes     func(name string, v json.RawMessage) error // and what it takes; nil: all
	unused    []string                                   // what the lead's worker was told, "prompt: why: names"
	mode      []ChildOption
	texts     []string // the instructions the children's model was sent
}

func newKidEnv(t *testing.T, backend string, mode ...ChildOption) *kidEnv {
	return &kidEnv{env: newEnvOn(t, backend), lead: supportV1(), kid: kidPrompt(), names: []string{"tone", "customer"}, mode: mode}
}

// kidPrompt is a subagent's prompt: customer is required, tone has a
// default of its own.
func kidPrompt() *fakePrompt {
	return &fakePrompt{version: "p1:k1", text: "kid for {customer}, {tone}", declared: map[string]string{"customer": "string", "tone": "string"}, defaults: Values{"tone": raw(`"plain"`)}}
}

func (e *kidEnv) worker(k journal.SessionKey, hook func(Boundary) bool) Worker {
	if k != e.k {
		w := e.env.worker(nil, hook)
		w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
			e.texts = append(e.texts, req.System)
			return Say("found"), nil
		})
		w.Prompt = e.kid.prompt()
		return w
	}
	opts := append([]ChildOption{RunsAgent(testChildAgent)}, e.mode...)
	if e.names != nil {
		opts = append(opts, ChildPrompt(&RunPrompt{Name: "kid", Declares: e.names, Takes: e.takes}))
	}
	w := e.env.worker([]Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), opts...)}, hook)
	w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
		last := req.Transcript[len(req.Transcript)-1]
		if last.Role != core.RoleUser || strings.HasPrefix(last.Text(), "[weft] ") {
			return Say("done"), nil
		}
		var calls []Call
		for i, word := range strings.Fields(last.Text()) {
			args, _ := json.Marshal(map[string]string{"task": word})
			calls = append(calls, Call{ID: fmt.Sprint("r", i), Name: toolResearch, Args: args})
		}
		return CallTools(calls...), nil
	})
	if e.lead != nil {
		w.Prompt = e.lead.prompt()
	}
	w.PromptUnused = func(prompt, why string, names []string) {
		if prompt == "kid" {
			e.unused = append(e.unused, fmt.Sprint(why, ": ", names))
		}
	}
	return w
}

func (e *kidEnv) send(key, text string, v Values) {
	e.t.Helper()
	if _, _, err := (Inbox{Store: e.store}).SendValues(ctx, e.k, user, key, core.User(text), v, BusyQueue); err != nil {
		e.t.Fatal(err)
	}
}

func (e *kidEnv) wake() {
	e.t.Helper()
	e.env.wake(e.worker(e.k, nil))
}

// drive wakes every due session until none is.
func (e *kidEnv) drive() {
	e.t.Helper()
	for range 40 {
		ks, err := e.store.Wakes().Due(ctx, e.clk.Now())
		if err != nil {
			e.t.Fatal(err)
		}
		if len(ks) == 0 {
			return
		}
		for _, k := range ks {
			w := e.worker(k, nil)
			if err := w.Wake(ctx, k); err != nil {
				e.t.Fatalf("wake %s: %v", k.ID, err)
			}
		}
	}
	e.t.Fatal("still due after 40 rounds")
}

// intents are the session's child intents, in record order.
func (e *kidEnv) intents() []journal.StoredRecord {
	var out []journal.StoredRecord
	for _, r := range e.read() {
		if r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent {
			out = append(out, r)
		}
	}
	return out
}

func childKey(t *testing.T, k journal.SessionKey, r journal.StoredRecord) journal.SessionKey {
	t.Helper()
	var h journal.ChildIntentHead
	if err := json.Unmarshal(r.Head, &h); err != nil {
		t.Fatal(err)
	}
	return journal.SessionKey{Namespace: k.Namespace, ID: h.ChildSession}
}

// The stored bytes of a call to a subagent: the values its prompt declares
// that the run has, the default the run's text used winning over a set
// value of another type, as the intent's last member; the same in the
// child's message; nothing in a head. A subagent with no prompt, and a run
// with none, store the bytes they did.
func TestChildValuesStoredBytes(t *testing.T) {
	const call = `"call":"r0","name":"research","args":{"task":"look"},"input":"{\"task\":\"look\"}"`
	const message = `{"role":"user","content":[{"type":"text","text":"{\"task\":\"look\"}"}]}`
	given := Values{"customer": raw(`"Acme"`), "vip": raw(`true`), "stray": raw(`"ACMESTRAY"`)}
	for _, c := range []struct {
		row       string
		change    func(e *kidEnv)
		values    string // of the intent
		message   string
		minReader journal.Proto
	}{
		{"values", func(e *kidEnv) { e.names = []string{"vip", "tone", "customer", "none"} },
			`,"values":{"customer":"Acme","tone":"friendly","vip":true}`,
			`{"content":[{"type":"text","text":"{\"task\":\"look\"}"}],"role":"user","values":{"customer":"Acme","tone":"friendly","vip":true}}`, PromptProto},
		{"the run used its default", func(e *kidEnv) { // set when tone was a number
			e.lead.declared = map[string]string{"customer": "string", "vip": "bool", "tone": "number"}
			e.lead.defaults = Values{"tone": raw(`1`)}
			e.send("m0", "", Values{"customer": raw(`"Acme"`), "tone": raw(`7`)})
			e.wake()
			e.lead = supportV1()
		}, `,"values":{"customer":"Acme","tone":"friendly"}`,
			`{"content":[{"type":"text","text":"{\"task\":\"look\"}"}],"role":"user","values":{"customer":"Acme","tone":"friendly"}}`, PromptProto},
		{"values of another type", func(e *kidEnv) { // set or default
			e.names = []string{"vip", "tone", "customer"}
			e.takes = func(name string, v json.RawMessage) error {
				if name != "customer" {
					return errors.New("another type")
				}
				return nil
			}
		}, `,"values":{"customer":"Acme"}`,
			`{"content":[{"type":"text","text":"{\"task\":\"look\"}"}],"role":"user","values":{"customer":"Acme"}}`, PromptProto},
		{"a subagent with no prompt", func(e *kidEnv) { e.names = nil }, "", message, PromptProto},
		{"names the run has not", func(e *kidEnv) { e.names = []string{"none"} }, "", message, PromptProto},
		{"a run with no prompt", func(e *kidEnv) { e.lead = nil }, "", message, LoopProto},
	} {
		t.Run(c.row, func(t *testing.T) {
			e := newKidEnv(t, "memory")
			c.change(e)
			e.send("m1", "look", given)
			e.wake()
			in := e.intents()
			if len(in) != 1 {
				t.Fatalf("%d child intents", len(in))
			}
			s := e.fold()
			model := s.Turn().Models[0].Step
			if want := `{"model":"` + model + `",` + call + c.values + `}`; string(in[0].Payload.Inline) != want {
				t.Errorf("the intent holds\n%s\nwant\n%s", in[0].Payload.Inline, want)
			}
			if strings.Contains(string(in[0].Envelope), "Acme") {
				t.Errorf("the intent's envelope holds a value: %s", in[0].Envelope)
			}
			rows, err := e.store.Inbox(ctx, childKey(t, e.k, in[0]), 0)
			if err != nil || len(rows) != 1 {
				t.Fatalf("the child's inbox: %v, %v", rows, err)
			}
			if string(rows[0].Payload) != c.message {
				t.Errorf("the child was offered\n%s\nwant\n%s", rows[0].Payload, c.message)
			}
			var unused []string
			if e.takes != nil {
				unused = []string{UnusedType + ": [tone vip]"}
			}
			if !slices.Equal(e.unused, unused) {
				t.Errorf("told %q, want %q", e.unused, unused)
			}
			if got := e.stat().MinReader; got != c.minReader {
				t.Errorf("min_reader %d, want %d", got, c.minReader)
			}
		})
	}
}

// A parent killed at any boundary of the wake that makes the call, and
// gone on with by a program whose prompt, subagent and names differ, gives
// the child what the call's record says, once.
func TestChildValuesRestart(t *testing.T) {
	for name, mode := range map[string][]ChildOption{"sync": nil, "async": {Async()}, "notify": {Async(), Deliver()}} {
		t.Run(name, func(t *testing.T) {
			frozen := 0
			for n := 0; ; n++ {
				e := newKidEnv(t, "memory", mode...)
				e.send("m1", "look", Values{"customer": raw(`"Acme"`), "tone": raw(`"dry"`)})
				at, killed := 0, false
				err := func() error {
					w := e.worker(e.k, func(Boundary) bool { at++; killed = killed || at == n+1; return at == n+1 })
					return w.Wake(ctx, e.k)
				}()
				if !killed {
					if err != nil {
						t.Fatal(err)
					}
					break
				}
				if !errors.Is(err, ErrKilled) {
					t.Fatalf("boundary %d: %v", n, err)
				}
				before := e.intents()
				e.clk.Add(ttl + 1)
				e.names = []string{"customer"}
				e.lead, e.kid.version = supportV2(), "p1:k2"
				e.kid.text = "new kid for {customer}, {tone}"
				e.drive()
				after, want := e.intents(), "new kid for Acme, plain" // recorded by the new program
				if len(before) == 1 {
					frozen++
					want = "new kid for Acme, dry"
					if string(before[0].Payload.Inline) != string(after[0].Payload.Inline) {
						t.Fatalf("boundary %d: the intent changed", n)
					}
				}
				if len(after) != 1 || !slices.Equal(e.texts, []string{want}) {
					t.Fatalf("boundary %d: %d intents, the child was sent %q, want %q", n, len(after), e.texts, want)
				}
				if s := e.fold(); !s.Turn().Ended || s.Turn().Reason != "" {
					t.Fatalf("boundary %d: the parent's turn %+v", n, s.Turn())
				}
			}
			if frozen < 4 {
				t.Fatalf("only %d boundaries with the call recorded", frozen)
			}
		})
	}
}

// Several calls of one step get the values of their run each; a call the
// model makes again in a later run gets that run's; and a call that waited
// for a MaxSubagents slot while the values changed gets those it was
// recorded with.
func TestChildValuesPerCall(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newKidEnv(t, b)
			e.send("m1", "look again", Values{"customer": raw(`"Acme"`)})
			e.drive()
			e.send("m2", "look", Values{"customer": raw(`"Zeta"`)})
			e.drive()
			if want := []string{"kid for Acme, friendly", "kid for Acme, friendly", "kid for Zeta, friendly"}; !slices.Equal(e.texts, want) {
				t.Errorf("the children were sent %q, want %q", e.texts, want)
			}

			e = newKidEnv(t, b, Async(), MaxSubagents(1))
			e.send("m1", "look again", Values{"customer": raw(`"Acme"`)})
			e.wake() // one child made, the other waits
			e.send("m2", "look", Values{"customer": raw(`"Zeta"`)})
			e.wake()
			if n := len(e.intents()); n != 3 {
				t.Fatalf("%d calls, want 3", n)
			}
			e.drive()
			if want := []string{"kid for Acme, friendly", "kid for Acme, friendly", "kid for Zeta, friendly"}; !slices.Equal(e.texts, want) {
				t.Errorf("the children were sent %q, want %q", e.texts, want)
			}
		})
	}
}

// What the child's prompt cannot use ends the child's run and the parent's
// model is told the subagent failed: a value its program now needs, one it
// now declares with another type, and values and defaults that are together
// over the cap. No text of the parent holds the value.
func TestChildValuesFail(t *testing.T) {
	for _, c := range []struct {
		row    string
		change func(e *kidEnv)
		want   string
	}{
		{"missing", func(e *kidEnv) { e.kid.declared["order"] = "number" }, `missing [\"order\"]`},
		{"left out for its type", func(e *kidEnv) {
			e.takes = func(string, json.RawMessage) error { return errors.New("another type") }
		}, `missing [\"customer\"]`},
		{"another type", func(e *kidEnv) { e.kid.declared["customer"] = "number" }, `value \"customer\" must be a number`},
		{"over the cap", func(e *kidEnv) { e.lead.defaults["tone"] = big(MaxValuesBytes) }, `over 65536 bytes`},
	} {
		t.Run(c.row, func(t *testing.T) {
			e := newKidEnv(t, "memory")
			c.change(e)
			e.send("m1", "look", Values{"customer": raw(`"Acme"`)})
			e.drive()
			in := e.intents()
			res, ok := e.fold().Steps[in[0].Step].Settled()
			if got := string(res.Payload); !ok || res.Status != journal.ToolError || !strings.Contains(got, "SUBAGENT_FAILED") || !strings.Contains(got, c.want) || strings.Contains(got, "Acme") {
				t.Errorf("the parent's model reads %s %s, want SUBAGENT_FAILED with %s", res.Status, got, c.want)
			}
			s, err := Fold("child", e.readOf(childKey(t, e.k, in[0])))
			if err != nil {
				t.Fatal(err)
			}
			if tu := s.Turn(); !errors.Is(tu.Cause(), ErrPrompt) || tu.Called || len(e.texts) != 0 {
				t.Errorf("the child's turn %+v, sent %q", tu, e.texts)
			}
			if s := e.fold(); !s.Turn().Ended {
				t.Error("the parent's turn did not end")
			}
		})
	}
}

// Values on a child intent that are no object are damage; what an object's
// members hold is the child's to judge.
func TestChildValuesDamaged(t *testing.T) {
	for values, damaged := range map[string]bool{`7`: true, `["a"]`: true, `null`: false, `{}`: false, `{"a":null,"b":[1]}`: false} {
		t.Run(values, func(t *testing.T) {
			e := newKidEnv(t, "memory")
			e.send("m1", "look", Values{"customer": raw(`"Acme"`)})
			e.wake()
			recs := e.read()
			for i, r := range recs {
				if r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent {
					before, _, _ := strings.Cut(string(r.Payload.Inline), `"values":`)
					recs[i].Payload.Inline = []byte(before + `"values":` + values + `}`)
				}
			}
			if _, err := FoldSession(e.headerOf(e.k), recs); errors.Is(err, ErrDamaged) != damaged || !damaged && err != nil {
				t.Errorf("%v, want damaged %v", err, damaged)
			}
		})
	}
}
