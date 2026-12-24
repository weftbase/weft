package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// big is a text value of n bytes.
func big(n int) json.RawMessage { return raw(`"` + strings.Repeat("v", n-2) + `"`) }

// offerPayload offers a message row another writer made: payload as it is.
func (e *promptEnv) offerPayload(key, payload string, b Busy) {
	e.t.Helper()
	head := `{"turn_id":"` + turnOf(key) + `"}`
	if b != BusyQueue {
		head = `{"busy":"` + b.String() + `","turn_id":"` + turnOf(key) + `"}`
	}
	if _, err := e.raw.Offer(ctx, e.k, journal.InboxMsg{Kind: RowMessage, DedupeKey: key, From: "user", Head: raw(head), Payload: []byte(payload)}); err != nil {
		e.t.Fatal(err)
	}
}

// wantText checks that the last run ended well under text.
func (e *promptEnv) wantText(text string) {
	e.t.Helper()
	s := e.fold()
	if tu := s.Turn(); !tu.Ended || tu.Reason != "" || tu.System != text {
		e.t.Fatalf("the last run has the text %q, reason %q, end %s; want %q", tu.System, tu.Reason, tu.EndPayload, text)
	}
}

// null always enters the set values: a message over the cap fails its
// run, loses its other values and clears what it cleared, and values
// steered in never take the set over the cap.
func TestPromptValuesOverTheCap(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			t.Run("a message", func(t *testing.T) {
				e := newPromptEnv(t, b)
				half := big(MaxValuesBytes/2 + 100)
				e.run("m1", "one", Values{"customer": raw(`"Acme"`), "a": half})
				e.run("m2", "two", Values{"b": half, "c": raw(`1`), "vip": raw(`true`), "customer": raw(`null`)})
				e.wantFailed(turnOf("m2"))
				e.wantSet(Values{"a": half})
				e.run("m3", "three", Values{"b": half, "a": raw(`null`), "customer": raw(`"Zeta"`)}) // the null makes the room
				e.wantText("v1 helps Zeta, vip false, friendly.")
				e.wantSet(Values{"b": half, "customer": raw(`"Zeta"`)})
			})
			t.Run("a steer", func(t *testing.T) {
				e := newPromptEnv(t, b)
				half := big(MaxValuesBytes/2 + 100)
				e.during("one", func() {
					e.send("m2", "steer", Values{"b": half, "customer": raw(`"Zeta"`), "vip": raw(`null`)}, BusySteer)
					e.send("m3", "steer", Values{"tone": raw(`"dry"`)}, BusySteer)
				})
				e.run("m1", "one", Values{"customer": raw(`"Acme"`), "vip": raw(`true`), "a": half})
				e.unused = nil
				e.run("m4", "next", nil)
				e.wantText("v1 helps Acme, vip false, dry.")
				if len(e.unused) != 2 || !slices.Equal(e.unused[0], []string{"b", "customer"}) || !slices.Equal(e.unused[1], []string{"a"}) {
					t.Fatalf("told %q, want the steered values in one line and the undeclared one", e.unused)
				}
			})
			t.Run("1440 long names", func(t *testing.T) {
				e := newPromptEnv(t, b)
				v, clear := Values{}, Values{}
				for i := range 1440 {
					name := fmt.Sprintf("%040d", i)
					v[name], clear[name] = raw(`1`), raw(`null`)
				}
				e.run("m1", "one", v) // customer is missing
				e.wantFailed(turnOf("m1"))
				e.wantSet(v)
				more := Values{}
				for i := range 1000 {
					more[fmt.Sprintf("x%040d", i)] = raw(`1`)
				}
				e.run("m2", "two", more)
				e.wantFailed(turnOf("m2"))
				e.wantSet(v)
				clear["customer"] = raw(`"Acme"`)
				e.run("m3", "three", clear) // as JSON the nulls alone are over the cap
				e.wantText(v1Acme)
				e.wantSet(Values{"customer": raw(`"Acme"`)})
			})
		})
	}
}

// goldPrompt is supportV1 with vip of another type.
func goldPrompt(typ, def string) *fakePrompt {
	p := supportV1()
	p.version = "p1:" + typ
	p.declared["vip"], p.defaults["vip"] = typ, raw(def)
	return p
}

// A steered value of the wrong type is not used, with one line, and the
// good one before it stays; also when the next run fails for another
// reason first.
func TestPromptSteeredWrongType(t *testing.T) {
	for _, b := range backends {
		for _, failed := range []bool{false, true} {
			t.Run(fmt.Sprint(b, " after a failed start ", failed), func(t *testing.T) {
				e := newPromptEnv(t, b)
				e.during("one", func() {
					e.send("m2", "steer", Values{"customer": raw(`7`), "tone": raw(`"dry"`)}, BusySteer)
				})
				e.run("m1", "one", Values{"customer": raw(`"Acme"`)})
				if failed {
					e.run("m3", "bad", Values{"vip": raw(`3`)})
					e.wantFailed(turnOf("m3"))
				}
				e.unused = nil
				e.run("m4", "next", nil)
				e.wantText("v1 helps Acme, vip false, dry.")
				if len(e.unused) != 1 || !slices.Equal(e.unused[0], []string{"customer"}) {
					t.Fatalf("told %q", e.unused)
				}
				e.wantSet(Values{"customer": raw(`"Acme"`), "tone": raw(`"dry"`)})
			})
		}
	}
}

// A steered value of the wrong type with no good one before it stays set,
// unused, and counts again under a version that takes it.
func TestPromptSteeredWrongTypeKept(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnv(t, b)
			e.prompt = goldPrompt("string", `"no"`)
			e.during("one", func() { e.send("m2", "steer", Values{"vip": raw(`"gold"`)}, BusySteer) })
			e.run("m1", "one", Values{"customer": raw(`"Acme"`)})
			e.prompt = goldPrompt("number", `5`)
			e.unused = nil
			e.run("m3", "three", nil)
			e.wantText("v1 helps Acme, vip 5, friendly.")
			e.wantSet(Values{"customer": raw(`"Acme"`), "vip": raw(`"gold"`)})
			if len(e.unused) != 1 || !slices.Equal(e.unused[0], []string{"vip"}) {
				t.Fatalf("told %q", e.unused)
			}
			e.prompt = goldPrompt("string", `"no"`)
			e.run("m4", "four", nil)
			e.wantText("v1 helps Acme, vip gold, friendly.")
		})
	}
}

// A panic of Takes fails the run and refuses none of its message's
// values: it says nothing of them.
func TestPromptTakesPanics(t *testing.T) {
	e := newPromptEnv(t, "memory")
	e.send("m1", "one", Values{"customer": raw(`"Acme"`), "vip": raw(`true`)}, BusyQueue)
	w := e.worker(nil)
	w.Panicked = func(string, any) {}
	w.Prompt.Takes = func(name string, _ json.RawMessage) error {
		if name == "vip" {
			panic("boom")
		}
		return errors.New("no")
	}
	e.env.wake(w)
	e.wantFailed(turnOf("m1"))
	e.wantSet(Values{"customer": raw(`"Acme"`), "vip": raw(`true`)})
	e.run("m2", "two", nil)
	e.wantText("v1 helps Acme, vip true, friendly.")
}

// Values of a shape this weft does not know, in a row, a queued message, a
// steer or a start with no prompt, never make the session unreadable: a
// run they came with ends failed, a steer's are not used, and the good
// ones beside them stay set. A program with no prompt has no use for
// them.
func TestPromptUnknownShapes(t *testing.T) {
	const list = `{"content":[{"type":"text","text":"%s"}],"role":"user","values":{"customer":"Acme","tags":["a"],"o":{"b":1}}}`
	const none = `{"content":[{"type":"text","text":"%s"}],"role":"user","values":["a"]}`
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newPromptEnv(t, b)
			e.during("one", func() {
				e.offerPayload("s1", fmt.Sprintf(list, "steer"), BusySteer)
				e.offerPayload("s2", fmt.Sprintf(none, "steer"), BusySteer)
				e.offerPayload("q1", fmt.Sprintf(none, "queued"), BusyQueue)
			})
			e.run("m1", "one", Values{"customer": raw(`"Zeta"`)})
			e.wantFailed(turnOf("q1"))
			e.offerPayload("m2", fmt.Sprintf(list, "two"), BusyQueue)
			e.wake()
			e.wantFailed(turnOf("m2"))
			e.run("m3", "three", nil)
			e.wantText(v1Acme)
			e.wantSet(Values{"customer": raw(`"Acme"`)})

			// Started with no prompt, then found under one.
			p := plainEnv(t, b)
			p.offerPayload("m1", fmt.Sprintf(list, "refund order 7"), BusyQueue)
			p.wake()
			p.prompt = supportV1()
			p.wake()
			p.wantClosed()
			p.run("m2", "next", nil)
			if a := p.asks[len(p.asks)-1]; a != (asked{"next", v1Acme}) {
				t.Fatalf("then asked %q", a)
			}
		})
	}
}

// A raw value that is not valid UTF-8 is refused at the send.
func TestPromptSendRefusesBadUTF8(t *testing.T) {
	e := newPromptEnv(t, "memory")
	_, _, err := (Inbox{Store: e.store}).SendValues(ctx, e.k, user, "m1", core.User("hi"), Values{"customer": raw("\"A\xffb\"")}, BusyQueue)
	if !errors.Is(err, ErrInboxInput) || !errors.Is(err, ErrPrompt) || len(e.inbox()) != 0 {
		t.Fatalf("%v, %d rows", err, len(e.inbox()))
	}
}

// setModel is the values set in a session, written from the rules alone
// (WEFT-PROMPT.md section 7): base is what the last run with a text
// stored, sent what came after it, in order.
type setModel struct {
	base Values
	sent []Values
}

// size is v's as JSON: every name and value of the test is plain ASCII.
func size(v Values) int {
	n := 2 + max(0, len(v)-1)
	for name, b := range v {
		n += len(name) + 3 + len(b)
	}
	return n
}

// with is set under one more message: its nulls, then its other values
// unless they take the set over the cap.
func with(set, v Values) (out Values, over bool) {
	cleared := maps.Clone(set)
	for name, b := range v {
		if string(b) == "null" {
			delete(cleared, name)
		}
	}
	out = maps.Clone(cleared)
	for name, b := range v {
		if string(b) != "null" {
			out[name] = b
		}
	}
	if len(out) > 0 && size(out) > MaxValuesBytes {
		return cleared, true
	}
	return out, false
}

// without is v less the values p takes none of (nulls stay), but those
// that replace none it takes in but, when that is set.
func without(p *fakePrompt, v Values, but Values) Values {
	out := maps.Clone(v)
	maps.DeleteFunc(out, func(name string, b json.RawMessage) bool {
		typ, ok := p.declared[name]
		if !ok || string(b) == "null" || kindOf(b) == typ {
			return false
		}
		before, had := but[name]
		return but == nil || had && kindOf(before) == typ
	})
	return out
}

// start is a run of p whose message sent v: the text it gets, "" when it
// fails.
func (m *setModel) start(p *fakePrompt, v Values) string {
	set := m.base
	for _, s := range m.sent {
		set, _ = with(set, without(p, s, set))
	}
	good := without(p, v, nil)
	next, over := with(set, good)
	if over {
		maps.DeleteFunc(good, func(_ string, b json.RawMessage) bool { return string(b) != "null" })
	}
	text, ok := p.text, !over && len(good) == len(v)
	for name, typ := range p.declared {
		b, had := next[name]
		if !had || kindOf(b) != typ {
			if b, had = p.defaults[name]; !had {
				ok = false
				continue
			}
		}
		text = strings.ReplaceAll(text, "{"+name+"}", strings.Trim(string(b), `"`))
	}
	if !ok {
		m.sent = append(m.sent, good)
		return ""
	}
	*m = setModel{base: next}
	return text
}

func (m setModel) clone() setModel { return setModel{m.base, slices.Clone(m.sent)} }

// Random sessions against setModel: messages with values of every type,
// steers, queued messages, drops, interrupts, branches back and two
// versions that disagree on a type, each run's text as the rules say.
func TestPromptRandomSessions(t *testing.T) {
	texts := []json.RawMessage{raw(`"a"`), raw(`"b"`), raw(`1`), raw(`2.5`), raw(`true`), raw(`null`), big(MaxValuesBytes/2 + 50)}
	names := []string{"customer", "vip", "tone", "extra", "more"}
	seeds := uint64(60)
	if testing.Short() {
		seeds = 10
	}
	for seed := range seeds {
		t.Run(fmt.Sprint("seed ", seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 7))
			values := func() Values {
				v := Values{}
				from := texts
				for range r.IntN(3) {
					b := from[r.IntN(len(from))]
					if v[names[r.IntN(len(names))]] = b; len(b) > 100 {
						from = texts[:len(texts)-1] // one large value a message: two are refused at the send
					}
				}
				return v
			}
			e := newPromptEnv(t, backends[seed%2])
			versions := []*fakePrompt{supportV1(), goldPrompt("string", `"no"`), goldPrompt("number", `5`)}
			delete(versions[2].defaults, "tone")
			m := setModel{base: Values{}}
			type point struct {
				leaf string
				m    setModel
			}
			points := []point{{"", m}}
			want := map[string]string{} // by turn id
			for i := range 25 {
				e.prompt = versions[r.IntN(len(versions))]
				key, v := fmt.Sprint("m", i), values()
				text := m.start(e.prompt, v)
				want[turnOf(key)] = text
				if n := r.IntN(6); text != "" && n < 4 { // while the run is open
					k2, v2 := key+"b", values()
					e.during(key, func() {
						switch n {
						case 0:
							e.send(k2, "steer", v2, BusySteer)
						case 1, 2:
							e.send(k2, k2, v2, []Busy{BusyQueue, BusyInterrupt}[n-1])
						case 3:
							e.send(k2, k2, v2, BusyQueue)
							if _, err := (Inbox{Store: e.store}).Drop(ctx, e.k, user, k2, turnOf(k2)); err != nil {
								t.Fatal(err)
							}
						}
					})
					switch n {
					case 0:
						m.sent = append(m.sent, v2)
					case 1, 2:
						want[turnOf(k2)] = m.start(e.prompt, v2)
					}
				} else {
					e.model = nil
				}
				e.run(key, key, v)
				s := e.fold()
				points = append(points, point{s.Leaf, m.clone()})
				if r.IntN(5) == 0 {
					p := points[r.IntN(len(points))]
					if _, err := (Inbox{Store: e.store}).Branch(ctx, e.k, user, "b"+key, p.leaf); err != nil {
						t.Fatal(err)
					}
					e.wake()
					m = p.m.clone()
				}
			}
			s := e.fold()
			for _, tu := range s.Turns {
				text, ok := want[tu.ID]
				if !ok {
					if !tu.Dropped {
						t.Fatalf("turn %s is not of the model", tu.ID)
					}
					continue
				}
				if tu.System != text || (text == "") != errors.Is(tu.Cause(), ErrPrompt) || tu.Ended != true {
					t.Fatalf("turn %s (%s): text %.200q, reason %q, end %.300s; the rules say %.200q", tu.ID, tu.Input.Text(), tu.System, tu.Reason, tu.EndPayload, text)
				}
			}
		})
	}
}
