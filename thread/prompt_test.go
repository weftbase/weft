package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
)

// supportV1 and supportV2 are two versions of one prompt file.
const (
	supportV1 = "---\nvalues:\n  customer: string\n  tone: {type: string, default: friendly}\n  limit: {type: number, default: 10.5}\n  vip: {type: boolean, default: false}\n---\nv1 helps {{.customer}}, {{.tone}}, {{.limit}}{{if .vip}}, a VIP{{end}}."
	supportV2 = "---\nvalues:\n  customer: string\n  tone: {type: string, default: brief}\n---\nv2 serves {{.customer}}, {{.tone}}."
)

func mustPrompt(t testing.TB, name, source string) *prompt.Prompt {
	t.Helper()
	p, err := prompt.Parse(name, []byte(source))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// promptDef defines "support" with the prompt source and a scripted
// model of steps.
func promptDef(t testing.TB, source string, steps ...wefttest.Step) (*thread.Definition, *wefttest.Model) {
	t.Helper()
	m := wefttest.Script(steps...)
	return mustDefineAs(t, "support", core.New(m), thread.Instructions(mustPrompt(t, "support", source))), m
}

// startAt starts session id of def in st.
func startAt(t testing.TB, st *thread.Storage, id string, def *thread.Definition) *thread.Session {
	t.Helper()
	s := st.Session(thread.SessionKey{ID: id})
	if _, err := s.Start(context.Background(), def); err != nil {
		t.Fatal(err)
	}
	return s
}

func mustSend(t testing.TB, s *thread.Session, text string, opts ...thread.SendOption) *thread.Turn {
	t.Helper()
	turn, err := s.Send(context.Background(), core.User(text), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return turn
}

func wakeBy(t testing.TB, w *thread.Worker, s *thread.Session) {
	t.Helper()
	if _, err := w.Wake(context.Background(), s.Key()); err != nil {
		t.Fatal(err)
	}
}

// systems are the system texts m was sent, in order.
func systems(m *wefttest.Model) []string {
	var out []string
	for _, r := range m.Requests() {
		out = append(out, r.System)
	}
	return out
}

func restOf(t testing.TB, turn *thread.Turn) (thread.Result, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	return turn.Wait(ctx)
}

type vals = map[string]any

// Define refuses what cannot work with a prompt, naming the option.
func TestInstructionsDefine(t *testing.T) {
	p := mustPrompt(t, "support", supportV1)
	subagent := func(source string) thread.DefineOption {
		return thread.Subagent("research", "Research.", mustDefineAs(t, "researcher", core.New(wefttest.Script()), thread.Instructions(mustPrompt(t, "researcher", source))), thread.ToolPolicy(core.NoApproval()))
	}
	agent := func(opts ...core.Option) *core.Agent { return core.New(wefttest.Script(), opts...) }
	plain := core.Instructions("You help.")
	for _, c := range []struct {
		row   string
		agent *core.Agent
		opts  []thread.DefineOption
		want  string // "" accepted
	}{
		{"a prompt", agent(), []thread.DefineOption{thread.Instructions(p)}, ""},
		{"nil", agent(), []thread.DefineOption{thread.Instructions(nil)}, "Instructions: nil prompt"},
		{"not from Load or Parse", agent(), []thread.DefineOption{thread.Instructions(&prompt.Prompt{})}, "Instructions: the prompt was not made by prompt.Load or prompt.Parse"},
		{"with weft.Instructions", agent(plain), []thread.DefineOption{thread.Instructions(p)}, `Instructions: the agent has weft.Instructions too`},
		{"subagent value not declared", agent(), []thread.DefineOption{thread.Instructions(p), subagent("---\nvalues: {region: string}\n---\n{{.region}}")}, `Subagent "research": its prompt "researcher" needs the value "region", which the prompt "support" does not declare`},
		{"subagent value of another type", agent(), []thread.DefineOption{subagent("---\nvalues: {vip: string}\n---\n{{.vip}}"), thread.Instructions(p)}, `Subagent "research": its prompt "researcher" declares the value "vip" a string, and the prompt "support" a boolean`},
		{"subagent value, parent without a prompt", agent(plain), []thread.DefineOption{subagent("---\nvalues: {customer: string}\n---\n{{.customer}}")}, `Subagent "research": its prompt "researcher" needs the value "customer", and this definition has no prompt`},
		{"optional subagent value of another type", agent(), []thread.DefineOption{thread.Instructions(p), subagent("---\nvalues: {vip: {type: string, default: no one}}\n---\n{{.vip}}")}, `Subagent "research": its prompt "researcher" declares the value "vip" a string, and the prompt "support" a boolean`},
		{"subagent value declared", agent(), []thread.DefineOption{thread.Instructions(p), subagent("---\nvalues: {customer: string}\n---\n{{.customer}}")}, ""},
		{"subagent value with a default", agent(plain), []thread.DefineOption{subagent("---\nvalues: {region: {type: string, default: EU}}\n---\n{{.region}}")}, ""},
	} {
		t.Run(c.row, func(t *testing.T) {
			d, err := thread.Define("support", c.agent, c.opts...)
			if c.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if d != nil || !errors.Is(err, thread.ErrBadInput) || !strings.Contains(fmt.Sprint(err), c.want) {
				t.Errorf("Define = %v, %v; want ErrBadInput with %q", d, err, c.want)
			}
		})
	}
}

// The run is sent the text made of the prompt and the values, Result and
// Entry say which prompt it was, and values carry on from run to run.
func TestPromptRun(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		def, m := promptDef(t, supportV1, wefttest.Say("1"), wefttest.Say("2"), wefttest.Say("3"))
		w := mustWorker(t, st, def)
		s := startAt(t, st, "s1", def)
		version := mustPrompt(t, "support", supportV1).Version()

		for i, c := range []struct {
			opts []thread.SendOption
			text string
			used vals
		}{
			{[]thread.SendOption{thread.Values(vals{"customer": "Acme", "limit": int64(3), "vip": true})},
				"v1 helps Acme, friendly, 3, a VIP.", vals{"customer": "Acme", "limit": 3.0, "vip": true, "tone": "friendly"}},
			// Two Values options merge by name, the later over the earlier.
			{[]thread.SendOption{thread.Values(vals{"tone": "stern", "limit": 1e17}), thread.Values(vals{"vip": nil, "tone": "short"})},
				"v1 helps Acme, short, 100000000000000000.", vals{"customer": "Acme", "limit": 1e17, "vip": false, "tone": "short"}},
			{nil, "v1 helps Acme, short, 100000000000000000.", vals{"customer": "Acme", "limit": 1e17, "vip": false, "tone": "short"}},
		} {
			turn := mustSend(t, s, "hi", c.opts...)
			wakeBy(t, w, s)
			res, err := restOf(t, turn)
			if err != nil {
				t.Fatal(err)
			}
			if got := systems(m)[i]; got != c.text {
				t.Errorf("run %d was sent %q, want %q", i, got, c.text)
			}
			if res.PromptName != "support" || res.PromptVersion != version || !reflect.DeepEqual(res.Values, c.used) {
				t.Errorf("run %d: Result has prompt %q %q, values %v; want support %q, %v", i, res.PromptName, res.PromptVersion, res.Values, version, c.used)
			}
		}
		starts := 0
		for e, err := range s.Entries(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			start := e.Kind == thread.KindTurn && e.Phase == thread.PhaseStart
			if start {
				starts++
			}
			if want := map[bool][2]string{true: {"support", version}}[start]; [2]string{e.PromptName, e.PromptVersion} != want {
				t.Errorf("entry %d (%s/%s): prompt %q %q, want %q", e.Seq, e.Kind, e.Phase, e.PromptName, e.PromptVersion, want)
			}
		}
		if starts != 3 {
			t.Errorf("%d turn starts, want 3", starts)
		}
	})
}

// A run with no prompt says so by saying nothing.
func TestResultWithoutPrompt(t *testing.T) {
	st := thread.Memory()
	s := mustCreateManual(t, context.Background(), st, core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent"), core.Instructions("Help.")))
	turn := mustSend(t, s, "hi")
	wakeOK(t, s)
	res, err := restOf(t, turn)
	if err != nil || res.PromptName != "" || res.PromptVersion != "" || res.Values != nil {
		t.Errorf("Result %+v, %v; want no prompt", res, err)
	}
}

// offeredSeq is the seq of the last row ever offered to s.
func offeredSeq(t testing.TB, s *thread.Session) uint64 {
	t.Helper()
	stat, err := thread.JournalOf(thread.StorageOf(s)).Stat(context.Background(), s.Key())
	if err != nil {
		t.Fatal(err)
	}
	return stat.InboxSeq
}

// Send refuses values it can tell are wrong, naming the value and the
// session, never what a value holds, and stores nothing.
func TestSendRefusesValues(t *testing.T) {
	type Plan string
	const secret = "Zebulon"
	never := "size and kinds, in any process"
	served := "names and types, where a Worker serves the definition"
	first := "a missing value, before the first run"
	for _, c := range []struct {
		check  string
		values vals
		want   string
	}{
		{never, vals{"customer": []string{secret}}, `value "customer" is a []string: a value is text, a number, true, false or nil`},
		{never, vals{"customer": Plan(secret)}, `value "customer" is a thread_test.Plan`},
		{never, vals{"customer": map[string]any{"n": secret}}, `value "customer" is a map[string]interface {}`},
		{never, vals{"customer": secret + "\xff"}, `value "customer" is not valid UTF-8`},
		{never, vals{"limit": float32(1) / float32(zero)}, `value "limit" must be a finite number`},
		{never, vals{"limit": uint64(1)<<53 + 1}, `value "limit" is a whole number over 2^53`},
		{never, vals{"limit": json.Number("07")}, `value "limit" is not written as a number`},
		{never, vals{"": secret}, "no usable name"},
		{never, vals{"customer": strings.Repeat(secret, 10000)}, "over 65536 bytes"},
		{served, vals{"customer": secret, "custmer": secret}, `prompt "support": value "custmer" is not declared`},
		{served, vals{"customer": 7}, `value "customer" must be a string, got int`},
		{served, vals{"customer": secret, "vip": "yes", "limit": true}, `value "limit" must be a number, got bool; value "vip" must be a boolean`},
		{first, nil, `prompt "support": value "customer" is missing`},
		{first, vals{"tone": secret}, `value "customer" is missing`},
		{first, vals{"customer": nil}, `value "customer" is missing`},
	} {
		t.Run(c.want, func(t *testing.T) {
			refused := func(s *thread.Session) {
				t.Helper()
				before := offeredSeq(t, s)
				turn, err := s.Send(context.Background(), core.User("hi"), thread.Values(c.values))
				if turn != nil || !errors.Is(err, thread.ErrPrompt) || !errors.Is(err, thread.ErrBadInput) {
					t.Fatalf("Send = %v, %v; want ErrPrompt and ErrBadInput", turn, err)
				}
				if text := err.Error(); !strings.Contains(text, c.want) || !strings.HasPrefix(text, `thread: send of "`+s.Key().ID+`": `) || strings.Contains(text, secret) {
					t.Errorf("Send reads %q; want the session, %q and no value", text, c.want)
				}
				if after := offeredSeq(t, s); after != before {
					t.Error("a refused Send stored a row")
				}
			}
			taken := func(s *thread.Session) {
				t.Helper()
				if _, err := s.Send(context.Background(), core.User("hi"), thread.Values(c.values)); err != nil {
					t.Fatalf("Send: %v; want it taken", err)
				}
			}
			def, _ := promptDef(t, supportV1, wefttest.Say("ok"))
			front := startAt(t, thread.Memory(thread.ExternalWorkers()), "front", def)
			if c.check == never {
				refused(front)
			} else {
				taken(front)
			}
			st := thread.Memory()
			w := mustWorker(t, st, def)
			refused(startAt(t, st, "fresh", def))
			// Once something ran, a value sent before counts: the start of
			// the run is the judge.
			ran := startAt(t, st, "ran", def)
			mustSend(t, ran, "one", thread.Values(vals{"customer": "Acme"}))
			if c.check == first { // a message waits: it may bring the value
				taken(ran)
			}
			wakeBy(t, w, ran)
			if c.check == first {
				taken(ran)
			} else {
				refused(ran)
			}
			runtime.KeepAlive(w)
		})
	}
}

var zero = 0 // not a constant: 1/zero is infinite

// Values to a definition without a prompt are undeclared.
func TestSendValuesWithoutPrompt(t *testing.T) {
	st := thread.Memory()
	def := mustDefineAs(t, "plain", core.New(wefttest.Script(), core.Instructions("Help.")))
	w := mustWorker(t, st, def)
	_, err := startAt(t, st, "s1", def).Send(context.Background(), core.User("hi"), thread.Values(vals{"customer": "Zebulon"}))
	if want := `definition "plain" has no prompt (Instructions), so it takes no values: ["customer"]`; !errors.Is(err, thread.ErrPrompt) || !strings.Contains(fmt.Sprint(err), want) || strings.Contains(fmt.Sprint(err), "Zebulon") {
		t.Errorf("Send = %v, want %q", err, want)
	}
	if _, err := st.Session(thread.SessionKey{ID: "none"}).Send(context.Background(), core.User("hi"), thread.Values(vals{"a": 1})); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Send with values to no session = %v, want ErrNotFound", err)
	}
	runtime.KeepAlive(w)
}

// Clearing always works: nil is taken for a name the prompt does not
// declare (it did, a version ago), and where there is no prompt.
func TestSendClearsAnUndeclaredValue(t *testing.T) {
	st := thread.Memory()
	front := over(t, thread.JournalOf(st), thread.ExternalWorkers())
	def, m := promptDef(t, supportV2, wefttest.Say("1"), wefttest.Say("2"))
	plain := mustDefineAs(t, "plain", core.New(wefttest.Script()))
	w := mustWorker(t, st, def, plain)
	s := startAt(t, st, "s1", def)
	turn := mustSend(t, front.Session(s.Key()), "one", thread.Values(vals{"customer": "Acme", "vip": true}))
	wakeBy(t, w, s)
	if res, err := restOf(t, turn); err != nil || res.Values["vip"] != true {
		t.Fatalf("the first run: %+v, %v", res, err)
	}
	turn = mustSend(t, s, "two", thread.Values(vals{"vip": nil}))
	wakeBy(t, w, s)
	res, err := restOf(t, turn)
	if _, set := res.Values["vip"]; err != nil || set || len(systems(m)) != 2 {
		t.Errorf("after the clear: %+v, %v; want no vip", res, err)
	}
	mustSend(t, startAt(t, st, "s2", plain), "hi", thread.Values(vals{"vip": nil}))
}

// With two versions served on one Storage either may run the message, so
// one Worker that takes the values is enough.
func TestSendAskedOfEveryWorker(t *testing.T) {
	st := thread.Memory()
	next, _ := promptDef(t, supportV2)
	old, _ := promptDef(t, supportV1)
	w := mustWorker(t, st, next)
	s := startAt(t, st, "s1", next)
	given := thread.Values(vals{"customer": "Acme", "vip": true}) // v2 has no vip
	if _, err := s.Send(context.Background(), core.User("hi"), given); !errors.Is(err, thread.ErrPrompt) {
		t.Fatalf("Send with v2 served = %v, want ErrPrompt", err)
	}
	w2 := mustWorker(t, st, old)
	mustSend(t, s, "hi", given)
	runtime.KeepAlive(w)
	runtime.KeepAlive(w2)
}

// A value set before the first prompt was deployed, with another type than
// the prompt declares, counts as not set for a run that waits for an
// approval, whichever message set it: the default is used and the approved
// call is made. With no default the run fails, as docs/prompts.md says. A
// run that starts under the prompt with a wrong value fails, default or not.
func TestOpenRunWithAValueOfAnotherType(t *testing.T) {
	const optional = "---\nvalues:\n  limit: {type: string, default: few}\n---\nAt most {{.limit}}."
	const required = "---\nvalues:\n  limit: string\n---\nAt most {{.limit}}."
	const later = "---\nvalues:\n  limit: number\n  plan: string\n---\n{{.limit}} on {{.plan}}."
	limit := thread.Values(vals{"limit": 50})
	for _, c := range []struct {
		name          string
		earlier, own  []thread.SendOption
		prompt        string
		fails, starts bool
	}{
		{name: "an earlier message set it", earlier: []thread.SendOption{limit}, prompt: optional},
		{name: "its own message set it", own: []thread.SendOption{limit}, prompt: optional},
		{name: "its own message set it, required", own: []thread.SendOption{limit}, prompt: required, fails: true},
		{name: "it starts under the prompt", own: []thread.SendOption{limit}, prompt: optional, fails: true, starts: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			st := thread.Memory(thread.ExternalWorkers())
			var ran atomic.Int32
			refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { ran.Add(1); return "refunded", nil }, core.RequireApproval())
			call := func(id string) wefttest.Step { return wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: id}) }
			with := func(source string, turns ...wefttest.Step) (*thread.Worker, *wefttest.Model) {
				m := wefttest.Script(turns...)
				return mustWorker(t, st, mustDefineAs(t, "support", core.New(m, refund), thread.Instructions(mustPrompt(t, "support", source)))), m
			}
			before := mustDefineAs(t, "support", core.New(wefttest.Script(wefttest.Say("hello"), call("c1")), refund, core.Instructions("Help.")))
			s := startAt(t, st, "s1", before)
			approve := func(turn *thread.Turn) {
				t.Helper()
				res, err := restOf(t, turn)
				if err != nil || len(res.ToolApprovals) != 1 {
					t.Fatalf("the parked turn: %+v, %v", res, err)
				}
				if err := st.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if !c.starts {
				mustSend(t, s, "hello", c.earlier...)
			}
			turn := mustSend(t, s, "refund me", c.own...)
			if !c.starts {
				// Built after the sends: beside a Worker of a definition
				// with no prompt a Send takes no values.
				wakeBy(t, mustWorker(t, st, before), s)
				approve(turn)
			}
			w, m := with(c.prompt, call("c2"))
			wakeBy(t, w, s)
			if c.fails {
				if _, err := restOf(t, turn); !errors.Is(err, thread.ErrPrompt) || ran.Load() != 0 || len(systems(m)) != 0 {
					t.Fatalf("Wait = %v, the refund ran %d times; want ErrPrompt and no call", err, ran.Load())
				}
				return
			}
			// A second new version, deployed while the run waits again, does
			// not touch the text it got.
			approve(turn)
			w2, m2 := with(later, wefttest.Say("done"))
			wakeBy(t, w2, s)
			res, err := restOf(t, turn)
			if err != nil || res.State != thread.TurnAnswered || !reflect.DeepEqual(res.Values, vals{"limit": "few"}) || ran.Load() != 2 {
				t.Fatalf("the finished turn: %+v, %v, the refund ran %d times", res, err, ran.Load())
			}
			for _, got := range [][]string{systems(m), systems(m2)} {
				if len(got) != 1 || got[0] != "At most few." {
					t.Errorf("the model was sent %q", got)
				}
			}
		})
	}
}

// A value whose type the new version changed counts as not set: the
// default is used and one log line names it, or, when it is required, the
// error says what is wrong with it. It stays set for the old version.
func TestSetValueOfAChangedType(t *testing.T) {
	const retyped = "---\nvalues:\n  customer: string\n  vip: {type: string, default: nobody}\n---\n{{.customer}}, {{.vip}}."
	const required = "---\nvalues:\n  customer: string\n  vip: string\n  plan: string\n---\n{{.customer}}, {{.vip}}, {{.plan}}."
	st := thread.Memory()
	var log bytes.Buffer
	run := func(source string, opts ...thread.SendOption) (thread.Result, error) {
		m := wefttest.Script(wefttest.Say("ok"))
		def := mustDefineAs(t, "support", core.New(m, core.Logger(slog.New(slog.NewTextHandler(&log, nil)))), thread.Instructions(mustPrompt(t, "support", source)))
		w := mustWorker(t, st, def)
		s := st.Session(thread.SessionKey{ID: "s1"})
		if _, err := s.Start(context.Background(), def); err != nil {
			t.Fatal(err)
		}
		turn := mustSend(t, s, "hi", opts...)
		log.Reset()
		wakeBy(t, w, s)
		return restOf(t, turn)
	}
	if _, err := run(supportV1, thread.Values(vals{"customer": "Acme", "vip": true})); err != nil {
		t.Fatal(err)
	}
	res, err := run(retyped)
	if want := (vals{"customer": "Acme", "vip": "nobody"}); err != nil || !reflect.DeepEqual(res.Values, want) {
		t.Errorf("Values = %v, %v; want %v: the default used, not the value set", res.Values, err, want)
	}
	if n := strings.Count(log.String(), "values were not used"); n != 1 || !strings.Contains(log.String(), "values=[vip]") || strings.Contains(log.String(), "Acme") {
		t.Errorf("the log has %d lines on unused values, want one naming vip:\n%s", n, log.String())
	}
	_, err = run(required)
	if text := fmt.Sprint(err); !errors.Is(err, thread.ErrPrompt) || strings.Contains(text, `"vip" is missing`) || strings.Contains(text, "true") ||
		!strings.Contains(text, `value "vip" is set with another type: it must be a string`) || !strings.Contains(text, `value "plan" is missing`) {
		t.Errorf("a required value set with another type: %v", err)
	}
	if res, err = run(supportV1); err != nil || res.Values["vip"] != true {
		t.Errorf("back on the old version: %v, %v; want vip as it was set", res.Values, err)
	}
}

// The start of the run names the type the prompt wants, as Send does.
func TestRunNamesTheWantedType(t *testing.T) {
	st := thread.Memory(thread.ExternalWorkers())
	def, _ := promptDef(t, supportV1)
	s := startAt(t, st, "s1", def)
	turn := mustSend(t, s, "hi", thread.Values(vals{"customer": 424242, "vip": "Zebulon"}))
	wakeBy(t, mustWorker(t, st, def), s)
	_, err := restOf(t, turn)
	if text := fmt.Sprint(err); !errors.Is(err, thread.ErrPrompt) || strings.Contains(text, "424242") || strings.Contains(text, "Zebulon") ||
		!strings.Contains(text, `value "customer" must be a string, got a number; value "vip" must be a boolean, got string`) {
		t.Errorf("Wait = %v", err)
	}
}

// Apps pass a Result on: its JSON has no values.
func TestResultJSONHasNoValues(t *testing.T) {
	b, err := json.Marshal(thread.Result{PromptName: "support", PromptVersion: "p1:x", Values: vals{"customer": "Acme"}})
	if err != nil || strings.Contains(string(b), "Acme") || !strings.Contains(string(b), `"prompt_name":"support","prompt_version":"p1:x"`) {
		t.Errorf("the JSON is %s, %v", b, err)
	}
}

// A repeat under a key whose first send was accepted is never refused,
// whatever the prompt served here says now: not while the row waits, not
// after it ran. The same key with other content stays a conflict.
func TestSendValuesRepeat(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		old, _ := promptDef(t, supportV1, wefttest.Say("ok"))
		def, _ := promptDef(t, supportV2)
		front, back, now := open(thread.ExternalWorkers()), open(), open()
		first := startAt(t, front, "s1", old)
		w := mustWorker(t, now, def)
		s := now.Session(first.Key())
		send := func(s *thread.Session, v vals) (*thread.Turn, error) {
			return s.Send(ctx, core.User("hi"), thread.IdempotencyKey("k1"), thread.Values(v))
		}
		given := vals{"customer": "Acme", "vip": true} // v2 has no vip
		if _, err := send(s, given); !errors.Is(err, thread.ErrPrompt) {
			t.Fatalf("a first send = %v, want ErrPrompt", err)
		}
		turn, err := send(first, given)
		if err != nil {
			t.Fatal(err)
		}
		repeat := func(when string) {
			t.Helper()
			before := offeredSeq(t, s)
			again, err := send(s, given)
			if err != nil || again.ID() != turn.ID() || offeredSeq(t, s) != before {
				t.Errorf("repeat %s = %v, %v; want the first turn and no new row", when, again, err)
			}
			if _, err := send(s, vals{"customer": "Zeta", "vip": true}); !errors.Is(err, thread.ErrConflict) {
				t.Errorf("the key with other values %s = %v, want ErrConflict", when, err)
			}
		}
		repeat("while the message waits")
		wakeBy(t, mustWorker(t, back, old), first)
		if stateNow(turn) != thread.TurnAnswered {
			t.Fatalf("the turn is %v", stateNow(turn))
		}
		repeat("after the run")
		runtime.KeepAlive(w)
	})
}

// sendCalls counts the store calls of a Send.
type sendCalls struct {
	journal.Store
	names []string
}

func (c *sendCalls) add(n string) { c.names = append(c.names, n) }

func (c *sendCalls) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.add("Stat")
	return c.Store.Stat(ctx, k)
}

func (c *sendCalls) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	c.add("List")
	return c.Store.List(ctx, q)
}

func (c *sendCalls) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.add("Read")
	return c.Store.Read(ctx, k, after, limit)
}

func (c *sendCalls) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.add("Inbox")
	return c.Store.Inbox(ctx, k, limit)
}

func (c *sendCalls) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	c.add("Offer")
	return c.Store.Offer(ctx, k, m)
}

// A Send without values costs one Stat and one Offer, also where a Worker
// serves a prompt with a required value; one it refuses offers nothing.
// Only the first message of a session of another definition there reads
// that session's header once more.
func TestSendCost(t *testing.T) {
	c := &sendCalls{Store: thread.JournalOf(thread.Memory())}
	st := over(t, c)
	def, _ := promptDef(t, supportV1, wefttest.Say("ok"))
	other := mustDefineAs(t, "other", core.New(wefttest.Script(wefttest.Say("ok"))))
	w := mustWorker(t, st, def, other)
	cost := func(s *thread.Session, opts ...thread.SendOption) string {
		c.names = nil
		_, _ = s.Send(context.Background(), core.User("hi"), opts...)
		return strings.Join(c.names, " ")
	}
	s := startAt(t, st, "s1", def)
	for _, step := range []struct{ what, got, want string }{
		{"a refused first message", cost(s), "Stat List"},
		{"with values", cost(s, thread.Values(vals{"customer": "Acme"})), "Stat List Offer"},
		{"while one waits", cost(s), "Stat Offer"},
		{"the first message of another definition", cost(startAt(t, st, "s2", other)), "Stat List Offer"},
	} {
		if step.got != step.want {
			t.Errorf("%s: %s, want %s", step.what, step.got, step.want)
		}
	}
	wakeBy(t, w, s)
	if got := cost(s); got != "Stat Offer" {
		t.Errorf("after a run: %s, want Stat Offer", got)
	}
	// BusyReject's own read of the session stands for the Stat here too
	// (WEFT_VIEWS_VERIFY reads the whole session at every read).
	if got := cost(s, thread.BusyReject); got != "Stat Inbox" && os.Getenv("WEFT_VIEWS_VERIFY") != "1" {
		t.Errorf("BusyReject on a busy session: %s, want Stat Inbox", got)
	}
	plain := over(t, c)
	w2 := mustWorker(t, plain, other)
	if got := cost(startAt(t, plain, "s3", other)); got != "Stat Offer" {
		t.Errorf("with no prompt served: %s, want Stat Offer", got)
	}
	runtime.KeepAlive(w)
	runtime.KeepAlive(w2)
}

// The Storage keeps no Worker alive: once one is gone, so are its
// definitions, and Send leaves the names to the start of the run.
func TestStorageForgetsAWorker(t *testing.T) {
	st := thread.Memory()
	def, _ := promptDef(t, supportV1)
	s := startAt(t, st, "s1", def)
	w := mustWorker(t, st, def)
	gone := make(chan struct{})
	runtime.AddCleanup(w, func(c chan struct{}) { close(c) }, gone)
	bad := func() error {
		_, err := s.Send(context.Background(), core.User("hi"), thread.Values(vals{"nobody": 1}))
		return err
	}
	if err := bad(); !errors.Is(err, thread.ErrPrompt) {
		t.Fatalf("Send = %v, want ErrPrompt", err)
	}
	runtime.KeepAlive(w)
	eventually(t, func() bool {
		runtime.GC()
		select {
		case <-gone:
			return true
		default:
			return false
		}
	})
	if err := bad(); err != nil {
		t.Errorf("Send with no Worker left = %v, want it taken", err)
	}
}

// The start of a run is the real check: a run whose text cannot be made
// ends failed with ErrPrompt, in every process, with no model call. So
// does a subagent's or a delegation's child whose program needs, by the time
// it runs, a value its parent's run did not have.
func TestRunFailsWithErrPrompt(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		st, elsewhere := open(), open(thread.ExternalWorkers())
		check := func(turn *thread.Turn, name, session, missing string) {
			t.Helper()
			for _, from := range []*thread.Turn{turn, elsewhere.Session(thread.SessionKey{ID: session}).Turn(turn.ID())} {
				res, err := restOf(t, from)
				if res.State != thread.TurnFailed || !errors.Is(err, thread.ErrPrompt) || errors.Is(err, thread.ErrBadInput) || res.Run != nil || res.PromptName != name || res.PromptVersion == "" {
					t.Fatalf("Wait = %+v, %v; want TurnFailed with ErrPrompt alone and no run", res, err)
				}
				if strings.Contains(err.Error(), "Zebulon") {
					t.Errorf("Wait reads %q: it holds a value", err)
				}
				for _, part := range []string{`value "` + missing + `" is missing`, `prompt "` + name + `"`, `session "` + session + `"`} {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("Wait reads %q, want %s in it", err, part)
					}
				}
			}
		}
		def, m := promptDef(t, supportV1, wefttest.Say("ok"))
		cm := wefttest.Script(wefttest.Say("never"))
		lead := func(source string) *thread.Definition {
			return mustDefineAs(t, "lead", core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "ask", ID: "c1", Args: `{"prompt":"look"}`}), wefttest.Say("done"))),
				thread.Instructions(mustPrompt(t, "lead", source)), thread.Subagent("ask", "Asks.", mustDefineAs(t, "kid", core.New(cm), thread.Instructions(mustPrompt(t, "kid", source))), thread.ToolPolicy(core.NoApproval())))
		}
		parent := lead(supportV1)
		w := mustWorker(t, st, def, parent)

		s := startAt(t, elsewhere, "s1", def)
		turn := mustSend(t, s, "hi", thread.Values(vals{"tone": "Zebulon"}))
		wakeBy(t, w, s)
		check(turn, "support", "s1", "customer")
		// The good value stayed set: the missing one is enough.
		mustSend(t, s, "again", thread.Values(vals{"customer": "Acme"}))
		wakeBy(t, w, s)
		if got := systems(m); len(got) != 1 || got[0] != "v1 helps Acme, Zebulon, 10.5." {
			t.Errorf("the model was sent %q", got)
		}

		// The children start under a program whose prompts need one more
		// value than their parent's run had.
		ls := startAt(t, st, "lead1", parent)
		mustSend(t, ls, "go", thread.Values(vals{"customer": "Zebulon"}))
		wakeBy(t, w, ls)
		task, err := ls.Delegate(ctx, def, "look", thread.IdempotencyKey("d1"))
		if err != nil {
			t.Fatal(err)
		}
		needsRegion := strings.Replace(supportV1, "values:\n", "values:\n  region: string\n", 1)
		later := mustWorker(t, st, mustDefineAs(t, "support", core.New(cm), thread.Instructions(mustPrompt(t, "support", needsRegion))), lead(needsRegion))
		found := 0
		for c, err := range ls.Children(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			kid, name := st.Session(c.Key), "kid"
			if c.Subagent == "" {
				name = "support"
				if c.Turn != task.ID() {
					t.Errorf("the delegation's turn is %q, want %q", c.Turn, task.ID())
				}
			}
			wakeBy(t, later, kid)
			check(kid.Turn(c.Turn), name, c.Key.ID, "region")
			found++
		}
		if found != 2 || len(cm.Requests()) != 0 {
			t.Errorf("%d children, %d model calls; want 2 and none", found, len(cm.Requests()))
		}
	})
}

// A value the program does not declare is not used, with one log line
// that names it.
func TestPromptUnusedValueIsLogged(t *testing.T) {
	var log bytes.Buffer
	st := thread.Memory(thread.ExternalWorkers())
	m := wefttest.Script(wefttest.Say("ok"))
	def := mustDefineAs(t, "support", core.New(m, core.Logger(slog.New(slog.NewTextHandler(&log, nil)))), thread.Instructions(mustPrompt(t, "support", supportV2)))
	s := startAt(t, st, "s1", def)
	mustSend(t, s, "hi", thread.Values(vals{"customer": "Acme", "vip": true, "plan": "Zebulon"}))
	log.Reset()
	wakeBy(t, mustWorker(t, st, def), s)
	if got := systems(m); len(got) != 1 || got[0] != "v2 serves Acme, brief." {
		t.Fatalf("the model was sent %q", got)
	}
	var lines []string
	for l := range strings.Lines(log.String()) {
		if strings.Contains(l, "not used") {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "plan") || !strings.Contains(lines[0], "vip") || !strings.Contains(lines[0], "session=s1") || strings.Contains(log.String(), "Zebulon") {
		t.Errorf("log lines %q, want one naming plan, vip and s1, no value", lines)
	}
}

// A steered value of another type has no run of its own to fail: the open
// run keeps its text, the next one uses the earlier value, and one log
// line names the steered one.
func TestSteeredValueOfAnotherType(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		var log bytes.Buffer
		front, st := open(thread.ExternalWorkers()), open()
		refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
		m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done"), wefttest.Say("sure"))
		def := mustDefineAs(t, "support", core.New(m, refund, core.Logger(slog.New(slog.NewTextHandler(&log, nil)))), thread.Instructions(mustPrompt(t, "support", supportV2)))
		w := mustWorker(t, st, def)
		s := startAt(t, front, "s1", def)
		turn := mustSend(t, s, "refund me", thread.Values(vals{"customer": "Acme"}))
		wakeBy(t, w, s)
		mustSend(t, s, "wait", thread.BusySteer, thread.Values(vals{"customer": 424242, "tone": "calm"}))
		wakeBy(t, w, s)
		if err := st.ToolApproval(mustPending(t, s)[0].ID).Approve(context.Background()); err != nil {
			t.Fatal(err)
		}
		wakeBy(t, w, s)
		if _, err := restOf(t, turn); err != nil {
			t.Fatal(err)
		}
		log.Reset()
		mustSend(t, s, "thanks")
		wakeBy(t, w, s)
		if got, want := systems(m), []string{"v2 serves Acme, brief.", "v2 serves Acme, brief.", "v2 serves Acme, calm."}; !reflect.DeepEqual(got, want) {
			t.Errorf("the model was sent %q, want %q", got, want)
		}
		if n := strings.Count(log.String(), "values were not used"); n != 1 || !strings.Contains(log.String(), "customer") || strings.Contains(log.String(), "424242") {
			t.Errorf("the log has %d lines on unused values, want one naming customer:\n%s", n, log.String())
		}
	})
}

// deployment is one program: a Storage of its own over the file at path
// and a Worker serving "support" with the prompt source.
func deployment(t testing.TB, path, source string, steps ...wefttest.Step) (*thread.Storage, *thread.Worker, *wefttest.Model) {
	t.Helper()
	m := wefttest.Script(steps...)
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	st, err := thread.SQLite(path, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	def := mustDefineAs(t, "support", core.New(m, refund), thread.Instructions(mustPrompt(t, "support", source)))
	return st, mustWorker(t, st, def), m
}

// A run keeps its text over a deploy: started with values, parked on an
// approval, approved and finished by a program whose prompt file changed.
// The next message gets the new text.
func TestPromptAcrossADeploy(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.db")
	const oldText = "v1 helps Acme, friendly, 10.5, a VIP."

	st, w, m := deployment(t, path, supportV1, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}))
	def := mustDefineAs(t, "support", core.New(wefttest.Script()))
	s := startAt(t, st, "s1", def)
	turn := mustSend(t, s, "refund me", thread.Values(vals{"customer": "Acme", "vip": true}))
	wakeBy(t, w, s)
	res, err := restOf(t, turn)
	if err != nil || res.State != thread.TurnAwaitingApproval || res.Values["customer"] != "Acme" || res.PromptVersion != mustPrompt(t, "support", supportV1).Version() {
		t.Fatalf("the parked turn: %+v, %v", res, err)
	}
	if got := systems(m); len(got) != 1 || got[0] != oldText {
		t.Fatalf("the old program sent %q", got)
	}

	st2, w2, m2 := deployment(t, path, supportV2, wefttest.Say("refunded"), wefttest.Say("sure"))
	if err := st2.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	s2 := st2.Session(s.Key())
	wakeBy(t, w2, s2)
	if res, err = restOf(t, s2.Turn(turn.ID())); err != nil || res.State != thread.TurnAnswered || res.PromptVersion != mustPrompt(t, "support", supportV1).Version() {
		t.Fatalf("the finished turn: %+v, %v", res, err)
	}
	next := mustSend(t, s2, "thanks", thread.Values(vals{"tone": "calm"}))
	wakeBy(t, w2, s2)
	if res, err = restOf(t, next); err != nil || res.PromptVersion != mustPrompt(t, "support", supportV2).Version() {
		t.Fatalf("the next turn: %+v, %v", res, err)
	}
	if got := systems(m2); len(got) != 2 || got[0] != oldText || got[1] != "v2 serves Acme, calm." {
		t.Errorf("the new program sent %q", got)
	}
	for e, err := range s2.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		// The refund tool is the same, so nothing changed for the open run.
		if e.Kind == thread.KindTurn && e.Phase == "adopt" {
			t.Errorf("a new prompt alone wrote an adopt record (seq %d)", e.Seq)
		}
	}
}

// A run that began under weft.Instructions and waits for an approval gets
// its text when a program with a prompt goes on with it: the adopt record
// names the prompt.
func TestOpenRunGetsAPrompt(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	before := mustDefineAs(t, "support", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})), refund, core.Instructions("Help.")))
	old := mustWorker(t, st, before)
	s := startAt(t, st, "s1", before)
	turn := mustSend(t, s, "refund me")
	wakeBy(t, old, s)
	res, err := restOf(t, turn)
	if err != nil || res.State != thread.TurnAwaitingApproval || res.PromptName != "" {
		t.Fatalf("the parked turn: %+v, %v", res, err)
	}
	p := mustPrompt(t, "support", "---\nvalues: {tone: {type: string, default: calm}}\n---\nBe {{.tone}}.")
	m := wefttest.Script(wefttest.Say("done"))
	after := mustWorker(t, st, mustDefineAs(t, "support", core.New(m, refund), thread.Instructions(p)))
	if err := st.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	wakeBy(t, after, s)
	if res, err = restOf(t, turn); err != nil || res.PromptVersion != p.Version() || !reflect.DeepEqual(res.Values, vals{"tone": "calm"}) {
		t.Errorf("the finished turn: %+v, %v", res, err)
	}
	if got := systems(m); len(got) != 1 || got[0] != "Be calm." {
		t.Errorf("the model was sent %q", got)
	}
	named := 0
	for e, err := range s.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if e.PromptVersion != "" {
			named++
			if e.Kind != thread.KindTurn || e.Phase != "adopt" || e.PromptName != "support" || e.PromptVersion != p.Version() {
				t.Errorf("entry %d (%s/%s) names prompt %q %q", e.Seq, e.Kind, e.Phase, e.PromptName, e.PromptVersion)
			}
		}
	}
	if named != 1 {
		t.Errorf("%d entries name a prompt, want the adopt record alone", named)
	}
}

// Values copies its map: the caller may change it after.
func TestValuesCopiesTheMap(t *testing.T) {
	v := vals{"customer": "Acme"}
	opt := thread.Values(v)
	maps.Copy(v, vals{"customer": "Zeta"})
	def, m := promptDef(t, supportV1, wefttest.Say("ok"))
	st := thread.Memory()
	w := mustWorker(t, st, def)
	s := startAt(t, st, "s1", def)
	mustSend(t, s, "hi", opt)
	wakeBy(t, w, s)
	if got := systems(m); len(got) != 1 || !strings.Contains(got[0], "Acme") {
		t.Errorf("the model was sent %q", got)
	}
}
