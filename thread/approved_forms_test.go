package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// oddArgs are arguments a store, an encoder or a person can write in more
// than one way.
var oddArgs = []string{
	``, ` `, `null`, `{}`, `[1]`, `"x"`, `7`, `{"trunc":`, `not json`,
	` { "b" : 1 , "a":[ 1, 2 ] } `,
	"{\"q\":\"\u2028\u2029\"}", `{"q":"\u2028\u2029"}`, "{\"b\":\"\u2028\\u2028\",\"a\":1}", "{\"\u2028\":1}", `{"q":"\\u2028"}`,
	`{"q":"<b>&\u003c\u0070\/"}`, `{"q":"\ud800"}`, `{"q":"\udc00\ud800"}`, "{\"q\":\"\xff\xfe\"}", "{\"q\":\"\xe2\x80\"}",
	`{"q":"\u0000"}`, "{\"q\":\"\x7f\u0085\ufeff\ufffd\"}", "{\"q\":\"\U0001F642\"}", `{"q":"\ud83d\ude42"}`,
	`{"n":-0,"m":1e2}`, `{"n":-0}`, `{"m":1E400}`, `{"k":7.50}`, `{"i":123456789012345678901234567890}`, `{"z":1,"a":{"c":2,"b":3}}`,
	"{\"a\":7.5,\"note\":\"a\u2028b\"}", `{"a":""}`, `{"":0}`, `{"a":null}`,
}

// oddJSON is a random JSON object of such pieces.
func oddJSON(r *rand.Rand, depth int) string {
	pieces := []string{"a", "é", "\u2028", "\u2029", `\u2028`, `\u2029`, `\\`, `\"`, `\/`, `\n`, `\u0000`, "<", ">", "&", `\u003c`, "\U0001F642", `\ud83d\ude42`,
		`\ud800`, "\ufffd", `\ufffd`, "\xff", " ", "\x7f", `\u0061`}
	str := func() string {
		var b strings.Builder
		for range r.IntN(5) {
			b.WriteString(pieces[r.IntN(len(pieces))])
		}
		return b.String()
	}
	space := func() string { return []string{"", "", " ", "\n\t"}[r.IntN(4)] }
	value := func() string {
		if depth > 0 && r.IntN(4) == 0 {
			if o := oddJSON(r, depth-1); r.IntN(2) == 0 {
				return o
			} else {
				return "[" + o + "," + space() + "1]"
			}
		}
		if r.IntN(2) == 0 {
			return `"` + str() + `"`
		}
		return []string{"0", "-0", "7.50", "1e2", "-1.5E-3", "18446744073709551616", "true", "null", "[]"}[r.IntN(9)]
	}
	var b strings.Builder
	b.WriteString(space() + "{")
	for i := range r.IntN(4) {
		if i > 0 {
			b.WriteString(space() + ",")
		}
		fmt.Fprintf(&b, `%s"%d%s"%s:%s%s`, space(), 9-i, str(), space(), space(), value()) // the digit keeps the keys apart
	}
	return b.String() + space() + "}" + space()
}

// approvals are the ways a call comes to be approved.
var approvals = []string{"approve", "always", "edit", "signed edit", "fork", "import"}

// approvedRuns takes a call with args through a session until it is
// approved the way how, and checks that it runs once with those
// arguments; changed in the store beside the approval, it never runs. asked
// is false when nobody was asked: the arguments were refused.
func approvedRuns(t *testing.T, how, args string, change bool) (asked bool) {
	t.Helper()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	ring := mustRing(t, alice)
	keys := newKMS()
	var got []string
	agent := func() *core.Agent {
		sent := args
		if strings.HasSuffix(how, "edit") {
			sent = `{"first":1}`
		}
		steps := []wefttest.Step{callPay("c1", sent), wefttest.Say("ok"), callPay("c2", args), wefttest.Say("ok")}
		if len(got) > 0 {
			steps = steps[2:]
		}
		return core.New(wefttest.Script(steps...), core.RawTool("pay", "Pay.", &core.Schema{Type: "object"},
			func(_ context.Context, in json.RawMessage) (string, error) {
				got = append(got, string(in))
				return "paid", nil
			}, core.RequireApproval(), core.AllowAlways()))
	}
	open := func(a *core.Agent) (*thread.Storage, *thread.Worker, *thread.Definition) {
		p := &till{keys: keys}
		var opts []thread.DefineOption
		if how == "always" {
			opts = append(opts, thread.RequireSignedDecisions())
		}
		return p.open(t, ring, a, opts...)
	}
	send := func(w *thread.Worker, s *thread.Session) {
		t.Helper()
		if _, err := s.Send(t.Context(), core.User("pay")); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Wake(t.Context(), s.Key()); err != nil {
			t.Fatalf("%s %q: %v", how, args, err)
		}
	}
	st, w, d := open(agent())
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	send(w, s)
	ps := mustPending(t, s)
	if len(ps) == 0 && len(got) == 0 {
		return false // look-alike keys
	}
	if how == "fork" {
		var err error
		if s, err = s.Fork(t.Context(), mustLeaf(t, s)); err != nil {
			t.Fatal(err)
		}
	}
	if how == "import" || change {
		a := agent()
		if _, err := a.Generate(t.Context(), core.Prompt("the step the session holds")); err != nil {
			t.Fatal(err)
		}
		st2, w2, _ := open(a)
		s = moved(t, s, st2, func(x *journal.Exported) {
			for i, r := range x.Records {
				if e, err := journal.DecodeEnvelope(r.Envelope); err == nil && e.Kind == journal.KindWait && change {
					x.Records[i].Payload.Inline = bytes.Replace(r.Payload.Inline, []byte(`"args":{`), []byte(`"args":{"more":1,`), 1)
					if bytes.HasSuffix(r.Payload.Inline, []byte(`"args":{}}`)) {
						x.Records[i].Payload.Inline = bytes.Replace(r.Payload.Inline, []byte(`"args":{}`), []byte(`"args":{"more":1}`), 1)
					}
				}
			}
		})
		st, w = st2, w2
	}
	if ps = mustPending(t, s); len(ps) != 1 {
		t.Fatalf("%s %q: %d approvals after the move", how, args, len(ps))
	}
	h := st.ToolApproval(ps[0].ID)
	var err error
	var sd thread.SignedDecision
	switch how {
	case "always":
		if sd, err = alice.SignApproveAlways(ps[0]); err == nil {
			err = h.Submit(t.Context(), sd)
		}
	case "signed edit":
		if sd, err = alice.Sign(ps[0], core.EditToolCall(ps[0].Call.ID, json.RawMessage(args))); err == nil {
			err = h.Submit(t.Context(), sd)
		}
	case "edit":
		err = h.Edit(t.Context(), json.RawMessage(args))
	default:
		err = h.Approve(t.Context())
	}
	if strings.HasSuffix(how, "edit") && err != nil {
		if _, e := journal.Canonicalize([]byte(args)); e == nil && strings.HasPrefix(strings.TrimSpace(args), "{") {
			t.Errorf("%s %q: %v", how, args, err)
		}
		return true // no JSON object an edit takes
	}
	if err != nil {
		t.Fatal(err)
	}
	_, err = w.Wake(t.Context(), s.Key())
	if change {
		if err == nil || len(got) != 0 {
			t.Errorf("%s %q changed in the store: ran %q, %v", how, args, got, err)
		}
		return true
	}
	if err != nil || len(got) != 1 {
		t.Errorf("%s %q: ran %d times, %v", how, args, len(got), err)
		return true
	}
	if json.Valid([]byte(args)) && !sameJSON(got[0], args) {
		t.Errorf("%s %q: the tool read %q", how, args, got[0])
	}
	var v any
	if how == "always" && json.Unmarshal([]byte(args), &v) == nil && !caseTwins(v) {
		if send(w, s); len(got) != 2 {
			t.Errorf("%s %q: the next call ran %d times", how, args, len(got)-1)
		}
	}
	return true
}

// caseTwins reports two keys of one object of v that differ only by case:
// no allow grant matches such arguments, so a person is asked each time.
func caseTwins(v any) bool {
	switch v := v.(type) {
	case []any:
		return slices.ContainsFunc(v, caseTwins)
	case map[string]any:
		for a, x := range v {
			for b := range v {
				if a != b && strings.EqualFold(a, b) {
					return true
				}
			}
			if caseTwins(x) {
				return true
			}
		}
	}
	return false
}

// sameJSON compares two JSON texts, their numbers digit for digit.
func sameJSON(a, b string) bool {
	norm := func(s string) string {
		var v any
		d := json.NewDecoder(strings.NewReader(s))
		d.UseNumber()
		_ = d.Decode(&v)
		out, _ := json.Marshal(v)
		return string(out)
	}
	return strings.ReplaceAll(norm(a), "-0", "0") == strings.ReplaceAll(norm(b), "-0", "0") // an integer edit writes -0 as 0
}

// A right approval always runs, however its arguments are written and
// however they came to be approved; arguments changed in the store never.
func TestApprovedCallRunsWhateverItsBytes(t *testing.T) {
	args := oddArgs
	r := rand.New(rand.NewPCG(28, 1))
	for range 150 {
		args = append(args, oddJSON(r, 2))
	}
	for _, how := range approvals {
		for _, a := range args {
			if !approvedRuns(t, how, a, false) {
				t.Errorf("%s %q: nobody was asked", how, a)
			}
			if strings.HasPrefix(strings.TrimSpace(a), "{") && json.Valid([]byte(a)) && !strings.HasSuffix(how, "edit") && how != "fork" {
				approvedRuns(t, how, a, true)
			}
		}
	}
}

func FuzzApprovedCallRuns(f *testing.F) {
	for i, a := range oddArgs {
		f.Add(a, uint8(i))
	}
	f.Fuzz(func(t *testing.T, args string, how uint8) {
		approvedRuns(t, approvals[int(how)%len(approvals)], args, false)
	})
}

// A gated subagent's call runs once approved, whatever the text of its
// prompt.
func TestApprovedSubagentCallRunsWhateverItsBytes(t *testing.T) {
	r := rand.New(rand.NewPCG(28, 2))
	for range 60 {
		var prompt string
		for _, c := range []string{"a", "\u2028", `\u2029`, `\"`, "<", `\ud83d\ude42`, `\u0000`, "\ufffd"} {
			if r.IntN(2) == 0 {
				prompt += c
			}
		}
		kid, err := thread.Define("kid", core.New(wefttest.Script(wefttest.Say("kid's answer")), core.Name("kid")))
		if err != nil {
			t.Fatal(err)
		}
		lead := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "ask", Args: ` { "prompt" : "x` + prompt + `" }`}), wefttest.Say("ok")))
		p := &till{keys: newKMS()}
		st, w, d := p.open(t, nil, lead, thread.Subagent("ask", "Ask.", kid, thread.ToolPolicy(core.RequireApproval())))
		s := st.Session(thread.SessionKey{ID: "s"})
		if _, err := s.Start(t.Context(), d); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(t.Context(), core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Wake(t.Context(), s.Key()); err != nil {
			t.Fatal(err)
		}
		if err := st.ToolApproval(mustPending(t, s)[0].ID).Approve(t.Context()); err != nil {
			t.Fatal(err)
		}
		for range 10 {
			due, err := w.Due(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range due {
				if _, err := w.Wake(t.Context(), k); err != nil {
					t.Fatalf("prompt %q: %v", prompt, err)
				}
			}
		}
		if got, err := turn.State(t.Context()); err != nil || got != thread.TurnAnswered {
			t.Errorf("prompt %q: the turn is %v, %v", prompt, got, err)
		}
	}
}

// An approval weft 0.28.0 asked for is answered after the upgrade and the
// call runs, with what that release and its Go encoder made of U+2028: the
// call as the model wrote it and as a person edited it, stored by a worker
// built with Go 1.26 and with 1.27.
func TestApprovalAskedByAnEarlierReleaseRuns(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob-secret-012345678901")}
	files, err := filepath.Glob("testdata/approval_v0.28.0_*.jsonl")
	if err != nil || len(files) != 4 {
		t.Fatalf("%d files, %v", len(files), err)
	}
	for _, name := range files {
		f, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		st := thread.Memory(thread.ApproverKeys(mustRing(t, alice, bob)), thread.WithClock(threadtest.NewClock(time.Date(2026, 12, 23, 15, 0, 0, 0, time.UTC))))
		defer func() { _ = st.Close() }()
		ran := ""
		d, err := thread.Define("bot", core.New(wefttest.Script(wefttest.Say("ok")), core.RawTool("pay", "Pay.", &core.Schema{Type: "object"},
			func(_ context.Context, in json.RawMessage) (string, error) { ran += string(in); return "paid", nil }, core.RequireApprovers(2))))
		if err != nil {
			t.Fatal(err)
		}
		w, err := thread.NewWorker(st, d)
		if err != nil {
			t.Fatal(err)
		}
		k, err := st.Import(t.Context(), bytes.NewReader(f))
		if err != nil {
			t.Fatal(err)
		}
		s := st.Session(k)
		a := mustPending(t, s)[0]
		for _, key := range []thread.ApproverKey{alice, bob} {
			sd, err := key.Sign(a, core.ApproveToolCall("c1"))
			if err != nil {
				t.Fatal(err)
			}
			if err := st.ToolApproval(a.ID).Submit(t.Context(), sd); err != nil && !errors.Is(err, thread.ErrBadInput) { // alice counts as the editor already
				t.Fatal(err)
			}
		}
		if _, err := w.Wake(t.Context(), k); err != nil || !sameJSON(ran, `{"note":"a\u2028b \u2029","amount":1}`) {
			t.Errorf("%s: ran with %q, %v", name, ran, err)
		}
	}
}
