package thread_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// banned is a session on a Memory storage with a "read" tool that never
// asks and one grant, and the paths the tool read.
type banned struct {
	mu  sync.Mutex
	did []string
	st  *thread.Storage
	s   *thread.Session
}

func (b *banned) read(opts ...core.ToolOption) *core.ToolDef {
	return core.Tool("read", "Read a file.", func(_ context.Context, in struct {
		Path string `json:"path"`
	}) (string, error) {
		b.mu.Lock()
		defer b.mu.Unlock()
		b.did = append(b.did, in.Path)
		return "ok", nil
	}, core.NoApproval()).With(opts...)
}

// turn runs one turn of a, granting g first when it names a tool, and
// returns the texts of the turn's tool results.
func (b *banned) turn(t *testing.T, a *core.Agent, g thread.Grant) string {
	t.Helper()
	ctx := t.Context()
	d, err := thread.Define("bot", a)
	if err != nil {
		t.Fatal(err)
	}
	if b.st == nil {
		b.st = thread.Memory()
		t.Cleanup(func() { _ = b.st.Close() })
	}
	w, err := thread.NewWorker(b.st, d)
	if err != nil {
		t.Fatal(err)
	}
	b.s = b.st.Session(thread.SessionKey{ID: "s"})
	if _, err := b.s.Start(ctx, d); err != nil {
		t.Fatal(err)
	}
	if g.Tool != "" {
		if _, err := b.s.Grant(ctx, g, thread.IdempotencyKey("g")); err != nil {
			t.Fatal(err)
		}
	}
	turn, err := b.s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, b.s.Key()); err != nil {
		t.Fatal(err)
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for _, m := range res.Run.Messages {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				texts = append(texts, r.Content)
			}
		}
	}
	return strings.Join(texts, "\n")
}

func reads(args string) *wefttest.Model {
	return wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "read", Args: args}), wefttest.Say("done"))
}

// A session refuses arguments with look-alike keys before any grant, rule
// or person judges them, in core's words, and the model goes on.
func TestSessionRefusesLookAlikeKeys(t *testing.T) {
	for args, want := range map[string]string{
		`{"path":"/ws","path":"/etc/x"}`: `INVALID_INPUT: tool "read": key "path" appears twice in one object: send each key once`,
		`{"PATH":"/etc/x"}`:              `INVALID_INPUT: tool "read": unknown key "PATH": the schema declares "path", and keys are case-sensitive`,
		`{"path":"/ws"}]`:                `INVALID_INPUT: tool "read": trailing data after the JSON arguments`,
	} {
		for name, opts := range map[string][]core.ToolOption{
			"plain": nil, "gated": {core.RequireApproval()},
			"ruled": {core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
				t.Error("the rule was asked")
				return core.AutoApprove()
			})},
		} {
			b := &banned{}
			if got := b.turn(t, core.New(reads(args), b.read(opts...)), thread.Grant{}); got != want || len(b.did) != 0 {
				t.Errorf("%s %s: the model reads %q, read %q; want %q", name, args, got, b.did, want)
			}
			for e, err := range b.s.ApprovalAudit(t.Context()) {
				t.Errorf("%s %s: the audit holds %+v, %v: nobody was asked", name, args, e, err)
			}
		}
	}
}

// A deny grant outlives a change of its tool's schema; one whose field is
// gone refuses every call.
func TestDenyGrantOutlivesSchemaChange(t *testing.T) {
	for name, tc := range map[string]struct {
		g      thread.Grant
		args   string
		denied bool
	}{
		"tool-wide":            {thread.Grant{Tool: "read", Deny: true}, `{"file":"/ws"}`, true},
		"by a field gone":      {thread.Grant{Tool: "read", Deny: true, Args: []thread.Arg{thread.ArgPrefix("/path", "/etc/")}}, `{"file":"/etc/x"}`, true},
		"by a field unchanged": {thread.Grant{Tool: "read", Deny: true, Args: []thread.Arg{thread.ArgEquals("/mode", "raw")}}, `{"file":"/ws"}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			b, ran := &banned{}, false
			old := core.Tool("read", "Read a file.", func(context.Context, struct {
				Path string `json:"path"`
				Mode string `json:"mode,omitempty"`
			}) (string, error) {
				return "", nil
			}, core.NoApproval())
			b.turn(t, core.New(wefttest.Script(wefttest.Say("hi")), old), tc.g)
			renamed := core.Tool("read", "Read a file.", func(context.Context, struct {
				File string `json:"file"`
				Mode string `json:"mode,omitempty"`
			}) (string, error) {
				ran = true
				return "ok", nil
			}, core.NoApproval())
			if got := b.turn(t, core.New(reads(tc.args), renamed), thread.Grant{}); ran == tc.denied || tc.denied != strings.Contains(got, "DENIED: denied by grant") {
				t.Errorf("the model reads %q, ran %v", got, ran)
			}
		})
	}
}

// An allow grant a schema change ended reads Inert once a call shows it.
func TestAllowGrantEndedBySchemaChangeIsInert(t *testing.T) {
	b := &banned{}
	gated := b.read(core.RequireApproval(), core.AllowAlways())
	allow := thread.Grant{Tool: "read"}
	b.turn(t, core.New(reads(`{"path":"/a"}`), gated), allow)
	if gs, err := b.s.Grants(t.Context()); err != nil || gs[0].Inert || gs[0].Uses != 1 {
		t.Fatalf("grants: %+v, %v", gs, err)
	}
	wider := core.Tool("read", "Read a file.", func(context.Context, struct {
		Path  string `json:"path"`
		Limit int    `json:"limit,omitempty"`
	}) (string, error) {
		return "ok", nil
	}, core.RequireApproval(), core.AllowAlways())
	b.turn(t, core.New(reads(`{"path":"/a"}`), wider), thread.Grant{})
	if gs, err := b.s.Grants(t.Context()); err != nil || !gs[0].Inert || gs[0].Uses != 1 {
		t.Fatalf("grants after the deploy: %+v, %v", gs, err)
	}
	if as, err := b.s.ToolApprovals(t.Context()); err != nil || len(as) != 1 {
		t.Fatalf("approvals: %+v, %v", as, err)
	}
}

// A session's deny grants reach the calls made inside its own: a
// Subagent's at every depth and a handler's CallTool, before the inner
// tool's own rule.
func TestDenyGrantReachesInsideACall(t *testing.T) {
	deny := thread.Grant{Tool: "read", Deny: true, Reason: "no reading", Args: []thread.Arg{thread.ArgPrefix("/path", "/etc/")}}
	for _, path := range []string{"/etc/x", "/ws"} {
		for name, build := range map[string]func(*banned, string) *core.Agent{
			"subagent": func(b *banned, args string) *core.Agent {
				child := core.New(reads(args), core.Name("child"), b.read())
				return core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "sub", Args: `{"prompt":"p"}`}), wefttest.Say("done")), core.Subagent("sub", "Sub.", child, core.NoApproval()))
			},
			"two deep": func(b *banned, args string) *core.Agent {
				call := func() *wefttest.Model {
					return wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "sub", Args: `{"prompt":"p"}`}), wefttest.Say("done"))
				}
				inner := core.New(reads(args), core.Name("inner"), b.read(core.Sequential()))
				return core.New(call(), core.Subagent("sub", "Sub.", core.New(call(), core.Name("mid"), core.Subagent("sub", "Sub.", inner, core.NoApproval())), core.NoApproval()))
			},
			"a run of the handler's own": func(b *banned, args string) *core.Agent {
				inner := core.New(reads(args), core.Name("inner"), b.read())
				return core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "outer", Args: `{}`}), wefttest.Say("done")),
					core.Tool("outer", "Outer.", func(ctx context.Context, _ struct{}) (string, error) {
						_, err := inner.Generate(ctx, core.Prompt("p"))
						return "", err
					}, core.NoApproval()))
			},
			"CallTool": func(b *banned, args string) *core.Agent {
				a := core.New(wefttest.Script(), core.Name("lib"), b.read())
				return core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "outer", Args: `{}`}), wefttest.Say("done")),
					core.Tool("outer", "Outer.", func(ctx context.Context, _ struct{}) (string, error) {
						return seam.CallTool(ctx, a, core.ToolCallPart{ID: "in", Name: "read", Args: json.RawMessage(args)})
					}, core.NoApproval()))
			},
		} {
			b := &banned{}
			text := b.turn(t, build(b, `{"path":"`+path+`"}`), deny)
			if want := path == "/ws"; want != (len(b.did) == 1) {
				t.Errorf("%s %s: read %q; the model reads %q", name, path, b.did, text)
			}
			if name == "CallTool" && path != "/ws" && text != "DENIED: no reading" {
				t.Errorf("CallTool: the model reads %q", text)
			}
		}
	}
}

// Arguments that are not JSON and that the tool cannot decode read as that
// mistake, not as a refusal, and leave a deny grant its uses; a tool that
// takes them as they are is refused.
func TestDenyGrantIsNotSpentOnUnreadableArguments(t *testing.T) {
	raw := func(b *banned) *core.ToolDef {
		return core.RawTool("read", "Read a file.", nil, func(context.Context, json.RawMessage) (string, error) { b.did = append(b.did, ""); return "ok", nil }, core.NoApproval())
	}
	for _, args := range []string{`{"path":"/ws`, `not json`} {
		for name, g := range map[string]thread.Grant{
			"tool-wide": {Tool: "read", Deny: true, MaxUses: 1},
			"by a path": {Tool: "read", Deny: true, MaxUses: 1, Args: []thread.Arg{thread.ArgPrefix("/path", "/etc/")}},
		} {
			for _, asRaw := range []bool{false, true} {
				b := &banned{}
				tool, want, uses := b.read(), "INVALID_INPUT: ", 0
				if asRaw {
					tool, want, uses = raw(b), "DENIED: ", 1
				}
				got := b.turn(t, core.New(reads(args), tool), g)
				gs, err := b.s.Grants(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if !strings.HasPrefix(got, want) || len(b.did) != 0 || gs[0].Uses != uses {
					t.Errorf("%s, raw %v, %s: the model reads %q, read %q, %d uses", name, asRaw, args, got, b.did, gs[0].Uses)
				}
			}
		}
	}
}

// A deny grant on a name the schema leaves open goes on by its predicate
// when only the schema's words change.
func TestDenyGrantOnAnOpenFieldOutlivesSchemaChange(t *testing.T) {
	for _, env := range []string{"dev", "prod"} {
		b := &banned{}
		tool := func(desc string) *core.ToolDef {
			sch, err := core.ParseSchema(json.RawMessage(`{"type":"object","description":"` + desc + `","properties":{"name":{"type":"string"}},"additionalProperties":true}`))
			if err != nil {
				t.Fatal(err)
			}
			return core.RawTool("read", "Read.", sch, func(context.Context, json.RawMessage) (string, error) { return "ok", nil }, core.NoApproval())
		}
		b.turn(t, core.New(wefttest.Script(wefttest.Say("hi")), tool("v1")), thread.Grant{Tool: "read", Deny: true, Args: []thread.Arg{thread.ArgEquals("/env", "prod")}})
		if got := b.turn(t, core.New(reads(`{"name":"a","env":"`+env+`"}`), tool("v2")), thread.Grant{}); (got == "ok") != (env == "dev") {
			t.Errorf("env %s: the model reads %q", env, got)
		}
	}
}

type panicsOnText struct{}

func (*panicsOnText) UnmarshalJSON(b []byte) error {
	if b[0] != '{' {
		panic("no object")
	}
	return nil
}

// A decoder that panics on malformed arguments leaves the deny in force and
// the turn going.
func TestDenyGrantWithADecoderThatPanics(t *testing.T) {
	b := &banned{}
	tool := core.Tool("read", "Read.", func(context.Context, panicsOnText) (string, error) { return "ok", nil }, core.NoApproval())
	if got := b.turn(t, core.New(reads(`{"path":`), tool), thread.Grant{Tool: "read", Deny: true}); !strings.HasPrefix(got, "DENIED: ") {
		t.Errorf("the model reads %q", got)
	}
}
