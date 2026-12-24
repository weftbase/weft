package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Whatever kind of tool a call names, and signed or not: "always" counts
// where the tool permits it, and the approval says so. Where it does not,
// neither an approve always nor a grant spares the next call a person.
func TestAlwaysNeedsTheToolsPermission(t *testing.T) {
	ctx := t.Context()
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	asks := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() })
	kid := func() *core.Agent { return core.New(wefttest.Script(wefttest.Say("ok")), core.Name("kid")) }
	const args = `{"prompt":"go"}`
	tool := func(p ...core.CallPolicy) *core.ToolDef {
		var opts []core.ToolOption
		for _, o := range p {
			opts = append(opts, o)
		}
		return core.RawTool("act", "Act.", &core.Schema{Type: "object"}, func(context.Context, json.RawMessage) (string, error) { return "ok", nil }, core.NoApproval()).With(opts...)
	}
	for _, kind := range []struct {
		name  string
		rule  core.CallPolicy
		parts func(p ...core.CallPolicy) (core.Option, []thread.DefineOption)
	}{
		{"tool", core.RequireApproval(), func(p ...core.CallPolicy) (core.Option, []thread.DefineOption) { return tool(p...), nil }},
		{"rule", asks, func(p ...core.CallPolicy) (core.Option, []thread.DefineOption) { return tool(p...), nil }},
		{"tool source", core.RequireApproval(), func(p ...core.CallPolicy) (core.Option, []thread.DefineOption) {
			return core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{tool(p...)} }), nil
		}},
		{"weft.Subagent", core.RequireApproval(), func(p ...core.CallPolicy) (core.Option, []thread.DefineOption) {
			var opts []core.ToolOption
			for _, o := range p {
				opts = append(opts, o)
			}
			return core.Subagent("act", "Act.", kid(), core.NoApproval()).With(opts...), nil
		}},
		{"thread.Subagent", core.RequireApproval(), func(p ...core.CallPolicy) (core.Option, []thread.DefineOption) {
			d, err := thread.Define("kid", kid())
			if err != nil {
				t.Fatal(err)
			}
			return core.Tools(), []thread.DefineOption{thread.Subagent("act", "Act.", d, thread.ToolPolicy(p...))}
		}},
	} {
		for _, signed := range []bool{false, true} {
			for _, allow := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/signed %v/allowed %v", kind.name, signed, allow), func(t *testing.T) {
					st := thread.Memory(thread.ApproverKeys(mustRing(t, alice)))
					t.Cleanup(func() { _ = st.Close() })
					// deploy is a Worker of the definition whose tool permits
					// "always" or not, and whose model answers one message.
					deploy := func(allow bool, id string) (*thread.Worker, *thread.Definition) {
						policy := []core.CallPolicy{kind.rule}
						if allow {
							policy = append(policy, core.AllowAlways())
						}
						act, dopts := kind.parts(policy...)
						if signed {
							dopts = append(dopts, thread.RequireSignedDecisions())
						}
						d, err := thread.Define("bot", core.New(wefttest.Script(
							wefttest.ToolCalls(wefttest.Call{ID: id, Name: "act", Args: args}), wefttest.Say("done")), core.Name("bot"), act), dopts...)
						if err != nil {
							t.Fatal(err)
						}
						w, err := thread.NewWorker(st, d)
						if err != nil {
							t.Fatal(err)
						}
						return w, d
					}
					w, d := deploy(allow, "c1")
					s := st.Session(thread.SessionKey{ID: "s"})
					if _, err := s.Start(ctx, d); err != nil {
						t.Fatal(err)
					}
					// asked sends a message and reports the approval its call
					// waits for, if one.
					asked := func(w *thread.Worker, s *thread.Session) (a thread.ToolApproval, ok bool) {
						t.Helper()
						if _, err := s.Send(ctx, core.User("go")); err != nil {
							t.Fatal(err)
						}
						if _, err := w.Wake(ctx, s.Key()); err != nil {
							t.Fatal(err)
						}
						if ps := mustPending(t, s); len(ps) > 0 {
							return ps[0], true
						}
						return a, false
					}
					a, ok := asked(w, s)
					if !ok {
						t.Fatal("the call did not wait")
					}
					b, err := json.Marshal(a)
					if err != nil {
						t.Fatal(err)
					}
					if info, err := st.ToolApproval(a.ID).Info(ctx); err != nil || a.AllowAlways != allow || info.AllowAlways != allow ||
						!strings.Contains(string(b), fmt.Sprintf(`"allow_always":%v`, allow)) {
						t.Fatalf("the approval says %v, Info %v (%v), JSON %s; want %v", a.AllowAlways, info.AllowAlways, err, b, allow)
					}
					fork, err := s.Fork(ctx, mustLeaf(t, s))
					if err != nil {
						t.Fatal(err)
					}
					always := func(a thread.ToolApproval) error {
						if !signed {
							return st.ToolApproval(a.ID).ApproveAlways(ctx)
						}
						sd, err := alice.SignApproveAlways(a)
						if err != nil {
							t.Fatal(err)
						}
						return st.ToolApproval(a.ID).Submit(ctx, sd)
					}
					once := func(a thread.ToolApproval) error {
						if !signed {
							return st.ToolApproval(a.ID).Approve(ctx)
						}
						sd, err := alice.Sign(a, core.ApproveToolCall(a.Call.ID))
						if err != nil {
							t.Fatal(err)
						}
						return st.ToolApproval(a.ID).Submit(ctx, sd)
					}
					copied := mustPending(t, fork)
					if len(copied) != 1 || copied[0].AllowAlways != allow {
						t.Fatalf("the fork's approvals %+v, want one that says %v", copied, allow)
					}
					for _, a := range []thread.ToolApproval{copied[0], a} {
						err := always(a)
						if allow && err != nil || !allow && !errors.Is(err, thread.ErrAlwaysNotAllowed) {
							t.Fatalf("approve always: %v", err)
						}
						if !allow {
							if !strings.Contains(err.Error(), `"act"`) || !strings.Contains(err.Error(), "weft.AllowAlways") {
								t.Errorf("the error does not say what to do: %v", err)
							}
							if err := once(a); err != nil {
								t.Fatal(err)
							}
						}
					}
					if !allow && !signed { // a wide grant by code: taken, and marked
						if _, err := s.Grant(ctx, thread.Grant{Tool: "act"}, thread.IdempotencyKey("g")); err != nil {
							t.Fatal(err)
						}
					}
					// settle wakes the session, its subagent's child, and the
					// session again.
					settle := func(w *thread.Worker) {
						t.Helper()
						for range 3 {
							if _, err := w.Wake(ctx, s.Key()); err != nil {
								t.Fatal(err)
							}
							for _, k := range childrenOf(t, ctx, s) {
								if _, err := w.Wake(ctx, thread.SessionKey{ID: k}); err != nil && !errors.Is(err, thread.ErrNotFound) {
									t.Fatal(err)
								}
							}
						}
					}
					settle(w)
					if gs, err := s.Grants(ctx); err != nil || len(gs) != 1 && (allow || !signed) || len(gs) == 1 && gs[0].Inert == allow {
						t.Fatalf("grants %+v, %v", gs, err)
					}
					w, _ = deploy(allow, "c2")
					if _, ok := asked(w, s); ok == allow {
						t.Fatalf("the next call asks a person: %v, want %v", ok, !allow)
					}
					if !allow {
						return
					}
					settle(w)
					w, _ = deploy(false, "c3")
					if a, ok := asked(w, s); !ok || a.AllowAlways {
						t.Fatalf("the grant of an earlier version let the call run (waits %v, %+v)", ok, a)
					}
				})
			}
		}
	}
}

// A deploy that takes AllowAlways away while a call waits: the approval
// still says "always", the worker does not take it, the audit says why, and
// the approval says "always" no more.
func TestApproveAlwaysAfterTheToolChanged(t *testing.T) {
	ctx := t.Context()
	st := thread.Memory(thread.ExternalWorkers())
	t.Cleanup(func() { _ = st.Close() })
	s := st.Session(thread.SessionKey{ID: "s"})
	wake := func(p ...core.ToolOption) {
		t.Helper()
		d := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("done")),
			core.Name("bot"), typedOrderTool(&argLog{}, p...)))
		if _, err := s.Start(ctx, d); err != nil {
			t.Fatal(err)
		}
		w, err := thread.NewWorker(st, d)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Start(ctx, mustDefineAs(t, "bot", core.New(wefttest.Script(), core.Name("bot")))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("refund it")); err != nil {
		t.Fatal(err)
	}
	wake(core.AllowAlways())
	a := mustPending(t, s)[0]
	if err := st.ToolApproval(a.ID).ApproveAlways(ctx); !a.AllowAlways || err != nil {
		t.Fatalf("ApproveAlways = %v on an approval that says %v", err, a.AllowAlways)
	}
	wake()
	if ps := mustPending(t, s); len(ps) != 1 || ps[0].ID != a.ID || ps[0].AllowAlways {
		t.Fatalf("open approvals %+v, want the same one, without always", ps)
	}
	// Another person's is refused at once, and the same person's repeat
	// tells with WaitApplied.
	for _, opt := range []thread.DecideOption{thread.Actor("user:2"), thread.WaitApplied()} {
		if err := st.ToolApproval(a.ID).ApproveAlways(ctx, opt); !errors.Is(err, thread.ErrAlwaysNotAllowed) {
			t.Errorf("a second ApproveAlways = %v", err)
		}
	}
	var why error
	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.AuditDecision {
			why = e.Refused
		}
	}
	if !errors.Is(why, thread.ErrAlwaysNotAllowed) {
		t.Errorf("the audit says %v", why)
	}
}

// A deploy that adds or takes away AllowAlways: the list of grants says what
// a grant does from the tool's next call on.
func TestInertFollowsAllowAlways(t *testing.T) {
	ctx := t.Context()
	st := thread.Memory(thread.ExternalWorkers())
	t.Cleanup(func() { _ = st.Close() })
	s := st.Session(thread.SessionKey{ID: "s"})
	for i, step := range []struct {
		allow, wasInert, inert bool // whether the grant is inert before and after the call
	}{{false, true, true}, {true, true, false}, {false, false, true}, {true, true, false}} {
		var opts []core.ToolOption
		if step.allow {
			opts = append(opts, core.AllowAlways())
		}
		d := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: fmt.Sprint("c", i), Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("done")),
			core.Name("bot"), typedOrderTool(&argLog{}, opts...)))
		w := mustWorker(t, st, d)
		wake := func() {
			t.Helper()
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
		}
		if i == 0 {
			if _, err := s.Start(ctx, d); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Grant(ctx, thread.Grant{Tool: "refund"}, thread.IdempotencyKey("g")); err != nil {
				t.Fatal(err)
			}
			wake()
		}
		if got := mustGrants(t, s)[onlyGrant(t, s)].Inert; got != step.wasInert {
			t.Errorf("deploy %d: Inert = %v before the call, want %v", i, got, step.wasInert)
		}
		if _, err := s.Send(ctx, core.User("refund it")); err != nil {
			t.Fatal(err)
		}
		wake()
		if got := mustGrants(t, s)[onlyGrant(t, s)].Inert; got != step.inert {
			t.Errorf("deploy %d: Inert = %v after the call, want %v", i, got, step.inert)
		}
		if ps := mustPending(t, s); len(ps) == 1 == step.allow {
			t.Fatalf("deploy %d: %d calls wait", i, len(ps))
		} else if len(ps) == 1 {
			if err := st.ToolApproval(ps[0].ID).Deny(ctx, "no"); err != nil {
				t.Fatal(err)
			}
			wake()
		}
	}
}

// A subagent that a standing approval started finishes after a deploy takes
// AllowAlways away, and the session goes on; signed or not.
func TestRunningSubagentOutlivesAllowAlways(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	for i := range 4 {
		signed, async := i%2 == 1, i > 1
		t.Run(fmt.Sprintf("signed %v/async %v", signed, async), func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				ctx := t.Context()
				st := over(t, open(t, time.Now), thread.ExternalWorkers(), thread.ApproverKeys(mustRing(t, alice)))
				deploy := func(allow bool, turns ...wefttest.Step) (*thread.Worker, *thread.Definition) {
					kid := mustDefineAs(t, "kid", core.New(wefttest.Script(wefttest.Say("kid ok")), core.Name("kid")))
					policy := []core.CallPolicy{core.RequireApproval()}
					if allow {
						policy = append(policy, core.AllowAlways())
					}
					hopts := []thread.SubagentOption{thread.ToolPolicy(policy...)}
					if async {
						hopts = append(hopts, thread.Async())
					}
					dopts := []thread.DefineOption{thread.Subagent("act", "Act.", kid, hopts...)}
					if signed {
						dopts = append(dopts, thread.RequireSignedDecisions())
					}
					d := mustDefineAs(t, "bot", core.New(wefttest.Script(turns...), core.Name("bot")), dopts...)
					return mustWorker(t, st, d), d
				}
				call := func(id string) wefttest.Step {
					return wefttest.ToolCalls(wefttest.Call{ID: id, Name: "act", Args: `{"prompt":"go"}`})
				}
				w, d := deploy(true, call("c1"), wefttest.Say("one"), wefttest.Say("one more"))
				s := st.Session(thread.SessionKey{ID: "s"})
				if _, err := s.Start(ctx, d); err != nil {
					t.Fatal(err)
				}
				var last *thread.Turn
				send := func(text string) {
					t.Helper()
					var err error
					if last, err = s.Send(ctx, core.User(text)); err != nil {
						t.Fatal(err)
					}
				}
				wake := func(id string) {
					t.Helper()
					if _, err := w.Wake(ctx, thread.SessionKey{ID: id}); err != nil {
						t.Fatal(err)
					}
				}
				send("go")
				wake("s")
				a := mustPending(t, s)[0]
				if signed {
					sd, err := alice.SignApproveAlways(a)
					if err != nil {
						t.Fatal(err)
					}
					if err := st.ToolApproval(a.ID).Submit(ctx, sd); err != nil {
						t.Fatal(err)
					}
				} else if err := st.ToolApproval(a.ID).ApproveAlways(ctx); err != nil {
					t.Fatal(err)
				}
				wake("s")
				wake(childrenOf(t, ctx, s)[0])
				wake("s")
				w, _ = deploy(true, call("c2"), wefttest.Say("two"))
				send("again")
				wake("s")
				kids := childrenOf(t, ctx, s)
				if len(kids) != 2 {
					t.Fatalf("children %v: the second call did not start", kids)
				}

				w, _ = deploy(false, wefttest.Say("later"), wefttest.Say("later"), wefttest.Say("later"))
				wake("s")
				for _, k := range kids {
					wake(k)
				}
				wake("s")
				send("hello")
				wake("s")
				for _, r := range records(t, s) {
					if strings.Contains(string(r.Payload.Inline), "DENIED") {
						t.Errorf("a subagent call was denied: %s", r.Payload.Inline)
					}
				}
				for c, err := range s.Children(ctx) {
					if err != nil || c.State != thread.TurnAnswered {
						t.Errorf("subagent call %s is %v, %v", c.CallID, c.State, err)
					}
				}
				if state := stateNow(last); state != thread.TurnAnswered {
					t.Errorf("the last message's turn is %v", state)
				}
			})
		})
	}
}
