package thread_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// pathRig is one session "s1" of a lead whose instructions read
// "lead <customer> <tone>", with what each way to start or steer a run
// needs: a tool that waits for an approval (park), a sync subagent and one
// that reports when done, and a definition to delegate to. The subagents
// and that definition read "<name> <customer> <tone>".
type pathRig struct {
	t                *testing.T
	st               *thread.Storage
	w                *thread.Worker
	s                *thread.Session
	lead, kid        *thread.Definition
	model, kidsModel *wefttest.Model
}

// shortPrompt is the prompt of name; the lead's default tone is friendly,
// any other's plain.
func shortPrompt(t testing.TB, name string) thread.DefineOption {
	tone := "plain"
	if name == "lead" {
		tone = "friendly"
	}
	return thread.Instructions(mustPrompt(t, name, "---\nvalues:\n  customer: string\n  tone: {type: string, default: "+tone+"}\n---\n"+name+" {{.customer}} {{.tone}}"))
}

func newPathRig(t *testing.T, st *thread.Storage, steps []wefttest.Step) *pathRig {
	r := &pathRig{t: t, st: st, model: wefttest.Script(steps...), kidsModel: wefttest.Script(slices.Repeat([]wefttest.Step{wefttest.Say("found")}, 4)...)}
	r.kid = mustDefineAs(t, "kid", core.New(r.kidsModel), shortPrompt(t, "kid"))
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	r.lead = mustDefineAs(t, "lead", core.New(r.model, refund), shortPrompt(t, "lead"),
		thread.Subagent("ask", "Asks.", r.kid, thread.ToolPolicy(core.NoApproval())), thread.Subagent("research", "Researches.", r.kid, thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())),
		thread.Subagent("pay", "Pays.", r.kid, thread.ToolPolicy(core.RequireApproval())),
		thread.Compaction(thread.CompactionConfig{Window: 100_000, KeepRecent: 1, Summarizer: &sumRec{}}))
	r.w = mustWorker(t, st, r.lead, r.kid)
	r.s = startAt(t, st, "s1", r.lead)
	return r
}

// run sends text and wakes the session.
func (r *pathRig) run(text string, opts ...thread.SendOption) *thread.Turn {
	r.t.Helper()
	turn := mustSend(r.t, r.s, text, opts...)
	wakeBy(r.t, r.w, r.s)
	return turn
}

// approve approves the open call of s and wakes it.
func (r *pathRig) approve(s *thread.Session) {
	r.t.Helper()
	open, err := s.ToolApprovals(r.t.Context())
	if err != nil || len(open) != 1 {
		r.t.Fatalf("open approvals %v, %v; want one", open, err)
	}
	if err := thread.StorageOf(s).ToolApproval(open[0].ID).Approve(r.t.Context()); err != nil {
		r.t.Fatal(err)
	}
	wakeBy(r.t, r.w, s)
}

// children wakes each child session of the session, then the session.
func (r *pathRig) children() {
	r.t.Helper()
	for _, id := range childrenOf(r.t, r.t.Context(), r.s) {
		wakeBy(r.t, r.w, r.st.Session(thread.SessionKey{ID: id}))
	}
	wakeBy(r.t, r.w, r.s)
}

func (r *pathRig) must(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
}

// Every way to start or steer a run, with the instructions the model was
// sent at each of its calls: the table "Rules for values".
func TestPromptPaths(t *testing.T) {
	park := wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})
	ok := wefttest.Say("ok")
	acme, zeta := thread.Values(vals{"customer": "Acme"}), thread.Values(vals{"customer": "Zeta", "tone": "dry"})
	for _, c := range []struct {
		path  string
		steps []wefttest.Step
		do    func(r *pathRig)
		lead  []string // what the lead's model was sent, call by call
		kids  []string // and the subagents' and the delegation's
	}{
		{"message", []wefttest.Step{ok, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			r.run("two", thread.Values(vals{"tone": "dry"}))
			r.run("three", thread.Values(vals{"customer": "Zeta", "tone": nil}))
		}, []string{"lead Acme friendly", "lead Acme dry", "lead Zeta friendly"}, nil},
		{"message without values", []wefttest.Step{ok, ok}, func(r *pathRig) {
			r.run("one", zeta)
			r.run("two")
		}, []string{"lead Zeta dry", "lead Zeta dry"}, nil},
		{"queued message", []wefttest.Step{park, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			r.run("two", zeta)
			r.approve(r.s)
		}, []string{"lead Acme friendly", "lead Acme friendly", "lead Zeta dry"}, nil},
		{"BusySteer", []wefttest.Step{park, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			r.run("two", zeta, thread.BusySteer)
			r.approve(r.s)
			r.run("three")
		}, []string{"lead Acme friendly", "lead Acme friendly", "lead Zeta dry"}, nil},
		{"Turn.Steer", []wefttest.Step{park, ok, ok}, func(r *pathRig) {
			turn := r.run("one", acme)
			r.must(turn.Steer(r.t.Context(), core.User("hurry")))
			r.approve(r.s)
			r.run("two")
		}, []string{"lead Acme friendly", "lead Acme friendly", "lead Acme friendly"}, nil},
		{"interrupt", []wefttest.Step{park, ok}, func(r *pathRig) {
			r.run("one", zeta)
			r.run("two", acme, thread.BusyInterrupt)
		}, []string{"lead Zeta dry", "lead Acme dry"}, nil},
		{"rollback", []wefttest.Step{ok, park, ok}, func(r *pathRig) {
			r.run("one", acme)
			r.run("two", zeta)
			r.run("three", thread.BusyRollback)
		}, []string{"lead Acme friendly", "lead Zeta dry", "lead Acme friendly"}, nil},
		{"Branch there and back", []wefttest.Step{ok, ok, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			first := mustLeaf(r.t, r.s)
			r.run("two", zeta)
			second := mustLeaf(r.t, r.s)
			r.must(r.s.Branch(r.t.Context(), first))
			r.run("three")
			r.must(r.s.Branch(r.t.Context(), second))
			r.run("four")
		}, []string{"lead Acme friendly", "lead Zeta dry", "lead Acme friendly", "lead Zeta dry"}, nil},
		{"Branch to before the first message", []wefttest.Step{ok, ok}, func(r *pathRig) {
			r.run("one", zeta)
			r.must(r.s.Branch(r.t.Context(), ""))
			r.run("two", acme)
		}, []string{"lead Zeta dry", "lead Acme friendly"}, nil},
		{"a background subagent's report", []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "c1", Args: `{"prompt":"look"}`}), ok, ok}, func(r *pathRig) {
			r.run("one", zeta)
			r.children()
		}, []string{"lead Zeta dry", "lead Zeta dry", "lead Zeta dry"}, []string{"kid Zeta dry"}},
		{"subagent call", []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "ask", ID: "c1", Args: `{"prompt":"look"}`}), ok}, func(r *pathRig) {
			r.run("one", acme)
			r.children()
		}, []string{"lead Acme friendly", "lead Acme friendly"}, []string{"kid Acme friendly"}},
		{"subagent call that waited for an approval", []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"prompt":"pay"}`}), ok}, func(r *pathRig) {
			r.run("one", acme)
			r.run("two", zeta, thread.BusySteer)
			r.approve(r.s)
			r.children()
		}, []string{"lead Acme friendly", "lead Acme friendly"}, []string{"kid Acme friendly"}},
		{"Delegate", []wefttest.Step{ok}, func(r *pathRig) {
			r.run("one", zeta)
			_, err := r.s.Delegate(r.t.Context(), r.kid, "look", thread.IdempotencyKey("d1"))
			r.must(err)
			r.children()
		}, []string{"lead Zeta dry"}, []string{"kid Zeta dry"}},
		{"Fork of an idle session", []wefttest.Step{ok, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			fork, err := r.s.Fork(r.t.Context(), mustLeaf(r.t, r.s))
			r.must(err)
			r.run("two", zeta)
			mustSend(r.t, fork, "three")
			wakeBy(r.t, r.w, fork)
		}, []string{"lead Acme friendly", "lead Zeta dry", "lead Acme friendly"}, nil},
		{"Fork in the middle of a run", []wefttest.Step{park, ok, ok}, func(r *pathRig) {
			r.run("one", zeta)
			fork, err := r.s.Fork(r.t.Context(), mustLeaf(r.t, r.s))
			r.must(err)
			r.approve(fork)
			mustSend(r.t, fork, "two", thread.Values(vals{"tone": nil}))
			wakeBy(r.t, r.w, fork)
		}, []string{"lead Zeta dry", "lead Zeta dry", "lead Zeta friendly"}, nil},
		{"export and import", []wefttest.Step{ok, ok}, func(r *pathRig) {
			r.run("one", zeta)
			var b bytes.Buffer
			r.must(r.s.Export(r.t.Context(), &b))
			other := thread.Memory()
			k, err := other.Import(r.t.Context(), &b)
			r.must(err)
			w, s := mustWorker(r.t, other, r.lead), other.Session(k)
			mustSend(r.t, s, "two")
			wakeBy(r.t, w, s)
		}, []string{"lead Zeta dry", "lead Zeta dry"}, nil},
		{"summary", []wefttest.Step{ok, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			r.run("two", thread.Values(vals{"tone": "dry"}))
			_, err := r.w.Compact(r.t.Context(), r.s.Key())
			r.must(err)
			wakeBy(r.t, r.w, r.s)
			if n := countKind(r.s, thread.KindCompaction); n != 1 {
				r.t.Fatalf("%d summaries, want one", n)
			}
			r.run("three")
		}, []string{"lead Acme friendly", "lead Acme dry", "lead Acme dry"}, nil},
		{"queued message that is dropped", []wefttest.Step{park, ok, ok}, func(r *pathRig) {
			r.run("one", acme)
			queued := r.run("two", zeta)
			r.must(queued.Cancel(r.t.Context()))
			r.approve(r.s)
			if res, _ := restOf(r.t, queued); res.State != thread.TurnDropped {
				r.t.Fatalf("the queued message is %v, want dropped", res.State)
			}
			r.run("three")
		}, []string{"lead Acme friendly", "lead Acme friendly", "lead Acme friendly"}, nil},
	} {
		t.Run(c.path, func(t *testing.T) {
			eachBackend(t, func(t *testing.T, st *thread.Storage) {
				r := newPathRig(t, st, c.steps)
				c.do(r)
				if got := systems(r.model); !slices.Equal(got, c.lead) {
					t.Errorf("the lead's model was sent %q, want %q", got, c.lead)
				}
				if got := systems(r.kidsModel); !slices.Equal(got, c.kids) {
					t.Errorf("the child's model was sent %q, want %q", got, c.kids)
				}
			})
		})
	}
}
