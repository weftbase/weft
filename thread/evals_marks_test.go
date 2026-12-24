package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// The marks of a test run's session (evalhook's Marks), and who may wake
// a session that has them.

const (
	testMarksJSON = `{"case":"too-much","replay":"0","run":"r1","suite":"refunds","trial":"2"}`
	refusesMarked = "it belongs to a test run (its header has ext.eval), so its tools must not run"
	refusesPlain  = "it has no marks of a test run (ext.eval)"
)

var testMarksMeta = map[string]string{"weft.eval.run": "r1", "weft.eval.suite": "refunds", "weft.eval.case": "too-much", "weft.eval.trial": "2", "weft.eval.replay": "0"}

// evalMeta is the marks among md.
func evalMeta(md map[string]string) map[string]string {
	out := maps.Clone(md)
	maps.DeleteFunc(out, func(k, _ string) bool { return !strings.HasPrefix(k, "weft.eval.") })
	return out
}

// wantMarked checks the marks in s's header, and its reader level.
func wantMarked(t *testing.T, s *thread.Session) {
	t.Helper()
	if got := string(headerOf(t, s).Ext["eval"]); got != testMarksJSON {
		t.Errorf("session %s: ext.eval is %s, want %s", s.Key(), got, testMarksJSON)
	}
	if got := statOf(t, s).MinReader; got != 4 {
		t.Errorf("session %s: min_reader %d, want 4: an older weft would run its tools", s.Key(), got)
	}
}

func (l *hookLog) text() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func statOf(t *testing.T, s *thread.Session) journal.Stat {
	t.Helper()
	st, err := thread.JournalOf(thread.StorageOf(s)).Stat(t.Context(), s.Key())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// The marks are in the header of the session from its creation, of its
// subagents, its delegated sessions and its forks, beside a title and
// metadata, and an export keeps them. The metadata of every call, span and
// record of all of them shows them.
func TestEvalMarks(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := trial{t: t}
		rp := newRecPipe(t)
		traced := func(steps ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(steps...), r.pay("pay"), core.TracerProvider(rp.p.TracerProvider()), core.LoggerProvider(rp.p.LoggerProvider()))
		}
		subagent := func(name string) *thread.Definition {
			return mustDefineAs(t, name, traced(call("pay", "p1", `{"amount":7}`), wefttest.Say("report")))
		}
		payer := subagent("payer")
		lead := mustDefineAs(t, "lead", traced(call("research", "h1", `{"prompt":"look"}`), call("later", "h2", `{"prompt":"look"}`), call("pay", "c1", `{"amount":1}`), wefttest.Say("done"), call("pay", "f1", `{"amount":1}`), wefttest.Say("forked")),
			thread.Subagent("research", "Researches.", subagent("researcher"), thread.ToolPolicy(core.NoApproval())), thread.Subagent("later", "Later.", subagent("laterer"), thread.Async(), thread.ToolPolicy(core.NoApproval())))
		var mu sync.Mutex
		told := map[thread.SessionKey]map[string]string{}
		r.start(t, st, func(ctx context.Context, c evalhook.Call) (string, error) {
			mu.Lock()
			defer mu.Unlock()
			told[c.Session] = core.MetadataFromContext(ctx)
			return "answered", nil
		}, lead, payer)

		s := st.Session(thread.SessionKey{ID: "s2"})
		if _, err := s.Start(t.Context(), lead, testMarks, thread.Title("A trial"), thread.Metadata(map[string]string{"team": "blue"})); err != nil {
			t.Fatal(err)
		}
		wantMarked(t, s)
		r.s = s
		r.play("go", "done")
		if _, err := s.Delegate(t.Context(), payer, "pay it", thread.IdempotencyKey("k")); err != nil {
			t.Fatal(err)
		}
		r.rest()
		f, err := s.Fork(t.Context(), mustLeaf(t, s))
		if err != nil {
			t.Fatal(err)
		}
		all := []*thread.Session{s, f}
		for _, id := range childrenOf(t, t.Context(), s) {
			all = append(all, st.Session(thread.SessionKey{ID: id}))
		}
		if len(all) != 5 {
			t.Fatalf("%d sessions, want the trial's, its fork and three children", len(all))
		}
		r.s = f
		r.play("go on", "forked")
		if err := f.Label(t.Context(), mustLeaf(t, f), "end"); err != nil { // a record of its own
			t.Fatal(err)
		}
		r.rest()
		if err := rp.p.Shutdown(context.Background()); err != nil {
			t.Fatal(err)
		}
		recorded := map[string]bool{}
		for _, rec := range rp.on.records(t) {
			recorded[rec.attrs["weft.session.id"]] = true
			if got := evalMeta(rec.attrs); !maps.Equal(got, testMarksMeta) {
				t.Errorf("a %s record of %s has the marks %v", rec.kind, rec.attrs["weft.session.id"], got)
			}
		}
		if !recorded[s.Key().ID] || !recorded[f.Key().ID] {
			t.Errorf("records of %v only", recorded)
		}
		for _, s := range all {
			wantMarked(t, s)
			if got := told[s.Key()]; !maps.Equal(evalMeta(got), testMarksMeta) {
				t.Errorf("a call of %s has the metadata %v", s.Key(), got)
			}
			turn := 1
			if s == f {
				turn = 2
			}
			if got := evalMeta(rp.on.spanMeta(s.Key().ID, turn)); !maps.Equal(got, testMarksMeta) {
				t.Errorf("the spans of %s have the marks %v", s.Key(), got)
			}
			to := thread.Memory()
			file := exported(t, t.Context(), s)
			if _, err := to.Import(t.Context(), bytes.NewReader(file)); err != nil {
				t.Fatal(err)
			}
			back := to.Session(s.Key())
			wantMarked(t, back)
			if !bytes.Equal(exported(t, t.Context(), back), file) {
				t.Errorf("%s: the export of the import differs", s.Key())
			}
		}
		if got := told[s.Key()]; got["team"] != "blue" || got["weft.session.title"] != "A trial" {
			t.Errorf("a call has the metadata %v", got)
		}
	})
}

// A session without marks is stored as before: no ext.eval, no reader
// level, and none of the marks in its metadata.
func TestEvalNoMarks(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		var got map[string]string
		pay := core.Tool("pay", "Pays.", func(ctx context.Context, _ struct{}) (string, error) {
			got = core.MetadataFromContext(ctx)
			return "paid", nil
		}, core.NoApproval())
		def := mustDefineAs(t, "desk", core.New(wefttest.Script(call("pay", "c1", `{}`), wefttest.Say("done")), pay))
		w := mustWorker(t, st, def)
		s := st.Session(thread.SessionKey{ID: "s1"})
		if _, err := s.Start(t.Context(), def); err != nil {
			t.Fatal(err)
		}
		if keys := slices.Sorted(maps.Keys(headerOf(t, s).Ext)); !slices.Equal(keys, []string{"agent", "created_at", "key_check"}) {
			t.Errorf("the header's ext has %v", keys)
		}
		if n := statOf(t, s).MinReader; n != 0 {
			t.Errorf("min_reader %d at the start", n)
		}
		wakeEach(w, s, "go")
		if n := statOf(t, s).MinReader; n != 1 {
			t.Errorf("min_reader %d after a turn", n)
		}
		if got == nil || len(evalMeta(got)) != 0 {
			t.Errorf("the call has the metadata %v", got)
		}
	})
}

// Start takes five well-formed marks, once: a session that exists without
// them is not taken for the trial's. An app cannot name them.
func TestEvalMarksRefused(t *testing.T) {
	def := mustDefineAs(t, "desk", core.New(wefttest.Script()))
	good := evalhook.Marks{Run: "r1", Suite: "refunds", Case: "too-much", Trial: "2", Replay: "0"}
	st := thread.Memory(thread.ExternalWorkers())
	s := st.Session(thread.SessionKey{ID: "s1"})
	for want, change := range map[string]func(*evalhook.Marks){
		`"run"`:    func(m *evalhook.Marks) { m.Run = "" },
		`"suite"`:  func(m *evalhook.Marks) { m.Suite = "\xff" },
		`"case"`:   func(m *evalhook.Marks) { m.Case = strings.Repeat("a", 1025) },
		`"trial"`:  func(m *evalhook.Marks) { m.Trial = "0" },
		`"replay"`: func(m *evalhook.Marks) { m.Replay = "3" },
	} {
		m := good
		change(&m)
		if _, err := s.Start(t.Context(), def, evalMarks(m)); !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), "the mark "+want) {
			t.Errorf("Start with a bad mark %s: %v", want, err)
		}
	}
	if _, err := s.Info(t.Context()); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("a refused Start created the session: %v", err)
	}
	if _, err := s.Start(t.Context(), def, thread.Metadata(map[string]string{"weft.eval.case": "x"})); !errors.Is(err, thread.ErrReservedKey) {
		t.Errorf("Metadata took a mark: %v", err)
	}
	plain := st.Session(thread.SessionKey{ID: "plain"})
	if _, err := plain.Start(t.Context(), def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Start(t.Context(), def, testMarks); err != nil {
		t.Fatal(err)
	}
	if created, err := s.Start(t.Context(), def, testMarks); created || err != nil {
		t.Errorf("the same Start again = %v, %v", created, err)
	}
	other := good
	other.Trial = "3"
	for _, tc := range []struct {
		s *thread.Session
		m evalhook.Marks
	}{{plain, good}, {s, other}} {
		if _, err := tc.s.Start(t.Context(), def, evalMarks(tc.m)); !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), "without these marks") {
			t.Errorf("Start of %s with other marks: %v", tc.s.Key(), err)
		}
	}
	if err := s.SetInfo(t.Context(), thread.Metadata(map[string]string{"weft.eval.case": ""})); !errors.Is(err, thread.ErrReservedKey) {
		t.Errorf("SetInfo took a mark: %v", err)
	}
}

// markedCase leaves work in a trial's session, and says which session a
// normal Worker must not wake.
type markedCase func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session

// A normal Worker refuses a trial's session, whatever way it gets there:
// it runs no tool, asks no model and writes nothing, tells it once, and
// serves the other sessions of its Storage meanwhile.
func TestNormalWorkerRefusesATestSession(t *testing.T) {
	stopped := func(_ context.Context, c evalhook.Call) (string, error) {
		if c.Starts {
			return "", nil
		}
		return "", evalhook.ErrStop
	}
	pays := func(r *trial, opts ...core.ToolOption) *thread.Definition {
		return mustDefineAs(r.t, "lead", core.New(wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("done")), r.pay("pay", opts...)))
	}
	helps := func(r *trial, h ...thread.SubagentOption) *thread.Definition {
		return mustDefineAs(r.t, "lead", core.New(wefttest.Script(call("research", "h1", `{"prompt":"look"}`), wefttest.Say("done"))),
			thread.Subagent("research", "Researches.", r.subagent("researcher"), append(h, thread.ToolPolicy(core.NoApproval()))...))
	}
	// ends plays "go" until the answer function stops the test run in the
	// middle of a call.
	ends := func(r *trial) {
		r.send("go")
		r.over()
	}
	child := func(r *trial, app *thread.Storage) *thread.Session {
		ids := childrenOf(r.t, context.Background(), r.s)
		if len(ids) != 1 {
			r.t.Fatalf("children %v", ids)
		}
		return app.Session(thread.SessionKey{ID: ids[0]})
	}
	for name, tc := range map[string]markedCase{
		"a message nobody took": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			def := pays(r)
			s := open(thread.ExternalWorkers()).Session(thread.SessionKey{ID: "s1"})
			if _, err := s.Start(t.Context(), def, testMarks); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Send(t.Context(), core.User("go")); err != nil {
				t.Fatal(err)
			}
			return app.Session(s.Key())
		},
		"a turn cut off": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, open(), stopped, pays(r, core.Idempotent()))
			ends(r)
			return app.Session(r.s.Key())
		},
		"a subagent cut off": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, open(), stopped, helps(r))
			ends(r)
			return child(r, app)
		},
		"a background subagent cut off": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, open(), stopped, helps(r, thread.Async()))
			ends(r)
			return child(r, app)
		},
		"an approval given later": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, open(), nil, pays(r, core.RequireApproval()))
			r.send("go")
			as := r.rest()
			r.stop()
			if err := app.ToolApproval(as[0].ID).Approve(t.Context()); err != nil {
				t.Fatal(err)
			}
			return app.Session(r.s.Key())
		},
		"a message sent later": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, open(), nil, mustDefineAs(t, "lead", core.New(wefttest.Script(wefttest.Say("hi")), r.pay("pay"))))
			r.play("go", "hi")
			r.stop()
			s := app.Session(r.s.Key())
			if _, err := s.Send(t.Context(), core.User("pay")); err != nil {
				t.Fatal(err)
			}
			return s
		},
		"a delegation made later": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			def := helps(r)
			r.start(t, open(), nil, def)
			r.stop()
			if _, err := app.Session(r.s.Key()).Delegate(t.Context(), r.subagent("researcher"), "pay", thread.IdempotencyKey("k")); err != nil {
				t.Fatal(err)
			}
			return child(r, app)
		},
		"a fork": func(t *testing.T, r *trial, open func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, open(), nil, pays(r, core.RequireApproval()))
			r.send("go")
			r.rest()
			r.stop()
			f, err := app.Session(r.s.Key()).Fork(t.Context(), mustLeaf(t, r.s))
			if err != nil {
				t.Fatal(err)
			}
			if err := app.ToolApproval(mustPending(t, f)[0].ID).Approve(t.Context()); err != nil {
				t.Fatal(err)
			}
			return f
		},
		"an import": func(t *testing.T, r *trial, _ func(...thread.StorageOption) *thread.Storage, app *thread.Storage) *thread.Session {
			r.start(t, thread.Memory(), stopped, pays(r, core.Idempotent()))
			ends(r)
			if _, err := app.Import(t.Context(), bytes.NewReader(exported(t, t.Context(), r.s))); err != nil {
				t.Fatal(err)
			}
			return app.Session(r.s.Key())
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
				r := &trial{t: t}
				ttl := thread.LeaseTTL(time.Second)
				app := open(thread.ExternalWorkers(), ttl)
				s := tc(t, r, func(o ...thread.StorageOption) *thread.Storage { return open(append(o, ttl)...) }, app)
				eventually(t, func() bool { st := statOf(t, s); return st.Holder == "" || st.LeaseUntil.Before(time.Now()) })
				before, export := statOf(t, s), exported(t, t.Context(), s)

				log := &hookLog{}
				reals := func() *core.Agent {
					m := wefttest.Respond(func(q wefttest.Request) wefttest.Step {
						if last := q.Messages[len(q.Messages)-1]; last.Role == core.RoleUser && last.Text() == "plain" {
							return wefttest.Say("served")
						}
						r.asked.Add(1)
						return call("pay", "x1", `{"amount":9}`)
					})
					return core.New(wefttest.Script(slices.Repeat([]wefttest.Step{m}, 60)...), log.option(), r.pay("pay", core.Idempotent()))
				}
				lead := mustDefineAs(t, "lead", reals(), thread.Subagent("research", "Researches.", mustDefineAs(t, "researcher", reals()), thread.ToolPolicy(core.NoApproval())))
				w := mustWorker(t, app, lead)
				if ks, err := w.Due(t.Context()); err != nil || !slices.Contains(ks, s.Key()) {
					t.Fatalf("due: %v, %v; the case leaves nothing to refuse", ks, err)
				}
				refused := func(what string, err error) {
					t.Helper()
					if !errors.Is(err, thread.ErrNotServable) || !strings.Contains(fmt.Sprint(err), refusesMarked) {
						t.Errorf("%s = %v, want a refusal", what, err)
					}
				}
				_, err := w.Wake(t.Context(), s.Key())
				refused("Wake", err)
				_, err = w.Compact(t.Context(), s.Key())
				refused("Compact", err)
				_, err = w.PreviewCompaction(t.Context(), s.Key())
				refused("PreviewCompaction", err)

				threadtest.RunWorker(t, w)
				plain := app.Session(thread.SessionKey{ID: "plain"})
				if _, err := plain.Start(t.Context(), lead); err != nil {
					t.Fatal(err)
				}
				for end := time.Now().Add(1500 * time.Millisecond); time.Now().Before(end); { // over a lease TTL
					turn, err := plain.Send(t.Context(), core.User("plain"))
					if err != nil {
						t.Fatal(err)
					}
					r.answered(turn, "served")
					time.Sleep(50 * time.Millisecond)
				}
				threadtest.WaitIdle(t, w)
				r.check(t)
				if after := statOf(t, s); after != before || !bytes.Equal(exported(t, t.Context(), s), export) {
					t.Errorf("the session changed: %+v, was %+v", after, before)
				}
				if n := strings.Count(log.text(), "session="+s.Key().String()+" "); n != 1 || !strings.Contains(log.text(), refusesMarked) {
					t.Errorf("%d log lines name the session, want 1:\n%s", n, log.text())
				}
			})
		})
	}
}

// swapClaim runs at before the first claim of a session.
type swapClaim struct {
	journal.Store
	once sync.Once
	at   func()
}

func (s *swapClaim) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	s.once.Do(s.at)
	return s.Store.Claim(ctx, k, holder, ttl, r)
}

// A session replaced by one with marks after a normal Worker read its
// header is not run, also when an import gave both the same gen.
func TestNormalWorkerRefusesASwappedSession(t *testing.T) {
	var r real
	js := newMemJournal()
	sw := &swapClaim{Store: js}
	def := mustDefineAs(t, "desk", core.New(wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("done")), r.pay("pay")))
	app := over(t, sw)
	w := mustWorker(t, app, def)
	s := app.Session(thread.SessionKey{ID: "s1"})
	send := func() {
		if _, err := s.Send(t.Context(), core.User("go")); err != nil {
			t.Error(err)
		}
	}
	if _, err := s.Start(t.Context(), def); err != nil {
		t.Fatal(err)
	}
	send()
	h := headerOf(t, s)
	h.Ext["eval"] = json.RawMessage(testMarksJSON)
	x, err := journal.Copy(h, 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	sw.at = func() {
		if err := js.Delete(t.Context(), s.Key()); err != nil {
			t.Error(err)
		}
		if _, err := js.Import(t.Context(), x); err != nil {
			t.Error(err)
		}
		send()
	}
	if again, err := w.Wake(t.Context(), s.Key()); !again || err != nil {
		t.Errorf("Wake = %v, %v; want again, for the session that is there now", again, err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); !errors.Is(err, thread.ErrNotServable) || !strings.Contains(fmt.Sprint(err), refusesMarked) {
		t.Errorf("the next Wake = %v, want a refusal", err)
	}
	r.check(t)
	if n := statOf(t, s).HeadSeq; n != 0 {
		t.Errorf("%d records written", n)
	}
}

// An erased session of a test run is acknowledged like any erased one.
func TestNormalWorkerAcksAnErasedTestSession(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		def := mustDefineAs(t, "desk", core.New(wefttest.Script()))
		w := mustWorker(t, st, def)
		for id, opts := range map[string][]thread.StartOption{"plain": nil, "marked": {testMarks}} {
			s := st.Session(thread.SessionKey{ID: id})
			if _, err := s.Start(t.Context(), def, opts...); err != nil {
				t.Fatal(err)
			}
			if err := s.Erase(t.Context(), thread.Actor("op")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
				t.Fatal(err)
			}
			if _, err := w.Wake(t.Context(), s.Key()); err != nil {
				t.Errorf("Wake of the erased %s session = %v", id, err)
			}
		}
	})
}

// A session without marks woken under the context of a trial's call shows
// none: its calls are not the trial's.
func TestEvalMarksStayWithTheirSession(t *testing.T) {
	r := trial{t: t}
	var outer, inner map[string]string
	look := core.Tool("look", "Looks.", func(ctx context.Context, _ struct{}) (string, error) {
		inner = core.MetadataFromContext(ctx)
		return "seen", nil
	}, core.NoApproval())
	app, def := thread.Memory(), mustDefineAs(t, "app", core.New(lookThenSay(), look))
	w := mustWorker(t, app, def)
	r.start(t, thread.Memory(), func(ctx context.Context, _ evalhook.Call) (string, error) {
		outer = core.MetadataFromContext(ctx)
		s := app.Session(thread.SessionKey{ID: "own"})
		if _, err := s.Start(ctx, def); err != nil {
			return "", err
		}
		if _, err := s.Send(ctx, core.User("go")); err != nil {
			return "", err
		}
		_, err := w.Wake(ctx, s.Key())
		return "ok", err
	}, mustDefineAs(t, "lead", core.New(wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("done")), r.pay("pay"))))
	r.play("go", "done")
	if !maps.Equal(evalMeta(outer), testMarksMeta) {
		t.Errorf("the trial's call has the metadata %v", outer)
	}
	if inner["weft.session.id"] != "own" || len(evalMeta(inner)) != 0 {
		t.Errorf("the other session's call has the metadata %v", inner)
	}
}

// A fork of a marked session has the marks' reader level, also when the
// origin came from a file that lost it.
func TestForkRaisesTheReaderLevelOfMarks(t *testing.T) {
	from := thread.Memory(thread.ExternalWorkers())
	s := from.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(t.Context(), mustDefineAs(t, "desk", core.New(wefttest.Script())), testMarks, thread.Title("A trial")); err != nil {
		t.Fatal(err)
	}
	x, err := journal.ReadExport(bytes.NewReader(exported(t, t.Context(), s)))
	if err != nil {
		t.Fatal(err)
	}
	x.MinReader = 0
	js := newMemJournal()
	if _, err := js.Import(t.Context(), x); err != nil {
		t.Fatal(err)
	}
	origin := over(t, js, thread.ExternalWorkers()).Session(s.Key())
	f, err := origin.Fork(t.Context(), records(t, origin)[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	wantMarked(t, f)
}

// A Worker of a test run wakes no session without marks, nor one whose
// marks it cannot read: a member missing, unknown, or of another type. A
// normal Worker refuses the latter as well.
func TestEvalWorkerWakesMarkedSessionsOnly(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		m := wefttest.Script(wefttest.Say("no"))
		def := mustDefineAs(t, "desk", core.New(m))
		ew, err := evalWorker((&answers{}).answer, st, def)
		if err != nil {
			t.Fatal(err)
		}
		s := st.Session(thread.SessionKey{ID: "s1"})
		if _, err := s.Start(t.Context(), def); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Send(t.Context(), core.User("go")); err != nil {
			t.Fatal(err)
		}
		if _, err := ew.Wake(t.Context(), s.Key()); !errors.Is(err, thread.ErrNotServable) || !strings.Contains(err.Error(), refusesPlain) {
			t.Errorf("Wake of a session without marks = %v", err)
		}
		normal := mustWorker(t, over(t, thread.JournalOf(st)), def)
		for i, marks := range []string{`null`, `{}`, `"r1"`, `{"case":"c","run":"r","suite":"s","trial":"1"}`, `{"case":"c","replay":"0","run":"r","suite":"s","trial":1}`,
			`{"case":"c","replay":"0","run":"r","suite":"s","trial":"01"}`, `{"Case":"c","replay":"0","run":"r","suite":"s","trial":"1"}`,
			`{"case":"c","replay":"0","run":"r","shard":"4","suite":"s","trial":"1"}`} {
			h := headerOf(t, s)
			h.ID, h.Gen = fmt.Sprintf("bad%d", i), ""
			h.Ext["eval"] = json.RawMessage(marks)
			if _, err := thread.JournalOf(st).Create(t.Context(), h); err != nil {
				t.Fatal(err)
			}
			k := thread.SessionKey{ID: h.ID}
			if _, err := ew.Wake(t.Context(), k); !errors.Is(err, thread.ErrDamaged) || !errors.Is(err, thread.ErrNotServable) {
				t.Errorf("marks %s: the test run's Wake = %v", marks, err)
			}
			if _, err := normal.Wake(t.Context(), k); !errors.Is(err, thread.ErrNotServable) || !strings.Contains(err.Error(), refusesMarked) {
				t.Errorf("marks %s: a normal Wake = %v", marks, err)
			}
		}
		if n := len(m.Requests()); n != 0 {
			t.Errorf("the model was asked %d times", n)
		}
	})
}

// Values are judged as for any session: a required one missing in the
// first message is refused at once, and not once a run has it.
func TestEvalValues(t *testing.T) {
	r := trial{t: t}
	def := mustDefineAs(t, "desk", core.New(wefttest.Script(wefttest.Say("hi"), wefttest.Say("again"))),
		thread.Instructions(mustPrompt(t, "desk", "---\nvalues: {customer: string}\n---\nfor {{.customer}}")))
	r.start(t, thread.Memory(), nil, def)
	if _, err := r.s.Send(t.Context(), core.User("go")); !errors.Is(err, thread.ErrPrompt) || !strings.Contains(fmt.Sprint(err), `value "customer" is missing`) {
		t.Errorf("Send without the value = %v", err)
	}
	turn, err := r.s.Send(t.Context(), core.User("go"), thread.Values(map[string]any{"customer": "Acme"}))
	if err != nil {
		t.Fatal(err)
	}
	r.answered(turn, "hi")
	r.play("go on", "again")
}

// The process of a test run is killed in the middle of a call, and a
// normal Worker in another process finds its session: it runs nothing.
func TestNormalProcessAfterAKilledTestRun(t *testing.T) {
	const env = "WEFT_TEST_KILLED_TRIAL"
	dir := os.Getenv(env)
	killed := dir != ""
	if !killed {
		dir = t.TempDir()
	}
	r := trial{t: t}
	m := wefttest.Script(call("pay", "c1", `{"amount":5}`), wefttest.Say("done"))
	def := mustDefineAs(t, "desk", core.New(m, r.pay("pay", core.Idempotent())))
	st := openSQLite(t, filepath.Join(dir, "s.db"), thread.LeaseTTL(time.Second))
	if killed {
		r.start(t, st, func(context.Context, evalhook.Call) (string, error) {
			p, err := os.FindProcess(os.Getpid())
			if err == nil {
				err = p.Kill()
			}
			if err != nil {
				panic(err)
			}
			select {}
		}, def)
		r.send("go")
		r.rest()
		t.Fatal("not killed")
	}
	c := exec.Command(os.Args[0], "-test.run=^TestNormalProcessAfterAKilledTestRun$")
	c.Env = append(os.Environ(), env+"="+dir)
	if out, err := c.CombinedOutput(); err == nil || c.ProcessState.Exited() {
		t.Fatalf("the process was not killed: %v\n%s", err, out)
	}
	s := st.Session(thread.SessionKey{ID: "s1"})
	eventually(t, func() bool { return statOf(t, s).LeaseUntil.Before(time.Now()) })
	before := statOf(t, s)
	if before.Holder == "" {
		t.Fatal("the killed process left no lease: the test proves nothing")
	}
	w := mustWorker(t, st, def)
	threadtest.RunWorker(t, w)
	threadtest.WaitIdle(t, w)
	if _, err := w.Wake(t.Context(), s.Key()); !errors.Is(err, thread.ErrNotServable) || !strings.Contains(fmt.Sprint(err), refusesMarked) {
		t.Errorf("Wake = %v, want a refusal", err)
	}
	r.check(t)
	if after := statOf(t, s); after != before || len(m.Requests()) != 0 {
		t.Errorf("the session changed: %+v, was %+v; the model was asked %d times", after, before, len(m.Requests()))
	}
}
