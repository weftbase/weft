package thread_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// secret is the content that must not go out once a session is gone.
const secret = "zebra"

// ear is a LoggerProvider and an event tap that counts what it is given
// with the secret in it, before and after over is set.
type ear struct {
	embedded.LoggerProvider
	over          atomic.Bool
	before, after atomic.Int64
}

func (e *ear) hear(v any) {
	switch {
	case !strings.Contains(fmt.Sprintf("%+v", v), secret):
	case e.over.Load():
		e.after.Add(1)
	default:
		e.before.Add(1)
	}
}

type earLogger struct {
	embedded.Logger
	e *ear
}

func (e *ear) Logger(string, ...log.LoggerOption) log.Logger          { return earLogger{e: e} }
func (earLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }
func (l earLogger) Emit(_ context.Context, r log.Record)              { l.e.hear(r.Body().String()) }

// talker is a model that says the secret until its context ends, or, deaf,
// until hush is closed.
type talker struct {
	deaf bool
	hush chan struct{}
	said chan struct{}
}

func newTalker() *talker { return &talker{hush: make(chan struct{}), said: make(chan struct{}, 1)} }

func (m *talker) Stream(ctx context.Context, _ core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	end := ctx.Done()
	if m.deaf {
		end = nil
	}
	return func(yield func(core.ModelEvent, error) bool) {
		for {
			if !yield(core.ModelTextDelta{Text: secret + " "}, nil) {
				return
			}
			select {
			case m.said <- struct{}{}:
			default:
			}
			select {
			case <-end:
				yield(nil, ctx.Err())
				return
			case <-m.hush:
				yield(core.ModelFinish{Reason: core.StopEndTurn}, nil)
				return
			case <-time.After(time.Millisecond):
			}
		}
	}
}

// removals are the two verbs that take a session's content away.
var removals = map[string]func(context.Context, *thread.Session) error{
	"Erase":  func(ctx context.Context, s *thread.Session) error { return s.Erase(ctx, "dpo") },
	"Delete": func(ctx context.Context, s *thread.Session) error { return s.Delete(ctx) },
}

// removed is what is left of a removal's error but the secret, which these
// Storages cannot destroy.
func removed(err error) error {
	if errors.Is(err, thread.ErrKeyNotDestroyed) && !errors.Is(err, thread.ErrStillRunning) {
		return nil
	}
	return err
}

func eachRemoval(t *testing.T, test func(t *testing.T, st *thread.Storage, remove func(context.Context, *thread.Session) error)) {
	for name, remove := range removals {
		t.Run(name, func(t *testing.T) {
			eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
				test(t, open(), func(ctx context.Context, s *thread.Session) error { return removed(remove(ctx, s)) })
			})
		})
	}
}

// Once Erase or Delete returned, nothing of the session's content goes to
// telemetry or a tap: the work that has it, of the session or of a child
// of it, was ended. The lease is long, so no renewal ends it.
func TestRemovedSessionSaysNothingMore(t *testing.T) {
	type work struct {
		def  func(t *testing.T, e *ear, m *talker) *thread.Definition
		run  func(ctx context.Context, w *thread.Worker, s *thread.Session) error
		kids bool
	}
	agent := func(m core.Model, e *ear, opts ...core.Option) *core.Agent {
		return core.New(m, append([]core.Option{core.Name("bot"), core.LoggerProvider(e), core.Tap(func(_ context.Context, ev core.Event) { e.hear(ev) })}, opts...)...)
	}
	wake := func(ctx context.Context, w *thread.Worker, s *thread.Session) error {
		_, err := w.Wake(ctx, s.Key())
		return err
	}
	sum := func(m *talker) thread.CompactionConfig {
		return thread.CompactionConfig{KeepRecent: 1, SummaryModel: m}
	}
	var m0 atomic.Pointer[talker] // planned's model
	planned := func(t *testing.T, e *ear, m *talker) *thread.Definition {
		m0.Store(m)
		e.hear(secret)
		return mustDefineAs(t, "bot", agent(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), e), thread.Compaction(sum(m)))
	}
	twoTurns := func(ctx context.Context, w *thread.Worker, s *thread.Session) error {
		for range 2 {
			if _, err := s.Send(ctx, core.User(strings.Repeat("long ", 50))); err != nil {
				return err
			}
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				return err
			}
		}
		return nil
	}
	gone := func(err error) error {
		if errors.Is(err, thread.ErrErased) || errors.Is(err, thread.ErrNotFound) {
			return nil
		}
		return fmt.Errorf("the call: %v, want the session gone", err)
	}
	for name, tc := range map[string]work{
		"a model call": {run: wake, def: func(t *testing.T, e *ear, m *talker) *thread.Definition {
			return mustDefineAs(t, "bot", agent(m, e))
		}},
		"a tool": {run: wake, def: func(t *testing.T, e *ear, m *talker) *thread.Definition {
			return mustDefineAs(t, "bot", agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look"}), wefttest.Say("done")), e,
				core.Tool("look", "Look.", func(ctx context.Context, _ struct{}) (string, error) {
					e.hear(secret)
					m.said <- struct{}{}
					<-ctx.Done()
					return secret, nil
				}, core.NoApproval())))
		}},
		"an agent in a tool": {run: wake, def: func(t *testing.T, e *ear, m *talker) *thread.Definition {
			return mustDefineAs(t, "bot", agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "ask", Args: `{"prompt":"x"}`}), wefttest.Say("done")), e,
				core.Subagent("ask", "Ask.", agent(m, e), core.NoApproval())))
		}},
		"a child session": {kids: true, run: wake, def: func(t *testing.T, e *ear, m *talker) *thread.Definition {
			return mustDefineAs(t, "bot", agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "ask", Args: `{"prompt":"x"}`}), wefttest.Say("done")), e),
				thread.Subagent("ask", "Ask.", mustDefineAs(t, "kid", agent(m, e, core.Name("kid"))), thread.Async(), thread.ToolPolicy(core.NoApproval())))
		}},
		"a compaction": {def: planned, run: func(ctx context.Context, w *thread.Worker, s *thread.Session) error {
			if err := twoTurns(ctx, w, s); err != nil {
				return err
			}
			_, err := w.Compact(ctx, s.Key())
			return gone(err)
		}},
		"a compaction's preview": {def: planned, run: func(ctx context.Context, w *thread.Worker, s *thread.Session) error {
			if err := twoTurns(ctx, w, s); err != nil {
				return err
			}
			_, err := w.PreviewCompaction(ctx, s.Key())
			return gone(err)
		}},
		"a branch's summary": {def: planned, run: func(ctx context.Context, w *thread.Worker, s *thread.Session) error {
			if err := twoTurns(ctx, w, s); err != nil {
				return err
			}
			first := ""
			for e, err := range s.Entries(ctx) {
				if err != nil {
					return err
				}
				if e.Kind == "turn" && first == "" {
					first = e.ID
				}
			}
			return gone(s.Branch(ctx, first, thread.SummarizeAbandoned(func(ctx context.Context, _ []core.Message) (string, error) {
				res, err := core.New(m0.Load()).Generate(ctx, core.Prompt("x"))
				if err != nil {
					return "", err
				}
				return res.Text(), nil
			})))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			eachRemoval(t, func(t *testing.T, st *thread.Storage, remove func(context.Context, *thread.Session) error) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				e, m := new(ear), newTalker()
				def := tc.def(t, e, m)
				s, w := st.Session(thread.SessionKey{ID: "s"}), mustWorker(t, st, def)
				if _, err := s.Start(ctx, def); err != nil {
					t.Fatal(err)
				}
				mustSend(t, s, "hello")
				woke := make(chan error, 1)
				if tc.kids {
					wakeBy(t, w, s)
					for kid, err := range s.Children(ctx) {
						if err != nil {
							t.Fatal(err)
						}
						go func() { woke <- tc.run(ctx, w, st.Session(kid.Key)) }()
					}
				} else {
					go func() { woke <- tc.run(ctx, w, s) }()
				}
				select {
				case <-m.said:
				case <-ctx.Done():
					t.Fatal("the work never started")
				}
				start := time.Now()
				if err := remove(ctx, s); err != nil {
					t.Fatal(err)
				}
				e.over.Store(true)
				if d := time.Since(start); d > 8*time.Second {
					t.Errorf("it took %v", d)
				}
				select {
				case err := <-woke:
					if err != nil {
						t.Errorf("the work ended with %v, want nil: the session is gone", err)
					}
				case <-time.After(5 * time.Second):
					t.Error("the work still runs")
				}
				time.Sleep(20 * time.Millisecond)
				if e.before.Load() == 0 || e.after.Load() != 0 {
					t.Errorf("heard the content %d times before and %d times after the return", e.before.Load(), e.after.Load())
				}
			})
		})
	}
}

// Work that ignores its cancel does not hold Erase or Delete: they say it
// still runs, and a repeat returns nil once it has ended. A handler left
// behind at its Timeout counts, after its wake returned.
func TestRemovalReportsWorkThatDoesNotStop(t *testing.T) {
	for name, limit := range map[string]time.Duration{"a wake's tool": time.Minute, "a tool past its Timeout": time.Second, "a Subagent's rule": time.Minute} {
		t.Run(name, func(t *testing.T) {
			eachRemoval(t, func(t *testing.T, st *thread.Storage, remove func(context.Context, *thread.Session) error) {
				ctx := context.Background()
				runs, stop := make(chan struct{}), make(chan struct{})
				def := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look"}), wefttest.Say("done")),
					core.Tool("look", "Look.", func(context.Context, struct{}) (string, error) {
						close(runs)
						<-stop
						return "", nil
					}, core.Timeout(limit), core.NoApproval())))
				if name == "a Subagent's rule" {
					kid := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "a"}), wefttest.Say("ok")), core.Name("kid"),
						core.Tool("a", "A.", func(context.Context, struct{}) (string, error) { return "x", nil },
							core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
								close(runs)
								<-stop
								return core.AutoApprove()
							})))
					def = mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look", Args: `{"prompt":"x"}`}), wefttest.Say("done")), core.Subagent("look", "Ask.", kid, core.NoApproval())))
				}
				s, w := st.Session(thread.SessionKey{ID: "s"}), mustWorker(t, st, def)
				if _, err := s.Start(ctx, def); err != nil {
					t.Fatal(err)
				}
				mustSend(t, s, "hello")
				woke := make(chan error, 1)
				go func() { _, err := w.Wake(ctx, s.Key()); woke <- err }()
				select {
				case <-runs:
				case err := <-woke:
					t.Fatalf("the wake ended before the tool started: %v", err)
				}
				if limit == time.Second {
					if err := <-woke; err != nil {
						t.Fatal(err)
					}
				}
				short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
				defer cancel()
				if err := remove(short, s); !errors.Is(err, thread.ErrStillRunning) {
					t.Errorf("while the tool runs: %v, want ErrStillRunning", err)
				}
				close(stop)
				if err := remove(ctx, s); err != nil {
					t.Errorf("a repeat once it stopped: %v", err)
				}
				if limit != time.Second {
					if err := <-woke; err != nil {
						t.Errorf("the wake: %v", err)
					}
				}
			})
		})
	}
}

// A tool may erase or delete its own session: the call does not wait for
// itself, and it finishes before the tool is canceled. Work on another
// session goes on.
func TestToolRemovesItsOwnSession(t *testing.T) {
	eachRemoval(t, func(t *testing.T, st *thread.Storage, remove func(context.Context, *thread.Session) error) {
		ctx := context.Background()
		var got, ended error
		other := newTalker()
		def := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "forget"}), wefttest.Say("done")),
			core.Tool("forget", "Forget.", func(ctx context.Context, _ struct{}) (string, error) {
				got = remove(ctx, thread.SessionFromContext(ctx))
				ended = ctx.Err()
				return "", nil
			}, core.NoApproval())))
		talk := mustDefineAs(t, "talk", core.New(other))
		w := mustWorker(t, st, def, talk)
		s, o := st.Session(thread.SessionKey{ID: "s"}), st.Session(thread.SessionKey{ID: "o"})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		if _, err := o.Start(ctx, talk); err != nil {
			t.Fatal(err)
		}
		mustSend(t, s, "hello")
		turn := mustSend(t, o, "hello")
		woke := make(chan error, 1)
		go func() { _, err := w.Wake(ctx, o.Key()); woke <- err }()
		<-other.said
		if _, err := w.Wake(ctx, s.Key()); err != nil {
			t.Errorf("the wake: %v", err)
		}
		if got != nil || ended == nil {
			t.Errorf("the tool got %v, and its context then says %v, want nil and canceled", got, ended)
		}
		close(other.hush)
		if err := <-woke; err != nil {
			t.Fatal(err)
		}
		if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
			t.Errorf("the other session's turn: %v, %v", res.State, err)
		}
	})
}

// The secret of an erased session is destroyed first: work that does not
// stop may take all of ctx.
func TestEraseDestroysTheSecretBeforeItWaits(t *testing.T) {
	ctx := context.Background()
	var destroyed atomic.Int64
	st := thread.Memory(thread.ExternalWorkers(), thread.Keys(destroyer(func(ctx context.Context) error {
		if ctx.Err() == nil {
			destroyed.Add(1)
		}
		return ctx.Err()
	})))
	defer func() { _ = st.Close() }()
	m := newTalker()
	m.deaf = true
	def := mustDefineAs(t, "bot", core.New(m))
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	mustSend(t, s, "hello")
	w, woke := mustWorker(t, st, def), make(chan error, 1)
	go func() { _, err := w.Wake(ctx, s.Key()); woke <- err }()
	<-m.said
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := s.Erase(short, "dpo"); !errors.Is(err, thread.ErrStillRunning) || errors.Is(err, thread.ErrKeyNotDestroyed) || destroyed.Load() != 1 {
		t.Errorf("Erase: %v, %d secrets destroyed; want ErrStillRunning alone, 1", err, destroyed.Load())
	}
	close(m.hush)
	if err := <-woke; err != nil {
		t.Error(err)
	}
}

type destroyer func(context.Context) error

func (destroyer) Secret(context.Context, string) ([]byte, error) {
	return []byte(strings.Repeat("k", 32)), nil
}
func (d destroyer) Destroy(ctx context.Context, _ string) error { return d(ctx) }

// An OnApproval hook is work of its session: it may erase the session, and
// an Erase from elsewhere waits for it.
func TestEraseAndOnApproval(t *testing.T) {
	for _, inside := range []bool{true, false} {
		t.Run(fmt.Sprint("inside ", inside), func(t *testing.T) {
			ctx := context.Background()
			var st *thread.Storage
			in, out := make(chan struct{}), make(chan struct{})
			var got error
			var took time.Duration
			st = thread.Memory(thread.ExternalWorkers(), thread.OnApproval(func(ctx context.Context, a thread.ToolApproval) {
				if inside {
					began := time.Now()
					got = removed(st.Session(a.Session).Erase(ctx, "dpo"))
					took = time.Since(began)
					return
				}
				close(in)
				<-out
			}))
			defer func() { _ = st.Close() }()
			agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done"))
			def := mustDefineAs(t, "bot", agent)
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			mustSend(t, s, "hello")
			w, woke := mustWorker(t, st, def), make(chan error, 1)
			go func() { _, err := w.Wake(ctx, s.Key()); woke <- err }()
			if !inside {
				<-in
				short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
				defer cancel()
				if err := s.Erase(short, "dpo"); !errors.Is(err, thread.ErrStillRunning) {
					t.Errorf("Erase while the hook runs: %v, want ErrStillRunning", err)
				}
				close(out)
				got = removed(s.Erase(ctx, "dpo"))
			}
			if err := <-woke; err != nil {
				t.Error(err)
			}
			if got != nil || took > 8*time.Second {
				t.Errorf("Erase took %v: %v", took, got)
			}
		})
	}
}

// held is a LoggerProvider that holds the session records it is given until
// free is closed; it counts those with the secret it is given after over.
type held struct {
	embedded.LoggerProvider
	free  chan struct{}
	in    chan string // the body of each record it was given
	over  atomic.Bool
	after atomic.Int64
}

type heldLogger struct {
	embedded.Logger
	h *held
}

func newHeld() *held { return &held{free: make(chan struct{}), in: make(chan string, 1000)} }

func (h *held) Logger(string, ...log.LoggerOption) log.Logger          { return heldLogger{h: h} }
func (heldLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }
func (l heldLogger) Emit(_ context.Context, r log.Record) {
	if !strings.HasPrefix(r.EventName(), "weft.thread.") {
		return
	}
	body := r.Body().AsString()
	if l.h.over.Load() && strings.Contains(body, secret) {
		l.h.after.Add(1)
	}
	l.h.in <- body
	<-l.h.free
}

// A provider that takes no records holds what a wake queued for it, after
// the wake gave up on it too. Erase and Delete drop what of the session is
// queued and wait for the record the provider is being given: a provider
// that hangs is ErrStillRunning, for that session alone.
func TestRemovalDropsQueuedRecords(t *testing.T) {
	for _, gaveUp := range []string{"the wake's ctx ended", "a lease TTL passed"} {
		t.Run(gaveUp, func(t *testing.T) {
			for name, remove := range removals {
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					ctx := context.Background()
					opts := []thread.StorageOption{thread.ExternalWorkers()}
					if gaveUp == "a lease TTL passed" {
						opts = append(opts, thread.LeaseTTL(time.Second))
					}
					st := thread.Memory(opts...)
					defer func() { _ = st.Close() }()
					h := newHeld()
					kid := mustDefineAs(t, "kid", core.New(wefttest.Script(wefttest.Say("ok")), core.Name("kid")))
					ask := func(id string) wefttest.Call {
						return wefttest.Call{Name: "ask", ID: id, Args: `{"prompt":"` + secret + `"}`}
					}
					def := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(ask("c1"), ask("c2")), wefttest.ToolCalls(ask("c3"), ask("c4"))),
						core.LoggerProvider(h), core.Content(true)), thread.Subagent("ask", "Ask.", kid, thread.ToolPolicy(core.NoApproval())))
					w := mustWorker(t, st, def)
					wake := func(id string) *thread.Session {
						s := st.Session(thread.SessionKey{ID: id})
						if _, err := s.Start(ctx, def); err != nil {
							t.Fatal(err)
						}
						mustSend(t, s, "hello")
						wctx, cancel := context.WithCancel(ctx)
						defer cancel()
						if gaveUp != "a lease TTL passed" {
							time.AfterFunc(time.Second, cancel)
						}
						if _, err := w.Wake(wctx, s.Key()); err != nil {
							t.Fatal(err)
						}
						return s
					}
					first := wake("a")
					<-h.in // the provider holds a record of a, and more are queued behind it
					second := wake("b")
					if err := removed(remove(ctx, second)); err != nil {
						t.Errorf("b, all its records queued behind a's: %v", err)
					}
					short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
					defer cancel()
					if err := remove(short, first); !errors.Is(err, thread.ErrStillRunning) {
						t.Errorf("a, one of its records in the provider's hands: %v, want ErrStillRunning", err)
					}
					h.over.Store(true)
					close(h.free)
					if err := removed(remove(ctx, first)); err != nil {
						t.Errorf("a, once the provider goes on: %v", err)
					}
					time.Sleep(50 * time.Millisecond)
					if n := h.after.Load(); n != 0 {
						t.Errorf("%d records with the content after the removal", n)
					}
				})
			}
		})
	}
}

// A reader of Turn.Events that has not read all yet is given nothing more
// once the session, or the parent of the session, is erased or deleted.
func TestRemovalEndsReaders(t *testing.T) {
	for _, ofKid := range []bool{false, true} {
		t.Run(fmt.Sprint("a child's turn ", ofKid), func(t *testing.T) {
			eachRemoval(t, func(t *testing.T, st *thread.Storage, remove func(context.Context, *thread.Session) error) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
				defer cancel()
				m := newTalker()
				talk := mustDefineAs(t, "talk", core.New(m, core.Name("talk")))
				def := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "ask", Args: `{"prompt":"x"}`}), wefttest.Say("done"))), thread.Subagent("ask", "Ask.", talk, thread.Async(), thread.ToolPolicy(core.NoApproval())))
				w := mustWorker(t, st, def, talk)
				s := st.Session(thread.SessionKey{ID: "s"})
				start := def
				if !ofKid {
					start = talk
				}
				if _, err := s.Start(ctx, start); err != nil {
					t.Fatal(err)
				}
				turn := mustSend(t, s, "hello")
				of := s
				if ofKid {
					wakeBy(t, w, s)
					for kid, err := range s.Children(ctx) {
						if err != nil {
							t.Fatal(err)
						}
						of = st.Session(kid.Key)
					}
				}
				woke := make(chan error, 1)
				go func() { _, err := w.Wake(ctx, of.Key()); woke <- err }()
				<-m.said
				if ofKid {
					now, err := of.Status(ctx)
					if err != nil {
						t.Fatal(err)
					}
					turn = of.Turn(now.OpenTurn)
				}
				heard, after, over := 0, 0, false
				var last error
				for ev, err := range turn.Events(ctx) {
					if last = err; err != nil {
						break
					}
					if d, ok := ev.Event.(core.TextDelta); ok && strings.Contains(d.Text, secret) {
						if over {
							after++
						}
						switch heard++; heard {
						case 1:
							time.Sleep(50 * time.Millisecond) // the next read takes many at once
						case 5:
							if err := remove(ctx, s); err != nil {
								t.Error(err)
							}
							over = true
						}
					}
				}
				if !over || after != 0 {
					t.Errorf("removed %v, %d deltas after it", over, after)
				}
				if !errors.Is(last, thread.ErrErased) && !errors.Is(last, thread.ErrNotFound) {
					t.Errorf("the read ended with %v, want the session gone", last)
				}
				if err := <-woke; err != nil {
					t.Error(err)
				}
			})
		})
	}
}

// What a tool's goroutine starts after the wake has ended counts nowhere
// and breaks nothing.
func TestAgentRunAfterItsWake(t *testing.T) {
	st := thread.Memory(thread.ExternalWorkers())
	defer func() { _ = st.Close() }()
	goOn, ran := make(chan struct{}), make(chan error, 1)
	inner := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "a"}), wefttest.ToolCalls(wefttest.Call{Name: "a"}), wefttest.Say("ok")),
		core.Tool("a", "A.", func(context.Context, struct{}) (string, error) { return "x", nil }, core.NoApproval()))
	def := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "later"}), wefttest.Say("done")),
		core.Tool("later", "Later.", func(ctx context.Context, _ struct{}) (string, error) {
			go func() {
				<-goOn
				_, err := inner.Generate(context.WithoutCancel(ctx), core.Prompt("x"))
				ran <- err
			}()
			return "started", nil
		}, core.NoApproval())))
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(context.Background(), def); err != nil {
		t.Fatal(err)
	}
	mustSend(t, s, "hello")
	wakeBy(t, mustWorker(t, st, def), s)
	close(goOn)
	if err := <-ran; err != nil {
		t.Error(err)
	}
	if err := removed(s.Erase(context.Background(), "dpo")); err != nil {
		t.Error(err)
	}
}

// What a session's own tool erases or deletes is not in the records still
// queued for a slow provider either.
func TestToolRemovalDropsQueuedRecords(t *testing.T) {
	for name, remove := range removals {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			st := thread.Memory(thread.ExternalWorkers())
			defer func() { _ = st.Close() }()
			h := newHeld()
			kid := mustDefineAs(t, "kid", core.New(wefttest.Script(wefttest.Say("ok")), core.Name("kid")))
			ask := func(id string) wefttest.Call {
				return wefttest.Call{Name: "ask", ID: id, Args: `{"prompt":"` + secret + `"}`}
			}
			var got error
			def := mustDefineAs(t, "bot", core.New(wefttest.Script(wefttest.ToolCalls(ask("c1"), ask("c2"), ask("c3")), wefttest.ToolCalls(wefttest.Call{Name: "forget"})),
				core.LoggerProvider(h), core.Content(true),
				core.Tool("forget", "Forget.", func(ctx context.Context, _ struct{}) (string, error) {
					<-h.in // the provider holds a record, the others are queued
					got = removed(remove(ctx, thread.SessionFromContext(ctx)))
					h.over.Store(true)
					close(h.free)
					return "", nil
				}, core.NoApproval())), thread.Subagent("ask", "Ask.", kid, thread.Async(), thread.ToolPolicy(core.NoApproval())))
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			mustSend(t, s, "hello")
			wakeBy(t, mustWorker(t, st, def), s)
			if got != nil || !h.over.Load() || h.after.Load() != 0 {
				t.Errorf("the tool got %v; %d records with the content after it", got, h.after.Load())
			}
		})
	}
}

// Code of the caller that ends its goroutine (runtime.Goexit) ends the work
// it was called for: Erase does not wait for it for ever.
func TestEraseAfterGoexit(t *testing.T) {
	for _, where := range []string{"OnApproval", "a ToolSource"} {
		t.Run(where, func(t *testing.T) {
			ctx := context.Background()
			st := thread.Memory(thread.ExternalWorkers(), thread.OnApproval(func(context.Context, thread.ToolApproval) { runtime.Goexit() }))
			defer func() { _ = st.Close() }()
			agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done"))
			var armed atomic.Bool
			if where == "a ToolSource" {
				agent = core.New(wefttest.Script(wefttest.Say("ok")), core.ToolSource(func() []*core.ToolDef {
					if armed.Load() {
						runtime.Goexit()
					}
					return nil
				}))
			}
			def := mustDefineAs(t, "bot", agent)
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			mustSend(t, s, "hello")
			w, over, returned := mustWorker(t, st, def), make(chan struct{}), false
			armed.Store(true)
			go func() {
				defer close(over)
				_, _ = w.Wake(ctx, s.Key())
				returned = true
			}()
			<-over
			if returned {
				t.Fatal("the wake returned: nothing ended its goroutine")
			}
			if err := removed(s.Erase(ctx, "dpo")); err != nil {
				t.Errorf("Erase: %v", err)
			}
		})
	}
}
