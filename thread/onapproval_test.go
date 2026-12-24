package thread_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// approvalLog records what an OnApproval hook was told.
type approvalLog struct {
	mu  sync.Mutex
	got []thread.ToolApproval
}

func (l *approvalLog) add(_ context.Context, a thread.ToolApproval) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got = append(l.got, a)
}

// hook is the StorageOption setting l as the OnApproval hook.
func (l *approvalLog) hook() thread.StorageOption { return thread.OnApproval(l.add) }

// changes lists what l was told, each as "call state n" (n: approvers
// counted).
func (l *approvalLog) changes() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, a := range l.got {
		out = append(out, fmt.Sprintf("%s %s %d", a.Call.ID, a.State, len(a.Approved)))
	}
	return out
}

// all is what l was told.
func (l *approvalLog) all() []thread.ToolApproval {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.got)
}

// wantChanges fails the test unless l was told exactly want.
func wantChanges(t *testing.T, who string, l *approvalLog, want ...string) {
	t.Helper()
	if got := l.changes(); !slices.Equal(got, want) {
		t.Fatalf("%s told %q, want %q", who, got, want)
	}
}

// oneCallAgent is an agent named name whose model calls tool once (call
// "c1") and then answers "done".
func oneCallAgent(name string, tool *core.ToolDef) *core.Agent {
	return core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: tool.Name, ID: "c1", Args: `{"order_id":"7"}`}),
		wefttest.Say("done"),
	), core.Name(name), tool)
}

// OnApproval tells each change of an approval once, in record order,
// with the approval as it stood: opened, approved, denied, edited,
// resolved. An edit's revision that its editor's approval closed in the
// same wake waited for nobody and is not told. Both stores.
func TestOnApprovalTellsEachChange(t *testing.T) {
	answers := map[string]struct {
		give func(ctx context.Context, h *thread.ToolApprovalHandle) error
		want []string
	}{
		"approve": {func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Approve(ctx) },
			[]string{"c1 open 0", "c1 approved 1"}},
		"deny": {func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Deny(ctx, "no") },
			[]string{"c1 open 0", "c1 denied 0"}},
		"edit": {func(ctx context.Context, h *thread.ToolApprovalHandle) error {
			return h.Edit(ctx, []byte(`{"order_id":"9"}`))
		}, []string{"c1 open 0", "c1 edited 0"}}, // the revision one wake opened and approved is not told
		"resolve": {func(ctx context.Context, h *thread.ToolApprovalHandle) error { return h.Resolve(ctx, "done by hand") },
			[]string{"c1 open 0", "c1 resolved 0"}},
	}
	for name, c := range answers {
		t.Run(name, func(t *testing.T) {
			eachShared(t, func(t *testing.T, open func(opts ...thread.StorageOption) *thread.Storage) {
				ctx := context.Background()
				var told approvalLog
				st := open(told.hook())
				ran := &argLog{}
				s := mustCreate(t, ctx, st, oneCallAgent("on-approval", typedOrderTool(ran)))
				turn, pend := parkSend(t, ctx, s, "refund order 7")
				idle(t, ctx, s)
				wantChanges(t, "after the park", &told, "c1 open 0")
				if a := told.all()[0]; a.ID != pend[0].ID || a.Session != s.Key() || a.ExpiresAt.IsZero() || a.Turn != turn.ID() {
					t.Fatalf("told %+v, want the durable approval %+v", a, pend[0])
				}
				if err := c.give(ctx, st.ToolApproval(pend[0].ID)); err != nil {
					t.Fatal(err)
				}
				finish(t, turn)
				idle(t, ctx, s)
				wantChanges(t, "after the answer", &told, c.want...)
			})
		})
	}
}

// Under a quorum each counted approval is told (approved "1 of 2"),
// then the close; an expiry and a turn's cancel close an approval and
// are told as such.
func TestOnApprovalTellsCountedExpiredAndCanceled(t *testing.T) {
	ctx := context.Background()
	t.Run("counted", func(t *testing.T) {
		var told approvalLog
		alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
		bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
		st := thread.Memory(told.hook(), thread.ApproverKeys(mustRing(t, alice, bob)))
		ran := &argLog{}
		s := mustCreate(t, ctx, st, oneCallAgent("on-approval-q", typedOrderTool(ran, core.RequireApprovers(2))))
		turn, _ := parkSend(t, ctx, s, "refund order 7")
		// The park's wake tells the open after it releases the lease:
		// answer once it was told, or the answer's wake races it.
		idle(t, ctx, s)
		wantChanges(t, "after the park", &told, "c1 open 0")
		if _, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("c1"))); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		wantChanges(t, "after one approval", &told, "c1 open 0", "c1 open 1")
		if _, err := submitSigned(ctx, s, signFor(t, ctx, s, bob, approveCall("c1"))); err != nil {
			t.Fatal(err)
		}
		finish(t, turn)
		idle(t, ctx, s)
		wantChanges(t, "after the quorum", &told, "c1 open 0", "c1 open 1", "c1 approved 2")
		if got := told.all(); got[1].ID != got[0].ID || got[2].ID != got[0].ID || got[2].DecidedBy != "bob" {
			t.Fatalf("told %+v, want one approval decided by bob", got)
		}
	})
	t.Run("expired", func(t *testing.T) {
		var told approvalLog
		clock := newFakeClock()
		st := thread.Memory(told.hook(), thread.WithClock(clock))
		ran := &argLog{}
		s := mustCreateManual(t, ctx, st, oneCallAgent("on-approval-x", typedOrderTool(ran)), thread.ApprovalExpiry(time.Minute))
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		clock.Advance(2 * time.Minute)
		wakeOK(t, s)
		finish(t, turn)
		wantChanges(t, "after the expiry", &told, "c1 open 0", "c1 expired 0")
	})
	t.Run("canceled", func(t *testing.T) {
		var told approvalLog
		st := thread.Memory(told.hook())
		ran := &argLog{}
		s := mustCreateManual(t, ctx, st, oneCallAgent("on-approval-c", typedOrderTool(ran)))
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s) // parks: told
		if err := turn.Cancel(ctx); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		_, _ = wait(t, turn)
		wantChanges(t, "after the cancel", &told, "c1 open 0", "c1 canceled 0")
	})
}

// A hook that panics is contained and logged once per panic; every
// other change is still told and the session goes on.
func TestOnApprovalPanicIsContained(t *testing.T) {
	ctx := context.Background()
	var logs bytes.Buffer
	var told approvalLog
	st := thread.Memory(thread.OnApproval(func(ctx context.Context, a thread.ToolApproval) {
		told.add(ctx, a)
		if a.State == thread.ToolApprovalOpen {
			panic("push pipeline hiccup")
		}
	}))
	ran := &argLog{}
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"7"}`}),
		wefttest.Say("done"),
	), core.Name("on-approval-p"), typedOrderTool(ran), core.Logger(slog.New(slog.NewTextHandler(&logs, nil))))
	s := mustCreate(t, ctx, st, agent)
	turn, pend := parkSend(t, ctx, s, "refund order 7")
	eventually(t, func() bool { return len(told.all()) == 1 }) // the park was told before the answer
	if err := st.ToolApproval(pend[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	finish(t, turn)
	idle(t, ctx, s)
	wantChanges(t, "a panicking hook", &told, "c1 open 0", "c1 approved 1")
	if n := strings.Count(logs.String(), "hook panicked"); n != 1 || !strings.Contains(logs.String(), "hook=OnApproval") {
		t.Fatalf("logged %d hook panics, want 1 naming OnApproval: %s", n, logs.String())
	}
}

// procWith is a new live process on the world's storage, its Storage
// built with opts too.
func (w *world) procWith(opts ...thread.StorageOption) *proc {
	p := &proc{Store: thread.JournalOf(w.st)}
	p.st = over(w.t, p, append(w.settings(), opts...)...)
	return p
}

// The delivery guarantee, cell by cell. A process that dies after the
// change is durable and before its hook ran never tells it, and the
// process that recovers the session does not tell it either: an open, a
// counted approval and a close are each told at most once across a
// crash. The recovering process tells the changes it writes itself.
func TestOnApprovalAtMostOnceAcrossACrash(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	cases := map[string]struct {
		quorum int
		// crashAt says which append the first process dies after.
		crashAt func(b journal.Batch) bool
		// answer1 answers in the first process before the crash (nil: none).
		answer1 func(t *testing.T, ctx context.Context, s *thread.Session)
		// answer2 answers in the second process.
		answer2          func(t *testing.T, ctx context.Context, s *thread.Session)
		want1, wantAfter []string
	}{
		"open": {
			crashAt: func(b journal.Batch) bool { return hasRecord(b, journal.KindWait, "") },
			answer2: func(t *testing.T, ctx context.Context, s *thread.Session) {
				mustDecide(t, ctx, s, approveCall("c1"))
			},
			want1:     nil,
			wantAfter: []string{"c1 approved 1"},
		},
		"counted": {
			quorum:  2,
			crashAt: func(b journal.Batch) bool { return hasRecord(b, journal.KindDecision, "") },
			answer1: func(t *testing.T, ctx context.Context, s *thread.Session) {
				if _, err := submitSigned(ctx, s, signFor(t, ctx, s, alice, approveCall("c1"))); err != nil {
					t.Fatal(err)
				}
			},
			answer2: func(t *testing.T, ctx context.Context, s *thread.Session) {
				mustDecideSigned(t, ctx, s, signFor(t, ctx, s, bob, approveCall("c1")))
			},
			want1:     []string{"c1 open 0"},
			wantAfter: []string{"c1 approved 2"},
		},
		"close": {
			crashAt: func(b journal.Batch) bool { return hasRecord(b, journal.KindDecision, "") },
			answer1: func(t *testing.T, ctx context.Context, s *thread.Session) {
				if _, err := decideAll(ctx, s, approveCall("c1")); err != nil {
					t.Fatal(err)
				}
			},
			want1:     []string{"c1 open 0"},
			wantAfter: nil,
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				ctx := context.Background()
				ring := thread.ApproverKeys(mustRing(t, alice, bob))
				var told1, told2 approvalLog
				p := w.procWith(told1.hook(), ring)
				ran := &argLog{}
				tool := typedOrderTool(ran)
				if c.quorum > 1 {
					tool = typedOrderTool(ran, core.RequireApprovers(c.quorum))
				}
				agent := func() *core.Agent { return oneCallAgent("crash-hook", tool) }
				s := w.create(p, agent())
				armed := c.answer1 == nil
				p.kill = func(b journal.Batch) killAt {
					if armed && c.crashAt(b) {
						return crashAfter
					}
					return live
				}
				if _, err := s.Send(ctx, core.User("refund order 7")); err != nil {
					t.Fatal(err)
				}
				if c.answer1 != nil {
					wakeOK(t, s)
					wantChanges(t, "the first process before the crash", &told1, "c1 open 0")
					armed = true
					c.answer1(t, ctx, s)
				}
				crashWake(t, s, p)
				wantChanges(t, "the crashed process", &told1, c.want1...)

				w.lapse()
				p2 := w.procWith(told2.hook(), ring)
				// The recovering process's model has the rest of the script:
				// the answer after the call.
				s2 := w.openIn(p2, core.New(wefttest.Script(wefttest.Say("done")), core.Name("crash-hook"), tool))
				wakeOK(t, s2)
				wantChanges(t, "the recovering process", &told2)
				if c.answer2 != nil {
					c.answer2(t, ctx, s2)
					wakeOK(t, s2)
				}
				wakeOK(t, s2)
				wantChanges(t, "the recovering process", &told2, c.wantAfter...)
			})
		})
	}
}

// Several Workers on one store: each change is told once, by the
// process whose Worker wrote it. A process that only answered is told
// nothing.
func TestOnApprovalOncePerChangeAcrossWorkers(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(opts ...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		var toldA, toldB, toldFront approvalLog
		a, b := open(toldA.hook()), open(toldB.hook())
		front := open(toldFront.hook(), thread.ExternalWorkers())
		ran := &argLog{}
		agent := func() *core.Agent { return oneCallAgent("fleet", typedOrderTool(ran)) }
		s := mustCreateManual(t, ctx, a, agent())
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s) // A's Worker parks the call
		pend := mustPending(t, s)
		if err := front.ToolApproval(pend[0].ID).Approve(ctx); err != nil {
			t.Fatal(err)
		}
		// B's model has the rest of the script: the answer after the call.
		sb := mustOpenManual(t, ctx, b, s.Key().ID, core.New(wefttest.Script(wefttest.Say("done")), core.Name("fleet"), typedOrderTool(ran)))
		wakeOK(t, sb) // B's Worker applies the answer and finishes the turn
		finish(t, turn)
		wantChanges(t, "A", &toldA, "c1 open 0")
		wantChanges(t, "B", &toldB, "c1 approved 1")
		wantChanges(t, "the front end", &toldFront)
	})
}

// An approval one wake both opened and closed waited for nobody, and
// OnApproval does not tell it (ApprovalAudit still holds it): a call the
// approval rule decided, a call a session grant allowed, a call whose
// turn was canceled before the wake that parked it ended.
func TestOnApprovalSkipsAnApprovalOneWakeOpenedAndClosed(t *testing.T) {
	ctx := context.Background()
	t.Run("rule", func(t *testing.T) {
		var told approvalLog
		ran := &argLog{}
		refund := core.Tool("refund", "Refund an order.", func(_ context.Context, in refundInput) (string, error) {
			ran.add([]byte(in.OrderID))
			return "refunded " + in.OrderID, nil
		}, core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() }))
		s := mustCreate(t, ctx, thread.Memory(told.hook()), oneCallAgent("skip-rule", refund))
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		finish(t, turn)
		idle(t, ctx, s)
		wantChanges(t, "a rule-decided call", &told)
		if len(ran.snapshot()) != 1 {
			t.Fatalf("the tool ran %v, want once", ran.snapshot())
		}
	})
	t.Run("grant", func(t *testing.T) {
		var told approvalLog
		ran := &argLog{}
		s := mustCreate(t, ctx, thread.Memory(told.hook()), oneCallAgent("skip-grant", typedOrderTool(ran, core.AllowAlways())))
		if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund"}); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		finish(t, turn)
		idle(t, ctx, s)
		wantChanges(t, "a granted call", &told)
	})
	t.Run("cancel", func(t *testing.T) {
		var told approvalLog
		ran := &argLog{}
		s := mustCreateManual(t, ctx, thread.Memory(told.hook()), oneCallAgent("skip-cancel", typedOrderTool(ran)))
		turn, err := s.Send(ctx, core.User("refund order 7"))
		if err != nil {
			t.Fatal(err)
		}
		if err := turn.Cancel(ctx); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		_, _ = wait(t, turn)
		wantChanges(t, "a turn canceled before its park was told", &told)
	})
}
