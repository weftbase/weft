package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// callCounter is a store that counts every call a write could make: its
// reads (Stat, Read, Inbox, List) and its writes (Create, Offer, Append,
// Claim, Release, Erase, Delete).
type callCounter struct {
	journal.Store
	reads, writes atomic.Int64
}

func (c *callCounter) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.reads.Add(1)
	return c.Store.Stat(ctx, k)
}

func (c *callCounter) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.reads.Add(1)
	return c.Store.Read(ctx, k, after, limit)
}

func (c *callCounter) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.reads.Add(1)
	return c.Store.Inbox(ctx, k, limit)
}

func (c *callCounter) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	c.reads.Add(1)
	return c.Store.List(ctx, q)
}

func (c *callCounter) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	c.writes.Add(1)
	return c.Store.Create(ctx, h)
}

func (c *callCounter) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	c.writes.Add(1)
	return c.Store.Offer(ctx, k, m)
}

func (c *callCounter) Append(ctx context.Context, k journal.SessionKey, cond journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	c.writes.Add(1)
	return c.Store.Append(ctx, k, cond, b)
}

func (c *callCounter) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	c.writes.Add(1)
	return c.Store.Claim(ctx, k, holder, ttl, r)
}

func (c *callCounter) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	c.writes.Add(1)
	return c.Store.Release(ctx, k, token, wake)
}

func (c *callCounter) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	c.writes.Add(1)
	return c.Store.Erase(ctx, k, r)
}

func (c *callCounter) Delete(ctx context.Context, k journal.SessionKey) error {
	c.writes.Add(1)
	return c.Store.Delete(ctx, k)
}

// calls is how many reads and writes c has seen.
func (c *callCounter) calls() (reads, writes int64) { return c.reads.Load(), c.writes.Load() }

// noWorkerFix is the fix every ErrNoWorker error names.
const noWorkerFix = "build a Worker on this Storage or pass ExternalWorkers()"

// noWorkerDef is a definition whose agent answers "hello".
func noWorkerDef(t *testing.T) *thread.Definition {
	t.Helper()
	return mustDefineAs(t, "front", core.New(wefttest.Script(wefttest.Say("hello")), core.Name("front")))
}

// A Send through a Storage no Worker was built on, and not built with
// ExternalWorkers, has nobody to run its turn: it fails with ErrNoWorker,
// names the fix, and calls the store not at all, so it writes nothing
// and reads nothing a successful Send would not.
func TestSendWithNoWorkerFailsWithErrNoWorker(t *testing.T) {
	ctx := context.Background()
	js := &callCounter{Store: memstore.New(time.Now)}
	st, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(thread.SessionKey{ID: "lonely"})
	if _, err := s.Start(ctx, noWorkerDef(t)); err != nil {
		t.Fatalf("Start without a Worker: %v (Start runs nothing, so it needs none)", err)
	}
	r0, w0 := js.calls()
	_, err = s.Send(ctx, core.User("hi"))
	if !errors.Is(err, thread.ErrNoWorker) {
		t.Fatalf("Send with no Worker = %v; want ErrNoWorker", err)
	}
	if !strings.Contains(err.Error(), noWorkerFix) || !strings.HasPrefix(err.Error(), `thread: send of "lonely": `) {
		t.Errorf("error %q: want the send prefix and the fix %q", err, noWorkerFix)
	}
	r1, w1 := js.calls()
	if r1 != r0 || w1 != w0 {
		t.Fatalf("the refused Send made %d read(s) and %d write(s); want none", r1-r0, w1-w0)
	}

	// The same Send through a Storage that says its workers live
	// elsewhere is queued; the refusal read nothing that Send did not.
	ext, err := thread.NewStorage(js, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	turn, err := ext.Session(s.Key()).Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatalf("Send under ExternalWorkers: %v", err)
	}
	r2, w2 := js.calls()
	if w2 == w1 {
		t.Fatal("the Send under ExternalWorkers wrote nothing")
	}
	if extra := (r1 - r0) - (r2 - r1); extra > 0 {
		t.Fatalf("the refused Send read %d more time(s) than a Send that succeeds", extra)
	}
	if state, err := turn.State(ctx); err != nil || state != thread.TurnQueued {
		t.Fatalf("the turn under ExternalWorkers = %v, %v; want queued", state, err)
	}
}

// Every write a wake applies needs a Worker: each fails with ErrNoWorker
// on a Storage without one, before any store call. Start, the reads and
// the Storage's whole-session writes need none.
func TestEveryWriteNeedsAWorker(t *testing.T) {
	ctx := context.Background()
	js := &callCounter{Store: memstore.New(time.Now)}
	ext, err := thread.NewStorage(js, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	k := thread.SessionKey{ID: "writes"}
	if _, err := ext.Session(k).Start(ctx, noWorkerDef(t)); err != nil {
		t.Fatal(err)
	}
	queued, err := ext.Session(k).Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	st, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(k)
	turn := s.Turn(queued.ID())
	approvalID := engine.ApprovalRef{Session: k, Step: "mabcdefghijklmnopqrstuvwxyz.call-1", WaitID: "wabcdefghijklmnopqrstuvwxyz",
		Commitment: "m1:00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"}.ID()
	unknownID := engine.UnknownRef{Session: k, Step: "mabcdefghijklmnopqrstuvwxyz.call-1", Attempt: 1}.ID()
	writes := map[string]func() error{
		"Done":          func() error { return st.UnknownCall(unknownID).Done(ctx, "it is there") },
		"NotDone":       func() error { return st.UnknownCall(unknownID).NotDone(ctx, "nothing there") },
		"Send":          func() error { _, err := s.Send(ctx, core.User("again")); return err },
		"Steer":         func() error { return turn.Steer(ctx, core.User("more")) },
		"Cancel":        func() error { return turn.Cancel(ctx) },
		"Approve":       func() error { return st.ToolApproval(approvalID).Approve(ctx) },
		"ApproveAlways": func() error { return st.ToolApproval(approvalID).ApproveAlways(ctx) },
		"Deny":          func() error { return st.ToolApproval(approvalID).Deny(ctx, "no") },
		"Edit":          func() error { return st.ToolApproval(approvalID).Edit(ctx, json.RawMessage(`{}`)) },
		"Resolve":       func() error { return st.ToolApproval(approvalID).Resolve(ctx, "done") },
		"ResolveError":  func() error { return st.ToolApproval(approvalID).ResolveError(ctx, "failed") },
		"Submit": func() error {
			return st.ToolApproval(approvalID).Submit(ctx, thread.SignedDecision{ApprovalID: approvalID, Outcome: core.OutcomeApprove, KeyID: "k1", Sig: "00"})
		},
		"Grant":      func() error { return grantKeyed(ctx, s, thread.Grant{Tool: "refund"}) },
		"Revoke":     func() error { return s.Revoke(ctx, "grant-1") },
		"Label":      func() error { return s.Label(ctx, "rec-1", "mark") },
		"Pin":        func() error { return s.Pin(ctx, "rec-1") },
		"Branch":     func() error { return s.Branch(ctx, "rec-1") },
		"SetInfo":    func() error { return s.SetInfo(ctx, thread.Title("title")) },
		"AddRecord":  func() error { return s.AddRecord(ctx, "app/note", json.RawMessage(`{}`)) },
		"AddMessage": func() error { return s.AddMessage(ctx, "app/msg", core.User("note")) },
		"ApplyCompaction": func() error {
			return s.ApplyCompaction(ctx, thread.CompactionPlan{})
		},
		"Uncompact": func() error { return s.Uncompact(ctx) },
	}
	for name, write := range writes {
		r0, w0 := js.calls()
		err := write()
		if !errors.Is(err, thread.ErrNoWorker) || !strings.Contains(err.Error(), noWorkerFix) {
			t.Errorf("%s with no Worker = %v; want ErrNoWorker naming the fix", name, err)
		} else if !strings.HasPrefix(err.Error(), "thread: ") || !strings.Contains(err.Error(), ` of "writes": `) && !strings.Contains(err.Error(), ` of approval "`+approvalID+`": `) && !strings.Contains(err.Error(), ` of unknown call "`+unknownID+`": `) {
			t.Errorf("%s with no Worker = %q; want it under the verb's prefix, naming the session", name, err)
		}
		if r1, w1 := js.calls(); r1 != r0 || w1 != w0 {
			t.Errorf("%s with no Worker made %d read(s) and %d write(s); want none", name, r1-r0, w1-w0)
		}
	}

	// Reads and the Storage's own whole-session writes run nothing.
	if _, err := s.Status(ctx); err != nil {
		t.Errorf("Status with no Worker: %v", err)
	}
	if _, err := turn.State(ctx); err != nil {
		t.Errorf("Turn.State with no Worker: %v", err)
	}
	if _, err := s.Messages(ctx); err != nil {
		t.Errorf("Messages with no Worker: %v", err)
	}
	if err := s.Delete(ctx); err != nil {
		t.Errorf("Delete with no Worker: %v", err)
	}
}

// A Worker built on the Storage is all a write needs: NewWorker
// registers it, before any Run or Wake, so a process that only calls
// Wake (a queue consumer, a function invocation) sends without
// ExternalWorkers. A Worker on another Storage over the same store does
// not count: each Storage stands for one process.
func TestWorkerRegistersWithItsStorage(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	def := noWorkerDef(t)
	a, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	b, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(a, def)
	if err != nil {
		t.Fatal(err)
	}
	k := thread.SessionKey{ID: "registered"}
	if _, err := a.Session(k).Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := a.Session(k).Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatalf("Send on the Worker's Storage: %v", err)
	}
	if _, err := b.Session(k).Send(ctx, core.User("hi")); !errors.Is(err, thread.ErrNoWorker) {
		t.Fatalf("Send on another Storage over the same store = %v; want ErrNoWorker", err)
	}
	if _, err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	if res, err := turn.Wait(ctx); err != nil || res.Run.Text() != "hello" {
		t.Fatalf("Wait = %v, %v", res.Run.Text(), err)
	}

	// A Run that has returned leaves the Worker built: Wake and Run may
	// still serve the Storage, so writes go on.
	runCtx, stop := context.WithCancel(ctx)
	stop()
	if err := w.Run(runCtx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Session(k).Send(ctx, core.User("after Run")); err != nil {
		t.Fatalf("Send after the Worker's Run returned: %v", err)
	}
}

// ErrNoWorker reads as itself and names the fix.
func TestErrNoWorkerText(t *testing.T) {
	if got := thread.ErrNoWorker.Error(); !strings.Contains(got, noWorkerFix) || !strings.HasPrefix(got, "thread: ") {
		t.Fatalf("ErrNoWorker = %q", got)
	}
}

// A front end that builds no Worker, and worker processes that Run:
// the front end's Storage says the workers run elsewhere, so Send
// queues the turn and returns, and a Worker's Run in another process
// finds it by its Due sweep. A reader in the front end gets each step's
// text whole, from its record (a Seq above 0): token deltas and
// reasoning stream only in the process whose Worker runs the turn.
func ExampleExternalWorkers() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	js := memstore.New(time.Now) // in production: one database every process opens
	support, err := thread.Define("support", core.New(wefttest.Script(wefttest.Say("On its way.")), core.Name("support")))
	if err != nil {
		fmt.Println(err)
		return
	}

	// The front end: starts, sends, reads. No Worker here.
	front, err := thread.NewStorage(js, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		fmt.Println(err)
		return
	}
	session := front.Session(thread.SessionKey{ID: "order-7"})
	if _, err := session.Start(ctx, support); err != nil {
		fmt.Println(err)
		return
	}
	turn, err := session.Send(ctx, core.User("Where is my parcel?"))
	if err != nil {
		fmt.Println(err)
		return
	}
	state, _ := turn.State(ctx)
	fmt.Println("front end:", state)

	// A worker process: its own Storage over the same store, and a
	// Worker that runs every session it serves.
	back, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		fmt.Println(err)
		return
	}
	worker, err := thread.NewWorker(back, support)
	if err != nil {
		fmt.Println(err)
		return
	}
	ran := make(chan error, 1)
	go func() { ran <- worker.Run(ctx) }()

	for ev, err := range turn.Events(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if d, ok := ev.Event.(core.TextDelta); ok {
			fmt.Println("front end reads:", d.Text, ev.Seq > 0)
		}
	}
	stop()
	fmt.Println("run:", <-ran)

	// Without ExternalWorkers and without a Worker, nobody would run it.
	lonely, _ := thread.NewStorage(js, thread.InsecureDerivedKeys())
	_, err = lonely.Session(session.Key()).Send(context.Background(), core.User("Hello?"))
	fmt.Println(errors.Is(err, thread.ErrNoWorker))
	// Output:
	// front end: queued
	// front end reads: On its way. true
	// run: <nil>
	// true
}
