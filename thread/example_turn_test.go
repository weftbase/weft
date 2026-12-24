package thread_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// slowTool is a tool that waits for release, reporting its start on
// started: the examples' running turn.
func slowTool() (tool *core.ToolDef, started, release chan struct{}) {
	started, release = make(chan struct{}, 1), make(chan struct{})
	tool = core.Tool("research", "researches", func(ctx context.Context, _ struct{}) (string, error) {
		started <- struct{}{}
		<-release
		return "notes", nil
	}, core.Idempotent(), core.NoApproval())
	return tool, started, release
}

// untilOffered waits until the session's storage holds an unread row:
// the busy Send is durable.
func untilOffered(s *thread.Session) {
	for {
		rows, _ := thread.JournalOf(thread.StorageOf(s)).Inbox(context.Background(), thread.SessionKey{ID: s.Key().ID}, 0)
		if len(rows) > 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// BusyInterrupt cancels the running turn and runs the new message next.
// The running tool finishes and is recorded, and the interrupted turn
// stays in the transcript, so the model sees what was cut off.
func ExampleBusyInterrupt() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("On it: the summary.")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()

	first, _ := s.Send(ctx, core.User("research the outage"))
	<-started
	next, _ := s.Send(ctx, core.User("just summarize what you have"), thread.BusyInterrupt)
	untilOffered(s)
	close(release)

	_, err := first.Wait(ctx)
	fmt.Println("first:", errors.Is(err, thread.ErrCanceled))
	res, _ := next.Wait(ctx)
	fmt.Println("next:", res.Run.Text())
	fmt.Println("results kept:", toolResults(s))
	// Output:
	// first: true
	// next: On it: the summary.
	// results kept: [notes]
}

// BusyRollback is BusyInterrupt that also returns the leaf to where it
// was before the interrupted turn: the new message runs as though the
// interrupted one had never been sent. Nothing is deleted.
func ExampleBusyRollback() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("Hello!")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()

	first, _ := s.Send(ctx, core.User("research everything"))
	<-started
	next, _ := s.Send(ctx, core.User("hi"), thread.BusyRollback)
	untilOffered(s)
	close(release)
	_, _ = first.Wait(ctx)
	_, _ = next.Wait(ctx)
	fmt.Println(contextTexts(s))
	// Output:
	// [hi Hello!]
}

// BusySteer delivers a message into the turn that is running: the model
// sees it after the current step's tool results, in the same turn. The
// Send's own turn ends TurnSteered.
func ExampleBusySteer() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("Metric it is.")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()

	turn, _ := s.Send(ctx, core.User("convert the figures"))
	<-started
	steer, _ := s.Send(ctx, core.User("use metric units"), thread.BusySteer)
	untilOffered(s)
	close(release)
	res, _ := turn.Wait(ctx)
	delivered, _ := steer.Wait(ctx)
	fmt.Println(res.Run.Text(), delivered.State)
	// Output:
	// Metric it is. steered
}

// Wait returns once the turn is at rest: here awaiting approval, its
// open approvals listed. After an answer, Wait on the same turn waits for the wake that applies it and
// returns the turn's answer.
func ExampleTurn_Wait() {
	ctx := context.Background()
	refund := core.Tool("refund", "refunds", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("Done.")), refund, core.Name("assistant"))
	st := thread.Memory()
	s, stop := served(st, agent)
	defer stop()

	turn, _ := s.Send(ctx, core.User("refund order 7"))
	res, _ := turn.Wait(ctx)
	fmt.Println(res.State, len(res.ToolApprovals))
	if err := st.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx); err != nil {
		fmt.Println(err)
		return
	}
	res, _ = turn.Wait(ctx)
	fmt.Println(res.State, res.Run.Text())
	// Output:
	// awaiting_approval 1
	// answered Done.
}

// Events yields a turn's events from its records, in any process that
// holds the Storage, and the model's text as it streams in the process
// whose Worker runs the turn: a front end streams them as server-sent
// events, a Seq above 0 as each event's id, and a client that reconnects
// resumes after the last id it saw (its Last-Event-ID).
func ExampleTurn_Events() {
	ctx := context.Background()
	s, stop := served(thread.Memory(), core.New(wefttest.Script(wefttest.Say("Hello there.")), core.Name("assistant")))
	defer stop()
	sent, _ := s.Send(ctx, core.User("hi"))

	turn := s.Turn(sent.ID()) // a handle from the id alone, as a request handler makes it
	var last uint64           // strconv.ParseUint(r.Header.Get("Last-Event-ID"), 10, 64)
	for ev, err := range turn.Events(ctx, thread.After(last)) {
		if err != nil {
			fmt.Println(err) // the client reconnects with the last id it saw
			return
		}
		switch e := ev.Event.(type) {
		case core.TextDelta: // as the model streams it (Seq 0), or the step's whole text
			fmt.Println("delta:", e.Text)
		case core.ToolFinish:
			fmt.Println("tool:", e.Name)
		}
		if ev.Seq > 0 { // a live event is never replayed: it is no place to resume
			last = ev.Seq
		}
	}
	fmt.Println("ended:", last > 0)
	// Output:
	// delta: Hello there.
	// ended: true
}

// Queue lists what the session has accepted and not yet started; both
// are durable from the moment Send returns. Cancelling each queued turn
// drops it before it reaches a model.
func ExampleSession_Queue() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("done")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()

	first, _ := s.Send(ctx, core.User("research"))
	<-started
	_, _ = s.Send(ctx, core.User("then email the team"))
	_, _ = s.Send(ctx, core.User("then file the report"))
	queued, err := s.Queue(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, q := range queued {
		fmt.Println("queued:", q.Message.Text())
		_ = s.Turn(q.Turn).Cancel(ctx)
	}
	close(release)
	_, _ = first.Wait(ctx)
	for _, q := range queued {
		_, err := s.Turn(q.Turn).Wait(ctx)
		fmt.Println(errors.Is(err, thread.ErrDropped))
	}
	// Output:
	// queued: then email the team
	// queued: then file the report
	// true
	// true
}

// Wait's ctx bounds the wait, not the turn: when it ends first the
// caller gets its error back, saying where the turn stands, and the turn
// keeps running.
func ExampleTurn_Wait_context() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("finished")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()

	turn, _ := s.Send(ctx, core.User("go"))
	<-started
	short, cancel := context.WithCancel(ctx)
	cancel()
	_, err := turn.Wait(short)
	fmt.Println(errors.Is(err, context.Canceled))
	close(release)
	res, _ := turn.Wait(ctx)
	fmt.Println(res.Run.Text())
	// Output:
	// true
	// finished
}

// Cancel ends the turn durably, from any process: a running tool
// finishes and is recorded, then the turn ends canceled. Cancelling
// again, or a turn that has ended, changes nothing.
func ExampleTurn_Cancel() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("never")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()

	turn, _ := s.Send(ctx, core.User("research everything"))
	<-started
	fmt.Println(turn.Cancel(ctx), turn.Cancel(ctx))
	close(release)
	res, err := turn.Wait(ctx)
	fmt.Println(res.State, errors.Is(err, thread.ErrCanceled))
	fmt.Println("results kept:", toolResults(s))
	// Output:
	// <nil> <nil>
	// canceled true
	// results kept: [notes]
}

// A turn is a reference by id: any process that holds the storage can
// read its state, wait for it, steer it or cancel it, with nothing
// cached and nothing to repeat. Send's ctx bounds the write only.
func ExampleSession_Turn() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script(wefttest.Say("Refund issued."))))
	worker, _ := thread.NewWorker(st, assistant)
	session := st.Session(thread.SessionKey{ID: "s1"})
	_, _ = session.Start(ctx, assistant)

	turn, err := session.Send(ctx, core.User("hi"), thread.IdempotencyKey("r1")) // ctx bounds the write only
	if err != nil {
		fmt.Println(err)
		return
	}
	_, _ = worker.Wake(ctx, session.Key())
	res, err := turn.Wait(ctx) // ctx bounds the wait, never the turn
	_ = err

	// any process, after a restart: nothing to repeat, no read before a write
	again := st.Session(thread.SessionKey{ID: "s1"}).Turn(turn.ID())
	state, err := again.State(ctx)
	fmt.Println(res.Run.Text(), state, err)
	// Output:
	// Refund issued. answered <nil>
}

// A client that retries a Send after a lost reply passes the same
// key: the retry, from any process, returns a handle on the
// original turn, and the model is asked once. The same key with another
// message is a conflict.
func ExampleIdempotencyKey() {
	ctx := context.Background()
	model := wefttest.Script(wefttest.Say("Refund issued."))
	s, stop := served(thread.Memory(), core.New(model, core.Name("assistant")))
	defer stop()

	first, _ := s.Send(ctx, core.User("refund order 7"), thread.IdempotencyKey("01J9ZQ4V0M8Y4C6X3W2T1R0P9N"))
	retry, _ := s.Send(ctx, core.User("refund order 7"), thread.IdempotencyKey("01J9ZQ4V0M8Y4C6X3W2T1R0P9N"))
	res, _ := retry.Wait(ctx)
	fmt.Println("same turn:", first.ID() == retry.ID())
	fmt.Println(res.Run.Text())
	fmt.Println("model calls:", len(model.Requests()))

	_, err := s.Send(ctx, core.User("refund order 8"), thread.IdempotencyKey("01J9ZQ4V0M8Y4C6X3W2T1R0P9N"))
	fmt.Println("conflict:", errors.Is(err, thread.ErrConflict))
	fmt.Println(strings.TrimPrefix(err.Error(), `thread: send of "`+s.Key().String()+`": `))
	// Output:
	// same turn: true
	// Refund issued.
	// model calls: 1
	// conflict: true
	// the IdempotencyKey was used before for a send with other content
}
