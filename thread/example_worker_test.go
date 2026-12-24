package thread_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// One process: the definitions, a Worker running every session of the
// Storage in the background, and a request path that only starts,
// sends and waits. The support definition requires signed decisions,
// which the Storage's approver keys verify; its sessions keep the rule
// in their header from Start.
func ExampleWorker_Run() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	ring, err := thread.NewKeyring(thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte example secret")})
	if err != nil {
		fmt.Println(err)
		return
	}
	researcherAgent := core.New(wefttest.Script(wefttest.Say("It shipped on Monday.")), core.Name("researcher"))
	supportAgent := core.New(wefttest.Script(wefttest.Say("Your order shipped on Monday.")), core.Name("support"))
	researcher, err := thread.Define("researcher", researcherAgent)
	if err != nil {
		fmt.Println(err)
		return
	}
	support, err := thread.Define("support", supportAgent, thread.RequireSignedDecisions())
	if err != nil {
		fmt.Println(err)
		return
	}
	store := thread.Memory(thread.ApproverKeys(ring))
	worker, err := thread.NewWorker(store, support, researcher)
	if err != nil {
		fmt.Println(err)
		return
	}
	ran := make(chan error, 1)
	go func() { ran <- worker.Run(ctx) }()

	// The request path: start (or attach), send, then wait for the turn
	// the Worker runs.
	session := store.Session(thread.SessionKey{ID: "order-42"})
	if _, err := session.Start(ctx, support); err != nil {
		fmt.Println(err)
		return
	}
	turn, err := session.Send(ctx, core.User("Where is my order?"), thread.IdempotencyKey("req-1"))
	if err != nil {
		fmt.Println(err)
		return
	}
	res, err := turn.Wait(ctx)
	fmt.Println(res.Run.Text(), res.State, err)

	stop() // Run stops claiming, lets running wakes finish, returns
	fmt.Println("run:", <-ran)
	// Output:
	// Your order shipped on Monday. answered <nil>
	// run: <nil>
}

// A worker fleet fed by a queue, with no Run: a front end that only
// starts sessions and sends, and workers in other processes that wake
// the keys a queue delivers. Here the processes are two Storages over
// one store and the queue is a channel; the front end pushes the key
// itself after each Send.
//
// The periodic Due job is required, not optional: no Send names a
// subagent's child session, a child's answer to its parent, an approval's
// expiry or any other wake time, a session whose worker died, or a delivery
// the queue dropped. A job that enqueues every key Due lists, once per
// interval, is what wakes them, so each parent-child hop costs up to
// one interval. Here the support agent delegates to a researcher: the
// child and then the parent's answer are found by the job alone.
func ExampleWorker_Wake_queue() {
	ctx := context.Background()
	js := memstore.New(time.Now)
	front, err := thread.NewStorage(js, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
	if err != nil {
		fmt.Println(err)
		return
	}
	back, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	if err != nil {
		fmt.Println(err)
		return
	}
	// A queue consumer's wake must return in time: the definitions
	// bound each model call, the wake its whole run.
	support, err := delegating("Refund issued after research.", thread.ModelTimeout(20*time.Second))
	if err != nil {
		fmt.Println(err)
		return
	}
	queue := make(chan string, 16)

	// The front end.
	session := front.Session(thread.SessionKey{ID: "chat-7"})
	if _, err := session.Start(ctx, support); err != nil {
		fmt.Println(err)
		return
	}
	turn, err := session.Send(ctx, core.User("Refund order 7."))
	if err != nil {
		fmt.Println(err)
		return
	}
	queue <- session.Key().String()
	queue <- session.Key().String() // a queue may deliver a key twice
	queue <- "not a key"

	// A worker: the consumer acks, nacks or dead-letters each delivery.
	worker, err := thread.NewWorker(back, support)
	if err != nil {
		fmt.Println(err)
		return
	}
	consume := func() {
		for len(queue) > 0 {
			key, err := thread.ParseSessionKey(<-queue)
			if err != nil {
				fmt.Println("dead letter: not a key")
				continue
			}
			again, err := worker.Wake(ctx, key, thread.WakeBudget(25*time.Second))
			switch {
			case errors.Is(err, thread.ErrNotServable):
				fmt.Println("dead letter:", err)
			case err != nil:
				fmt.Println("nack: retry with backoff")
			case again:
				queue <- key.String() // the budget ran out with work left
			default:
				fmt.Println("ack")
			}
		}
	}
	// The Due job, every interval (a cron, a scheduled function): here
	// one tick per pass of the loop.
	for tick := 1; tick <= 3; tick++ {
		consume()
		keys, err := worker.Due(ctx)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println("tick", tick, "due:", len(keys))
		for _, k := range keys {
			queue <- k.String()
		}
	}
	res, err := turn.Wait(ctx)
	fmt.Println(res.Run.Text(), res.State, err)
	// Output:
	// ack
	// ack
	// dead letter: not a key
	// tick 1 due: 1
	// ack
	// tick 2 due: 1
	// ack
	// tick 3 due: 0
	// Refund issued after research. answered <nil>
}

// delegating is the definition "support", whose agent calls its
// subagent research (definition "researcher") once, then answers final;
// opts apply to both.
func delegating(final string, opts ...thread.DefineOption) (*thread.Definition, error) {
	researcher, err := thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("It shipped on Monday."))), opts...)
	if err != nil {
		return nil, err
	}
	return thread.Define("support", core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "r1", Args: `{"prompt":"order 7"}`}),
		wefttest.Say(final),
	)), append([]thread.DefineOption{thread.Subagent("research", "Research an order.", researcher, thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(2)}, opts...)...)
}
