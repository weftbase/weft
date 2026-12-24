# Testing your agent

How to test an agent that runs in sessions, from your own module, with
no network and no sleeps on the wall clock. The model always comes from
`wefttest`: `wefttest.Script(...)` is a scripted, deterministic model
([testing.md §3](testing.md#3-wefttest-scripted-models-recordreplay-conformance-live)),
`wefttest.ToolCalls(...)` makes it call tools, `wefttest.Say(text)`
answers, and `model.Requests()` lists the calls it received. Call
`wefttest.NoLiveModels(t)` first in a test that builds a real adapter:
the adapter then fails with `weft.ErrModelRequestsDenied` instead of
calling its provider.

For the Worker and for time there are two tools, and the rule is plain:

- **Every dependency is in the process** (a memory or SQLite store, a
  scripted model, tools with no real I/O): a `testing/synctest` bubble.
- **The run does real I/O** (an `httptest` tool server, MCP over HTTP, a
  network store): the `thread/threadtest` kit.
- **Never both in one test.** Inside a bubble the kit cannot be used:
  `RunWorker` and `WaitIdle` fail at once with "threadtest cannot be
  used inside a synctest bubble: inside a bubble use time.Sleep and
  synctest.Wait".

To test the instructions a prompt file makes, alone and in a session, see
[prompts.md](prompts.md#test-a-prompt).

**Scripted test or eval?** A scripted model says what you wrote, so such a
test shows that your code around the model works: tools, approvals,
restarts. Whether a real model does the right thing with your prompt is a
question for an eval: [evals.md](evals.md).

## A model step that depends on the request

A scripted step is fixed when the test is written. When the model's
next move depends on something only the run knows, such as the id of
a background task an async subagent started, script it with
`wefttest.Respond`. Its function is called with the request the model
received and returns the step to play:

```go
model := wefttest.Script(
	wefttest.ToolCalls(wefttest.Call{Name: "research", Args: `{"prompt":"q"}`}),
	wefttest.Respond(func(r wefttest.Request) wefttest.Step {
		// The subagent's result reads "background task accepted; receipt <id>".
		var receipt string
		for _, p := range r.Messages[len(r.Messages)-1].Content {
			if tr, ok := p.(weft.ToolResultPart); ok && tr.Name == "research" {
				receipt = tr.Content
			}
		}
		_, id, _ := strings.Cut(receipt, "receipt ")
		return wefttest.ToolCalls(wefttest.Call{Name: "research_result", Args: wefttest.Args(map[string]string{"id": id})})
	}),
	wefttest.Say("done"),
)
```

`Think` and `WithUsage` apply to the step it returns.

## First choice: a `testing/synctest` bubble

When every dependency of the run is in the process (a `thread.Memory()`
or `thread.SQLite` store, a scripted model, tools that do no real I/O),
run the test in a `testing/synctest` bubble (Go 1.25+; weft needs 1.26).
You need no kit and no `WithClock`: the Storage's own clock is the
bubble's fake clock. `time.Sleep` inside the bubble moves it at once, and
`synctest.Wait()` returns once every goroutine of the bubble, the
Worker's included, is blocked. Build the Storage and the Worker inside
the bubble, and stop the Run in a cleanup registered after the Storage's
`Close`, so it runs first:

```go
func TestDeployExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		def, _ := thread.Define("deployer", agent, thread.ApprovalExpiry(time.Minute))
		store := thread.Memory()
		t.Cleanup(func() { _ = store.Close() })
		w, _ := thread.NewWorker(store, def)
		runCtx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- w.Run(runCtx) }()
		t.Cleanup(func() { cancel(); <-done })

		s := store.Session(thread.SessionKey{ID: "t1"})
		_, _ = s.Start(ctx, def)
		turn, _ := s.Send(ctx, weft.User("deploy"))
		res, _ := turn.Wait(ctx)    // thread.TurnAwaitingApproval
		time.Sleep(2 * time.Minute) // past the expiry, at once
		synctest.Wait()             // the Worker expired the request; the turn went on
		st, _ := turn.State(ctx)    // thread.TurnAnswered
		_, _ = res, st
	})
}
```

A model that never answers is as short: script it with
`wefttest.Hang()` (a scripted step that blocks until its context ends),
define it with `thread.ModelTimeout(30*time.Second)` (a `DefineOption`), and
`turn.Wait(ctx)` returns the failed turn as soon as every goroutine
waits, 30 s later on the bubble's clock. Both are tests in
`thread/threadtest/synctest_test.go`; the SQLite store works in a
bubble too.

## When the bubble cannot settle: `thread/threadtest`

A bubble settles only when every goroutine is blocked on something of
the bubble. A run that does real I/O never is: an `httptest` tool server,
MCP over HTTP, a network store. For those tests, use the kit:

- **`threadtest.RunWorker(t, w, opts...)`.** Build the Worker with
  `thread.NewWorker(store, defs...)`; RunWorker runs its Run under your
  options (`Concurrency`, `WakeBudget`) until the test
  ends. It returns once the Worker listens and has swept the sessions
  already due. At the cleanup the Run ends with no shutdown grace: the
  wakes still running are canceled at once and the cleanup waits for
  them. A Run error fails the test (one matching `thread.ErrClosed` does
  not). Register the Storage's `Close` before RunWorker: cleanups run
  last-registered first, so the Run ends before the Storage closes.
- **`threadtest.NewClock(start)`.** Give it to the Storage with
  `thread.WithClock(clock)`; everything the session times then reads it:
  record times, leases, approval expiries, a failed wake's back-off (a
  lease TTL), a child's deadline, the Worker's sweeps. `clock.Advance(d)`
  moves it and fires every timer the new time reaches, earliest first.
  When `Advance` returns, each fired timer's channel holds its value; the
  goroutines waiting on them may not have run yet.
- **`threadtest.WaitIdle(t, w)`.** Returns once `w` has nothing to do at
  the clock's time: every session due now woken (a message sent, an
  expiry or back-off the clock reached, a child a wake started, a parent
  its child answered), no wake queued or running, every post-wake work
  (`OnApproval`, the flush of the records) returned. It answers for `w`
  only.
- **`clock.WaitArmed(ctx, at)`.** A wake that waits on the clock while
  it runs (a `ModelTimeout`, an approval rule's bound) is still running,
  so `WaitIdle` cannot come first. Wait until the wake has armed the
  timer, then move the clock: `clock.WaitArmed(ctx, at)`,
  `clock.Advance(d)`, `threadtest.WaitIdle(t, w)`. For a `ModelTimeout`
  d, `at` is the model call's start plus d: `clock.Now().Add(d)` while
  nobody moves the clock between the `Send` and the wait. A script
  whose model never answers uses `wefttest.Hang()`.
- **`threadtest.WaitListening(t, turn)`.** A reader of `turn.Events`
  gets a model call's deltas and a tool's `ToolProgress` live only if it
  is attached when they are sent. Start the read on its own goroutine,
  call `threadtest.WaitListening(t, turn)`, then let the Worker run the
  turn: every live event from then on reaches that reader. For a reader
  on another Storage pass the handle from there
  (`st2.Session(key).Turn(id)`); it is attached on that Storage, and
  gets the step text whole, not live.
- **A reader on a second Storage.** A front end built with
  `thread.ExternalWorkers()` over the same store is another Storage: it
  sees the Worker's writes by a poll of the store on the Storage clock
  (100 ms after a reader parks, doubling up to a second while nothing
  changes), never at once. Give both Storages the same `Clock`. A read
  that starts after `WaitIdle` reads the store and returns at once; one
  already parked (`Wait`, `Events`, or an answer's `WaitApplied`)
  returns once the clock moves: `threadtest.WaitIdle(t, w)`, then
  `clock.Advance(time.Second)`. A row the front end offers reaches the
  Worker the same way, by its sweep of due sessions on the clock:
  `WaitIdle` lets the Worker take the sweep an earlier `Advance` fired,
  so nothing runs the answer before your next `WaitIdle` or `Advance`. To know it parked first, wait for its
  poll with `clock.WaitArmed(ctx, clock.Now().Add(100*time.Millisecond))`
  when no other timer of the clock falls there. Or answer without
  `WaitApplied`, call `WaitIdle`, then give the same verb again with
  `WaitApplied`: a retry, it returns at once
  (`TestASecondStorageReadsByThePollOnTheClock`).
- **The lease during an `Advance`.** A running wake renews its lease
  once half of `LeaseTTL` is gone and loses it at 0.9 × `LeaseTTL`
  (with the default 30 s: renewal at 15 s, lost at 27 s). For an
  `Advance(d)` while a wake runs: d under 0.9 × `LeaseTTL`, the lease is
  renewed late but in time and the wake goes on; d of 0.9 × `LeaseTTL`
  or more, the running wake is fenced (it ends with `ErrLeaseLost` and
  its turn stays running); d of the `LeaseTTL` or more, the Worker can
  then claim the session again and re-runs the step with new timers. To
  advance that far in one step, give the Storage a longer
  `thread.LeaseTTL`. No write ever succeeds under a superseded lease.

```go
func TestDeployExpires(t *testing.T) {
	ctx := t.Context()
	clock := threadtest.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	store := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = store.Close() }) // runs after the Run ended
	def, _ := thread.Define("deployer", agent, thread.ApprovalExpiry(24*time.Hour))
	w, _ := thread.NewWorker(store, def)
	threadtest.RunWorker(t, w)

	s := store.Session(thread.SessionKey{ID: "t1"})
	_, _ = s.Start(ctx, def)
	turn, _ := s.Send(ctx, weft.User("deploy to prod"))
	res, _ := turn.Wait(ctx)      // thread.TurnAwaitingApproval
	clock.Advance(25 * time.Hour) // past the expiry
	threadtest.WaitIdle(t, w)     // the Worker expired the request; the turn went on
	st, _ := turn.State(ctx)      // thread.TurnAnswered
	_, _ = res, st
}
```

A retry works the same way: a wake that fails transiently (the store
down for a moment) leaves its session resting for a lease TTL;
`clock.Advance(thread.DefaultLeaseTTL)` then `threadtest.WaitIdle(t, w)`
run the retry exactly once. `thread/threadtest/threadtest_test.go` has
these tests, a model timeout and an approval rule's bound armed inside a
wake, a gated tool, a gated `OnApproval` and a child session.

`WaitIdle` and RunWorker's cleanup never hang a test: when the Worker is
still busy after a minute at most (sooner before the test's deadline),
they fail it, naming each session still queued or running and what its
wake is doing, listing the clock's pending timers relative to now (for
example `pending timers: +100ms, +15s, +27s`), with the remedy. That
bound is wall-clock time and only ever fails a test. Call both helpers
from the test's goroutine.

### What runs when under `Concurrency(1)`

`threadtest.RunWorker(t, w, thread.Concurrency(1))` runs one wake at a
time, which makes the order across sessions fixed:

- Keys wait in one queue, first in, first out. A write through the
  Worker's Storage queues its session at once; a sweep queues every
  session it finds due (an expiry or back-off the clock reached, a
  child, a parent its child answered). A session is in the queue at most
  once.
- One wake applies every row its session's inbox holds and runs what
  the records then call for: the turn, then the next queued turn of
  that session, in order. A session that gets a row while its wake runs
  is queued again behind the others.
- A wake's post-wake work (`OnApproval`, then the flush of its records)
  holds the one slot: the next wake starts once `OnApproval` returns. So
  an answer given inside `OnApproval` with `WaitApplied` never returns
  (no wake can apply it); answer without it.
- A subagent call's child runs in a wake of its own, after the parent's
  wake that created it; the parent reads the child's answer at its next
  wake after that.

Turns of one session always run in order, whatever the `Concurrency`;
`Concurrency(1)` only fixes the order between sessions.

### A crash in the middle of a call

To test what a restart does to a call that was running, close the SQLite
Storage while the handler runs and open the file again
(`TestCrashMidCallRecoversByClass` in `thread/threadtest`):

1. Open `thread.SQLite(path, thread.WithClock(clock), keys)`, build a
   Worker, `Send`, and start `w.Wake(ctx, key)` on a goroutine.
2. In the handler, signal the test and block. Once it has signalled,
   `Close` the Storage (the crash: nothing the wake writes from here
   lands), then unblock the handler. The `Wake` returns an error
   matching `thread.ErrClosed`; the turn stays running in the file.
3. Open the same path again with the same options, build a new Worker
   on it, `threadtest.RunWorker(t, w2)`, then
   `clock.Advance(thread.DefaultLeaseTTL)` (the dead wake's lease
   ends) and `threadtest.WaitIdle(t, w2)`.

The new wake recovers each call that had started by its tool's class:

| Class | After the restart | The model reads |
| --- | --- | --- |
| `weft.Idempotent()` | runs again | the new result |
| `weft.IdempotentByKey()` | runs again with the same `Call.IdempotencyKey` | the new result |
| neither, with `weft.Reconcile(fn)` | asks `fn` first: found, its result stands and the tool does not run; not found, it runs again once the old attempt can no longer land (the intent's time plus its deadline plus the lease TTL, on the clock) | `fn`'s result, or the new one |
| neither | does not run again | `OUTCOME_UNKNOWN: …` |

A call whose handler never started (no started mark) runs again whatever
its class. At most 3 automatic re-runs per call
([thread-operations.md §10](thread-operations.md#10-recovery)).

## A real adapter, offline: `Client(c)`

To test what an adapter sends or how it reads a provider's answer,
point the vendor SDK's client at an `httptest` server and hand it to
the adapter with `Client(c)`; the adapter constructor is
`Model(name, opts...)`. Build the client after any transport trap the
test installs. A server that answers with a recorded event stream
(`core/wefttest/conformance` has `FixtureServer` and friends) stands in
for the provider:

```go
srv := conformance.FixtureServer(t, "testdata/text_only.sse")

// anthropic
c := antsdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
m := anthropic.Model("claude-sonnet-4-5", anthropic.Client(&c))

// openai
oc := openaisdk.NewClient(option.WithBaseURL(srv.URL), option.WithAPIKey("test"))
m = openai.Model("gpt-5", openai.Client(&oc))

// google
gc, err := genai.NewClient(ctx, &genai.ClientConfig{APIKey: "test", HTTPOptions: genai.HTTPOptions{BaseURL: srv.URL}})
if err != nil {
	t.Fatal(err)
}
m = google.Model("gemini-2.5-flash", google.Client(gc))
```

`antsdk` is `github.com/anthropics/anthropic-sdk-go`, `openaisdk`
`github.com/openai/openai-go`, each with its own `option` package;
`genai` is `google.golang.org/genai`. No request leaves the process,
and `wefttest.NoLiveModels(t)` still holds: the adapter's own client
is the test double.

What not to do:

- **No `time.Sleep` or `time.After` on the wall clock, no polling loop.**
  A wait long enough on a quiet machine is too short on a loaded CI
  runner, and every sleep makes the suite slower. In a bubble a sleep is
  fake time and is fine; outside one, move the `Clock` and wait with
  `WaitArmed`, `WaitIdle` or `turn.Wait`.
- **No kit inside a bubble, no bubble around the kit.** `RunWorker` and
  `WaitIdle` fail at once inside a bubble; a `Clock` there would be a
  second clock nobody moves for you.
- **No polling `clock.Pending()`.** It is a snapshot for leak checks,
  and it includes weft's own timers on the Storage's clock (the sweep,
  the cache's idle sweep, a wake's lease, a reader's poll); wait for the
  timer you mean with `WaitArmed`.
