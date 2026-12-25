# MCP recipes

Reading runs from an MCP client is the platform's part (weftbase,
github.com/weftbase/weftbase, being rebuilt). This page is the
framework's part.

## Your own agents over MCP: the caller link (`weft/mcp`)

This section applies when one of your agents calls, through `weft/mcp`,
another agent you serve with `mcp.AddAgent`. To see the served run linked
to the call that made it, opt in on the client:

    tools, err := mcp.Tools(ctx, sess, mcp.Server("helpers"), mcp.CallerMeta(),
        mcp.Policy(weft.NoApproval())) // your own agents: their calls run without asking
    agt := weft.New(model, weft.Tools(tools...))

Every call those tools make then carries, in `params._meta`, the W3C
`traceparent` (and `tracestate`) of its `execute_tool` span and
`ai.weftbase/caller` (`mcp.MetaCaller`) `{run_id, call_id}`. The served run records
`weft.caller.run.id` / `weft.caller.call.id` with `weft.caller.remote`,
and its `invoke_agent` span links (an OpenTelemetry link) to the caller's
span — its own trace, never the caller's child, so the client's
sampling never decides whether the server records it. A reader keeps a
remote link off the run's place: the served run is top-level and its
session's own turn, whatever ids a client states (record contract §2).

`CallerMeta` is **off by default**: the run and call ids and the trace
state name your runs to the server. Turn it on for servers you run, not
for a third party's.

**The idempotency key always rides along.** Every `tools/call` carries
the call's `Call.IdempotencyKey` in `params._meta` under
`ai.weftbase/idempotency_key` (`mcp.MetaIdempotencyKey`), with or without
`CallerMeta`. A call a `weft/thread` session runs also carries its attempt
number (1, and one higher for each re-run under the same key) under
`ai.weftbase/attempt`
(`mcp.MetaAttempt`, read with `mcp.Attempt`): a receiver that keeps the
highest attempt per key can reject a stale worker's late call. A weft
server built with `mcp.AddTools` hands both to the served tool's
handler as its own `Call.IdempotencyKey` and `Call.Attempt`
(`core.CallFromContext`), its call id derived from the key, so a handler
that passes the key to a deduplicating API applies a retried call once;
a request without a key (or with one over 1 KiB) gets none. The key is
the client's word: two clients that send one key look the same to the
handler. A server with several customers must put the customer it
authenticated beside the key before it deduplicates. The agent
tool `mcp.AddAgent` registers takes no key: each call is a fresh run
whose own tool calls carry run-scoped keys.
A transport failure after the request may have been sent — the
connection dropped under it — is an unknown outcome
(`core.ErrOutcomeUnknown`), never a plain failure: for an imported tool
(not `weft.Idempotent` unless you vouch with `mcp.Policy` or the tool's
`With`) the model reads
`OUTCOME_UNKNOWN: …`, and a `weft/thread` session records the call
`unknown` and the turn goes on (nothing parks). A call a crash cut off
mid-flight is recovered by its class on the next wake: a tool with
neither class but with a `weft.Reconcile` function is asked whether the call took
effect, any other is recorded `unknown`
([life-of-a-call.md](life-of-a-call.md#recovery-a-step-found-started-with-no-answer)).
A call that provably never left — a refused
dial, a session already closed — is a plain `mcp: …` failure. An
imported call with no deadline (no `Timeout` on the tool or the agent,
none on the run's ctx) is bounded at one minute; a `Timeout` through
`mcp.Policy` replaces that bound, and `Policy(core.Timeout(0))` lifts it
on purpose (the call then runs with no deadline). In a `weft/thread`
session every call has a deadline: the same `Timeout`s, or 5 minutes
where none is set, and that one bounds the call.

## A server that restarts: reconnect

A session does not come back. When an MCP server restarts, or its
connection is lost, every tool imported over that session fails from
then on, and weft does not reconnect: the session is yours. Keep a small
type that opens a new session, lists the tools again and serves the last
list through `weft.ToolSource`, which the loop reads at every step. A
session reads it once per wake: one that is running when the server
restarts gets the new tools at its next wake.

```go
type remote struct {
	connect func(context.Context) (*sdk.ClientSession, error)

	mu    sync.Mutex
	tools []*weft.ToolDef
}

// Tools is the weft.ToolSource: the last list, read at every step.
func (r *remote) Tools() []*weft.ToolDef {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tools
}

// open connects and lists the tools.
func (r *remote) open(ctx context.Context) (*sdk.ClientSession, error) {
	sess, err := r.connect(ctx)
	if err != nil {
		return nil, err
	}
	tools, err := mcp.Tools(ctx, sess, mcp.Policy(weft.RequireApproval())) // an *mcp.ImportError: decide as at start-up
	if err != nil {
		_ = sess.Close()
		return nil, err
	}
	r.mu.Lock()
	r.tools = tools
	r.mu.Unlock()
	return sess, nil
}

// Run holds a session until ctx ends. Wait returns when the session is
// over; then a new one is opened, after a pause that grows each time and
// starts small again once a session has lasted.
func (r *remote) Run(ctx context.Context, sess *sdk.ClientSession) {
	const shortest, longest = 100 * time.Millisecond, 30 * time.Second
	pause := shortest
	for {
		opened := time.Now()
		stop := context.AfterFunc(ctx, func() { _ = sess.Close() })
		_ = sess.Wait()
		stop()
		if time.Since(opened) > longest {
			pause = shortest
		}
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(pause):
			}
			pause = min(2*pause, longest)
			next, err := r.open(ctx)
			if err == nil {
				sess = next
				break
			}
		}
	}
}
```

    r := &remote{connect: connect}
    sess, err := r.open(ctx) // the first time here: a wrong URL stops the program
    go r.Run(ctx, sess)
    agt := weft.New(model, weft.ToolSource(r.Tools))

- The call that meets the restart still fails. For a tool that is not
  `Idempotent` its outcome may be unknown, and the model reads that.
  Calls made before the new session is open fail plainly.
- Over HTTP a lost session shows at the next request. Set the SDK's
  `ClientOptions.KeepAlive` to notice it earlier, where the protocol
  version has pings.
- While a server is away its last tools stay offered. To take them away
  instead, set `r.tools` to nil after `Wait`.

The code runs as a test: `mcp/reconnect_test.go`.

## Serving an agent: `mcp.AddAgent`

`mcp.AddAgent(srv, agt, description)` registers exactly one tool, named
after the agent (`weft.Name` is required): `weft.Subagent` over the
wire, served as `mcp.AddTools` serves any tool. Its input is
`{"prompt": string}`; it answers with the run's final text, or the JSON
the agent submitted when it has an `Output`. `description` is what MCP
clients and their models read to decide when to call it — written by
you, never synthesised.

- **One tool, never the agent's own.** The agent's tools run inside
  the agent tool's runs, under its `WrapTools` chain, `Timeout`s, result
  caps and approval rules; `tools/list` shows only the agent. To serve a
  tool on its own, register it with `mcp.AddTools(srv, tool)` — no agent
  chain applies there, and only a tool with `weft.NoApproval()` is taken
  (others panic): nobody can approve a call over MCP. A tool whose
  `weft.ApprovalRule` decides every call by itself can go to the agent.
- **Approval parks the run.** A call a rule leaves to a person (or one
  a `ParkSource` names) parks the served run; the agent tool answers
  `SUBAGENT_PENDING` and that run's work is lost: nobody can decide the
  call over MCP. A rule's own verdict (`AutoApprove`, `AutoDeny`) still
  decides.
- **Bounds.** Each call is a run of its own; the client's cancellation
  cancels it. No `Timeout` or result cap of the agent applies to the
  agent tool itself: the run's own budgets (`MaxSteps`, `UsageLimit`, its
  tools' `Timeout`s) and the client bound it.
- **Caller links.** A caller that sends `traceparent` and
  `ai.weftbase/caller` in `params._meta` (an imported tool does under
  `mcp.CallerMeta()`, above) is linked: the served run records
  `weft.caller.run.id`, `weft.caller.call.id` and `weft.caller.remote`
  and links its `invoke_agent` span to the caller's.
- `AddAgent` panics on a nil or unnamed agent. A name an earlier
  registration on the server used is replaced, not refused: the SDK
  exposes no lookup.

Before 0.23.0 the keys were `dev.weftgo/caller` and
`dev.weftgo/idempotency_key`. weft no longer sends or reads them: a
server of your own that deduplicates reads
`ai.weftbase/idempotency_key`.
