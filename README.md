# weft

[![CI](https://github.com/weftbase/weft/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/weftbase/weft/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/weftbase/weft.svg)](https://pkg.go.dev/github.com/weftbase/weft)
[![Version](https://img.shields.io/badge/version-v0.29.1-orange)](https://github.com/weftbase/weft/releases/tag/v0.29.1)

A Go framework for AI agents: a small, stdlib-style agent loop, durable
sessions with human approvals, MCP, and OpenTelemetry tracing built in.
It is designed the way the standard library is: small interfaces,
`context` everywhere, functional options, wrapped errors, and zero
required configuration. One `go get` is the whole framework; one import
path is the loop alone:

```sh
go get github.com/weftbase/weft@latest       # the framework: every package below, one version
go get github.com/weftbase/weft/core@latest  # the loop alone: its only dependency is the OTel API
```

| Package | What it gives you |
|---|---|
| `weft` | The agent loop: tools from plain Go functions, parallel tool calls with defined failure semantics, typed streaming events, structured output, approvals, steering, subagents; OpenAI, Anthropic, Google adapters (`weft/openai`, …), MCP both ways (`weft/mcp`), reference middleware (`weft/mw`) and the offline test double (`weft/wefttest`) |
| `weft/core` | The same loop as a module of its own, for a service that wants nothing else: `core.New`, `core.Tool`, `core/wefttest`, `core/mw`. `weft` re-exports it name for name, so `weft.Agent` *is* `core.Agent` |
| `weft/prompt` | Instructions from a Markdown file with declared values: checked when it is read, rendered with the values of a run, with an id for its content. Pass the text to `weft.Instructions` |
| `weft/thread` | Durable sessions on a step journal: a conversation tree with branching, compaction, approvals that survive restarts, steering, erasure and subagents that run as child sessions (`thread.Subagent`, `Session.Delegate`); SQLite or memory storage, `weft/journal` for third-party stores |
| `weft/eval` | Tests of how an agent behaves: cases in small JSON files say what a person writes, what the tools answer and what must have happened then. `go test` checks the files for free, `WEFT_EVAL=live` plays them with the real model, and no tool of the agent runs ([docs/evals.md](docs/evals.md)) |
| `weft/otel` | Recording over OpenTelemetry: every event, transcript and span exported to any OTLP backend, Datadog, Langfuse, your own exporters or a synchronous `otel.Sink` — several at once, each with its own content policy and redaction. Reads the standard `OTEL_*` variables and `WEFT_ENV` (the development gate); knows no viewer |
| `weft/version` | The framework's one version string (`version.Version`, `version.Runtime()`) |

The platform is **weftbase**
([github.com/weftbase/weftbase](https://github.com/weftbase/weftbase)),
its own repository and module, being rebuilt on this release. Only its
client module is tagged (`client/v0.1.0`):
`github.com/weftbase/weftbase/client/exporter` sends a weft app's
records to a weftbase server (`defer exporter.Install()()`). weft's records go to any
OpenTelemetry backend just as well. weftbase imports weft; weft never
imports weftbase (`make layering`).

Concurrency is the point, not a feature: a step's tools fan out over
goroutines, parallelism is a one-line dial, and tool failures never cancel
their siblings.

> **Status:** v0.29.1 — experimental, pre-1.0, released as one module
> (plus `core`; see [Releases](https://github.com/weftbase/weft/releases)
> and `CHANGELOG.md`). The core's three load-bearing contracts — message
> model, error model, tool contract — are implemented and tested, and
> every layer has been through a production-readiness review. See the
> roadmap below for what is next.

## Quick start

A tool is a plain function — the JSON Schema is reflected from the input
struct, so the struct is both the contract and the documentation:

```go
type EchoInput struct {
    Msg string `json:"msg" jsonschema:"the message to echo"`
}

echo := weft.Tool("echo", "Echo a message back, uppercased.",
    func(ctx context.Context, in EchoInput) (string, error) {
        return strings.ToUpper(in.Msg), nil
    },
    weft.NoApproval()) // its calls run without asking anybody
```

Every tool says if it needs approval, or the program does not start:
`weft.NoApproval()`, or an option that asks
(see [Per-tool policy](#per-tool-policy)). There is no default, so nobody
forgets it on a payment tool.

An agent is a value: build it once, run it many times, concurrently.
Offline, the model comes from `wefttest`: a scripted, deterministic
stand-in for a real provider (an adapter slots into the same `Model`
seam):

```go
model := wefttest.Script(
    wefttest.ToolCalls(wefttest.Call{Name: "echo", Args: `{"msg":"hello"}`}),
    wefttest.Say("HELLO"),
)
agt := weft.New(
    model,                                   // or anthropic.Model("claude-sonnet-5") — see Providers
    weft.Instructions("You are a support agent."),
    echo,
)

res, err := agt.Generate(ctx, weft.Prompt("Echo hello."))
fmt.Println(res.Text(), res.Usage.Total())
```

Sessions are tested the same way, with no wall-clock sleeps. When
everything runs in the process (a memory or SQLite store, a scripted
model), a `testing/synctest` bubble is enough: `time.Sleep` moves the
bubble's clock past an approval's expiry and `synctest.Wait()` settles
the Worker. When the run does real I/O, `thread/threadtest` runs a
`Worker` for the test (`threadtest.RunWorker`), gives the Storage a
clock the test moves (`threadtest.Clock`: `Advance`, `WaitArmed`), and
waits until the Worker has nothing left to do (`threadtest.WaitIdle`).
See [docs/testing-your-agent.md](docs/testing-your-agent.md).

Whether a real model does the right thing with your prompt is a question for
an eval: small case files, played with the model while no tool runs. See
[docs/evals.md](docs/evals.md).

For a one-off tool the input struct can be written inline in the
handler signature; a named type reads better and is reusable across
tools and tests.

Streaming is Go iteration — typed events, cancel via context, exactly one
terminal error:

```go
for ev, err := range agt.Stream(ctx, weft.Prompt("Echo hello.")).Events() {
    if err != nil {
        return err
    }
    switch ev := ev.(type) {
    case weft.TextDelta:
        io.WriteString(w, ev.Text)
    case weft.ToolArgsDelta: // progress: the model is still writing the call
    case weft.ToolStart:
        slog.Info("tool", "name", ev.Name, "seq", ev.Seq)
    case weft.RunFinish:
        slog.Info("done", "steps", ev.Steps, "tokens", ev.Usage.Total())
    }
}
```

Ending a run is a predicate, and the step budget is a separate safety net:

```go
agt := weft.New(model,
    weft.StopWhen(weft.HasToolCall("submit_answer")), // intended end
    weft.MaxSteps(20),                                // runaway guard → ErrMaxSteps
    submit, search,
)
```

### Instructions from a file

`weft/prompt` keeps the instructions in a Markdown file with declared
values, `prompts/support.md`:

```markdown
---
values:
  customer: string
  tone:
    type: string
    default: friendly
---
You help {{.customer}}. Be {{.tone}} and short.
```

```go
p, err := prompt.Load(prompts, "prompts/support.md") // prompts is an embed.FS
if err != nil {
    return err // names the file, the line and the reason
}
text, err := p.Render(map[string]any{"customer": "Acme"})
if err != nil {
    return err // names the value, never prints it
}
res, err := agt.Generate(ctx, weft.Instructions(text), weft.Prompt("Where is my order?"))
```

In a session, `thread.Define("support", agent, thread.Instructions(p))`
makes the text of each run from the file, `thread.Values` sets the values
with a message, and an open run keeps its text over a deploy.
[docs/prompts.md](docs/prompts.md) has a complete example, what the text
may contain, testing and errors.

### Structured output

`Output[T]` constrains the final answer to a struct: a `submit_output`
tool with `T`'s reflected schema is advertised, and the run ends when
the model calls it with arguments that decode. An invalid submission is
an ordinary tool error the model repairs. `GenerateAs` returns the
value; `OutputOf` reads it from a streamed run's result.

```go
type Verdict struct {
    Approved bool   `json:"approved"`
    Reason   string `json:"reason" jsonschema:"one sentence"`
}

agt := weft.New(model, weft.Output[Verdict](), lookup)
v, res, err := weft.GenerateAs[Verdict](ctx, agt, weft.Prompt("Review order 42."))
```

It is tool mode, so it works on every provider; a run that ends in text
returns `ErrNoOutput` with the transcript attached.

### Per-tool policy

Trailing options on `Tool` set policy for that tool alone. The same
names on `New` set the agent-wide default:

```go
run := weft.Tool("run_command", "Run a shell command.", runCommand,
    weft.Timeout(30*time.Second),   // deadline on ctx; expiry is an error result
    weft.MaxResultBytes(0),         // this tool's output arrives whole
    weft.StrictInput(),             // undeclared argument fields are rejected
    weft.RequireApproval(),         // a person approves each call
)
agt := weft.New(model, weft.Timeout(10*time.Second), run, grep)
```

The approval choice is the one option every tool needs, a
`weft.Subagent` and a tool of a `weft.ToolSource` included:

| Option | A call of the tool |
|---|---|
| `weft.NoApproval()` | runs without asking |
| `weft.RequireApproval()` | waits for a person |
| `weft.ApprovalRule(fn)` | is judged by your function: run, refuse, or ask a person |
| `weft.RequireApprovers(n)` | waits for n people (needs a session) |

`weft.New` panics on tools without it and names them all; a tool that
only arrives during a run fails the run with `weft.ErrNoApprovalChoice`
and never runs (in a session the turn stays open, and the Worker tries again
until a program with the choice is deployed). For an MCP server the choice is in `mcp.Policy`, for a
subagent in `thread.ToolPolicy`. weft's own tools (`weft.Output`, a
subagent's controls) need none.

Bad arguments come back to the model in the schema's own words —
`field "days": expected integer, got string` — so it can map the error
to the schema it was shown. Undeclared fields are ignored by default;
`StrictInput` rejects them by name. A key written twice, or a declared
key in another case (`PATH` for `path`), is always refused, before an
approval rule or a person judges the call.

### The two seams

Behaviour attaches at two chi-style seams; observation at `weft.Tap`.
`WrapModel` wraps the model, `WrapTools` wraps every tool call (on the
agent, or on one tool). First listed is outermost. Package `mw` holds
the reference set:

```go
agt := weft.New(model,
    weft.WrapModel(
        mw.Log(logger),               // request summary + finish, Debug level
        mw.Files(open),               // open file references as fresh links or bytes at every call; before Fallback
        mw.Fallback(backupModel),     // fail over once Retry has given up on the primary
        mw.Retry(mw.MaxRetries(3)),   // 429/5xx/net errors; retry-after honoured; backoff with jitter
        mw.RepairJSON(),              // strip fences; close a cut argument object of an Idempotent tool
    ),
    weft.WrapTools(
        mw.Audit(logger),             // every call: run, step, tool, duration, error + cause
        mw.MapErrors(nil),            // plain errors → INTERNAL: tool "x" failed (cause kept)
    ),
    weft.Tools(tools...),             // a slice of tools as one option
)
```

Which tools the model may call is the tool list; refusing one call is
the tool's approval rule answering `weft.AutoDeny(reason)` (the model
reads `DENIED: <reason>`), not a middleware.

Middleware that verifies something puts it on ctx before `next`, and
the handler reads it back through a typed accessor — the same shape as
`weft.CallFromContext` (see `ExampleWrapTools_context`). A middleware
panic is a tool error result, never a run error. Handlers give the
model a code to branch on with `*weft.ToolError` (`ORDER_NOT_FOUND:
order 42 does not exist`; the cause stays in logs); the loop's own
failures are coded `INVALID_INPUT` and `NO_SUCH_TOOL`.
[docs/life-of-a-call.md](docs/life-of-a-call.md) shows where each
thing sits; [ADR 0006](docs/adr/0006-seams.md) is the decision.

#### Seams are the product

The governance features other frameworks ship as processors — PII
scrubbing, prompt-injection heuristics, moderation, token limits,
response caching — need no processor layer here; each is a closure at
one of the two seams, and each carries its own dependencies and policy
stances rather than importing yours. `mw` stays a reference set; the
patterns live as tested examples:

- **PII scrub** — a tool middleware that masks what results carry
  ([`Example_piiScrubMiddleware`](https://pkg.go.dev/github.com/weftbase/weft/mw#example-package-PiiScrubMiddleware)).
- **Allowlist** — no middleware: the agent's tool list is what the model
  may call, and a tool's `weft.ApprovalRule` answers `weft.AutoDeny` for
  a call it refuses.
- **Token limiter** — a model middleware that refuses the call before
  the provider bills it
  ([`Example_tokenLimitMiddleware`](https://pkg.go.dev/github.com/weftbase/weft/mw#example-package-TokenLimitMiddleware));
  `weft.UsageLimit` covers the measured side.
- **Response cache** — a model middleware keyed on the `ModelRequest`
  ([`Example_responseCacheMiddleware`](https://pkg.go.dev/github.com/weftbase/weft/mw#example-package-ResponseCacheMiddleware));
  invalidation policy is the caller's.

A named `mw` package ships only when a pattern needs a dependency or a
policy stance weft should own — the `mw.RateLimit` precedent (rate
limiting stays an example because `golang.org/x/time` would be the
module's first dependency). Revisit when a consumer asks for one by
name.

### Delegating to another agent

A `weft.Subagent` is a tool whose handler runs another agent — the
orchestrator-worker pattern with zero new machinery. The child sees
only the prompt; its events arrive in the parent's stream wrapped in
`weft.Nested` (Seq from the parent's counter, so the stream stays
replayable); its usage rolls into `res.Usage` and is recorded per call
on `StepRecord.SubagentUsage`:

```go
researcher := weft.New(model, weft.Name("researcher"), weft.Tool("deep_search", "…", DeepSearch, weft.NoApproval()))
orchestrator := weft.New(model,
    weft.Subagent("research", "Research a question in depth.", researcher,
        weft.NoApproval(), weft.Timeout(2*time.Minute)), // the model delegates without asking
)
```

Everything the tool contract offers applies: `Timeout` bounds the child
run, `Parallelism` bounds concurrent delegations (four research calls in
one step run four children), `RequireApproval` gates the delegation
itself. A failed child is data the parent model sees
(`SUBAGENT_FAILED: …`, the child's `*RunError` on `ToolError.Err`), a
child that ends awaiting approval is `SUBAGENT_PENDING` — approval-gated
tools belong in the orchestrator, not in a child, unless you give the
child with `thread.Subagent` ([below](#sessions--weftthread)), which runs it as a
session of its own whose approvals are listed by `Session.Children` and
answered by their handles, one level deep — and a delegation to
an agent already running in the call chain is refused
(`SUBAGENT_CYCLE`). [ADR 0014](docs/adr/0014-subagents-as-tools.md)
records the mechanics, the lineage ids, and pi's AgentLanes
counterpoint.

### Composing agents

A plugin is `func(deps) weft.Option` — a family of tools and its
policy closed over its dependencies as one value, composed with
`weft.Options` (and `weft.ToolOptions` for the per-tool counterpart).
Nothing registers itself, so there is no registry, no scopes, no
dedup; dependencies are parameters, never globals, and the
"registered twice" mistake panics at `New` as always:

```go
func Orders(svc *OrderService) weft.Option {
    return weft.Options(
        weft.Instructions("You handle orders."),
        svc.Lookup(), svc.Refund(),
        weft.WrapTools(mw.Audit(svc.Logger)),
    )
}
agt := weft.New(model, base, Orders(orders))
```

### Approval

A tool's approval rule judges each call before it runs:
`weft.ApprovalRule(fn)` answers `weft.AutoApprove()` (the call runs),
`weft.AutoDeny(reason)` (the model reads `DENIED: <reason>`) or
`weft.AskApprover()` (a person decides); `weft.RequireApproval()` is
the rule that always asks. A tool has one rule. A call left to a
person parks: the run ends successfully with it on
`RunResult.ToolApprovals`, the step's other tools having run. A person answers each waiting call with a
`weft.Decision`, and `res.Resume` continues the run — over any
transport, with no persistence required:

```go
refund := weft.Tool("refund", "Refund an order.", doRefund,
    weft.ApprovalRule(func(ctx context.Context, call weft.ToolCallPart) weft.Verdict {
        if amountOf(call.Args) <= 50 {
            return weft.AutoApprove()
        }
        return weft.AskApprover() // a person decides
    }))
res, _ := agt.Generate(ctx, weft.Prompt("Refund order 42"))
var ds []weft.Decision
for _, a := range res.ToolApprovals { // ask someone about a.Call
    ds = append(ds, weft.ApproveToolCall(a.Call.ID)) // or DenyToolCall(id, "over the limit"),
}                                                    // EditToolCall(id, args), ResolveToolCall(id, text)
res, _ = agt.Generate(ctx, res.Resume(ds...))
```

Approved calls run (handlers see `Call.Approved`); denied ones become
`DENIED: <reason>` results the model sees; edited ones run on the
person's arguments; resolved ones take the person's text as their
result. A waiting call left without a decision fails the resume with
`weft.ErrUndecided`, a decision for no waiting call, a second one for
the same call or an edit the tool would not decode with
`weft.ErrInvalidDecision`, all before anything runs — correct the set
and resume again. A gated call emits `weft.ToolApprovalRequested` instead of
`ToolStart`; the resume echoes each answer as `weft.ToolApprovalDecided`.
A call the rule decided asks nobody and emits neither. A rule's
`weft.Verdict` and a person's `Decision` are different types. Every
dispatch path asks the rule (the engine seams in `core/seam` a host
uses to dispatch a call itself: a call left to a person returns
`ErrApprovalRequired`; an agent served with `weft/mcp`'s `AddAgent`
parks the call and answers `SUBAGENT_PENDING`). A quorum (`RequireApprovers(n)`, n > 1) needs a session:
a run without one is refused with `weft.ErrQuorumNeedsSession`.
An `ErrApprovalRequired` a middleware or handler returns is an ordinary
error: approval lives on the tool. It is a policy seam, not a security boundary
([ADR 0007](docs/adr/0007-approval-boundary.md); `examples/approval`).
In a session the same rule decides inside the Worker's wake and a call
it leaves to a person waits as a durable tool approval: the whole flow,
from the rule to `OnApproval`, a grant, the audit and a signed answer,
is one snippet at the top of
[docs/thread-operations.md §7](docs/thread-operations.md#7-approvals).

### Observability

Set up an OpenTelemetry SDK and every run emits the full span tree —
one `invoke_agent` span per run, one `chat` span per model call, one
`execute_tool` span per executed tool call, a subagent's run nested
under its delegating tool span — with the GenAI semantic attributes
(provider, model, tokens, finish reasons). No weft option is needed:
the core instruments through the OTel API, which is a no-op until your
SDK registers. Exporters and backends are not weft's business.

```go
tp := sdktrace.NewTracerProvider( /* your exporter */ )
defer tp.Shutdown(ctx)
// no weft option: the global provider is picked up, spans appear
agt := weft.New(model, tools...)
// or explicitly, without touching the global:
agt = weft.New(model, append(tools, weft.TracerProvider(tp))...)
```

For logs, `weft.Logger(l)` writes one Debug line per phase — run start,
run finish, model call, tool call — with ids, the model, durations,
usage, and outcomes; never message text or tool arguments. The default
(`slog.Default`, resolved at log time) is silent until your handler
enables Debug; `slog.New(slog.DiscardHandler)` turns the lines off.
`otel.Install(…, otel.Slog())` bridges `slog.Default` to the pipeline
(or `slog.New(otel.SlogHandler(h))` any logger you build): every line
logged on a span-carrying context — these, `mw.Log`'s, `mw.Audit`'s and
your own, Debug included — reaches the first-party destinations
(`otel.FirstParty()`, every `otel.Sink`; `otel.AppLogs(true)` opts a third party in) under the span it was
logged in — redacted and capped by the destination's `ContentConfig`
like any content, stripped where content is off.
`examples/otel` runs the whole thing against the real SDK offline.
No prompt, message, tool argument or tool result reaches a span: ids,
names, counts, durations, reasons, and error types only. Error *text*
does travel — a failed run or model call records its error as the
span's exception, and the log lines carry the error text a tool or
model returned, because a log is the caller's
([ADR 0016](docs/adr/0016-observability.md)).

### Recording and inspecting runs

`weft/otel` is the recorder ([ADR 0016](docs/adr/0016-observability.md)):
`otel.Install(…)` sends every event, delta, transcript record and span
as it happens to any mix of destinations, each with its own content
policy: `otel.OTLP`, `otel.Datadog`, `otel.Langfuse`, your own
`otel.Exporters`, or a synchronous `otel.Sink`. Only a Sink is written
before the emit returns — a crash loses nothing emitted to it; the
others batch (a span within about 5 s, a record within 1 s by the
SDK's defaults), so a crash can lose what is still queued, and the
function `Install` returns flushes them on the way out (a record lost on
the way — a failed export, a full queue, a hung Sink's abandoned write,
each Sink export bounded by its `Timeout`, 2 s by default — is counted,
and `Pipeline.Shutdown` returns `otel.ErrRecordsLost`). Content —
prompts, transcripts, tool arguments and results — goes only where it
is on: a first-party destination (a Sink, or one marked
`otel.FirstParty()`) by default, any other only with
`otel.Content(otel.ContentConfig{…})`; `otel.ContentLimits(…)` sets the
caps and redaction for every destination with content on and never
turns content on. Write `shutdown := otel.Install(…)` then
`defer shutdown()`. It reads the
standard `OTEL_*` variables, and `WEFT_ENV` for the development gate
(unless `otel.NoEnv()`), and knows no viewer. The records' shape is
[docs/record-contract.md](docs/record-contract.md).

Storing, querying and showing them is a backend's job: the records are
standard OpenTelemetry, so any OTel backend reads them — point
`OTEL_EXPORTER_OTLP_ENDPOINT` at it, or name it with `otel.OTLP`.
Weftbase's console, built for these records, is coming.

## Sessions — `weft/thread`

The core is stateless on purpose; `weft/thread` is the layer above it:
a session is a durable conversation whose every model step, tool call,
approval and session record is a record in a journal (format 8,
[ADR 0034](docs/adr/0034-journal-format-8.md)). The journal lives in a
`*thread.Storage`: `thread.Memory()` in process, or `thread.SQLite(path,
thread.Keys(kms))`, one database file that a few processes on the
machine may share. The Storage holds the store, the one cache every
session on it reads through, the key material (`thread.KeySource`;
outside memory `InsecureDerivedKeys()` is the explicit way to run
without one), and the settings every session on it runs under, whoever
started it: `ApproverKeys(ring)`, `LeaseTTL(d)` and `WithClock(c)`.

Three values do the work. A `*thread.Definition` (`thread.Define`)
names an agent and its options, with no store and no I/O. A
`*thread.Session` is a reference to one conversation by key:
`st.Session(key)` makes one with no I/O, it caches nothing, and
`Start` creates the session (atomically: of two racing Starts exactly
one reports created) or attaches to it. A `thread.Worker` is the one
thing that runs sessions.

```go
st, _ := thread.SQLite("sessions.db", thread.Keys(kms)) // thread.Memory() in tests needs no Keys
defer st.Close()
support, _ := thread.Define("support", weft.New(model)) // a name (1–64 bytes of [A-Za-z0-9._:-]) and an agent
worker, _ := thread.NewWorker(st, support)              // runs the sessions of its definitions
go worker.Run(ctx)                                      // as work arrives, until ctx ends

s := st.Session(thread.SessionKey{ID: "chat-42"})        // a reference: no I/O
created, _ := s.Start(ctx, support, thread.Title("Order help")) // again from support: false, nil
turn, _ := s.Send(ctx, weft.User("Where is order 1234?"), thread.IdempotencyKey("msg-1")) // a retry: the same turn
res, _ := turn.Wait(ctx)                       // the message was durable when Send returned; ctx bounds the wait only
for ev, err := range turn.Events(ctx) { ... }  // the turn's events from its records, in any process (ev.Seq resumes with thread.After); token deltas (Seq 0) where the Worker runs; a StepStart drops what was shown for its step

s.Branch(ctx, entryID)                         // move the leaf; nothing is rewritten
fork, _ := s.Fork(ctx, entryID, thread.IdempotencyKey("fork-1")) // a new session, its own keys; a retry: the same fork
_, _ = created, fork
```

**Every write is an inbox row; the work happens in a wake.** `Send`,
an approval's answer, `Grant`, `Steer` and the other writes offer a row to the
session's inbox, durable when the call returns; every verb of a session
never started fails with `thread.ErrNotFound`. A wake claims the
session's lease, reads its records, runs what they call for and
releases the lease with the session's next wake time. Only a Worker
wakes sessions: `Run` runs every session it serves as work arrives,
`Due` lists the sessions whose wake time has come, `Wake` advances one
in the calling goroutine (a queue consumer, a function invocation), and
any process may wake any session (the lease makes a second wake a
no-op). A write through a Storage no Worker was built on fails with
`thread.ErrNoWorker`, before it writes anything; a front end whose
Workers run elsewhere builds its Storage with `thread.ExternalWorkers()`
and then starts sessions, sends and reads with no Worker and no
goroutine. `thread.WakeBudget` gives the
push (FaaS) shape: one wake takes at most that long, and `Wake` reports
`again` when work is left. A crash needs no
recovery call: the next wake reads the records and recovers each cut-off
call by its replay class (`weft.Idempotent` and `IdempotentByKey` run again;
anything else is asked through `weft.Reconcile` when the tool has it,
else recorded as of unknown outcome, which `Session.UnknownCalls` lists for a
person to settle).

Three ways to deploy, each a compiled example in package `thread`
([the operator's guide](docs/thread-operations.md#5-wake-worker-and-due)
has the detail):

1. **One process, front end and `Run`**: readers get token deltas and
   reasoning as the model streams (`ExampleWorker_Run`,
   `ExampleTurn_Events_serverSentEvents`).
2. **A front end with `thread.ExternalWorkers()` and worker processes
   that `Run`**: a reader in the front end gets each step's text whole,
   from its record; no token deltas, no reasoning
   (`ExampleExternalWorkers`).
3. **Queue-fed or serverless, `Wake` and no `Run`**: a periodic job
   that enqueues `w.Due(ctx)` is required. It is what wakes child
   sessions, a child's answer to its parent, approval expiries and other
   wake times, sessions whose worker died and deliveries the queue
   dropped; each parent-child hop costs up to one interval
   (`ExampleWorker_Wake_queue`).

Call `Start` once, when a conversation begins, then only `Send`: a
`Start` of a session that exists costs a listing, a `Stat` and a
key-source call every time. `thread.Memory()` lists by scanning every
session: it is for development and tests.

A `Turn` is a reference by id: `s.Turn(id)` makes one in any process,
with no read. `turn.Wait(ctx)` is its one wait: it returns once the turn
is at rest, ended or awaiting approval with no decision recorded and not
yet applied, so a `Wait` after an answer returns what the decision led
to. Its `Result` holds the `State` (`thread.TurnState`), the `Run` and
the open `ToolApprovals`; a failed, canceled or dropped turn returns its
error beside the `Result`. `Send`'s ctx bounds the write only: a turn
ends early through `turn.Cancel(ctx)`. `turn.State(ctx)` reads without
blocking, and `s.Status(ctx)` says what the session is doing now.
Every read of a session takes a ctx and returns its error, never an
empty answer for a read that failed: `s.Info(ctx)` (title, metadata,
parent, origin), `s.Messages(ctx)` (what the model sees next),
`s.Usage(ctx)`, `s.Queue(ctx)`, `s.ToolApprovals(ctx)`, and the journal as an
iterator, `for e, err := range s.Entries(ctx)`, whose `Kind` and `Phase`
match `thread.KindTurn`, `thread.PhaseEnd`, … .
`s.Watch(ctx, thread.After(seq))`
follows a session's records from any process, with no lease.
`thread.Title(t)` and `thread.Metadata(m)` set a session's title and
metadata at `Start`, `Fork` and `s.SetInfo(ctx, …)`; the metadata is
merged per key and is attached to the run metadata of every model and
tool call of the session's turns and to every telemetry record and span
the Worker emits; it is never sent to the model provider. Keep personal
data out of it: `Erase` does not reach telemetry already exported. `st.Sessions(ctx, thread.SessionQuery{…})` yields sessions by id,
from their headers (no fold: title, metadata and public id come from
`s.Info`); a host that lists by title or metadata keeps its own index. A `SessionKey` reads as one URL-safe
token (`key.String()`: `id` or `namespace~id`; `thread.ParseSessionKey`),
and `s.Export(ctx, w)` / `st.Import(ctx, r)` move a session whole
between stores (one imported mid-turn is due at once).

A subagent is an agent you give to another agent; a child session is one
run of it with its own history. `weft.Subagent` runs inside the call and
keeps no session, so a crash loses its progress. `thread.Subagent` runs
as a child session, which survives a crash and can wait for a person: it
binds a child definition to a parent definition
as a tool whose input is `{"prompt": …}` and whose result is the child's
final text (with `thread.Async()`, a receipt naming the child). The
model starts a subagent call; code starts a delegation (`Delegate`,
below); either runs in a child session. The call is the parent's:
`thread.ToolPolicy` gives it an approval rule, a quorum or a `Timeout`
from the sealed `weft.CallPolicy` set, judged and audited in the parent
session, and it passes the parent agent's tool middleware. The child
runs its own definition's options; signed-decision flags only tighten.

```go
rd, _ := thread.Define("researcher", researcher)
support, err := thread.Define("support", agent,
	thread.Subagent("research", "Research a question and report findings.", rd,
		thread.ToolPolicy(weft.RequireApproval())))
w, _ := thread.NewWorker(st, support) // also serves researcher's child sessions
```

An `Async` call returns its receipt at once. When its child ends, no
new turn starts in the parent and the parent's model is not told: the
answer is readable through `s.Children(ctx)` and by waiting on the
child's turn. Add `thread.NotifyWhenDone()` to the subagent and the model is
told with a notice, and reads the answer with `<subagent>_result`. A delegation
(`Delegate`) tells nobody: `Send` the parent a message yourself.

`thread.ModelControls` gives the model tools over an `Async` subagent's
tasks, each named after the subagent and taking the task's `id`, the child
session id its receipt names: `research_status` (`queued`, `running`,
`awaiting_approval`, `finished`, `failed: <cause>`, `canceled`, `gone`,
`unreadable: <cause>`), `research_result` (the final text once
finished, else the `SUBAGENT_*` line a sync call reads),
`research_steer` (a message the child reads framed
`[from the parent agent] …`, one per task per model step; an ended task
reads `SUBAGENT_ENDED`) and
`research_cancel`. They reach only this session's own calls of that
subagent (anything else reads `SUBAGENT_UNKNOWN`), are recorded as
ordinary tool calls, and offer a steer or a cancel once however often a
crashed wake runs them. None decides an approval: a child's approvals
stay a person's, and a decision or grant a session offers is kept as
evidence.

```go
rd, _ := thread.Define("researcher", researcher)
support, err := thread.Define("support", agent,
	thread.Subagent("research", "Research a question in the background.", rd, thread.Async(),
		thread.ToolPolicy(weft.NoApproval()),
		thread.ModelControls(thread.ControlStatus, thread.ControlResult, thread.ControlSteer, thread.ControlCancel)))
```

Code delegates too: `s.Delegate(ctx, rd, task, thread.IdempotencyKey(k))`
starts a child session running `rd` and returns the `*Turn` the task
starts there. The key is required: the child's id comes from the parent
and the key, so a retry, from any process, is the same child (after
`Delete` of the child, the same key creates a fresh one and runs the
task again), and the same key with another definition or task is
`ErrConflict`. Any definition may be delegated to (code is trusted; the
model never calls `Delegate`), from a process with no definition or
Worker; a child session cannot delegate (`ErrSubagentDepth`).
`thread.MaxSubagents(n)` on the parent's definition holds back the
subagent calls its model starts while `n` of them run; delegations
neither count toward it nor wait for it.

```go
rd, _ := thread.Define("researcher", researcher)
turn, _ := s.Delegate(ctx, rd, "survey vendors", thread.IdempotencyKey("job-42"))
res, _ := turn.Wait(ctx) // the child's answer: res.Run.Text()
for child, err := range s.Children(ctx) { // subagent calls, then delegations
	if err != nil {
		break // the last element carries the error
	}
	kid := st.Session(child.Key) // the child's handle, no I/O
	_, _ = kid, child.State
}
```

`s.Children(ctx)` lists every child: its `Key`, the `Subagent` and
`CallID` of a model's call (`""` for code), its `Definition`, the
`Turn` the parent started there, that turn's `State`, `Gone` for a
child erased, deleted or unreadable, `Result` (the final text or the
cause), `StopReason` (why its last model answer stopped), `Usage` and the open
`ToolApprovals` of its turn (answered in the child). A subagent call
waiting for a `MaxSubagents` slot lists `TurnQueued`, its child not
created yet: a handle on that child answers `ErrNotFound`; cancel the
parent's turn to settle the call. The parent reports its children's
approvals: `s.ToolApprovals(ctx)` lists its own, then every child's
(`Session` the child, `Parent` the parent); `s.Status(ctx)` counts the
session's own open approvals and those of its subagent calls'
unfinished children (an `Async` child also after the turn that started it ended;
never a delegation's); and a turn blocked on sync subagent calls whose
children all await approval is itself `TurnAwaitingApproval`, its
`Result.ToolApprovals` listing theirs; `Wait` follows those children,
so it returns when the last of them parks.

Approvals (ADR 0021) make the core's run boundary durable: a gated call
parks as a tool approval in the journal, `ToolApprovals(ctx)` survives
restarts, and its handle, by id in any process, records the answer and
the turn continues — the decision chain (session deny grants, the
tool's approval rule, session allow grants, then the park) runs before
anything parks; a rule's verdict is recorded (`Via` `rule`):

```go
turn, _ = s.Send(ctx, weft.User("Deploy to prod."))
res, _ = turn.Wait(ctx)                    // res.ToolApprovals: the gated calls
open, _ := s.ToolApprovals(ctx)             // a read: ctx, and an error when the store cannot answer
a := st.ToolApproval(open[0].ID)            // a handle by id: no I/O, any process
_ = a.Approve(ctx, thread.Actor("user:1")) // one inbox row; ErrApprovalClosed once another answer closed it
res, _ = turn.Wait(ctx)                     // waits for the wake that applies it

id, _ := s.Grant(ctx, thread.Grant{         // "always allow go test": the run tool has weft.AllowAlways()
    Tool: "run",
    Args: []thread.Arg{thread.ArgGlob("/command", "go test*")},
}, thread.IdempotencyKey("allow-go-test"))   // required: a retry is one grant, the same id
_ = s.Revoke(ctx, id)                       // the id is known at once, before any wake

// Decisions that cross a process boundary are signed, and verified under
// the Storage's keyring: every process that decides or wakes passes it.
// This front end runs no Worker (ExternalWorkers): Workers elsewhere,
// built on the same file and keyring, apply what it offers.
key := thread.ApproverKey{ID: "k1", Secret: secret}   // one key is one approver
ring, _ := thread.NewKeyring(key)
signed, _ := thread.SQLite("sessions.db", thread.Keys(kms), thread.ApproverKeys(ring),
    thread.ExternalWorkers())
deploys, _ := thread.Define("deploys", agent,
    thread.RequireSignedDecisions())              // a header flag from Start: every host and every fork enforces it
s = signed.Session(thread.SessionKey{ID: "deploy-7"})
_, _ = s.Start(ctx, deploys)
open, _ = s.ToolApprovals(ctx)                      // what the signer is sent
sd, _ := key.Sign(open[0], weft.ApproveToolCall(open[0].Call.ID)) // pure: no store
_ = signed.ToolApproval(sd.ApprovalID).Submit(ctx, sd)       // verified fail-closed; a replay decides nothing twice
```

Grants match a tool plus argument predicates (`ArgEquals`, `ArgPrefix`,
`ArgGlob`), expire, count uses from the records, revoke, and can deny
outright; among the grants that match a new call, any deny beats any
allow, and in doubt a deny matches. A deny grant refuses every call it matches, whether or not its
tool asks for approval, before its rule is asked;
an allow grant decides only a call that would ask a person (its rule
left it to one), and only of a tool built with `weft.AllowAlways()`. Without
that option a person is asked for every such call and `ApproveAlways` is
refused (`ToolApproval.AllowAlways` tells a screen which it is). The worker notes a grant no
tool of the session can use (`GrantState.Inert`, revised by later calls). A grant decides calls not yet parked: a deny granted after a call
parked does not stop a later approve of that call, whose open approval
is decided by its own answers. A tool built with
`weft.RequireApprovers(n)` needs n distinct signed approvers;
`ApprovalExpiry(d)` (24 h by default) lapses a request nobody decided;
`RequireSignedDecisions()` closes the unsigned door for the session's
whole life. The worker checks an edit's arguments against the tool's
input: arguments it does not take are kept as evidence and the approval
stays open. `thread.OnApproval(fn)`, a Storage option, is told each
open, counted approval and close of an approval a person is asked
about, at most once, by the wake that wrote it (an approval one wake
opened and closed is not told); `s.ApprovalAudit(ctx)` ranges over the approval history from the
records.

Steering (ADR 0019) is what a Send does when a turn is open — the busy
policy, a SendOption of each Send: `BusyQueue` (the zero value and the
default: a turn of its own after the open one), `BusyReject`
(`thread.ErrBusy`), `BusySteer` (into the open turn's next model call),
`BusyInterrupt` (cancel the open turn, run this next) and `BusyRollback`
(an interrupt that also moves the leaf back before the canceled turn).
A known turn is steered and canceled through its handle:

```go
s.Send(ctx, weft.User("wait — metric units"), thread.BusySteer)    // into the open turn
stop, _ := s.Send(ctx, weft.User("stop, do this instead"), thread.BusyInterrupt)
err := turn.Steer(ctx, weft.User("use the canary"))               // a turn that has ended: ErrTurnEnded
err = turn.Cancel(ctx)                                            // keyed by the turn: retry-safe
queued, err := s.Queue(ctx)                                       // turns accepted, not yet started
for _, q := range queued {
	err = s.Turn(q.Turn).Cancel(ctx) // dropped: its Wait returns ErrDropped
}
_, _ = stop, err
```

Compaction (ADR 0020) keeps long sessions inside the window: the older
part is summarized behind a fixed marker, the recent part stays raw,
and the summarized records stay in the journal. It is configured by one
struct, `thread.Compaction(thread.CompactionConfig{...})`: `Window` arms
the automatic trigger, and every layer is replaceable; the
configuration is the definition's, so computing a compaction needs a
Worker:

```go
support, _ := thread.Define("support", agent, thread.Compaction(thread.CompactionConfig{
    Window:       200_000,                          // arms the trigger; ModelWindows per model
    SummaryModel: cheap,                            // nil: the session's model
    Trimmer:      thread.ClearOldToolResults(4),    // stub old tool results before summarizing
    Before:       hook,                             // thread.KeepPlan() / SkipCompaction() / ReplacePlan(p)
}))
worker, _ := thread.NewWorker(st, support)
plan, _ := worker.PreviewCompaction(ctx, s.Key()) // the cut and the summary, no write
s.ApplyCompaction(ctx, plan)                      // or worker.Compact(ctx, s.Key()) for both
s.Uncompact(ctx)                                  // undo is a navigation
```

Compaction runs between turns (`thread.ErrBusy` while a turn is open);
a model step that overflows the window compacts and asks again once.

Erasure: `s.Erase(ctx, thread.Actor(operator))` removes a session's content
and keeps the proof (an erasure record; the records' plain facts stay),
cascading to its child sessions, then destroys the session's secret
when the `KeySource` implements `thread.KeyDestroyer` (else the error
wraps `thread.ErrKeyNotDestroyed`; `thread.Memory()` without `Keys`
holds no secret to destroy) and, on SQLite, checkpoints until
the write-ahead log is clean (`thread.ErrErasureIncomplete` if `ctx`
ends first; the error joins every part that is left). Actors and the
header's `CreatedBy` survive `Erase` (they are plain facts, like ids and
states): name actors by opaque ids, never an email or a name;
`s.Delete(ctx)` removes the session outright, and on SQLite
checkpoints as `Erase` does. Both drop the session's cached content in this process at
once; another process holding it cached drops it at its next access or
within `thread.CacheIdleTTL` (default 5 minutes), its cache bounded by
`thread.CacheBytes`. Agents that use `weft.PrepareStep` are refused
(`thread.ErrUnsupportedAgent`).

`go run ./thread/examples/session` walks a session across a restart on
SQLite, with its instructions in a prompt file; `go run ./thread/examples/refund-plan` has calls wait for
people, lets a tool's approval rule run a small refund at once, answers
a large one with a decision an approval service signs with no store,
and refuses one with a deny grant. Both run offline through a scripted model.

[docs/thread-operations.md](docs/thread-operations.md) is the
operator's and host's guide: stores, leases, the Worker and the push
shape, approvals, recovery, erasure and the errors. What format 8 does
not do yet is listed in [docs/limits.md](docs/limits.md).

`weft/thread` and `weft/journal` are pre-1.0 and **not frozen**: the API
and the stored format may still change between minor versions, each
change recorded in the CHANGELOG with what to write instead. What holds
today: a reader refuses a session of another format (a session written
by weft 0.25 or earlier is a `*thread.FormatError`; finish its open work
on 0.25, it is not migrated) and a critical record it does not know
(`thread.ErrSessionTooNew`), never skipping it.

## The manifest — `weft.json`

One generated, committed, diffable description of every agent and tool
(the code stays the only source of truth; the file is output, never
input). Gate it with a golden test so it cannot go stale:

```go
func TestManifest(t *testing.T) {
    b, err := weft.Manifest(newAgent())
    if err != nil {
        t.Fatal(err)
    }
    wefttest.Golden(t, "weft.json", b) // regenerate: go test ./... -update
}
```

A tool or policy change without regenerating fails `go test`; the diff
is the review artifact. ([ADR 0012](docs/adr/0012-manifest-format.md))

## MCP: both ways

`weft/mcp` (a package over the official Go MCP SDK, aliased
`sdk`) is the bridge in both directions, with no adapter layer — the
tool contract is the same shape ([ADR 0015](docs/adr/0015-mcp-interop.md)):

```go
import (
    sdk "github.com/modelcontextprotocol/go-sdk/mcp"
    "github.com/weftbase/weft/mcp"
)

// Consume: a server's tools as ordinary weft tools. The schema bytes
// cross whole (an enum or oneOf reaches the model as sent), the
// calls forward the model's arguments verbatim, and every remote
// failure is a tool result the model sees — data, never a run error.
tools, err := mcp.Tools(ctx, sess, mcp.Prefix("gh_"), mcp.Policy(
    weft.RequireApproval(), weft.Timeout(10*time.Second))) // say it once for the server; without a choice Tools fails
// A tool the bridge cannot import fails that tool, not the listing:
// the good ones are in tools, the skipped ones are named. Warning or
// stop is your call; a listing failure (transport, ctx) is a plain err.
var skipped *mcp.ImportError
if errors.As(err, &skipped) {
    slog.Warn("mcp: tools skipped", "err", skipped)
    err = nil
}
if err != nil {
    return err
}

// Expose: weft tools — or a whole agent, as one named tool with your
// description — on any MCP server.
srv := sdk.NewServer(&sdk.Implementation{Name: "weft", Version: "0"}, nil)
mcp.AddTools(srv, lookup)                     // only tools with weft.NoApproval()
mcp.AddAgent(srv, agent, "Support agent.")   // exactly one tool: the agent
```

Two warnings the godoc repeats. **A server's tool descriptions are
untrusted content** — they land in your model's tool list, a surface
you did not author; read `Tools()`' output and register only the tools
you mean to offer (`weft.Tools(kept...)`), and change the choice of a single one
with `tool.With(weft.NoApproval())` or `tool.With(weft.RequireApproval())`. **A foreign tool runs sequentially unless its
server marks it `readOnlyHint`** — the conservative reading of an
untrusted hint for a tool whose handler you cannot read.

The loop, the seams, the manifest and `wefttest` treat an imported
tool like any other (it is a `RawTool`); `examples/` for both
directions live in `mcp/examples/` and run offline over in-memory
transports. `TestRoundTripIsLossless` pins the property: export →
import keeps the schema and the answers identical.

## Providers

First-party adapters wrap the vendors' official Go SDKs — weft never
owns an HTTP client — and ship in the framework module. One line
per vendor, one adapter for the OpenAI-compatible long tail (Chat
Completions; see below for OpenAI's own newest models):

```go
import (
    "github.com/weftbase/weft/anthropic"
    "github.com/weftbase/weft/google"
    "github.com/weftbase/weft/openai"
)

openai.Model("gpt-4o-mini")                          // or any compatible server via openai.BaseURL
anthropic.Model("claude-sonnet-5", anthropic.PromptCache())
google.Model("gemini-2.5-flash")
```

`weft/openai` does not speak OpenAI's Responses API. GPT-6 Astra, GPT-6.1
and 6.2 Sol and GPT-6.1 Terra take tools only there, so an agent with
tools cannot run on them yet; GPT-6 Luna and the models from GPT-5.4 on
need `openai.ExtraBody(map[string]any{"reasoning_effort": "none"})`.

Reasoning depth is per run: `weft.Thinking(weft.ThinkingConfig{Level:
weft.ThinkHigh})` — an agent option sets every run's default, a run
option overrides it for one — maps to whatever the provider expresses
(`reasoning_effort`, `budget_tokens`, `thinkingBudget`); adapters
document what they drop. The openai adapter picks the thinking wire
form from the base URL, and sends earlier reasoning back to DeepSeek,
Kimi and GLM, which ask for it; `openai.Dialect` pins both when detection
can't.

Sampling is per run or per step the same way — `weft.Params(weft.
RequestParams{…})` (Temperature, TopP, MaxTokens, Stop, Seed), the
one place they are set: an adapter takes only transport and provider
options (key, base URL, client, retries, idle timeout) — and every adapter carries
`ExtraBody`/`ExtraHeaders`, the caller-wins escape hatch for vendor
knobs weft has no option for. Forcing a step's tool calls is
`weft.ToolChoice` (`any`, a named tool, or `none` with the catalogue
still advertised — the router shape).

**Prompt caching (Anthropic):** `anthropic.PromptCache()` marks the
request's stable prefix edges — the system block, the final tool
definition, the trailing conversation edge — with Anthropic's
ephemeral `cache_control`. Cache writes bill 1.25× and reads 0.1× the
base input price, so a long transcript whose prefix repeats across
steps saves from the second step on; `Usage.CachedInputTokens` and
`Usage.CacheWriteTokens` show it measured. The prefix is the caller's
to keep stable: a `PrepareStep` that trims messages invalidates the
trailing breakpoint on purpose, and `weft.ToolChoiceNone` is how you
forbid calls on a final step without dropping the tool definitions —
and the cache prefix they anchor — from the request.

Every adapter passes the same executable contract
(`wefttest/conformance`): streaming tool-call fragments are assembled
into whole calls and — where the provider streams fragments at all
(`Caps.ToolArgDeltas`; Google's calls arrive whole) — also surface live
as `ToolArgsDelta` progress, provider errors pass through unchanged
for `errors.As`, cancellation surfaces as `ctx.Err()`, a stalled
stream fails with `ErrStreamIdle` while a slow-but-streaming one never
does (both are pinned cases), and `WEFT_MODEL_REQUESTS=deny` refuses
every self-built client's call before any network I/O — test suites
that must stay offline get loud failures, not surprise bills.
([ADR 0013](docs/adr/0013-adapter-contract.md))

## The rules that matter

- **Tool error = data; run error = Go error.** A failing (or panicking)
  tool becomes a result the model sees; siblings keep running. Only model
  failures, cancellation, and step exhaustion reach the caller, as
  `*RunError` with the partial transcript attached. ([ADR 0002](docs/adr/0002-error-model.md))
- **Messages are role + typed parts**, with a versioned JSON contract:
  every part carries a `type` discriminator and transcripts round-trip
  through `encoding/json`. ([ADR 0001](docs/adr/0001-message-model.md))
- **Tools are generic functions** whose schema derives from struct tags,
  shape-compatible with the official Go MCP SDK. ([ADR 0003](docs/adr/0003-tool-contract.md))
- **Concurrent tool events carry a total order** (`Seq`), assigned and
  emitted atomically, so streams replay exactly. ([ADR 0004](docs/adr/0004-event-ordering.md))
- **Parallel by default, bounded (4)**; tools always *start* in call
  order; `weft.Parallelism(1)` runs them one at a time for shared state,
  `weft.Sequential()` on a tool runs that tool alone in its step;
  `weft.Parallelism(n)` for anything else.
- **One rule for option values**: `0` means the default; a negative or
  out-of-range value is refused, never ignored. `New`, `Tool` and an
  option constructor panic on one (`weft.MaxSteps(-1)`,
  `weft.Name("bad name!")`); a run option fails the run with
  `ErrInvalidRunOption` before any model call. The zeros that mean
  "none" say so in their godoc (`Timeout(0)` on a tool,
  `MaxResultBytes(0)`).
- **String tool outputs are sent verbatim**, everything else as JSON.
- **Every run has an id** (`RunStart`, `Run.ID()`, `RunResult.ID`); every
  tool call can learn its own via `weft.CallFromContext(ctx)`.
- **Truncation is visible, never silent**: a `max_tokens` finish is
  recorded on `RunResult.StopReason` (the run still succeeds — callers
  decide what truncated text means); a `max_tokens` step *with* tool
  calls executes none of them — each gets a visible failure and the
  model retries with a full budget; and oversized tool results are
  capped (64 KiB by default, `weft.MaxResultBytes(n)` to change, `0` to
  disable, per tool or per agent) with a marker the model sees.
- **Two behavioural seams, one observation tap.** `WrapModel` and
  `WrapTools` change; `Tap` sees. A third seam needs an ADR.
  ([ADR 0006](docs/adr/0006-seams.md))
- **A hung tool never hangs the run**: `weft.Timeout(d)` on a tool or
  agent turns an overdue call into an error result and moves on.
- **The Model stream contract is enforced**: a stream that ends without
  `ModelFinish`, continues after it, carries a tool call with an empty
  ID or name, or panics fails the run wrapping `ErrModelContract` — a
  broken adapter cannot corrupt a transcript.
- **One dependency** in the core module (`weft/core`): the OTel API
  (trace and logs — ADR 0016, ADR 0024), a no-op until an SDK
  registers — zero-config instrumentation, the core's single exception
  (ADR 0016). The vendor SDKs, the OTel SDK and its
  exporters and the SQLite driver are dependencies of the
  framework module, never of `core` (ADR 0027).

## Layout

```
facade.go             the framework's root package: generated aliases and wrappers over core
core/                 the loop, a module of its own (go.mod; its one dependency is the OTel API):
  message.go            message model (roles, parts, versioned JSON)
  errors.go, env.go     error model (sentinels, RunError, kill switch)
  tool.go, schema.go    tool contract, per-tool policy, schema reflection
  output.go             structured output (Output, GenerateAs, OutputOf)
  model.go              provider seam (streaming-first Model interface)
  events.go             sealed run-event set
  agent.go, run.go      agent construction options, run/stream/result
  loop.go               the loop: model call → tool chain fan-out → repeat; approval resume
  mw/                   reference middleware: Retry, Fallback, Log, RepairJSON, Files, Audit, MapErrors
  wefttest/             scripted mock model + the conformance suite
mw/, wefttest/        the framework's facades over core/mw and core/wefttest (generated)
internal/facadegen/   the facade generator (internal/cmd/genfacade runs it under go generate)
openai/               OpenAI Chat Completions (+ compatible servers)
anthropic/            Anthropic Messages (thinking, signatures)
google/               Gemini via genai
thread/               sessions on the step journal, subagents and child sessions
thread/threadtest/    the test kit: RunWorker, a Clock the test moves (WaitArmed), WaitIdle
journal/              format 8: records, the Store interface, export; memstore/, sqlitestore/, journaltest/
internal/engine/      the journal engine thread drives (fold, plan, wake)
otel/                 the observability pipeline: destinations, content policies, heartbeats
mcp/                  MCP both ways: consume a server's tools, serve an agent
eval/                 evals: case files played with the real model, no tool runs
version/              the one version string
examples/             runnable examples (getting-started, approval, evals, otel;
                      per-adapter: <adapter>/example)
docs/adr/             decision records for the contracts
```

Two Go modules (ADR 0027): the root is the framework — every directory
above except `core/` is a package of it — and `core/` is the loop
alone. A release is two tags, `core/vX.Y.Z` then `vX.Y.Z`, and the
root requires `core` at that exact version with no replace; `go.work`
joins them for development. The root package, `mw`, `wefttest` and
`wefttest/conformance` are generated facades over `core`
(`make generate` after changing core's exported API). The platform —
the server, its store, the Console, the `weftbase` CLI and the client
module — is the weftbase repository; nothing here imports it (`make layering`, CI's
`layering` job).

## Development

```sh
make check  # the local gate: vet, lint, layering, test
make build  # go build every workspace module
make test   # go test -race over every workspace module, one invocation
make vet
make lint   # golangci-lint (CI uses .golangci.yml)
make fmt
make layering  # nothing here imports weftbase
make tidy      # go mod tidy in every module
make generate  # regenerate the facades after changing core's API
make tools     # install the pinned apidiff
make live      # adapter conformance against real keys (-tags live)
make offline   # the suites with WEFT_MODEL_REQUESTS=deny
make examples  # run every example program offline
make extstore  # a journal store outside the module passes the store suites
make apidiff   # public API of the framework module vs the last tag (reported)
make apidiff-core  # core vs its last core/v* tag (enforced)
make apidiff-all   # every workspace module vs its own last tag (CI runs it)
make apidiff-selftest  # the apidiff gate catches a planted break
make fuzz      # core's fuzz targets, 10 s each; FUZZTIME=1m make fuzz for longer
make fuzz-journal  # the journal's and the engine's fuzz targets
make stress    # the race suites under load (STRESS_PKGS, STRESS_COUNT)
make soak      # the nightly race soak of thread, journal and the engine
```

Requires Go 1.26 or newer; the current and previous Go releases are
supported and both are tested in CI. A fuzz crasher fails CI, its
input is uploaded, and the fix PR commits it under `core/testdata/fuzz/` as
a regression seed — the existing `FuzzRepair` seed got there that way.

### Testing

[docs/testing.md](docs/testing.md) covers every kind of test weft
runs: unit and contract tests, the offline gate, fuzz, stress, the
nightly soak, and the release checklist (the platform's gates are
weftbase's). This section is about testing *your* agents.

In reach order: script the dialogue with
`wefttest.Script(wefttest.ToolCalls(...), wefttest.Say(...))` —
offline, deterministic, no key; compare bytes with `wefttest.Golden`;
and when the question is "what does my agent do with what the model
*actually* said", record once and replay forever:

```go
func model(t *testing.T) weft.Model {
    if os.Getenv("WEFT_RECORD") != "" { // the suite's own switch; wefttest never reads it
        return wefttest.Record(t, "testdata/replay", openai.Model("gpt-5", openai.APIKey(key)))
    }
    return wefttest.Replay(t, "testdata/replay")
}
```

Fixtures are pretty JSON a reviewer reads in a diff — re-recording is
the review (ADR 0017). The adapters' own wire-format parsing is proven
by `wefttest/conformance` against recorded `.sse` fixtures, not by
replay (ADR 0013).

**API stability is enforced, not aspired to.** CI runs
`scripts/apidiff.sh` over both modules, each compared against its own
last tag. For `core` (the last `core/v*` tag) any incompatible change
fails the build. Pre-1.0, a deliberate source-compatible evolution
(widening a return type to a superset interface, adding a trailing
variadic) can be acknowledged by adding apidiff's exact line to
`core/.apidiff-allow` with a justification; the file is emptied at
each tag. Renaming or removing an exported symbol always fails. The
framework module holds the pre-freeze layers — `thread`, `journal` and `otel` —
so the gate reports its incompatible
changes instead of failing, and such a change makes the next tag a
minor bump with a breaking CHANGELOG entry.

## Roadmap

1. ~~First provider adapters~~ — **done** (OpenAI + compatible servers,
   Anthropic, Google; ADR 0013).
2. ~~The two middleware seams~~ — **done** (`WrapModel`/`WrapTools`,
   package `mw`, the approval boundary; ADR 0006, ADR 0007).
3. ~~Loop refinements~~ — **done** (subagents as tools, `ModelRetry`,
   usage limits, loop detection, `PrepareStep`; ADR 0014).
4. ~~MCP interop~~ — **done** (consume and expose; ADR 0015). ~~Core
   observability~~ — **done** (OTel spans + slog lines; ADR 0016).
5. The satellites: ~~`store`~~ — **removed** (ADR 0024).
   ~~`thread`~~ — **shipped** (sessions, branching, compaction,
   approvals, steering, child sessions; ADRs 0019–0022; the sandbox, ADR 0023,
   was abandoned), now on the format-8 step journal
   ([ADR 0034](docs/adr/0034-journal-format-8.md)). Pre-1.0 and not
   frozen: a field trial in real use comes before any API or format
   freeze.
   ~~`otel`~~ — **done** (ADR 0024: the recorder). Since 0.21 the
   platform is its own repository, weftbase (being rebuilt; only its
   client module is tagged).

## License

MIT — see [LICENSE](LICENSE).
