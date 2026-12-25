# weft — guide for coding agents and contributors

This file is the shortest accurate description of the package for anyone
(human or model) writing code with or inside weft. The godoc is the
authority; this is the map.

Two Go modules (ADR 0027). `github.com/weftbase/weft` is the framework:
the root package is the loop, and every layer below — `openai`,
`anthropic`, `google`, `mcp`, `mw`, `wefttest`, `prompt`, `thread`, `eval`,
`journal` (+ `memstore`, `sqlitestore`, `journaltest`), `otel`,
`version` — is a package of it, one version, one `go get`; the journal
engine `thread` drives is `internal/engine`. The platform (the
`weftbase` server, its store, the Console, the CLI, and the client
module with `client/exporter`) is its own repository,
`github.com/weftbase/weftbase`: it imports weft, never the reverse. `github.com/weftbase/weft/core` is the loop alone (plus
`core/wefttest` and `core/mw`), the module to import when nothing else
is wanted; its only dependency is the OTel API. The root package, `mw`,
`wefttest` and `wefttest/conformance` are generated facades over
`core` — every name an alias of or a wrapper around the same name there
(`weft.Agent` is `core.Agent`) — so inside this repo the layers import
`core`, examples and user code import `weft`, and `make generate`
follows any change to core's exported API.
`core/seam` holds core's engine seams (manual dispatch, the run options
and park rules a durable host passes, the tool facts it reads; block 3
lists them): functions over a hook table core fills at init
(`core/internal/seamhook`), for weft's engine (`internal/...`,
`thread`), `mcp`, `core/mw`, the model adapters and the Weftbase
platform only; no facade mirrors it, `make layering` fails when an
example or a user-facing package imports it, or when it imports more
than core, OpenTelemetry's trace API and the standard library, and
`TestNoSeamOnThePublicSurface` (root) fails when a seam name reappears
on `core`'s or the facade's surface.

## Using weft (the whole API on one screen)

```go
// 1. A tool is a plain function. Schema comes from the input struct's tags.
type LookupInput struct {
    OrderID string `json:"order_id" jsonschema:"the order to look up"`
}
lookup := weft.Tool("lookup_order", "Look up an order by ID.",
    func(ctx context.Context, in LookupInput) (Order, error) { // string Out → verbatim; other Out → JSON
        call, _ := weft.CallFromContext(ctx) // RunID, Step, CallID, Name
        return db.Find(ctx, in.OrderID)
    },
    weft.Timeout(5*time.Second),   // per-tool policy: deadline → error result
    weft.MaxResultBytes(0),        // this tool's output is never capped
    weft.StrictInput(),            // undeclared argument fields are rejected
    weft.NoApproval(),             // REQUIRED choice: this, RequireApproval, ApprovalRule or RequireApprovers
)
// Every tool says if it needs approval (no default). Missing: New panics (text of weft.ErrNoApprovalChoice, all such tools
// named), thread.Define and mcp.Tools return an error, mcp.AddTools panics; a ToolSource's or PrepareStep's tool fails the
// run (a session's wake, before its lease: nothing written, Run logs it and tries again once per lease TTL) and never runs.
// Beside an option that asks, or AllowAlways, NoApproval panics; in tool.With it replaces them, and they replace it.
// weft.Subagent and thread.Subagent (in ToolPolicy) choose too; weft's own tools (Output's, a subagent's controls, AddAgent's) need no choice.
// A tool that pays, sends or deletes: RequireApproval or ApprovalRule, not NoApproval.
// Bad arguments are ErrInvalidToolInput results naming the field:
//   INVALID_INPUT: tool "lookup_order": field "days": expected integer, got string
// Look-alike keys (one key twice in an object, a schema's key in another case) and data after the JSON are refused
// the same way for every tool, RawTool too, before a grant, the approval rule, a person or the handler reads them.
// Give the model a code to branch on; the cause stays in logs:
//   return "", &weft.ToolError{Code: "ORDER_NOT_FOUND", Message: "order 42 does not exist", Err: err}
// Ask the model to fix its arguments; the loop counts and bounds it:
//   return "", weft.ModelRetry("date must be ISO-8601")   // RETRY: … (MaxModelRetries, default 3)
// More per-tool options: weft.Sequential() (a barrier: runs alone in its step), weft.ApprovalRule(fn) (fn(ctx, call) weft.Verdict: AutoApprove,
// AutoDeny(reason), AskApprover; one rule per tool, a second panics), weft.RequireApproval() (the always-ask rule),
// weft.RequireApprovers(n) (n distinct approvers, 1..MaxApprovals, else a panic; n > 1 needs a session),
// weft.AllowAlways() (beside RequireApproval or ApprovalRule: a person may answer "always" and allow grants count; off by default;
// panics on a tool that never asks or needs n > 1 approvers; a rule or n > 1 given in With takes it away unless With gives it again),
// weft.PromptSnippet("…"), weft.Idempotent() (the side-effect class for
// re-runs: a tool with neither class is never re-run when in doubt — substitute-or-park, never silently re-fired;
// weft.IdempotentByKey(): the handler deduplicates on call.IdempotencyKey, so a recovery may retry it
// with the same key — at least once, deduped by key; weft.NotIdempotent(): the default, stated, to take back a
// class from shared defaults or mcp.Policy; the last of the three wins), weft.Reconcile(func(ctx, key) (found bool, result string, err error))
// (ask the system of record; the core loop never asks it — weft/thread's journal engine does, on recovery),
// weft.WrapTools(mw...), weft.WrapHandler(mw...) (this tool's own middleware, inside the agent's WrapTools,
// reached only by a call allowed to start: it counts as the handler).
// tool.With(opts...) → a copy with more options, the original unchanged (the last option wins; an approval
// rule given there replaces the tool's): the per-tool override for tools you did not build (mcp.Tools').
// weft.ReportProgress(ctx, data) in a handler → a live weft.ToolProgress event (Run.Events, Tap) between the
// call's ToolStart and ToolFinish; never seen by the model, not recorded by weft/otel; under weft/thread a live
// event of Turn.Events (Seq 0) to the readers on the Worker's Storage at that moment, never stored or replayed;
// Data past the call's result cap is dropped and counted (DroppedBytes); a no-op after the call's ToolFinish.
// Unknown outcome (ADR 0032): a tool that is not Idempotent whose handler started and gave no answer
// (its Timeout, a cancel, a panic) reads "OUTCOME_UNKNOWN: …" (weft.CodeOutcomeUnknown), never "timed out";
// a handler that cannot tell whether its effect happened returns an error wrapping weft.ErrOutcomeUnknown.
// Dispatching a call by hand (seam.CallTool, seam.ServeCallAs, seam.ServeCallGated; seam.AnswerCall: an answer function in the tool's place) is an
// engine seam in github.com/weftbase/weft/core/seam, for a host that drives the loop itself (weft/thread,
// weft/mcp, Weftbase); app code never imports it, and the weft facade does not re-export it.

// 1b. Tools defined outside Go source: explicit schema, raw args.
//     weft.RawTool("parse_invoice", "…", schema, func(ctx, raw) (string, error), weft.NoApproval())
//     A registry that changes mid-run: the loop re-fetches per step, a session once per wake.
//     weft.ToolSource(func() []*weft.ToolDef { return reg.Tools() })

// 1c. Delegate to another agent: a tool whose handler runs it.
//     weft.Subagent("research", "Research a topic in depth.", researcher, weft.NoApproval(), weft.Timeout(2*time.Minute))
//     It runs inside the call and keeps no session; thread.Subagent (Sessions, below) runs as a child session.
//     Child events arrive as weft.Nested{CallID, Event} (in a thread session live only, Seq 0: Tap, Turn.Events); usage rolls into res.Usage.
//     Only a Subagent child carries weft.parent.run.id / .call.id; any other run started on
//     a tool ctx (a Generate in a handler) carries
//     weft.caller.run.id / .call.id — a link, not parenthood (record contract §2).

// 1d. MCP, both ways (package weft/mcp; alias the SDK as sdk):
//     tools, _ := mcp.Tools(ctx, sess, mcp.Prefix("gh_"), mcp.Policy(weft.RequireApproval())) // a server's tools as weft tools (RawTool; schema verbatim)
//       // Policy must hold the approval choice for the whole server (else ErrNoApprovalChoice); one tool differs: tool.With(weft.NoApproval())
//       // the tools end with sess: to keep them over a server restart, open a new session (docs/mcp-recipe.md)
//     mcp.Tools(ctx, sess, mcp.Server("github"), mcp.Transport("stdio"), mcp.Policy(…)) // name the server for the record: Origin
//       "mcp:github" (the tools record's source, execute_tool's weft.tool.origin), source_detail, skipped[]
//     mcp.AddAgent(srv, agt, "Support agent.")              // an agent as exactly one MCP tool, a Subagent: its own
//       tools run inside its runs, under its chain, never listed; a park answers SUBAGENT_PENDING (no approval channel);
//       serve tools individually with mcp.AddTools(srv, tools...) (no agent chain; only tools with NoApproval, others panic;
//       the handler's Call carries the client's _meta key ai.weftbase/idempotency_key and attempt, id derived from the key)
//     Every imported tools/call sends its Call.IdempotencyKey in _meta (ai.weftbase/idempotency_key); an answer lost after sending is ErrOutcomeUnknown — OUTCOME_UNKNOWN unless the tool is
//     Idempotent; a call that provably never left is a plain "mcp: …" failure; with no deadline a call is bounded
//     at one minute (a Policy Timeout replaces it; Policy(weft.Timeout(0)) lifts it; in a thread session the call's own deadline bounds it: its Timeout, else 5 minutes). mcp.CallerMeta() adds the caller link (traceparent + ai.weftbase/caller; AddAgent and AddTools apply it
//     with seam.WithCaller(ctx, seam.Caller{RunID, CallID, Span}) — a remote link, never parenthood).

// 2. An agent is a value. Build once, run many times, concurrently.
agt := weft.New(model,                       // any weft.Model (adapters, or wefttest.Script)
    weft.Name("support-bot"),                // on RunStart.Agent; weft.Manifest requires it
    weft.Instructions("You are a support agent."),
    weft.StopWhen(weft.HasToolCall("submit")), // intended end (optional)
    weft.MaxSteps(20),                         // safety budget → ErrMaxSteps (default 10)
    weft.UsageLimit(weft.Usage{OutputTokens: 50_000}), // token budget, subagents included → ErrUsageLimit
    weft.DetectLoops(5),                       // identical steps → ErrLoopDetected (off by default)
    weft.PrepareStep(trim),                    // the one loop knob: rewrite the request per step (messages, tools, system)
    weft.Options(Orders(svc)),                 // compose options: a plugin is func(deps) weft.Option
    weft.MaxResultBytes(64 << 10),             // tool-result cap (default 64 KiB; 0 = off)
    weft.Timeout(30*time.Second),              // default per-call deadline (none by default)
    weft.Parallelism(4),                       // 1 = one call at a time (a tool alone: its weft.Sequential())
    weft.Thinking(weft.ThinkingConfig{Level: weft.ThinkOff}), // reasoning default (adapters map what they can)
    weft.ToolChoice(weft.ToolChoiceConfig{Mode: weft.ToolChoiceAny}), // force a tool call every step (Named/None too; PrepareStep can rewrite per step)
    weft.Params(weft.RequestParams{Temperature: ptr(0.2)}), // per-run/step sampling (TopP, MaxTokens, Stop, Seed; nil = construction default; a negative MaxTokens is refused at New or per run; one a PrepareStep sets fails its step)
    weft.Tap(func(ctx context.Context, ev weft.Event) {...}), // observer: sees every event, changes nothing
    weft.OnRunEnd(func(ctx context.Context, res *weft.RunResult, err error) {...}), // outcome observer: once per run, even on failure — pair it with Tap to record runs yourself
    // weft.OnMessages(func(ctx context.Context, step int, msgs []weft.Message) {...}) is a RunOption — pass it to Generate/Stream, not New:
    //   the transcript observer — exact messages as they join, for incremental persistence
    // In any observer: weft.AgentFromContext(ctx) → the running *Agent (nil outside a run); agt.Logger() → the run lines' sink;
    // agt.LoggerProvider() / agt.TracerProvider() — the providers a satellite reporting beside the runs reads (weft/thread; with seam.ContentCapture).
    weft.TracerProvider(tp),                   // OTel spans: invoke_agent › chat / execute_tool (default: the global provider; no-op until an SDK registers)
    weft.LoggerProvider(lp),                   // OTel records through the Logs API (ADR 0024): events, deltas, transcript batches; same default
    weft.Content(true),                        // records carry content: true always, false never; default: as the logger's Enabled answers
    weft.Logger(logger),                       // one Debug line per run, model call, tool call (default: slog.Default, silent unless Debug is on)
    weft.WrapModel(mw.Retry(), mw.Fallback(backup)),           // model seam: first listed = outermost
    weft.WrapTools(mw.Audit(logger), mw.MapErrors(nil)), // tool seam, same rule (refusing a call is its rule's AutoDeny)
    lookup,                                    // tools are options
    weft.Tools(mcpTools...),                   // a slice of tools as one option (nil, a duplicate name or no approval choice panics)
)
// A ToolMiddleware is func(next weft.ToolCaller) weft.ToolCaller; a
// ModelMiddleware is func(next weft.Model) weft.Model. Middleware that
// verifies something puts it on ctx before next; handlers read it via a
// typed accessor (ExampleWrapTools_context). docs/life-of-a-call.md
// shows where every phase sits — phases are docs, seams are code.
// Inside the model chain, weft.ReportFromContext(ctx).Attempt(weft.AttemptInfo{…}) / .Raw(…)
// reports an attempt (an `attempt` span under `chat`) — reporting, not a seam;
// a no-op outside a run's model call; mw.Retry/mw.Fallback use it, adapters may
// (AttemptInfo.Layer: weft.AttemptLayerFallback on mw.Fallback's backup request,
// the span's weft.attempt.layer — what a reader's fallbacks counter keys on;
// AttemptInfo.Wait / .HTTPStatus: weft.attempt.wait_ms, http.response.status_code — mw.Retry fills both;
// weft.AttemptLayerRetry marks mw.Retry's retried requests). .Repair(weft.RepairInfo{…}) reports
// arguments a model middleware repaired (mw.RepairJSON: a weft.repair event on chat, the call's
// weft.tool.args_repaired). Inside the tool chain, weft.ToolReportFromContext(ctx).Denied(by) /
// .Masked(err) say what a tool layer decided (weft.tool.denied_by — the layer's own word —
// weft.tool.error_masked — mw.MapErrors, the hidden error's kind); a no-op outside a dispatched call.
// The onion is in the manifest: model_middleware / tool_middleware outer to inner and hooks;
// a model layer may describe itself with the optional Describe() weft.MiddlewareInfo.
// An adapter declares how a thinking level goes out with the optional method
// ThinkingWire(weft.ThinkingConfig) string (the request record's thinking.wire; found by Unwrap).

// 2a. Instructions from a checked file (package weft/prompt): a Markdown text with declared values.
//     prompts/support.md:  ---\nvalues:\n  customer: string\n  tone: {type: string, default: friendly}\n---\nYou help {{.customer}}. Be {{.tone}}.
p, err := prompt.Load(prompts, "prompts/support.md")             // an embed.FS; prompt.Parse(name, source) from bytes
text, err := p.Render(map[string]any{"customer": "Acme"})        // put in exactly as given; no error prints a value
res, err := agt.Generate(ctx, weft.Instructions(text), weft.Prompt("Where is my order?"))
//     Types: string, number, boolean; no default = required. The text is text/template held to {{.name}}, {{if}} / {{else}} / {{end}}
//     with eq ne and or not, comments and {{- -}}. Everything else (range, functions, pipes, undeclared names, a model or
//     tools key) is refused by Load with file, line and reason. p.Version(): "p1:…", an id of text and values;
//     p.Values(): the declarations; Value.Check(v): one value without rendering.
//     The guide, for sessions too: docs/prompts.md.
//     In a session: thread.Define(name, agent, thread.Instructions(p)) and s.Send(ctx, msg, thread.Values(map[string]any{…})) (block 7).

// 3. Run it.
res, err := agt.Generate(ctx, weft.Prompt("Where is order 1234?"))
// Thinking also works per run, overriding the agent default — fast by default, think on demand:
//   agt.Generate(ctx, weft.Thinking(weft.ThinkingConfig{Level: weft.ThinkHigh}), weft.Prompt("..."))
// Per-run configuration (ADR 0024 D5): Instructions/MaxSteps/Parallelism are dual Option/RunOption like
// Thinking; MaxSteps/Parallelism lower only per run — a raise is ErrInvalidRunOption, before any model call.
// One rule for option values: 0 means the default; a negative or out-of-range value is refused, never ignored:
// New, Tool and option constructors panic (MaxSteps(-1), DetectLoops(1), Timeout(-1), Name("bad name!"),
// Params{TopP: 1.5}, mw.MaxRetries(-1), RequireApprovers(0)), a run option fails the run with
// ErrInvalidRunOption before any model call. Zeros that mean "none" say so in their godoc (tool Timeout(0),
// MaxResultBytes(0), mw.BaseDelay/MaxWait/MaxTotal(0)). An agent name is 1-64 bytes of [A-Za-z0-9._:-].
// The adapters' IdleTimeout(-1) panics too (0 switches it off); their MaxRetries(-1) is 0.
// A nil function, middleware or condition given to an option is ignored (a nil handler, rule or tool panics).
// thread's options refuse a value out of range with ErrBadInput (Concurrency, WakeBudget, ...).
//   agt.Generate(ctx, weft.Prompt("..."), weft.Instructions("one-run prompt"), weft.MaxSteps(6),
//       weft.Metadata(map[string]string{"tenant": "acme"})) // on every span and record; subagent runs inherit ("" = none: removes an inherited key)
//   weft.MetadataFromContext(ctx)   // read the merged pairs back (Tap, tool handler, child run)
//   weft.WithMetadata(ctx, kv)      // the context-carried twin of weft.Metadata: pairs for every run started under ctx, the run option winning
//   weft.StripContent(ev)           // the one content-shaping table: what a content-off destination receives
// Engine seams (github.com/weftbase/weft/core/seam; for a host that drives the loop itself — weft/thread,
// weft/mcp, Weftbase's runtime — never app code, never re-exported by weft): run options OnlyTools,
// ParkOn, ParkAllExcept, ReturnCalls, PromptInstructions(text, ref),
// UseTools(ReadTools(agt)); the agent
// option ParkSource (a park set read once per run: Weftbase's breakpoints); WithCaller(ctx, Caller{RunID, CallID, Span}) (a caller in another process); ToolFacts(tool) (what a
// tool's options declared); CallTimeout, ResultCap, Stopped, ContentCapture, HasPrepareStep; ModelRequestsAllowed.
// The call's key is always the run-scoped one (Call.IdempotencyKey); a session's calls use the key in their intent.
// A changed run carries weft.override.hash + weft.override.* on its invoke_agent span (the experiment's fingerprint).
// res.Text(), res.Messages (full transcript), res.Steps, res.Usage, res.ID, res.StopReason, res.ToolApprovals
//   (no StoppedBy on RunResult: what ended the run is RunFinish.StoppedBy and the span's weft.run.stopped_by)
// Cancel with a cause: ctx, cancel := context.WithCancelCause(ctx); cancel(weft.CancelCause("app.shutdown"))
//   — the run fails with a *RunError matching context.Canceled; its invoke_agent span records
//   weft.cancel.cause app.shutdown beside weft.run.stopped_by canceled (any cause with a Kind() string
//   method is named; a deadline reads "deadline"; ExampleCancelCause).

// 3a. Steer a running turn (ADR 0019): a pull source the loop drains at two
//     fixed points — after the tool batch (every call paired with its
//     result), and at what would be the final step, where a delivery
//     redirects into one more step. Never at the approval boundary or
//     after StopWhen: those ends stay ends. Delivered messages are ordinary
//     transcript; non-user roles fail the run with ErrInvalidSteer.
//     Run option only; a Subagent's child run does not inherit it.
//   agt.Generate(ctx, weft.Prompt("…"), weft.Steering(func(ctx, at weft.SteerPoint) []weft.Message { … }))
//   wefttest.SteerAt(0, weft.User("…"))  // the deterministic source, replay-safe

// 3b. Or stream it.
for ev, err := range agt.Stream(ctx, weft.Prompt("...")).Events() {
    if err != nil { return err }            // non-nil at most once, as the last element
    switch ev := ev.(type) {
    case weft.RunStart:      // ID, Model (ModelInfo when the model reports one)
    case weft.ReasoningDelta: // Text (provider reasoning; signatures stay on the part)
    case weft.TextDelta:     // Text
    case weft.ToolArgsDelta: // Name, Args — progress while the model writes a tool call
    case weft.ToolStart:     // Seq, CallID, Name, Args
    case weft.ToolProgress:  // Seq, CallID, Name, Data — what the handler passed to weft.ReportProgress (live only)
    case weft.ToolFinish:    // Seq, CallID, Name, Content, IsError
    case weft.Nested:        // Seq, CallID, Event — a subagent's event, numbered from this run's counter
    case weft.StepFinish:    // Index, Reason, Usage
    case weft.Steered:       // Seq, Step, Messages — delivered by the run's steering source
    case weft.ToolApprovalRequested: // Seq, ID, Call, Approvers, AllowAlways, ExpiresAt — a gated call waits (in place of its ToolStart)
    case weft.ToolApprovalDecided:   // Seq, ID, CallID, Outcome, Actor — a resume's answer, before the call's ToolStart
    case weft.RunFinish:     // Usage, Steps, ToolApprovals (calls waiting for a Decision), StoppedBy (has_tool_call:submit, final_answer, parked, …)
    }
}

// 4. Continue a conversation: feed the transcript back.
res2, err := agt.Generate(ctx, weft.Messages(res.Messages...), weft.Prompt("And order 5678?"))

// 4a. Approval: the tool's rule judges each call first (decision chain: rule, then a person); a call it
//     leaves to a person (AskApprover, RequireApproval) parks (ToolApprovalRequested, no ToolStart); the run
//     ends successfully with res.ToolApprovals set ([]weft.ToolApproval{Call}). A person answers each
//     waiting call with a weft.Decision and res.Resume carries the transcript, the park rule and the
//     link to the parked run (weft.resumed_from); it runs nothing:
//     agt.Generate(ctx, res.Resume(weft.ApproveToolCall(id), weft.DenyToolCall(id2, "why")))
//     weft.EditToolCall(id, args) runs it on the person's arguments (a JSON object; the result starts
//     "EDITED: the call ran with the arguments …"); weft.ResolveToolCall(id, text) /
//     ResolveToolCallError(id, msg) supply the result — the handler never runs. Each answer is echoed
//     as ToolApprovalDecided{ID, CallID, Outcome, Actor} before the call's ToolStart. Exactly one
//     decision per waiting call, checked before any model call: a missing one → weft.ErrUndecided; one
//     for no waiting call, a second for the same call, edit args that are not a JSON object or that the
//     tool would not decode (+ ErrInvalidToolInput; a RawTool takes any object) → weft.ErrInvalidDecision
//     (a *RunError at step 0, nothing ran: resume again with a corrected set). A result resumes once: a
//     second resume of it runs its approved calls again. A rule's answer is a weft.Verdict
//     (AutoApprove(), AutoDeny(reason), AskApprover()): a different type, so neither answer passes
//     for the other. RequireApprovers(n > 1) needs a session: a run offering such a tool fails before
//     its first model call, a resume before it runs any call, with weft.ErrQuorumNeedsSession (ReturnCalls excepted).
//     (A weft/thread session records its decisions in the journal, each under its thread.Actor.)
//     weft.Metadata(map[string]string{"weft.approval.actor": who}) names the decider. A denied call's
//     execute_tool span is zero-length, weft.tool.denied (+ denied_kind denied).
//     A rule's verdict asks nobody (no ToolApprovalRequested); AutoApprove runs the call with Call.Approved set,
//     AutoDeny's reason reads "DENIED: <reason>". A rule that panics or answers after its ctx ended counts as
//     AskApprover. Every dispatch path but ToolDef.Invoke (and seam.InvokeAs) asks it (seam.CallTool, seam.ServeCallAs/Gated: a call left to a person returns
//     ErrApprovalRequired; mcp.AddAgent's runs park it and answer SUBAGENT_PENDING). An ErrApprovalRequired a middleware, gate or handler returns is an ordinary error.

// 4b. Structured output: a submit_output tool with T's schema; the run
//     ends on a valid call. Invalid → ErrInvalidToolInput result, model repairs.
agt := weft.New(model, weft.Output[Verdict](), lookup)
v, res, err := weft.GenerateAs[Verdict](ctx, agt, weft.Prompt("..."))   // ErrNoOutput if none; before any model call when the agent's Output is not Verdict
v, err := weft.OutputOf[Verdict](res)                                    // after Stream + Wait
dec := weft.NewOutputDecoder[Verdict]()                                 // partials while it streams:
//   for ev := range run.Events() { if p, ok := dec.Feed(ev); ok { render(p) } }; dec.Result()

// 5. Describe the fleet: weft.Manifest(agents...) → weft.json (generated,
//    committed, golden-gated; never read back).

// 6. Record runs (package weft/otel — the pipeline is the recorder; block 8 has
//    the full destination menu): otel.Install(dests...) sends every event, delta,
//    transcript record and span as it happens (weft.heartbeat records —
//    otel.Heartbeat(d), default 10 s — keep a quiet run reading running).
//    // weft/otel reads the OTEL_* variables and WEFT_ENV (the dev gate; neither under otel.NoEnv())
//    // and, with nothing configured, records nothing (one INFO line). A Sink export is bounded by its
//    // Timeout (default 2 s: abandoned and counted dropped, never a stalled run); p.Shutdown returns
//    // otel.ErrRecordsLost (a *LossError, per destination) when any record was lost; the resource carries
//    // weft.record.v (the record contract's version). Storing and showing runs is the platform's:
//    // weftbase (github.com/weftbase/weftbase) — exporter.Install()() from
//    // github.com/weftbase/weftbase/client/exporter, the server's OTLP ingest and Console,
//    // `weftbase dev`; see its AGENTS.md. Layering: nothing here imports
//    // github.com/weftbase/weftbase — `make layering` (scripts/check-layering.sh) fails if one does.
//    weft.Metadata(map[string]string{"cwd": wd})  // run option: caller pairs on every record/span of the run
//    // (inherited by subagents; thread sessions stamp weft.session.id,
//    // weft.session.public_id, weft.turn — block 7).

// 7. Sessions (package weft/thread) — the map; godoc is the reference, docs/thread-operations.md the
//    operator's and host's guide, docs/limits.md what format 8 does not do yet, ADR 0034 the format;
//    pre-1.0, API and format not frozen. Every session is a format-8 step journal (package weft/journal).
//    def, err := thread.Define(name, agent, opts...) — a value, no I/O: a named, immutable blueprint checked at once
//    (ErrBadInput naming the option); DefineOptions Aliases(names...) (old names and a 0.26 session's
//    core.Name: the header's ext.agent resolves to the definition by name or alias),
//    Instructions(p *prompt.Prompt) (each run's instructions made from a prompt file, 2a; nil, an agent with weft.Instructions too, or a
//    subagent whose prompt requires a value p lacks, or types one of p's otherwise → ErrBadInput),
//    ApprovalExpiry(d), RequireSignedDecisions(), ModelTimeout(d) (each model call's bound; 0 none; not in agent_rev),
//    and every other session option (approvals, grants, Compaction(CompactionConfig), Subagent, MaxRestarts(n)); repeated → the last wins (subagents add up); def.Name().
//    Every numeric option, of a definition, a Storage or a Worker: 0 is its default, negative or out of range →
//    ErrBadInput naming the option and its range (ShutdownGrace(0) = no grace); a CompactionConfig's numeric fields
//    too, as ErrCompactConfig (also ErrBadInput) naming the field (ClearOldToolResults(0) keeps none).
//    st: thread.Memory() | thread.SQLite(path, opts...) | thread.NewStorage(js journal.Store, opts...) — an opaque
//    *thread.Storage (the store, the one Views every Session/Worker/child/fork on it shares, the keys, the clock; its one
//    write is Import, which copies an exported session in; every other write goes through a Session or Worker; Close is idempotent and waits for the store calls in flight: no store call starts after it, in-flight
//    and later calls wrap ErrClosed, a Wait on it returns ErrClosed; a turn cut off resumes under a Worker on a Storage opened again). StorageOptions: Keys(KeySource) (Secret(ctx,
//    keyRef)); outside memory no Keys → ErrKeyMismatch unless InsecureDerivedKeys(); WithClock(c) (a thread.Clock: store +
//    engine clock, the only clock, no session has its own; NewStorage: engine only); LeaseTTL(d) (every wake's lease, default
//    30 s, the same in every process; 0 = the default, else under 1 ms → ErrBadInput; Memory panics with that error); ApproverKeys(ring) (the keyring every
//    session on the Storage verifies signed decisions under); Actor(id) (the default verified actor of every row offered
//    through it, default "thread"; weft builds no auth; the rule: every write takes an optional thread.Actor(id), else
//    the Storage's: Start, Send, every CommandOption verb (Steer, Cancel, Grant, Revoke, Label, Pin, AddRecord,
//    AddMessage, ApplyCompaction, Uncompact), SetInfo, Branch, Fork, Delegate, an approval's answer, Worker.Compact;
//    the exception is Erase(ctx, by), positional. Start, Fork and Delegate record it as the new session's creator
//    (header ext.created_by → SessionInfo.CreatedBy, only for an Actor named by the call or the Storage's Actor
//    option — the unnamed default writes nothing; a subagent call's child: "weft:<parent id>"; a Start that attaches
//    or a keyed Fork/Delegate retry with another Actor writes nothing, the first creator stays; it survives Erase:
//    opaque ids). Kept on the records the write becomes (Entry.Actor), Send, Steer and Cancel included
//    (turn start, queued, steer, cancel; the note of any refused or dropped command; not authenticated); Fork and
//    Import keep the copied records' actors, Delete records none. Every write but Start and an approval's answer
//    takes thread.IdempotencyKey(k) (Send, Steer, Cancel, Grant, Revoke, Delegate, Label, Pin, SetInfo, AddRecord,
//    AddMessage, Branch, Fork, ApplyCompaction, Uncompact, Worker.Compact): row key = "req:" digest, so the same key
//    and Actor is one row on retry, from any process, before or after the wake, returning the first result (turn,
//    grant id, child, fork); same key + other content (message, target, grant, task, …) → ErrConflict "the
//    IdempotencyKey was used before for a <verb> with other content"; a key names a write within (session, verb,
//    Actor): another Actor (or a Storage with another default Actor) is another write; Fork and Delegate ignore the
//    Actor on a retry (the first creator stays). A command that checks the session first may report that check's refusal on a retry
//    (ErrBusy: retry with the same key later; ErrTurnEnded, ErrNothingToCompact, ErrNoEntry, ErrConflict for a
//    recomputed plan: final, read Entries / turn.FollowUp), never applies twice; a keyed Branch with
//    SummarizeAbandoned is recognised before the summarizer runs (retry → nil, first summary kept). Keys live in the
//    store's inbox, not across Export/Import. Every verb refuses an option thread does not declare (ErrBadInput).
//    Grant and Delegate require it; without one Cancel and Revoke derive
//    theirs ("cancel:" turn, "revoke:" grant), every other write is random (one per call); a verb that creates a
//    session, Delegate's child or a Fork, mints its id from the session and the key: a retry is the same session);
//    CacheBytes(n),
//    CacheIdleTTL(d); ExternalWorkers() (no Worker in
//    this process: writes do not fail with ErrNoWorker).
//    s := st.Session(thread.SessionKey{Namespace, ID}) — a reference: no I/O, never nil, caches nothing; s.Key().
//    created, err := s.Start(ctx, def[, Title(t), Metadata(m), PublicID(id), Actor(a)]) — one atomic create (header with
//    ext.agent = def.Name(), ext.key_check, ext.created_at, ext.created_by, require_signed; info records) → true; the session exists under def's name or
//    an alias → false, nil (the Start options are ignored); another definition → ErrDefinitionMismatch; other keys or an
//    empty secret → ErrKeyMismatch; erased → ErrErased; of two racing Starts exactly one reports true; the options are
//    checked before any read (ErrReservedKey, …), so a call fails alike whether or not the session exists. Every other
//    verb of a never-started session wraps ErrNotFound (Delete succeeds); every verb, Start included, of a key outside the
//    id grammar → ErrBadInput + journal.ErrBadID before any store call. A reference reaches the life that holds the key when
//    the verb runs (reads and writes alike). PublicID is the info key
//    weft.session.public_id (SessionInfo.PublicID). for info, err := range st.Sessions(ctx, thread.SessionQuery{Namespace, After, Limit})
//    (re-rangeable, id order; headers only: per page one List, per session one Stat; Memory scans every session:
//    SessionInfo{Key, Definition, RequireSignedDecisions, Parent, ForkOf, CreatedAt, CreatedBy, Unreadable — ErrSessionTooNew |
//    ErrFormat, yielded and the iteration goes on}; no title/metadata/parent filters: a host keeps its own index,
//    s.Children lists children); key.String() = "id" | "namespace~id" (URL-safe; thread.ParseSessionKey → ErrBadInput
//    on anything else; MarshalText/UnmarshalText; "~" is outside the id grammar, so Start refuses it);
//    s.Export(ctx, w) / st.Import(ctx, r) → key (ErrExists; a session imported with work left (mid-turn, a queued message, an Async call or a child's answer) is left due: one Claim +
//    Release at the store's now, so a Worker's sweep wakes it); for e, err := range s.Watch(ctx,
//    thread.After(seq)) (iter.Seq2[Entry, error]; After = the Seq of the last entry yielded, past the head →
//    ErrBadInput; follows like Turn.Wait/Turn.Events, through the Storage's one shared wait per session: at once through this Storage, the
//    shared Stat poll 100 ms→1 s for writes through another Storage, a lease-only change reads nothing; any
//    process, no lease; ctx's end yields ctx's error; ErrDamaged for a batch that does not chain; one life of the session: ErrNotFound once it is
//    deleted or re-imported, ErrErased after an erased one's records, ErrClosed with the Storage); s.Delete(ctx) / s.Erase(ctx, thread.Actor(operator)) (§ erasure below): the
//    Storage finds (Sessions) and imports, the session acts.
//    Inbox + wake: every write (Send, an approval's answer, Grant, Steer, SetInfo, …) is an inbox row, durable on return,
//    no lease needed; every write and Start refuse a session too new for this build (ErrSessionTooNew) before writing
//    (Send, SetInfo, AddRecord, Grant read one Stat for it; the others check the read they make); a wake (only a Worker wakes) claims the lease, folds the records, runs what they call
//    for, releases with the next wake time. A crash needs no recovery call: the next wake recovers by class.
//    A write a wake applies (Send, an approval's answer, Steer, Cancel, Grant, Revoke, SetInfo, Label, Pin, Branch, AddRecord,
//    AddMessage, ApplyCompaction, Uncompact) through a Storage no Worker was built on → ErrNoWorker before any
//    store call ("build a Worker on this Storage or pass ExternalWorkers()"); NewWorker registers with its Storage
//    for the Storage's life (Run or Wake only alike); per Storage, not per store. A front end whose Workers live
//    elsewhere passes the StorageOption ExternalWorkers() and then starts, sends and reads with no goroutine.
//    Three deployments (docs/thread-operations.md §5): (1) one process, front end + Run: token deltas and reasoning
//    stream (ExampleWorker_Run); (2) front end with ExternalWorkers() + worker processes with Run: a reader elsewhere
//    gets each step's text whole, no deltas, no reasoning (ExampleExternalWorkers); (3) queue-fed/serverless Wake with
//    no Run: a periodic job enqueueing w.Due(ctx) is REQUIRED (it alone finds child sessions, a child's answer to its
//    parent, approval expiries and other wake times, sessions whose worker died, dropped deliveries; each
//    parent-child hop costs up to one interval; ExampleWorker_Wake_queue). Start once at creation, then Send alone (a
//    Start of an existing session costs a listing, a Stat and a key-source call). Memory() lists by scanning: dev only.
//    w, _ := thread.NewWorker(st, defs...) (two distinct definitions of the trees answering to one name or alias, or a
//    store whose Wakes() is nil → ErrBadInput; one definition served at the root and as a subagent's is fine). w.Run(ctx[, Concurrency(64), ShutdownGrace(30s),
//    WakeBudget]) runs every session it serves (in-process Offer fan-out + Wakes.Due sweeps on the Storage
//    clock, 100 ms after a wake that wrote, 1 s idle: wake times (an approval's expiry, a child's deadline) are served by
//    the sweep, within one interval, ≤ 1 s; a wake that wrote brings the next sweep forward, never back; Run reads a
//    key's Stat first and claims only one with a wake time set and no live lease (a row its own wake consumed, or a
//    session another Worker served or holds, costs one Stat, no claim); only Run keeps quiet keys: an empty claim rests
//    its key until the wake time its release set, ≤ 1 s, a failed wake a lease TTL, a refused one a lease TTL; a wake's
//    post-wake work (OnApproval, then the records' flush, bounded by a lease TTL) runs after the lease is released and
//    the key freed, holding only its Concurrency slot; a
//    WakeBudget needs every served definition's ModelTimeout (a DefineOption) in (0, budget], else ErrBadInput; on ctx end stops claiming, waits the grace on
//    the Storage clock, then cancels with the cause weft.CancelCause(thread.ShutdownKind); a cut-off wake waits for its canceled handlers, offers their
//    answers and ends its lease (each store call ≤ 5 s: release, or a 1 ms renew while rows are unread), so the session
//    is due at once; nil on ctx end).
//    again, err := w.Wake(ctx, k[, WakeBudget]): nil = ack (missing or deleted, erased, lease held by
//    another wake, a write fenced by another wake's claim, nothing to do); a lease lost mid-wake on its own timer, or expired on the store's clock with no other claim → ErrLeaseLost, retry;
//    again when the budget ran out with work left (also before the first step, after a slow claim: nothing written, one
//    Warn line; bound how often you wake at once in a row, Run rests the key 1 s), or when the wake met a life created again under the key (it
//    ended the lease it took there: requeue); reads the session after the wake only when the Storage has
//    an OnApproval hook and the wake wrote (≤ a lease TTL; a failed read is logged, the wake's result returned); flushes the
//    Observer (≤ a lease TTL); a Wake whose ctx ends ends its lease as Run's cut-off wake does; Wake keeps nothing
//    between calls. w.Due(ctx) lists every key due by the Storage clock (the store's for Memory/SQLite; a NewStorage
//    clock ahead of the store's lists early, the wake writes nothing), refused ones included. errors.Is(err, ErrNotServable)
//    (ErrUnknownDefinition, ErrKeyMismatch, ErrNoKeyring, ErrWakeBudgetTooSmall, ErrDamaged, ErrSessionTooNew,
//    ErrFormat): Run logs it once per life (ErrUnknownDefinition at Debug, the rest at Warn) and
//    leaves the key out, re-reading its header once per lease TTL (a new life under the key is served); a key Due no
//    longer lists is forgotten. WakeBudget is the push (FaaS) shape: every tool timeout and ModelTimeout must fit,
//    (ErrWakeBudgetTooSmall; so must a tool's timeout plus its rule's bound); a batch's approval rules run at once, the
//    batch reserved its longest rule bound (a batch that does not fit waits for the next wake). A child resolves by its header's agent name through every definition's tree and runs
//    under its own definition's options (a subagent's definition included), never offering that definition's subagents
//    (depth 1); a child's header flags are its parent's or its own definition's (they only tighten); an unresolved
//    child (ErrUnknownDefinition: no claim, re-read per sweep) leaves its parent's sync call to end unknown at its
//    deadline (Timeout, else 24 h). Holding back Wake is how a host
//    decides now and resumes later. No OnDue: a decision offered by a process with no Worker waits for a sweep of Due
//    (Run: ≤ 1 s; a queue-fed fleet calls Due periodically or enqueues the key after deciding).
//    Options are not stored (only the definition's name and RequireSignedDecisions): serve the same definition from
//    every process.
//    Turns: turn, _ := s.Send(ctx, weft.User("…")[, thread.BusySteer, thread.IdempotencyKey(k)]) — ctx bounds the write
//    only; durable on return, runs at the next wake.
//    thread.Values(map[string]any{"customer": "Acme", "vip": nil}) (SendOption; two merge by name) sets values of the definition's prompt with
//    the message: they count from the run it starts (BusySteer: from the next run) and stay set for later runs; nil clears (→ the
//    default). The text is made once at the run's start and stored: a deploy mid-run changes nothing, the next run gets the new file. Send refuses
//    (ErrPrompt + ErrBadInput, nothing stored) a value that is no string/number/bool/nil, > 64 KiB, and, with a Worker of the definition on
//    this Storage, an undeclared name (nil is taken), a wrong type, or a required value missing before anything ran; a run whose text cannot be made ends
//    TurnFailed with ErrPrompt, no model call (its good values stay set). A subagent gets the values its prompt declares, by name, from the
//    run that calls it (set values + defaults used, frozen in the call's record; the model never fills them; a missing one, or one of another type → the subagent's default, else its run fails
//    with ErrPrompt and the parent's model reads SUBAGENT_FAILED); Delegate copies them from the session's newest run (a required one missing → ErrPrompt + ErrBadInput,
//    nothing created; a retry of a stored task keeps the first call's). weft's own errors and logs name values, never hold one
//    (a provider's error may quote the text, also with content off).
//    s.Turn(id) is a handle by id (no I/O; unknown → ErrNotFound on
//    first use); a handle caches no state and works from any process (Send's handle and s.Turn(id) are interchangeable,
//    a steered or refused message included: its steer/note record names its turn, message_turn_id). turn.Wait(ctx) → Result{State, Run,
//    PromptName, PromptVersion (also when the text could not be made; one Warn log line names it), Values (set for the run + defaults used; personal data, not in its JSON), ToolApprovals} is the one wait (on the caller's goroutine, through the Storage's one shared wait per session): at rest = ended, or
//    TurnAwaitingApproval with no decision, cancel or interrupting Send (BusyInterrupt/BusyRollback) of it recorded and not yet applied (a Wait after an answer
//    waits for the applying wake); a turn whose unsettled calls each wait on an approval or on a sync subagent's
//    child that awaits approval is TurnAwaitingApproval too (Wait follows those children: +1 Stat and read each;
//    one running → TurnRunning; Result.ToolApprovals = its own, then theirs, Session = the child); failed/canceled/dropped → error + Result.State (a failed turn's,
//    read from the records, matches the budget's error, or ErrContextOverflow, ErrStreamIdle, ErrUnsupported, ErrModelContract, ErrRunPanicked,
//    ErrModelRequestsDenied and mw.ErrRetryAfterTooLong as a run's does; no other cause is kept but as text); ctx's end → error wrapping
//    ctx's error naming the state and the lease. turn.State(ctx) reads now. TurnState: TurnUnknown, TurnQueued,
//    TurnRunning, TurnAwaitingApproval, TurnAnswered, TurnFailed, TurnCanceled, TurnDropped, TurnSteered (Final();
//    text "awaiting_approval", "steered", …); Result.Run is set whenever a model step ran. Never Result.Run.Resume + Generate: a run outside the session (no signature rule, nothing recorded, the call can run twice). turn.Cancel(ctx[, thread.IdempotencyKey(k)]) (row key "cancel:"+id without a key, the "req:" digest with one: twice is one fact; an
//    ended turn → nil; a queued turn → TurnDropped; a model call in flight is stopped (at once through the Worker's
//    Storage, at the next lease renewal from another process; also a BusyInterrupt/BusyRollback Send); running tools
//    finish first: bound a handler that may hang with weft.Timeout). turn.Events(ctx, thread.After(seq)) → TurnEvent{Seq, Event}
//    rebuilt from the records in any process, following the turn until it ends (through approvals), a sync subagent call's child's
//    RunFinish in weft.Nested; on the Storage whose Worker (Run or Wake) runs the model call, the model's deltas
//    (TextDelta, ReasoningDelta, ToolArgsDelta; Seq 0, never stored or replayed) between the call's StepStart and its
//    answer, through the Storage's in-process hub (every model call streams where a Worker is; a reader joining
//    mid-call gets a StepStart, the text and reasoning so far, then the rest live; in any other process or Storage
//    the step text arrives whole with a Seq, no reasoning). Client rule: a StepStart drops what was shown for its
//    Index; a read about to yield text of a step whose StepStart it did not yield yields it again (Seq 0). The hub
//    holds one copy of each in-flight call's output; a reader > 1,024 live events behind is resynced, never an
//    error (the wake never waits); turn.ID() (=
//    weft.run.id). s.Status(ctx) → Status{OpenTurn, QueueLen, OpenToolApprovals (the session's own open approvals and
//    those of its subagent calls' unfinished children, an Async child also after its turn ended; never a delegation's —
//    s.ToolApprovals lists those too), Head, Leaf (the branch tip), DueSince}: one read of its own records, plus one
//    status read per subagent call's child that has not answered.
//    Send takes no run options.
//    Busy (ADR 0019): per Send, BusyQueue (zero, default) | BusyReject → ErrBusy | BusySteer | BusyInterrupt |
//    BusyRollback (each a SendOption; no session default; last wins; another value → ErrBadInput). turn.Steer(ctx, msg):
//    an ended turn → ErrTurnEnded, nothing offered; a steer racing the end → a follow-up turn (top-level only):
//    f, err := turn.FollowUp(ctx, thread.IdempotencyKey(k)[, Actor(a)]) finds it (ErrNotFound: none, not applied
//    yet, or another turn: its id derives from key, actor and the steered turn; no wait; unkeyed → read Entries).
//    s.Queue(ctx) → []QueuedTurn{Turn, Message}; no ClearQueue: s.Turn(q.Turn).Cancel(ctx) each.
//    Reads: every read takes ctx and returns its error, never an empty answer for a failed read (one prefix per
//    verb: "thread: entries of …"; ErrNotFound deleted, ErrErased, ErrClosed, ctx's error, ErrDamaged, ErrSessionTooNew when its min_reader is above this build); each costs
//    one Stat on an unchanged session (Usage: O(children): one List, one Stat per child). s.Info(ctx) → SessionInfo{Key,
//    Definition, Parent, ForkOf, CreatedAt (header ext.created_at: the Storage clock at Start, a fork's or
//    child's own creation, Import keeps the source's; zero when the header records none (created before 0.27, or a
//    zero clock: the key is omitted) or a malformed value; informational), CreatedBy (header ext.created_by: the
//    creating call's actor; "" when none), PublicID,
//    RequireSignedDecisions, Title, Metadata}; s.Messages(ctx) (what the model sees next); s.Usage(ctx);
//    s.Customs(ctx); s.Grants(ctx); s.ToolApprovals(ctx); s.UnknownCalls(ctx); s.Path(ctx, id); for e, err := range s.Entries(ctx[,
//    thread.After(seq)]) (iter.Seq2[Entry, error], the one iterator rule; Entry{Seq, ID, Parent, At, Kind, Phase, Step,
//    Turn, Actor, ActorKind, PromptName, PromptVersion (of a turn start or adopt that stored a text, or of the end of a run whose text could not be made), Status, Target, Label}: Parent the entry it follows in the tree, Target what a leaf, label
//    or pin points at, Label a label's name; heads and payloads are in s.Export); an erased session's Entries and
//    Watch yield the records that remain (Label "") then ErrErased, its bounded reads are ErrErased; Kind/Phase match
//    thread.KindTurn, thread.PhaseEnd, … (journal's values; user code never imports journal for them).
//    Tree: s.Branch(ctx, id[, SummarizeAbandoned(fn), Actor(a), IdempotencyKey(k)]) (BranchOption; a keyed retry is
//    recognised before the summarizer runs: nil, the first summary kept), fork, _ := s.Fork(ctx, id[, Title(t), Metadata(m), Actor(a), IdempotencyKey(k)])
//    (ForkOption; id ends an append; a reference under a minted id: with a key, from the origin and the key, so a retry
//    is the same fork, the same key at another record or with another Title/Metadata ErrConflict; without one a fresh id
//    each call; own keys, origin's flags, namespace and definition, no public id, the origin's title and metadata at the
//    fork point with Title replacing and Metadata merged over them, written as info records in the one Import that
//    creates the fork; unfinished calls pinned unknown; a fork with a turn open or a queued message is left due, so its expiries and wakes
//    happen), s.Label, s.Pin, s.SetInfo(ctx, Title(t), Metadata(m)[, Actor, IdempotencyKey]) (InfoOption; absent =
//    unchanged, metadata merged per key, neither → ErrBadInput; "weft." keys → ErrReservedKey (also ErrBadInput); a
//    key 1–128 bytes, a value ≤1024 bytes (core's call-metadata limits), valid UTF-8, one record ≤ the payload cap;
//    the same checks at Start and Fork; the session's stored metadata, its public id and identity keys are attached to
//    every model/tool call's run metadata and every telemetry record and span of its turns, never sent to a model
//    provider or MCP server; no personal data in it: Erase does not reach exported telemetry), s.AddRecord / AddMessage (reject "weft/" kinds; a repeat adds again).
//    Compaction (ADR 0020): one DefineOption, thread.Compaction(thread.CompactionConfig{Window, ModelWindows,
//    ModelReserves, Reserve, KeepRecent, Trigger, MinTurnsBetween, MaxPerSession, Estimator, NoReRunOnOverflow,
//    SummaryModel, SummaryPrompt, SummaryInstructions, SummaryMaxTokens, Summarizer,
//    Trimmer (thread.ClearOldToolResults(n)), Before (thread.KeepPlan() | SkipCompaction() | ReplacePlan(p): no
//    summarizer asked; the trigger's plan replaced is reason hook), After, Failed, CheckSummary}) — zero is the
//    default (Window and ModelWindows unset: no trigger, no trimmer; an overflowing step compacts and asks again once
//    unless NoReRunOnOverflow); an automatic one takes ModelTimeout at most, hooks included, and under a WakeBudget
//    leaves the model call its time: past that it fails (Failed) and the step is asked; the last Compaction wins whole; Define refuses a field that cannot work
//    (ErrCompactConfig naming it). One planner: the trigger, the overflow re-run and
//    plan, _ := w.Compact(ctx, key[, thread.SummaryInstructions("…"), thread.Actor(a), thread.IdempotencyKey(k)]) /
//    w.PreviewCompaction(ctx, key[, SummaryInstructions]) → CompactionPlan (CompactOption / PreviewOption, sealed;
//    a Worker: they need the definition's config; a preview writes nothing, asks Before and the summarizer — one
//    summary paid, in its Usage alone unless applied — never After/Failed, does not refuse an open turn; nothing to
//    do → ErrNothingToCompact | ErrCompactionSkipped; Compact plans and pays again: apply a preview with
//    s.ApplyCompaction(ctx, plan), a stale one → ErrInvalidCompaction); a manual compaction is reason manual whatever
//    Before returned and never counts toward MaxPerSession / MinTurnsBetween; s.Uncompact undoes the latest
//    compaction only (an older one: Branch to its parent, which also takes every later turn off the path); both between turns (ErrBusy). A compaction is a record;
//    a compaction failure stored in a turn's end names hooks in plain words, never a Go identifier.
//    Approvals (ADR 0021): chain session deny → the tool's ApprovalRule → session allow, then park (any deny beats any
//    allow; a deny grant refuses every call it matches, whether or not its tool asks for approval, in doubt it matches
//    (keys in any case, unreadable arguments), it holds inside a weft.Subagent at any depth and outlives a schema change
//    (every call once its pointer names no declared field); an allow grant is exact, ends with the schema (Inert), and
//    decides only a call the rule leaves to one
//    person, of a tool with weft.AllowAlways as the Worker has it at that call (else the call asks, whenever the grant was made); a grant decides future calls, an open approval only its own answers). A rule runs in the wake, once per
//    call (again only if the wake died before the call's first append), within its own bound (weft.ApprovalRuleTimeout
//    on the tool or agent, default weft.DefaultApprovalRuleTimeout 10 s; the lease is renewed while it runs; past it
//    the call waits, evidence "timeout"); a rule that panicked or timed out leaves the call to a person even under an
//    allow grant; its ctx carries the run metadata and the session (SessionFromContext); its verdict or evidence is a decision record
//    Via thread.ViaRule ("rule"), Actor the tool's name; records from before 0.27 keep Via "approver" (the removed
//    WithApprover) and the "middleware" park source, and still read, fold and are answered.
//    s.ToolApprovals(ctx) (its own, then every child's in Children order: subagent calls sync or Async, then
//    delegations; a child that answered is not read: 1 Stat + 1 List + 1 Stat per child not answered) / Result.ToolApprovals → []thread.ToolApproval{ID, Session, Parent, Turn, Call, Approvers,
//    Approved, AllowAlways (false: show no "always" button; ApproveAlways → ErrAlwaysNotAllowed, still open), ExpiresAt, State (open | approved | denied | edited | resolved | expired | canceled), DecidedBy}.
//    h := st.ToolApproval(id) — a handle by id (no I/O, caches nothing, any process): h.Info(ctx); h.Approve(ctx) |
//    ApproveAlways | Deny(ctx, reason) | Edit(ctx, args) | Resolve(ctx, result) | ResolveError(ctx, msg) | Submit(ctx, sd),
//    each one inbox row, options thread.Actor(id) and thread.WaitApplied() (return once a wake applied it). Errors
//    `thread: <verb> of approval "<id>": <cause>`: closed → ErrApprovalClosed (lapsed: ErrApprovalExpired, a closed one);
//    a retry (the same Actor's same answer, the same signed decision) writes nothing: nil when it applied (closed or
//    counted), ErrApprovalClosed when another answer closed it, every time; unknown id → ErrNotFound; malformed →
//    ErrBadInput ("not an approval ID: <why>"). ID: opaque, not secret (decodes to the
//    session key), stable, URL- and log-safe, ≤ 2,048 bytes. An edit closes the approval and opens a new one (new ID). Expiry judged on the store
//    clock (thread.ApprovalExpiry, default 24 h). weft.RequireApprovers(n) on the tool (a quorum above one: signed
//    approvals only, so NewWorker refuses it on a Storage without ApproverKeys: ErrNoKeyring; Approved lists their key ids, once approved the closing one last; a fork's copies of its origin's
//    approvals are not listed; one deny decides, signed where RequireSignedDecisions). Signing needs no store:
//    thread.ApproverKey{ID, Secret}.Sign(a, weft.ApproveToolCall(a.Call.ID)) / SignApproveAlways(a) →
//    SignedDecision{ApprovalID, Outcome, Always, KeyID, Payload, Scheme, Sig} → st.ToolApproval(sd.ApprovalID).Submit;
//    NewKeyring(keys...) + the Storage's ApproverKeys verify (none, unknown key ErrUnknownKey, bad MAC → ErrBadSignature);
//    RequireSignedDecisions() (header flag). id, err := s.Grant(ctx, thread.Grant{Tool, Args, Deny, Reason, Expiry,
//    MaxUses}, thread.IdempotencyKey(k)) (key required, else ErrBadInput; the id derives from the inbox row, returned
//    before any wake, the same on a retry; Expiry/MaxUses 0 = none, negative → ErrBadInput; `thread: grant of "<key>":
//    <cause>`); s.Revoke(ctx, id) (also before the grant applied; again is a no-op; unknown id → ErrNoEntry;
//    `thread: revoke of "<key>": <cause>`); s.Grants(ctx) (applied grants only; GrantState.Inert: the worker that
//    applied it found no tool it can decide, the grant stands; an allow grant's follows the tool's later calls); thread.OnApproval(fn(ctx, ToolApproval)), a StorageOption: each
//    open, counted approval and close of an approval a person is asked about (one a wake opened and closed is not
//    told), at most once (a crash or a failed post-wake read loses it; never repeated, also across Workers; no order
//    across wakes), by the wake that wrote it, after the lease release, panics contained; never on ExternalWorkers;
//    recover with ToolApprovals + ApprovalAudit; inside it answer without WaitApplied; Session = the child, Parent = the
//    parent for a child (subagent or delegation); it must return promptly; (ID, State, len(Approved)) only moves forward. The worker checks
//    an edit against the tool's input (typed input, StrictInput; RawTool/MCP: any object): one it does not take is
//    evidence, the approval stays open, WaitApplied → ErrInvalidDecision + ErrBadInput naming the tool (the cause is
//    logged at Warn). One classifier says why an answer was kept as evidence (WaitApplied, its retry, Refused, the
//    approval.decision record's refused): ErrInvalidDecision only when the answer itself is invalid, else
//    ErrApprovalClosed/Expired, ErrBadSignature, ErrSignatureRequired, ErrAlwaysUnderQuorum, ErrAlwaysNotAllowed or ErrNotApplied. for e, err := range s.ApprovalAudit(ctx): AuditEntry{Seq, At, Kind (AuditRequested,
//    AuditDecision, AuditClosed, AuditGrant, AuditRevoke, AuditGrantUse), ApprovalID, Tool, Outcome, Via, Actor,
//    Signed, GrantID, Deny, Applied, Refused (judged with the reader's approver keys: a key they lack → the reason cannot
//    be determined, ErrNotApplied)}; one read (erased: header + records), yields what remains, then ErrErased.
//    s.UnknownCalls(ctx) → []thread.UnknownCall (calls whose outcome is or was unknown: its own, then every child's): {ID, Session, Parent, Turn,
//    Call, IdempotencyKey, StartedAt, NotDoneFrom, Copied, CopiedFrom, State (open | waiting | closed | conflict), Answer,
//    Conflicts}. h := st.UnknownCall(id): h.Info(ctx); h.Done(ctx, result) |
//    NotDone(ctx, reason), options Actor and WaitApplied. An applied answer is final (another → ErrUnknownCallClosed; the same
//    Actor's same outcome again → nil); of those that wait (persons', the tool's) one that says it took effect goes first, so a Done is taken while a NotDone waits. NotDone before NotDoneFrom → ErrTooEarly (*TooEarlyError{NotBefore}), of a call an
//    earlier attempt of which took effect → ErrTookEffect, of a fork's copy → ErrCopied; it lets the model call again
//    under a new idempotency key, without a question when the tool needs no approval. A person looks in the outside system first.
//    Subagents and delegations. Words: subagent = an agent given to another agent (here thread.Subagent; each call of it a
//    subagent call); child session = one run of it with its own history; delegation = a child session code starts
//    (Delegate). weft.Subagent (1c) runs inside the call and keeps no session: a crash loses its progress, it cannot wait
//    for a person. thread.Subagent runs as a child session: it survives a crash and can wait for a person.
//    Subagents: thread.Subagent(name, desc, childDef, thread.ToolPolicy(weft.NoApproval())[, thread.Async(), thread.NotifyWhenDone(), thread.ModelControls(...)]) is a
//    (ToolPolicy is REQUIRED: the approval choice, NoApproval or an option that asks, beside any other weft.CallPolicy)
//    DefineOption binding childDef as a tool of the parent's model (input {"prompt": …}; result the child's final
//    text, SUBAGENT_CANCELED / SUBAGENT_GONE, or with Async "background task accepted; receipt <child id>"); each
//    call starts a child session (parent's namespace, lineage) running childDef's own options. An Async call's or a
//    delegation's end starts no parent turn and tells the parent's model nothing (unless NotifyWhenDone): read it
//    through Children or the child's turn, and Send the parent what its model should know.
//    thread.NotifyWhenDone() (Async only; adds <subagent>_result): the append consuming the child's answer writes the
//    note + a user-role notice with ids only ("[weft] Subagent "research" (session <id>) has finished. Call
//    research_result with id "<id>" to read its answer." / "has ended without an answer … to read why."), as a steer of
//    the open turn (running or parked) or, at rest, a turn start (id derived from the child; sender weft:<child id>);
//    exactly once (row consumed in that append); never a decision or grant. Not delivered (plain note): turn canceled,
//    off-branch, a fork's copy, answer before the receipt (it is the result), no room, or at rest past
//    thread.MaxDeliveredTurns(n) (default 8) turns deliveries started in a row since a person's/code's turn (counted
//    from the turn starts; a steer does not count) (note reason child_undelivered). <subagent>_status of a running task
//    adds "; you will be notified when it finishes".
//    The intent head's deliver raises min_reader to 2: the 0.26 line cannot wake such a session. Or give the subagent
//    thread.ModelControls(thread.ControlStatus, ControlResult, ControlSteer, ControlCancel) (Async only; a closed set:
//    no control decides an approval): tools <subagent>_status / _result / _steer / _cancel taking {"id"} (steer also
//    {"message"}), id = the child session id the receipt names (0.26 receipts too). status "task <id>: queued |
//    running | awaiting_approval | finished | failed: <cause> | canceled | gone | unreadable: <cause>"; result = the final text (a child with weft.Output: the JSON it submitted, as a sync call and Children's Result read it) once finished, else
//    the sync call's SUBAGENT_* error, before it "…; it has no result yet"; steer offers "[from the parent agent] <msg>"
//    to the child's turn, cancel a cancel of it (the parent's forwarded-cancel row); ended → SUBAGENT_ENDED
//    (thread.CodeSubagentEnded); an id of no own call of that subagent (other session, other subagent, delegation, a fork's
//    copied receipt), or a session there whose lineage does not name the call → SUBAGENT_UNKNOWN
//    (thread.CodeSubagentUnknown); a task whose child holds no input yet (MaxSubagents slot) cannot be steered or
//    canceled (says so); one steer per task per parent model step (a second, other message: offers nothing, says so;
//    so ≤ MaxSteps per turn). Ordinary tool calls of the parent (intent + result); IdempotentByKey: steer keyed by the
//    model step, cancel by the task's call, so a crash between offer and result re-offers the same row. Define refuses them
//    without Async, empty, the zero Control, a name outside the grammar or taken. A decision or grant row from a
//    weft: sender (a session) is evidence only, never applied. ToolPolicy takes the
//    sealed weft.CallPolicy set (NoApproval or an option that asks is required; RequireApproval, RequireApprovers, ApprovalRule, AllowAlways, ApprovalRuleTimeout, Timeout: how
//    long a sync call waits, default and max 24 h; the agent's default tool Timeout does not apply): the rule judges
//    the parent model's call (Name the subagent's, Args {"prompt": …}) in the parent's wake by the usual chain, its
//    approval is the parent's (Session = parent, answered by st.ToolApproval(id)); grants and ParkSource apply by
//    name, and cover the subagent call only (the child's own calls meet the child definition's rules); the parent
//    agent's WrapTools wraps the START of the call, at least once (again if a wake dies before the child exists), when its child is about to be created: a layer can
//    refuse or answer it (then no child; s.Children lists it ended, answered or failed); its next returns thread.CodeSubagentStarted ("SUBAGENT_STARTED") and what it returns after next is discarded
//    (it never sees the child's answer: put result handling in the child's definition). A ToolSource adding a
//    tool of a subagent's name fails every wake (ErrDuplicateTool). Define refuses (ErrBadInput): a tool name outside 1–64 [A-Za-z0-9_-], a name
//    another subagent or an agent tool has, a nil or foreign def, a def with subagents (ErrSubagentDepth), tree name
//    clashes, Timeout with Async, negative or above 24 h, no approval choice or two approval rules in ToolPolicy. The agent itself never offers it.
//    thread.MaxSubagents(n) (DefineOption; 0 none, negative ErrBadInput): bounds only the subagent calls the model starts:
//    one waits, its child uncreated, while n of the session's subagent calls run (judged by its Worker under its lease;
//    delegations neither count nor wait; an Async call's receipt comes at once; s.Children lists a waiting call
//    TurnQueued, its child not created: the handle's State, Wait, Steer and Cancel return ErrNotFound; cancel the
//    parent's turn to settle it; a waiting Async call cannot be canceled before it starts: it starts when a slot frees,
//    cancel its child's turn then). A queued subagent call whose subagent the serving definition no longer binds is settled
//    at once as not run ("no longer available; the call was not run"), 0.26 sessions included. Code: turn, err := s.Delegate(ctx, def, task, thread.IdempotencyKey(k)) → the
//    *Turn the task starts in a new child session (Wait/State/Events/Steer/Cancel in the child); the key is
//    required (ErrBadInput before any write); the child id is minted from the parent and the key (under its
//    secret), so a retry from any process with the Keys is the same child, nothing new (after Delete of the child the
//    same key creates a fresh one and runs the task again); same key + another def or task → ErrConflict; the task is
//    recorded as sent by the parent; the Actor named (else the Storage's named one) is the child's creator
//    (SessionInfo.CreatedBy); no definition on the handle or Worker needed (ExternalWorkers works); any def (no permission
//    list; the model never calls it); a def no Worker serves → the child's wake ErrUnknownDefinition, turn queued;
//    outside MaxSubagents; on a child's handle, or a def with subagents → ErrSubagentDepth (from the header: no
//    definition needed); parent at journal.MaxConsumedOffers → the consumed_offers *journal.CapError (a child's
//    answer meeting that cap is dropped with a warning). Steer/Cancel of a child's turn by code record the write's
//    Actor; an ended child turn's Steer → ErrTurnEnded, and no follow-up turn starts in a child or its parent.
//    for c, err := range s.Children(ctx) → ChildInfo{Key, Subagent, Definition, CallID, Turn, State, Gone, Result, StopReason,
//    Usage, ToolApprovals} (JSON round trip; iterator rule): subagent calls in record order, then delegations by
//    child id; a call settled with no child reads its end; Gone ChildGoneErased | ChildGoneNotFound (a call's child
//    deleted before it answered; a deleted delegation is not listed) | ChildGoneTooNew; a fork lists none of its
//    origin's; an erased parent yields its children erased, then ErrErased; Turn is a delegation's unique key, CallID
//    can repeat across turns; a subagent call is listed once recorded as a child call: one refused by a deny grant,
//    answered by middleware, its subagent gone, or canceled before start is listed with its end; one stopped at its
//    approval (rule or person deny, expiry, cancel while waiting) is not listed (it is in the turn's tool results); a
//    delegation canceled before it started reads TurnDropped; Children reads every child ever started: warm, one Stat of
//    the parent, one List, one Stat per child; cold: per uncached view one more List (its header), Stat and record read. A child's handle: st.Session(c.Key).
//    A child's turn verbs are the Turn's: st.Session(c.Key).Turn(c.Turn).Wait | Steer | Cancel (Steer of an ended
//    turn → ErrTurnEnded; a child not created yet → ErrNotFound). Its approvals: c.ToolApprovals, answered by their
//    handles (Storage.ToolApproval(id)), in the child. A child's error results start CodeSubagentCanceled
//    ("SUBAGENT_CANCELED") | CodeSubagentGone ("SUBAGENT_GONE") | core.CodeSubagentFailed; CodeSubagentStarted
//    ("SUBAGENT_STARTED") is what a subagent call's tool middleware gets from next. Host code reads children only
//    through Session.Children (the Views): it keeps no ledger of its own. A child's usage is in the parent's
//    Usage.Delegated, a subagent's also after it is erased or deleted (what it reported; a Delegate child's drops out then).
//    Recovery: a call is an intent before it runs (maybe started) and a `started` mark (one per
//    dispatch group) before its handler starts; a call with no mark on any attempt never ran and is dispatched again within
//    its frozen deadline (else `canceled`), whatever its class. Cut off after a mark (on any attempt), Idempotent runs again,
//    IdempotentByKey runs again under its stored key, a tool with neither asks weft.Reconcile when the tool has it (found →
//    its result; not found → re-run once the old attempt can no longer land) else ends `unknown` (ADR 0033's
//    sentence); at most 3 automatic re-runs per call. Never dispatched → `canceled`. A handler of a tool that is not Idempotent answering
//    after its deadline is a late answer applied over `unknown`: in its place for a model that did not read it, else as a "[weft] News …" user message after it. Handlers get Call.Attempt (MCP _meta
//    ai.weftbase/attempt) to fence stale workers. Deadline: seam.CallTimeout (tool Timeout, else the agent's,
//    else 5 min).
//    Agents: PrepareStep refused (ErrUnsupportedAgent); MaxSteps, UsageLimit (the turn's usage, weft.Subagent calls included, and what its thread.Subagent children reported when they ended; such a child is given the rest when it is created, none left: USAGE_LIMIT, not started), DetectLoops,
//    MaxModelRetries judged per turn from the records; dispatch in call order under Parallelism, a Sequential tool alone;
//    instructions, tools (description, snippet, schema, class) and request settings are hashed per turn
//    (agent_rev; a change meets an open turn as an adopt record).
//    Erasure: s.Erase(ctx, by Actor) appends an erasure record, erases every payload and inbox body,
//    cascades to children, never reaches forks; then, once the session's own content is erased, always calls the
//    KeySource's Destroy(ctx, keyRef) when it is a thread.KeyDestroyer (once, the parent's key_ref: a child's secret
//    derives from it; never reads the secret, so wrong or missing keys still erase), even when a child failed or ctx
//    ended; then on SQLite checkpoints until the WAL is clean or ctx ends (each checkpoint waits ≤ 30 s or ctx's
//    deadline; a real timer between them). The error says what is left, joined: ErrKeyNotDestroyed with the source's
//    error (Destroy failed) → Erase again; ErrKeyNotDestroyed alone (no Destroy, persistent InsecureDerivedKeys, a
//    child erased alone) → destroy or rotate the master key in the KMS; ErrErasureIncomplete (sqlitestore's under thread's name, matching both ways; a
//    reader held the WAL past ctx) → Erase again; nil only when all is done; Memory without Keys holds no secret.
//    On SQLite nil means gone from every row and from the WAL; pieces can stay in unused space of the main file (no query reads it) until
//    an operator runs VACUUM, then PRAGMA wal_checkpoint(TRUNCATE), at a quiet moment (blocks writers, twice the file's size free).
//    Start or a write of an erased session: ErrErased, secret destroyed or not (a Worker's Wake acknowledges it: nil). Repeat-safe, Destroy and
//    checkpoint included. s.Delete removes the session and its children, and on SQLite checkpoints as Erase does. Both
//    end the work that still has the content on this Storage (wakes of the session and its children, model calls, tools) and
//    return once it stopped: nothing goes to telemetry or a Tap after that; ErrStillRunning when it ignores its cancel for
//    10 s or past ctx (call again); another process's Worker stops at its next lease renewal (≤ LeaseTTL/2). Both go
//    through the Storage's Views: this process drops the cached content at once; another process drops it at its
//    next access or within CacheIdleTTL (CacheBytes bounds it).
//    Records (record contract §4, kind thread): the engine derives the state facts from committed records and emits
//    them under the turn (weft.run.id = turn id), off the wake's goroutine; an index, not evidence.
//    Errors (docs/thread-operations.md §13, one row each with a Class: retry | fix the call | fix the setup | not found |
//    conflict | gone | not servable | turn outcome | no-op; classes ErrNotServable = dead-letter, ErrBadInput = fix the
//    call; a call's error reads `thread: <verb> of "key": <cause>` in the table's words, a turn's outcome from Wait is the
//    outcome's own error; ErrLeaseLost is not journal.ErrFenced): retry ErrBusy, ErrLeaseLost ·
//    reopen ErrClosed · open on the right Keys ErrKeyMismatch · Erase again ErrStillRunning, ErrErasureIncomplete (once the reader is
//    gone), ErrKeyNotDestroyed (when Destroy failed; else destroy or rotate the master key) · upgrade ErrSessionTooNew ·
//    finish on 0.25 *FormatError · terminal ErrDamaged, ErrErased; a fenced write is acknowledged (nil).

// 8. Observability pipeline (package weft/otel; several destinations at once,
//    each with its own content policy; shut down on exit — two lines, never defer otel.Install(...)()):
//    shutdown := otel.Install(
//        otel.Sink("store", open),                    // synchronous, first-party (content on): open returns the
//                               // span/log exporters at Start, shut down after the providers
//        otel.OTLP("https://viewer.example", otel.FirstParty(), // first-party: content on, raw/detail/app logs eligible
//            otel.BatchDelays(200*time.Millisecond, time.Second), otel.Name("viewer"),
//            otel.QueueSize(16384), otel.Blocking()),   // per destination: the batch queue (default 2,048;
//                               // a Sink has none — synchronous); a full queue never blocks: it refuses deltas first (½ full),
//                               // records at ⅞, run_start/run_finish/the root span/heartbeats last — counted, one WARN per
//                               // destination ("weft/otel: destination queue full"), weft.records.dropped on its heartbeats and
//                               // every run_start/run_finish; Blocking() waits instead (≤ 5 s per stall: after one timed-out wait it
//                               // refuses at once until an export begins), dev only like platform.RawBodies (WEFT_ENV=dev or otel.DevMode(), else one WARN)
//        otel.Datadog(),                               // the Agent's OTLP intake, content off
//        otel.Langfuse(host, pk, sk),                  // Langfuse's OTLP/HTTP traces endpoint: traces only (spans carry no content)
//        // per destination: otel.NoDeltas() (drop streamed deltas before export), otel.Signals(traces, logs)
//        otel.Exporters(spanExporter, logExporter,     // your own exporters (either may be nil)
//            otel.Content(otel.ContentConfig{})),      // the one option that turns content on for a destination
//                               // (a first-party one has it on; otel.NoContent() off; the last of the two wins)
//        otel.ContentLimits(otel.ContentConfig{MaxBytes: 32 << 10, Redact: redact}), // caps + redaction for every
//                               // destination with content on; never turns content on; a destination's Content
//                               // fields override it field by field (zero = keep the limit; its redactor is never dropped);
//                               // MaxBytes otel.Unlimited lifts the cap
//        // Numbers and durations (Heartbeat, QueueSize, Timeout, BatchDelays, MaxBytes): 0 = the default,
//        //   a negative value is refused (Start's error; Install panics); there is no heartbeat "off"
//        platform.RawBodies(true),  // package weft/otel/platform (a wrapper's hooks); dev only (WEFT_ENV=dev, or otel.DevMode() — its code-side twin, what an isolated NoEnv() test pipeline needs, one INFO when it opens the gate, overruled by an explicit WEFT_ENV≠dev; else one WARN naming the cause; the gate is the pipeline provider's marker (platform.RawBodiesOn) —
//                               // pass p.LoggerProvider() or rely on Install's global; a stock SDK provider never records raw bodies): each attempt's provider
//                               // wire request/response as a weft.raw record, first-party destinations only, credentials stripped, 256 KiB per body (ADR 0028 §12)
//        platform.DevDetail(),  // dev only, gated as RawBodies (platform.DevDetailOn the marker): one "layer <name>" span per
//                               // WrapModel/WrapTools layer per call (weft.layer.*) and a repair's original args, first-party
//                               // destinations with content on only; never by default
//        otel.Fallback(opt),    // destinations used only when nothing else is configured (weftbase's exporter.WithFallback builds on it)
//    )
//    defer shutdown()
//    p, err := otel.Start(ctx, opts...)               // Install with errors; otel.NoGlobal() for tests
//    // + otel.Slog() (an Install option): slog.Default bridged — every line logged on a
//    //   span-carrying context (weft.Logger's Debug run lines, mw.Log, mw.Audit, the app's own) is an
//    //   app log record under that span (scope github.com/weftbase/weft/otel/slog, severity level+9,
//    //   groups flattened "a.b"), restored at shutdown; otel.SlogHandler(next) bridges any handler
//    //   (follows the installed pipeline), p.SlogHandler(next) one pipeline; per destination
//    //   otel.AppLogs(on) — default first-party with content on, a third party only opted in;
//    //   admits, never bypasses content policy: Redact (otel.ContentLog) + MaxBytes on body and string
//    //   attrs, content-off → stripped; app weft.* keys renamed slog.weft.*; >120 attrs counted
//    //   (weft.log.attrs_dropped); shed with the deltas on overflow;
//    //   weft.logs.bridged (count) on heartbeats and each invoke_agent span, only on the destinations
//    //   that take the lines and only while a bridge is live
//    p.Destinations()                                 // the destinations a pipeline built
//    // For a package that wraps otel (package weft/otel/platform): platform.Installed() the registered pipeline,
//    //   platform.Tag(tag, opts...) marks its destinations (platform.TagOf finds the option; platform.Tags(p)
//    //   lists tag for each destination p built); otel.Environment(opts...)
//    //   treats them like OTEL_* destinations (dropped under NoEnv, de-duplicated by URL, Fallback still applies).
//    // weftbase's destinations (exporter.Install, exporter.Remote) are in
//    // github.com/weftbase/weftbase/client/exporter.
```

A child is a session in its parent's namespace; `Session.Children`
names it by key:

<!-- compile -->
```go
rd, _ := thread.Define("researcher", researcher)
turn, _ := s.Delegate(ctx, rd, "survey the options", thread.IdempotencyKey("job-1"))
for c, err := range s.Children(ctx) {
	if err != nil || c.Turn != turn.ID() {
		continue
	}
	info, _ := st.Session(c.Key).Info(ctx) // info.Parent is s's key
	_ = info
}
```

Test offline with `wefttest.Script(wefttest.ToolCalls(...), wefttest.Say(...))`;
replay a recorded real transcript with `wefttest.Replay(t, dir)` (record it
once with `wefttest.Record`; ADR 0017) — the adapters' own parsing is proven
by `wefttest/conformance` fixtures, not by replay; `make fuzz` runs core's
fuzz targets and `make fuzz-journal` the journal's and the engine's (a new
message part, event type or record decoder adds a seed; a crasher becomes a
committed seed).
Test a session's agent with no wall-clock sleep. Everything in the process
(memory or SQLite store, scripted model): a `testing/synctest` bubble, no kit —
`time.Sleep` moves the bubble's clock, `synctest.Wait()` settles the Worker.
Real I/O in the run (httptest tools, MCP over HTTP, a network store):
`thread/threadtest` — `threadtest.RunWorker(t, w[, Concurrency, WakeBudget])` runs `w` (from `thread.NewWorker`) until the test ends, no
shutdown grace; `threadtest.NewClock(start)` given to the Storage
(`thread.WithClock`) moves only on `clock.Advance(d)`; `clock.WaitArmed(ctx, at)`
waits until a running wake armed its timer (a model timeout: `at` = the model
call's start + d, `clock.Now().Add(d)` while nobody moves the clock; an approval
rule's bound; a model that never answers: `wefttest.Hang()`). The lease renews at
TTL/2 and is lost at 0.9 × TTL (15 s and 27 s by default): an Advance during a
running wake under 0.9 × LeaseTTL is renewed late but in time; one of 0.9 ×
LeaseTTL or more fences the wake (ErrLeaseLost, its turn stays running); one of
the LeaseTTL or more lets the Worker claim again and re-run the step with new
timers; to advance that far in one step give the Storage a longer
`thread.LeaseTTL`. No write succeeds under a superseded lease.
`threadtest.WaitIdle(t, w)` returns once that Worker has nothing to do at the
clock's time, and fails the test (a minute at most, sooner before the test's
deadline) naming the busy sessions and the clock's pending timers instead of
hanging. `threadtest.WaitListening(t, turn)` returns once a reader of
`turn.Events` is attached (it then gets the live deltas and tool progress).
Never mix the two in one test: inside a bubble `RunWorker` and
`WaitIdle` fail at once (docs/testing-your-agent.md).
Test what an agent does with a real model by case files (package `weft/eval`;
guide docs/evals.md, copy from examples/evals):
`eval.Test(t, eval.Suite{Name: "refund", Cases: os.DirFS("evals/refund"),
Definition: def, PassRate: 0.9, MaxTokens: 600_000, Setup: func(tr *eval.Trial) {
tr.Fake("refund", fn); tr.Check("paid once", fn) }})` reads every
`evals/<suite>/<case>.json` in a plain `go test` and fails with all mistakes at
once; no model is called. With `WEFT_EVAL=live` (ask first: it costs money; use
`-count=1`) it plays each case three times. No tool runs: the case file or a
fake answers each call, and a call without an answer is `incomplete`, not
`fail`. A check reads what happened from `tr.Session()`. `eval.Run(ctx, suite)`
is the same for a program, and always plays. `WEFT_EVAL_OUT` names a folder for
`<suite>.result.json` and the sessions of failed trials. The agent's prompt
file and a subagent's need different names, else a run is always `incomplete`.
Provider adapters (`weft/openai`, `weft/anthropic`, `weft/google` —
packages of the framework module over the official vendor SDKs) pass the shared executable contract
`wefttest/conformance` (ADR 0013); run it live behind `-tags live`.
Set `WEFT_MODEL_REQUESTS=deny` to make every first-party adapter refuse
to call its provider (`seam.ModelRequestsAllowed()` reads it on every
call, so suites can toggle it per test with `wefttest.NoLiveModels(t)`; adapters yield
`weft.ErrModelRequestsDenied`) — for suites that must never reach the
network. The switch guards clients the adapters build themselves from
credentials; a client injected via the adapters' `Client(c)` option is
a test double by construction and stays reachable, so weft's own
offline suites run under deny too (`make offline`). `wefttest` models
ignore it.

## The rules (do not break these; tests pin them)

1. **Tool error = data the model sees; run error = Go error.** A handler
   error, panic, unknown tool, or bad arguments becomes
   `ToolResultPart{IsError: true}`; siblings keep running. So does a
   panic in the returned error's own methods (`Error`, `Is`, `As`,
   `ErrorType`): the loop reads them contained, as the tool's failure,
   with or without a tracer. A tool that is not `Idempotent` whose
   handler started and gave no answer of its own — it panicked, its
   `Timeout` passed, the run was canceled under it — reads
   `OUTCOME_UNKNOWN: …` instead (ADR 0032). Model
   failure, context cancellation, `MaxSteps`, and a malformed
   tool-source snapshot (`ErrDuplicateTool`, `ErrNilTool`, `ErrNoApprovalChoice`) return an
   error, always `*RunError` with the partial transcript in `.Result`.
   So does a panic in loop-level user code (`PrepareStep`, `ToolSource`,
   `StopWhen`, `Steering`): `ErrRunPanicked`, under `Generate` and
   `Stream` alike — never a crash. Use `errors.Is`.
2. **Messages are `role` + typed parts, events are tagged structs**, both
   with a `type` discriminator on the wire (`weft.UnmarshalEvent` restores
   events; unknown types are errors, never drops). Roles: `user`,
   `assistant`, `tool`. No system role.
   Multimodal input is a part: `weft.UserParts(TextPart{...},
   FilePart{MediaType: "image/png", ...})`; an adapter that cannot carry
   it fails wrapping `ErrUnsupported`. A file in your own storage goes in as
   a reference (`URL: "s3://bucket/a.jpg"`), and `mw.Files(open)` in
   `WrapModel`, before any `mw.Fallback`, opens it at every model call as a fresh link or its bytes;
   the transcript keeps the reference, and weft stores or logs the link
   nowhere itself (a model that repeats it in its answer does). A transcript fed back in is
   repaired first — every tool call gets a result, orphans are dropped;
   see `weft.Repair`.
3. **Tools start in call order; results are in call order; events carry
   `Seq`** so streams replay exactly. `Parallelism(1)` = one at a time;
   a `Sequential()` tool runs alone in its step.
   Taps (`weft.Tap`) see the same order as `Events()`. A call's
   `ToolFinish` follows its own `ToolStart`; finishes are in completion
   order; a batch is not fenced — a fast call's `ToolFinish` may precede
   a later call's `ToolStart` (pair them by `CallID`).
4. **Every run has an id.** `RunStart` is the first event; `RunFinish` the
   last of a successful run.
5. **Model-visible behaviour is a contract** (tool result text, schema,
   transcript shape). Changing it needs an ADR in `docs/adr/`.
6. **Nothing above the core is imported by the core.** No HTTP, no
   database, no tracing backend. The OTel API package is the one
   permitted dependency (ADR 0016); exporters stay in a satellite.
7. **The Model stream contract is enforced by the loop**: exactly one
   `ModelFinish`, nothing after it, panics converted to run errors —
   all wrapping `ErrModelContract`. A broken adapter cannot corrupt a
   transcript.
8. **Truncation is visible, never silent**: a `max_tokens` finish is
   recorded on `RunResult.StopReason`; tool results are capped (64 KiB
   default, `weft.MaxResultBytes`, per agent or per tool) with a marker
   the model sees.
9. **A hung tool never hangs the run**: `weft.Timeout` on a tool or
   agent records an error result and abandons the handler's goroutine;
   handlers must honour ctx. The result reads "tool X timed out after
   d" for an `Idempotent` tool or a handler that never started, else
   `OUTCOME_UNKNOWN: tool "X" did not answer within d; outcome unknown:
   the call may already have run and may still take effect late; do not
   assume it did not happen` (ADR 0032; the sentence after the cause is
   the journal engine's too, ADR 0033).
10. **Two behavioural seams, one tap, no more.** `WrapModel` and
    `WrapTools` (chi-style, first listed = outermost) are where
    behaviour attaches; `Tap` observes. The loop reports its own spans
    and log lines at its phases (ADR 0016); that is reporting, not a
    seam. Panic containment and timeouts sit outside the tool chain. A
    third seam, or a phase turned into a hook, needs an ADR (ADR 0006).
11. **A `max_tokens` step with tool calls executes none of them**: every
    call gets `tool call X was not executed: the response hit the
    output token limit` and the model retries with a full budget. In a
    session the cut step is a step of the turn like any other: the answer
    and these results are one append, and it counts toward `MaxSteps`,
    `UsageLimit` and `DetectLoops`. An adapter finishes a message cut by
    the context window the same way. From a message the provider abandoned
    (a refusal, a content filter) it leaves the calls out: the run ends
    there, the vendor's word on `RawStopReason` (ADR 0013's 2026-12-22
    amendment).
12. **Approval is a run boundary**: waiting calls end the run
    successfully (`RunResult.ToolApprovals`, `RunFinish.ToolApprovals`;
    each call held for a person announced by `ToolApprovalRequested`,
    never a `ToolStart`; a `ReturnCalls` run's returned calls are on
    its caller's `RunResult` alone, on no event, record or `OnRunEnd`:
    nobody is asked); the
    next run is `res.Resume(ds...)` with exactly one `Decision` per
    waiting call (`ErrUndecided`, `ErrInvalidDecision` otherwise, before
    any model call); it carries the transcript, so `Messages(res.Messages...)`
    beside it is `ErrInvalidRunOption`. A rule's `Verdict` and a person's `Decision` are
    different types. A policy seam, not a security boundary (ADR 0007).
13. **Budgets fail at the continuation point.** `MaxSteps`,
    `UsageLimit`, `MaxModelRetries`, `DetectLoops` are checked only
    when the loop would call the model again; a step that ends the
    run succeeds. A breach is `*RunError` with the partial transcript.
    Child runs are tools: their failure is data, their usage is yours.
    Exception: a `thread.Subagent`'s child is a session, not a tool-call
    child — its usage is in `Session.Children` and in the parent session's
    `Usage.Delegated`, never on the parent run's `RunResult.Usage` or
    `StepRecord.SubagentUsage`. `UsageLimit` counts what such a child
    reported with its answer (the run the call started); a budget that
    must cover all delegated work reads `Delegated`. A subagent erased or
    deleted counts there as reported; a `Delegate` child that is gone
    drops out, so budget code that must survive its deletion records its
    usage when it ends.

### Thread rules (package `weft/thread`; its tests and the journal suites pin them)

- **T1. One writer per wake, never per Session.** A wake claims the
  session's lease for its own duration only and releases it with the
  session's next wake time; between wakes nobody holds it. The
  lease holder is the one writer: a wake that finds the lease held
  writes nothing, and a write by a wake whose lease another took fails
  with `journal.ErrFenced` and changes nothing. A wake that cannot renew in
  time (0.9 × `LeaseTTL` on its local clock) self-fences
  (`ErrLeaseLost`). Never write a session behind the engine (a
  `journal.Store`'s `Append` from outside a wake; a `*thread.Storage`
  has no such method).
- **T2. Every write is an inbox row.** `Send`, an approval's answer, `Grant`,
  `Steer` and the session records offer a row, durable when the call
  returns and needing no lease; any number of Sessions, hosts and
  processes may offer to one session, and the next wake applies the
  rows in inbox order. A Session is a reference: it holds no lease, no
  goroutine and no state.
- **T3. Only a Worker runs a session.** `Start` and every write only
  offer rows; held work runs at a Worker's next wake (`Run`, or `Due`
  and `Wake`).
- **T4. Memory state is a rebuildable cache.** A Session and a Worker
  keep nothing they cannot rebuild from the store, and hold no
  cache of their own: the one cache of session folds is the Storage's
  (its Views), checked against the store at every read. A restarted
  process is a new value, any process may wake any session, and every
  time rule runs on the store's clock. Nothing may make a queued,
  multi-worker or FaaS host harder (the distributed-queue constraint).
- **T5. Readers refuse what they do not know.** A session of another
  format (format 7 and older, weft 0.25) is a `*FormatError` and is not
  migrated; a critical record kind or a `min_reader` above this build is
  `ErrSessionTooNew`; stored bytes that are not
  canonical are `journal.ErrNotCanonical`, and unreadable ones and a
  journal that breaks a writer's rule are `ErrDamaged`.
  Nothing is skipped. The format is ADR 0034 and
  `docs/journal-format.md`; it is not frozen before 1.0.

## Working in this repo

- Run `make check` (`make vet lint layering test`; the test half is
  `go test -race -timeout 20m` over every workspace module in one
  invocation) before claiming done. Add a test in `core/contract_test.go` for any promise
  you add or change; add a godoc example for any public feature.
- Keep the public surface small: functional options, sealed interfaces
  (`Option`, `Event`, `Part`, `ModelEvent`), no config structs (data is
  a struct; a group of more than six knobs set together is one option
  taking one struct, as `thread.Compaction(thread.CompactionConfig{…})`),
  no globals, `context.Context` first in every signature.
- Prefer additive change. CI runs the apidiff gate (`make apidiff-all`,
  `scripts/apidiff.sh`) over both modules, each against its own last
  tag. `core` fails on incompatible changes; pre-1.0 a deliberate
  source-compatible widening is acknowledged line-by-line in
  `core/.apidiff-allow`, and renames always fail. The framework module
  holds the pre-freeze layers (`thread` and `journal` are not frozen yet; `otel`
  follows ADR 0024's programme), so the
  gate reports its incompatible changes without failing — such a
  change makes the next tag a minor bump with a breaking CHANGELOG
  entry and, for `thread`, a line in the CHANGELOG's "Removed
  (breaking)" or "Changed (breaking)" list saying what to write
  instead. A module added to `go.work`
  needs a policy in `scripts/apidiff.sh` or the gate fails.
- After changing core's exported API, `make generate` regenerates the
  facades; `TestFacadesAreComplete` (root) fails otherwise.
- Docs: `README.md` (usage), `docs/adr/` (why), this file (map),
  `docs/thread-operations.md` (running and hosting `weft/thread`),
  `docs/prompts.md` (prompt files: values, sessions, deploys, tests),
  `docs/evals.md` (evals: cases, fakes, checks, the report, CI),
  `docs/journal-format.md` (format 8's stored bytes),
  `docs/life-of-a-call.md` (one call, phase by phase),
  `docs/limits.md` (what format 8 does not do yet),
  `docs/record-contract.md` (what the pipeline emits and a store reads;
  weftbase's tests pin it),
  `docs/mcp-recipe.md` (the caller link of `weft/mcp`),
  `docs/testing.md` (every test kind: what, how, when),
  `docs/testing-your-agent.md` (testing an agent's sessions: synctest or
  `thread/threadtest`).
  Update the one that applies in the same change.
