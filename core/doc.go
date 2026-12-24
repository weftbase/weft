// Package core is the agent loop: the slim module at the bottom of the
// weft framework. It is what github.com/weftbase/weft re-exports under the
// same names; import this path instead when a service wants the loop
// alone — its only dependency is the OpenTelemetry API — and the
// framework's adapters, sessions and recording are not needed.
//
// Weft runs the agent loop — call a model, execute its tool calls in
// parallel with defined failure semantics, stream typed events while work is
// in flight — and nothing else. It is designed the way the standard library
// is: small interfaces, context everywhere, functional options, wrapped
// errors, and no required configuration.
//
// A tool is a plain function; its JSON Schema is derived from the input
// struct. An agent is a value built once with options and run many times:
//
//	echo := core.Tool("echo", "Echo a message",
//		func(ctx context.Context, in struct {
//			Msg string `json:"msg"`
//		}) (string, error) {
//			return "echo: " + in.Msg, nil
//		}, core.NoApproval()) // every tool says if it needs approval
//
//	agt := core.New(model, core.Instructions("You are helpful."), echo)
//	res, err := agt.Generate(ctx, core.Prompt("Say hi."))
//
// A run ends when the model replies without tool calls or a StopWhen
// condition is met; MaxSteps is the safety budget behind both. Streaming
// is a range loop over typed events (Agent.Stream). Tool failures are data
// the model sees; only model failures, cancellation, and the step budget
// reach the caller, as *RunError. Output constrains the final answer to
// a struct (GenerateAs), and trailing options on Tool — Timeout,
// MaxResultBytes, StrictInput — set per-tool policy. Thinking sets the
// reasoning depth (agent default, run override).
//
// An option value follows one rule: 0 means the default, and a negative
// or out-of-range value is refused where the option is consumed, never
// ignored — New, Tool and an option constructor panic on one; a run
// option fails the run with ErrInvalidRunOption before any model call.
// The few zeros that mean "none" (Timeout(0) on a tool, MaxResultBytes(0))
// say so in their godoc.
//
// The model seam (Model) is streaming-first; provider adapters translate
// vendor wire formats into weft's events. The core/wefttest package
// provides a scriptable Model for offline tests; core/mw the reference
// middleware. The framework module (github.com/weftbase/weft) adds the
// provider adapters, MCP, durable sessions (thread) and OpenTelemetry
// recording (otel).
package core
