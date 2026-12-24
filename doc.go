// Package weft is a modular framework for building AI agents in Go,
// designed the way the standard library is: small interfaces, context
// everywhere, functional options, wrapped errors, and zero required
// configuration.
//
// This package is the framework's front door: it re-exports the agent
// loop that github.com/weftbase/weft/core implements — tools from plain
// Go functions, parallel tool calls with defined failure semantics,
// typed streaming events, structured output, approvals, steering,
// subagents — so one import gives the loop and one module gives the
// whole framework:
//
//	github.com/weftbase/weft            the loop (this package)
//	github.com/weftbase/weft/openai     OpenAI and OpenAI-compatible servers
//	github.com/weftbase/weft/anthropic  Anthropic
//	github.com/weftbase/weft/google     Google Gemini
//	github.com/weftbase/weft/mcp        MCP both ways
//	github.com/weftbase/weft/mw         reference middleware
//	github.com/weftbase/weft/wefttest   the scripted model for offline tests
//	github.com/weftbase/weft/prompt     instructions from a checked file with declared values
//	github.com/weftbase/weft/thread     durable sessions, subagents and child sessions
//	github.com/weftbase/weft/eval       checked case files for testing an agent
//	github.com/weftbase/weft/journal    the format-8 step journal sessions are stored in
//	github.com/weftbase/weft/otel       recording over OpenTelemetry
//
// The platform the records can land in — the store, Studio, the
// devtools panel, the playground and the weftbase CLI — is a module of
// its own, github.com/weftbase/weftbase, which imports this one.
//
// A tool is a plain function; its JSON Schema is derived from the input
// struct. An agent is a value built once with options and run many times:
//
//	echo := weft.Tool("echo", "Echo a message",
//		func(ctx context.Context, in struct {
//			Msg string `json:"msg"`
//		}) (string, error) {
//			return "echo: " + in.Msg, nil
//		}, weft.NoApproval()) // every tool says if it needs approval
//
//	agt := weft.New(model, weft.Instructions("You are helpful."), echo)
//	res, err := agt.Generate(ctx, weft.Prompt("Say hi."))
//
// An option value follows one rule: 0 means the default, and a negative
// or out-of-range value is refused where the option is consumed, never
// ignored — New, Tool and an option constructor panic on one; a run
// option fails the run with ErrInvalidRunOption before any model call.
// The few zeros that mean "none" (Timeout(0) on a tool, MaxResultBytes(0))
// say so in their godoc.
//
// Every name here is an alias of, or a one-line wrapper around, the
// same name in core, so values flow between the two without
// conversion; the godoc of each is the authority. A service that wants
// the loop alone, with the OpenTelemetry API as its only dependency,
// imports github.com/weftbase/weft/core instead and writes core.New.
package weft
