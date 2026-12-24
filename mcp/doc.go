// Package mcp is the bridge between weft and the Model Context
// Protocol, both directions over the official Go SDK
// (github.com/modelcontextprotocol/go-sdk, aliased `sdk` in examples —
// this package keeps the name `mcp`):
//
//	tools, err := mcp.Tools(ctx, sess, mcp.Prefix("gh_"), mcp.Policy(weft.RequireApproval()))
//	var skipped *mcp.ImportError
//	if errors.As(err, &skipped) { // the good tools imported; these did not
//		slog.Warn("mcp: tools skipped", "err", skipped)
//		err = nil
//	}
//	mcp.AddTools(srv, lookup, convert) // tools with weft.NoApproval()
//	mcp.AddAgent(srv, agt, "Support agent.")
//
// Consuming (§7.3): the tools of a connected client session become
// ordinary weft tools — a RawTool per server tool, the server's schema
// bytes verbatim (core.ParseSchema keeps every keyword the core's
// Schema type cannot express). Exposing (§7.2): weft tools and whole
// agents register on an SDK server; every failure — undecodable
// arguments, a handler error, a panic — is a tool result with isError,
// carrying the same text weft's own model would see (ADR 0002's pinned
// bytes, over the wire).
//
// The bridge is mechanical by design (ADR 0003's shape bet, measured
// by §7.1's corpus): field-for-field maps between two
// already-compatible shapes, no translation layer of its own. This
// package is a layer of the framework module above the core (ADR 0005,
// ADR 0027): it imports the core (github.com/weftbase/weft/core), the
// SDK (its mcp and jsonrpc packages) and the OpenTelemetry trace API (a
// tools/call's _meta traceparent, meta.go) — beside the standard
// library, nothing else — and the core never imports it or names it.
package mcp
