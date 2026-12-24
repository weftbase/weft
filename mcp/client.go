package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net"
	"reflect"
	"strings"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
)

// ErrToolError is the cause on a remote isError result — data for the
// model, a sentinel for middleware.
var ErrToolError = errors.New("mcp: tool returned an error")

// Tools lists the tools of a connected MCP session and returns each as
// a weft tool: the server's name and description, its input schema as
// the SDK received it — every keyword preserved, an enum or a oneOf
// the core cannot express reaching the model whole (the SDK's client
// hands over decoded JSON, so the kept bytes are the document in
// encoding/json's canonical key order) — and
// a handler that forwards the model's argument bytes to tools/call.
//
// What the model reads of a remote result is one of its two forms,
// never both:
//
//   - A successful result reads as structuredContent's JSON, compact,
//     when the server sends it; else as its content: the text items
//     joined by newlines, each non-text item a one-line marker (weft's
//     transcript carries no binary tool results). The MCP spec asks a
//     server to repeat structuredContent's JSON in a text item; when one
//     does, the model reads that item's JSON, whose numbers are the
//     server's own. Without it, an integer above 2^53 in
//     structuredContent is rounded: the SDK's client decodes the field
//     to float64 before weft sees it.
//   - An isError result reads as its content, where the spec puts the
//     error's text; as structuredContent's JSON when there is no
//     content; as ErrToolError's own text when there is neither.
//
// A remote isError result is a tool error (errors.Is ErrToolError); a
// JSON-RPC error answer (the server's handler failed, the tool is not
// listed) is a tool error reading "mcp: <err>", and so is a call that
// provably never left the client (a refused dial, a session already
// closed). A transport failure after the request may have been sent —
// the connection dropped, the stream ended — is an unknown outcome
// (core.ErrOutcomeUnknown, ADR 0032): the model reads "OUTCOME_UNKNOWN:
// …" for an imported tool (not idempotent unless the caller vouches
// with Policy(weft.Idempotent()) or the tool's With; an Idempotent one
// reads "mcp: <err>"), and a weft/thread
// session records it `unknown`. All are data the model
// sees, never run errors; their execute_tool spans tell them apart by
// error.type — mcp_tool_error (isError), mcp_rpc_error (the server
// refused the call) and mcp_transport (no answer).
//
// An unknown outcome does not survive an MCP hop as a type. A served
// tool whose answer reads OUTCOME_UNKNOWN (a weft agent's run whose own
// tool timed out, say) is an isError result like any other
// failure — MCP has no unknown-outcome signal — so the importing side
// reads it as a remote isError (errors.Is ErrToolError, the text
// verbatim, starting "OUTCOME_UNKNOWN:"), not as core.ErrOutcomeUnknown:
// a weft/thread session records it as a tool error, not `unknown`.
// Give such a tool an idempotency key end to end (the server's handler
// dedupes on the client's key) rather than relying on the importer to
// treat it as unknown.
//
// Every imported tool names where it came from for the record:
// its Origin is "mcp:<server>" under Server ("mcp" otherwise) and its
// seam.OriginDetail the server, the Transport, the Prefix and its name
// on the server, with the tools this listing skipped — so the tools
// record carries source_detail per tool and skipped[] per server, and
// each call's execute_tool span weft.tool.origin. A transport failure
// (error.type mcp_transport), a JSON-RPC error answer (mcp_rpc_error)
// and a remote isError (mcp_tool_error) stay told apart on the span. A
// server that dies mid-call on a transport that never reports it (the
// SDK's in-memory pipe) leaves the call to its deadline — and a call
// whose ctx carries none (no Timeout on the tool or the agent, no
// deadline on the run) is bounded at one minute: past it the call
// reads as a lost answer (an unknown outcome, below). A Timeout through
// Policy replaces the default whatever its value — Policy(core.Timeout(0))
// is the deliberate lift: the call runs with no deadline, as core runs
// any tool whose Timeout is 0 — and so does an agent's Timeout (a
// positive one: the agent's Timeout(0) is no default at all, and leaves
// the minute in place) or any deadline on ctx. Whether the tool has a
// Timeout of its own is read when it is imported: a copy made later with
// ToolDef.With takes a positive Timeout as any tool does; a copy given
// With(weft.Timeout(0)) runs with no deadline when the import had a
// Timeout through Policy, and keeps the one-minute bound when it had
// none (lift that with Policy(core.Timeout(0)) at import). In a
// weft/thread session every call has a deadline, 5 minutes where no
// Timeout is set, so that one bounds the call, not the minute. A
// server all of whose tools were
// skipped imports nothing to carry the skips: ImportError.Option
// records them on the agent.
//
// The caller says if the server's tools need approval, through Policy.
//
// Imported tools are ordinary weft tools: register them with New
// (core.Tools(tools...) passes the slice as one option) or serve them
// through ToolSource; Timeout, MaxResultBytes,
// RequireApproval and WrapTools apply through Policy. A tool the
// server does not mark readOnlyHint is Sequential — foreign tools run
// one at a time unless the server says parallel is safe (annotations
// are untrusted hints; the conservative reading is the safe one).
// Progress notifications are not surfaced: the delegating call's
// ToolStart and ToolFinish bracket the remote call. Elicitation is
// not answered: a server that asks fails the call, as a tool error.
//
// The SDK's client decodes the listed schema before Tools sees it, so
// the kept bytes are the document re-encoded: keys in canonical
// order, and an integer beyond 2^53 (a maximum on an id field, say)
// rounded through float64 — the one loss the bridge cannot avoid
// short of the SDK keeping raw bytes.
//
// Tools returns when every page is listed or ctx ends; it returns the
// ctx error unchanged when the deadline hits mid-list. Connect
// several servers concurrently with an errgroup and one deadline; for
// a list that changes, set the SDK's ToolListChangedHandler to
// re-run Tools into a slice you serve through core.ToolSource, under
// a mutex (the SDK runs the handler on its own goroutine, the loop
// reads the source on the run's; ExampleTools_toolSource shows the
// shape) — Tools
// does not own the session and never closes it. When the session ends —
// the server restarted, the connection was lost — its tools fail from
// then on: open a new session and call Tools again, as
// ExampleTools_reconnect does (docs/mcp-recipe.md). The kill switch
// (WEFT_MODEL_REQUESTS) governs model requests; tools/call is not
// one, so imported tools run under deny — they are the caller's
// tools, like any handler that makes an HTTP call.
//
// A tool whose output schema the server sends is recorded on the
// ToolDef when it is an object schema; a non-object output schema
// (legal per the spec) has no weft representation and is not recorded
// — the result text is the tool's output either way.
//
// A tool that cannot be imported — an input schema the core cannot
// key on (a non-object root, a $ref root, an omitted schema), an
// empty name, a name no provider accepts as a function name (with the
// Prefix: ASCII letters, digits, _ and -, at most 64 bytes — one such
// tool would fail every request of the agent holding it), a name
// repeated in the listing (the first importable
// occurrence stands: an earlier entry that was itself skipped claims
// nothing), a nil entry — fails that tool, not the listing: the
// importable tools are returned and the error is an *ImportError
// naming each skipped tool and why (ADR 0015's 2026-09-27 amendment).
// A listing of more than 10,000 tools or 1,000 pages is refused whole,
// and so is one that answers with a cursor it already gave: an error,
// no tools.
// The slice is usable whether or not err is nil; the caller decides
// whether a skipped tool is a warning to log or a reason to stop:
//
//	tools, err := mcp.Tools(ctx, sess, mcp.Policy(weft.RequireApproval()))
//	var skipped *mcp.ImportError
//	if errors.As(err, &skipped) {
//		slog.Warn("mcp: tools skipped", "err", skipped)
//		err = nil
//	}
//	if err != nil { // a listing failure: transport, ctx
//		return err
//	}
//
// Nothing is dropped silently — a server with one broken tool no
// longer takes its ninety-nine good ones down, and the one is still
// named. A listing failure (transport, the ctx ending) is the ordinary
// error with no tools, and so are Policy options a tool cannot take
// (two approval rules: ApprovalRule and RequireApproval, or two
// ApprovalRule), or that do not say if the server's tools need approval
// (core.ErrNoApprovalChoice; Policy): they are refused before the server
// is asked.
func Tools(ctx context.Context, sess *sdk.ClientSession, opts ...Option) ([]*core.ToolDef, error) {
	cfg := importConfig{}
	for _, o := range opts {
		if o != nil {
			o.apply(&cfg)
		}
	}
	if err := checkPolicy(cfg.server, cfg.policy); err != nil {
		return nil, err
	}
	type accepted struct {
		t      *sdk.Tool
		name   string
		schema *core.Schema
	}
	var keep []accepted
	var skipped []SkippedTool
	seen := map[string]bool{}
	index := -1
	for t, err := range listTools(ctx, sess) {
		if err != nil {
			return nil, err
		}
		index++
		if index >= maxListedTools {
			// The listing is the server's: an endless one would grow
			// this import until ctx ended (listTools bounds the pages
			// that hold nothing).
			return nil, fmt.Errorf("mcp: the server listed more than %d tools; refusing the import", maxListedTools)
		}
		if t == nil {
			skipped = append(skipped, SkippedTool{Index: index, Err: errors.New("nil entry in the tool list")})
			continue
		}
		if t.Name == "" {
			// Server-provided content is untrusted: a hostile or buggy
			// server listing {"name": ""} would panic RawTool at import
			// time — and checked on the composed name, as this once
			// was, a Prefix hid it: {"name": ""} under Prefix("gh_")
			// imported as a tool called "gh_" whose handler called the
			// remote tool "". The nil-entry check above is the same rule.
			skipped = append(skipped, SkippedTool{Index: index, Err: errors.New("empty name")})
			continue
		}
		name := cfg.prefix + t.Name
		if !portableToolName(name) {
			// The name goes to the model's provider as a function name
			// on every request, and the providers refuse one outside
			// this alphabet or past this length — one such remote tool
			// would fail every run of the agent that imported it. It
			// is skipped and reported, like the other unimportable
			// entries; the rest of the listing imports.
			skipped = append(skipped, SkippedTool{Name: t.Name, Index: index,
				Err: fmt.Errorf("name %q is not a portable tool name (letters, digits, _ and -, at most %d bytes, the prefix included)", name, maxToolNameLen)})
			continue
		}
		if seen[name] {
			// A repeated name in one listing is the same untrusted
			// input: both would import and core.New would panic on
			// the duplicate later. The first importable occurrence
			// stands, the repeat is reported — seen is set only when a
			// tool is appended, so a skipped first entry does not block
			// a later valid one under the same name.
			skipped = append(skipped, SkippedTool{Name: t.Name, Index: index, Err: fmt.Errorf("duplicate name %q in the listing", t.Name)})
			continue
		}
		raw, err := fromSDK(t.InputSchema)
		if err != nil {
			skipped = append(skipped, SkippedTool{Name: t.Name, Index: index, Err: err})
			continue
		}
		schema, err := core.ParseSchema(raw)
		if err != nil {
			skipped = append(skipped, SkippedTool{Name: t.Name, Index: index, Err: err})
			continue
		}
		keep = append(keep, accepted{t: t, name: name, schema: schema})
		seen[name] = true
	}
	// The record's identity: every imported tool names the server
	// in its Origin ("mcp:<server>", "mcp" when unnamed) and its parts
	// in OriginDetail, the skipped tools riding along so the tools
	// record lists them (record contract §4).
	origin := "mcp"
	if cfg.server != "" {
		origin += ":" + cfg.server
	}
	gone := skippedImports(skipped)
	out := make([]*core.ToolDef, 0, len(keep)) // non-nil: zero tools is a fact, not an error
	for _, k := range keep {
		t := k.t
		// Annotation default first, the caller's policy after: a
		// missing readOnlyHint cannot be un-Sequentialised. The Origin
		// first, so a caller's own can still rename it.
		toolOpts := []core.ToolOption{core.Origin(origin), seam.OriginDetail(seam.SourceDetail{
			Server: cfg.server, Transport: cfg.transport, Prefix: cfg.prefix, RemoteName: t.Name, Skipped: gone,
		})}
		if t.Annotations == nil || !t.Annotations.ReadOnlyHint {
			toolOpts = append(toolOpts, core.Sequential())
		}
		toolOpts = append(toolOpts, cfg.policy...)
		ownTimeout := new(bool)
		tool := core.RawTool(k.name, t.Description, k.schema,
			callHandlerBounded(sess, t.Name, cfg.callerMeta, ownTimeout), toolOpts...)
		// A Timeout through Policy — Timeout(0), the deliberate lift,
		// included — replaces the default bound: the tool runs under
		// exactly what its caller asked for. Read once, before the tool
		// is handed out (a ToolDef's options are fixed at construction).
		*ownTimeout = seam.ToolFacts(tool).HasTimeout
		if t.OutputSchema != nil {
			if raw, err := fromSDK(t.OutputSchema); err == nil {
				if outSchema, err := core.ParseSchema(raw); err == nil {
					tool.OutputSchema = outSchema
				}
			}
		}
		out = append(out, tool)
	}
	if len(skipped) > 0 {
		return out, &ImportError{Skipped: skipped, Source: origin}
	}
	return out, nil
}

// ImportError is Tools' report of the tools it could not import. It
// travels beside the importable tools, not instead of them — the
// partial-result shape *core.RunError uses (ADR 0002): the caller
// reads it with errors.As and decides whether a skipped tool is a
// warning or a stop. Unwrap exposes each tool's cause, so errors.Is
// against a ParseSchema failure still works through the report.
type ImportError struct {
	Skipped []SkippedTool
	// Source is the imported tools' Origin ("mcp:<server>", "mcp"):
	// the tools record's skipped[] names it.
	Source string
}

// Option records the skipped tools on an agent that offers none of the
// server's tools — every one was skipped, so no imported tool carries
// them into the tools record (seam.SkippedImports). Harmless
// beside importable tools: the record lists each skip once.
//
//	tools, err := mcp.Tools(ctx, sess, mcp.Server("billing"), mcp.Policy(weft.RequireApproval()))
//	var skipped *mcp.ImportError
//	if errors.As(err, &skipped) {
//		opts = append(opts, skipped.Option())
//	}
func (e *ImportError) Option() core.Option {
	return seam.SkippedImports(e.Source, skippedImports(e.Skipped)...)
}

// skippedImports renders the skipped tools for the record: the name on
// the server, the cause's text (the listing entry named when the name
// itself was the problem).
func skippedImports(skipped []SkippedTool) []seam.SkippedImport {
	out := make([]seam.SkippedImport, 0, len(skipped))
	for _, sk := range skipped {
		reason := "skipped"
		if sk.Err != nil {
			reason = sk.Err.Error()
		}
		if sk.Name == "" {
			reason = fmt.Sprintf("entry %d: %s", sk.Index, reason)
		}
		out = append(out, seam.SkippedImport{Name: sk.Name, Reason: reason})
	}
	return out
}

// SkippedTool is one tool Tools left out: its server-side name (empty
// when the name itself was the problem), its position in the listing,
// and why.
type SkippedTool struct {
	Name  string
	Index int
	Err   error
}

func (e *ImportError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "mcp: %d tool(s) not imported:", len(e.Skipped))
	for _, s := range e.Skipped {
		if s.Name != "" {
			fmt.Fprintf(&b, " %q: %v;", s.Name, s.Err)
		} else {
			fmt.Fprintf(&b, " entry %d: %v;", s.Index, s.Err)
		}
	}
	return strings.TrimSuffix(b.String(), ";")
}

// Unwrap returns each skipped tool's cause.
func (e *ImportError) Unwrap() []error {
	errs := make([]error, len(e.Skipped))
	for i, s := range e.Skipped {
		errs[i] = s.Err
	}
	return errs
}

// defaultCallTimeout bounds an imported tool's tools/call whose ctx
// carries no deadline. A var for tests.
var defaultCallTimeout = time.Minute

// maxToolNameLen is the longest tool name every first-party adapter's
// provider accepts.
const maxToolNameLen = 64

// portableToolName reports whether name is one every first-party
// adapter's provider accepts as a function name: ASCII letters,
// digits, underscore and hyphen, 1 to maxToolNameLen bytes (OpenAI's
// and Anthropic's rule; Gemini's is wider).
func portableToolName(name string) bool {
	if name == "" || len(name) > maxToolNameLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

// maxListedTools bounds one server's tool listing (Tools): server-
// provided content is untrusted, and far more tools than any agent can
// be offered is a broken or hostile listing. A variable for the tests.
var maxListedTools = 10_000

// maxListedPages bounds the pages of one listing. A variable for the
// tests.
var maxListedPages = 1_000

// listTools yields a server's tools page by page. The SDK's own
// iterator follows any cursor it is given: a server that repeats one,
// or answers empty pages for ever, would keep an import under a context
// without a deadline listing for ever, so both are refused.
func listTools(ctx context.Context, sess *sdk.ClientSession) iter.Seq2[*sdk.Tool, error] {
	return func(yield func(*sdk.Tool, error) bool) {
		seen := map[string]bool{}
		for cursor := ""; ; {
			res, err := sess.ListTools(ctx, &sdk.ListToolsParams{Cursor: cursor})
			if err != nil {
				yield(nil, err)
				return
			}
			for _, t := range res.Tools {
				if !yield(t, nil) {
					return
				}
			}
			cursor = res.NextCursor
			switch {
			case cursor == "":
				return
			case seen[cursor]:
				yield(nil, fmt.Errorf("mcp: the server's tool listing repeats the cursor %.64q; refusing the import", cursor))
				return
			case len(seen) >= maxListedPages-1:
				yield(nil, fmt.Errorf("mcp: the server listed its tools on more than %d pages; refusing the import", maxListedPages))
				return
			}
			seen[cursor] = true
		}
	}
}

// Option configures one Tools call.
type Option interface{ apply(*importConfig) }

type importConfig struct {
	prefix     string
	server     string
	transport  string
	policy     []core.ToolOption
	callerMeta bool
}

type serverOption string

func (o serverOption) apply(c *importConfig) { c.server = string(o) }

// Server names the server the tools come from, for the observability
// record only (record contract §3, §4): every imported tool's
// Origin reads "mcp:<name>" — the tools record's source, the
// execute_tool span's weft.tool.origin, the node Studio's call graph
// draws — and its source_detail names the server, the transport, the
// Prefix and the tool's name on the server. Without it the Origin is
// "mcp" and no server is named: the server's own initialize answer
// is untrusted, so weft never names a node after it. The name changes
// nothing the model sees.
func Server(name string) Option { return serverOption(name) }

type transportOption string

func (o transportOption) apply(c *importConfig) { c.transport = string(o) }

// Transport names how the session reaches the server — "stdio",
// "http", "sse", "memory", the caller's word — for the tools record's
// source_detail. The SDK's session does not say which transport
// it was connected over, so the caller who connected it does. Omitted,
// the record names none.
func Transport(kind string) Option { return transportOption(kind) }

type prefixOption string

func (p prefixOption) apply(c *importConfig) { c.prefix = string(p) }

// Prefix prepends p to every imported tool's name — "gh_" turns
// "search" into "gh_search" — so two servers' tools can share one
// agent; the remote call still uses the server's name.
func Prefix(p string) Option { return prefixOption(p) }

type callerMetaOption struct{}

func (callerMetaOption) apply(c *importConfig) { c.callerMeta = true }

// CallerMeta makes every imported tool's call send its caller in
// params._meta: the W3C traceparent (and tracestate) of the
// execute_tool span, and MetaCaller — the weft run and tool call ids.
// A weft server's AddAgent links its run to them (meta.go). Off by
// default: the ids and the trace state name your runs to the server, so
// send them to a server you run, not to a third party's.
func CallerMeta() Option { return callerMetaOption{} }

type policyOption []core.ToolOption

// checkPolicy refuses tool options no tool can take together: the
// panic a tool constructor raises over them (two approval rules), read
// once on a probe tool, as an error naming the server (server, "" when
// unnamed) and what the options are, so an import never panics. A policy
// that does not say if the server's tools need approval is refused too
// (core.ErrNoApprovalChoice), and so is core/seam's OwnTool, which would
// stand for one.
func checkPolicy(server string, policy []core.ToolOption) (err error) {
	defer func() {
		if p := recover(); p != nil {
			why := fmt.Sprint(p)
			if _, after, ok := strings.Cut(why, "has "); ok { // core names its probe tool: the options are the cause
				why = after
				if rules, two := strings.CutSuffix(after, ": a tool has one"); two {
					why = rules + ": every imported tool takes one"
				}
			}
			if server != "" {
				err = fmt.Errorf("mcp: Policy for server %q: %s", server, why)
				return
			}
			err = fmt.Errorf("mcp: Policy: %s", why)
		}
	}()
	probe := core.RawTool("policy-probe", "", nil, func(context.Context, json.RawMessage) (string, error) { return "", nil }, policy...)
	if seam.ToolFacts(probe).Own {
		return errors.New("mcp: Policy: seam.OwnTool marks a tool that weft builds itself; these are the server's")
	}
	if seam.CheckApprovalChoice(probe) != nil {
		of := ""
		if server != "" {
			of = fmt.Sprintf(" for server %q", server)
		}
		return fmt.Errorf("mcp: Policy%s: %w; choose for all tools of the server: mcp.Policy(weft.RequireApproval()) (a person approves each call), mcp.Policy(weft.ApprovalRule(fn)) (your function decides or asks a person) or mcp.Policy(weft.NoApproval()) (calls run without asking); change a single imported tool with its With method", of, core.ErrNoApprovalChoice)
	}
	return nil
}

func (p policyOption) apply(c *importConfig) { c.policy = append(c.policy, p...) }

// Policy applies tool options to every imported tool. It is where the
// caller says if the server's tools need approval (core.RequireApproval,
// core.ApprovalRule, core.RequireApprovers or core.NoApproval): Tools
// refuses an import without that choice. It covers every tool the server
// lists, one it adds later too, so for a server that can pay or delete
// ask by default and open the harmless tools by name:
//
//	tools, err := mcp.Tools(ctx, sess, mcp.Policy(weft.RequireApproval()))
//	for i, t := range tools {
//		if t.Name == "search" {
//			tools[i] = t.With(weft.NoApproval())
//		}
//	}
//
// The options apply after the
// annotation defaults — so Sequential from a missing readOnlyHint
// cannot be undone here. Timeout, MaxResultBytes, an approval rule
// (core.ApprovalRule, core.RequireApproval: one per tool; two are
// refused by Tools with an error), core.AllowAlways and WrapTools apply as
// on any tool:
// the rule judges each call of an imported tool before it reaches the
// server. StrictInput has no effect (a RawTool receives the model's
// raw arguments — validation belongs to the server). Every imported
// tool carries core.Origin("mcp:<server>") ("mcp" without Server; the
// tools record's source and the execute_tool span's weft.tool.origin);
// a core.Origin given here overrides it.
func Policy(opts ...core.ToolOption) Option { return policyOption(opts) }

// callHandler is the imported tool's handler: one tools/call round
// trip, the model's argument bytes forwarded verbatim (a
// json.RawMessage marshals as its own bytes — no map round trip, no
// key reordering). Empty or null arguments go as {} because
// tools/call requires an object. Under CallerMeta, params._meta carries
// the caller: the tool span's trace context and the weft call (meta.go).
func callHandler(sess *sdk.ClientSession, remoteName string, sendCaller bool) func(context.Context, json.RawMessage) (string, error) {
	return callHandlerBounded(sess, remoteName, sendCaller, new(bool))
}

// callHandlerBounded is callHandler; *ownTimeout true leaves out the
// default bound — the tool carries a Timeout of its own (Policy), the
// deliberate Timeout(0) lift included. It is set once, after the tool
// is built and before any call.
func callHandlerBounded(sess *sdk.ClientSession, remoteName string, sendCaller bool, ownTimeout *bool) func(context.Context, json.RawMessage) (string, error) {
	return func(ctx context.Context, args json.RawMessage) (string, error) {
		if _, bounded := ctx.Deadline(); !*ownTimeout && !bounded {
			// A server that never answers must not hold a run for ever:
			// with no Timeout on the tool, none on the agent
			// and no run deadline, the call is bounded by default.
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, defaultCallTimeout)
			defer cancel()
		}
		if trimmed := strings.TrimSpace(string(args)); trimmed == "" || trimmed == "null" {
			args = json.RawMessage("{}")
		}
		if !json.Valid(args) {
			// The request cannot be encoded: it is never sent, so
			// nothing ran — a plain failure, not an unknown outcome.
			return "", &unsentError{err: errors.New("the arguments are not valid JSON")}
		}
		params := &sdk.CallToolParams{Name: remoteName, Arguments: args}
		if sendCaller {
			params.Meta = callerMeta(ctx)
		}
		// The call's idempotency key always rides along, apart
		// from the caller link: a server that deduplicates applies a
		// retried call once.
		if c, ok := core.CallFromContext(ctx); ok && c.IdempotencyKey != "" {
			if params.Meta == nil {
				params.Meta = sdk.Meta{}
			}
			params.Meta[MetaIdempotencyKey] = c.IdempotencyKey
		}
		// The fence value rides beside the key (MetaAttempt) when the
		// call has one: a journal engine's attempt, through
		// core.Call.Attempt. The plain loop sets none.
		if c, ok := core.CallFromContext(ctx); ok && c.Attempt > 0 {
			if params.Meta == nil {
				params.Meta = sdk.Meta{}
			}
			params.Meta[MetaAttempt] = c.Attempt
		}
		over := sessionOver(ctx, sess)
		res, err := sess.CallTool(ctx, params)
		if err != nil {
			// Transport and protocol failures are data too: the tool
			// failed, the model stops calling it (deep dive ch. 5's
			// two channels, one boundary). A JSON-RPC error answer is
			// the live server refusing the call — its handler failed,
			// the tool is unknown, the arguments invalid — never an
			// unreachable server.
			// The SDK also wraps its own transport failures as
			// JSON-RPC errors (streamable HTTP's refused / dropped
			// connections and non-2xx answers are ErrRejected, -32005):
			// classified by code, so only a server's own error answer
			// is a refusal. A non-2xx answer carrying the
			// server's JSON-RPC error wraps that error first, and
			// errors.As finds it first.
			var rpc *jsonrpc.Error
			if errors.As(err, &rpc) && !transportCode(rpc.Code) {
				return "", &rpcError{err: err}
			}
			if notSent(err) || (over && errors.Is(err, sdk.ErrConnectionClosed)) {
				return "", &unsentError{err: err}
			}
			return "", &transportError{err: err}
		}
		text := renderResult(res)
		if res.IsError {
			return "", &remoteError{text: text}
		}
		return text, nil
	}
}

// remoteError is a remote isError result as an error: the model sees
// the server's own text, middleware sees the sentinel.
type remoteError struct{ text string }

func (e *remoteError) Error() string { return e.text }
func (e *remoteError) Unwrap() error { return ErrToolError }

// ErrorType names the execute_tool span's error.type through core's
// ErrorType() convention (record contract §3): the server answered and
// said its tool failed.
func (e *remoteError) ErrorType() string { return "mcp_tool_error" }

// transportError is a tools/call that got no answer — the connection,
// the stream, a closed session — reading
// "mcp: <err>" as before, the cause unwrapped for errors.Is (a
// canceled call still reads as the context's error, and core names it
// so). ErrorType is error.type mcp_transport: the server never
// answered with a result.
type transportError struct{ err error }

func (e *transportError) Error() string     { return "mcp: " + e.err.Error() }
func (e *transportError) Unwrap() error     { return e.err }
func (e *transportError) ErrorType() string { return "mcp_transport" }

// Is reports a transport failure as an unknown outcome
// (core.ErrOutcomeUnknown): the tools/call may have reached the server
// and run there before its answer was lost, so a tool that is
// not Idempotent is never told "failed" — the loop records it as
// OUTCOME_UNKNOWN, and a weft/thread session records it `unknown`.
func (e *transportError) Is(target error) bool { return target == core.ErrOutcomeUnknown }

// unsentError is a tools/call that provably never left the client —
// the server refused the connection, the request could not be encoded,
// the session was over before the call:
// nothing ran, so it is a plain failure, not an unknown outcome. It
// reads "mcp: <err>" and is error.type mcp_transport, like any call
// that got no answer.
type unsentError struct{ err error }

func (e *unsentError) Error() string     { return "mcp: " + e.err.Error() }
func (e *unsentError) Unwrap() error     { return e.err }
func (e *unsentError) ErrorType() string { return "mcp_transport" }

// notSent reports whether a tools/call failure provably happened before
// the request was written: a dial that failed (a refused or unreachable
// connection — streamable HTTP dials per request). A call on a session
// that was over before is the other case (sessionOver). Anything else
// — a dropped stream, a timeout — may have reached the server, and stays
// an unknown outcome.
func notSent(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED)
}

// sessionOver reports whether the session is certainly over: closed by
// the program, or its connection lost. The SDK writes nothing on such a
// session, and none comes back to life. The answer has to be read before
// a call: the SDK's error after it (ErrConnectionClosed) reads the same
// for a request that was refused unsent and for one a server received and
// answered with the SDK's closing code, -32004.
//
// The SDK has no method for it, so this offers a notification that cannot
// be encoded: the SDK refuses it with ErrConnectionClosed when the session
// is over, and otherwise fails to encode it. Neither writes anything.
// While Close waits for another call the session does not read as over: a
// call refused then is an unknown outcome.
func sessionOver(ctx context.Context, sess *sdk.ClientSession) bool {
	err := sess.NotifyProgress(ctx, &sdk.ProgressNotificationParams{ProgressToken: make(chan struct{})})
	return errors.Is(err, sdk.ErrConnectionClosed)
}

// transportCode says a JSON-RPC error code is the go-sdk's own word for
// a transport failure, never a server's answer: ErrRejected (-32005,
// "rejected by transport": streamable HTTP's connection errors, non-2xx
// statuses, OAuth) and ErrConnClosing (-32004) — the SDK-internal codes
// of internal/jsonrpc2 (v1.9.1) — and -32003, which older versions of it
// sent.
func transportCode(code int64) bool {
	return code == -32005 || code == -32004 || code == -32003
}

// rpcError is a tools/call the server answered with a JSON-RPC error —
// its handler returned an error, the tool is not listed, the arguments
// were refused — reading "mcp: <err>" like a transport failure (the
// model's text is unchanged) but typed apart: error.type mcp_rpc_error,
// the server reached and refusing, not unreachable.
type rpcError struct{ err error }

func (e *rpcError) Error() string     { return "mcp: " + e.err.Error() }
func (e *rpcError) Unwrap() error     { return e.err }
func (e *rpcError) ErrorType() string { return "mcp_rpc_error" }

// renderResult is what the model reads of a result, pinned by test
// (Tools' godoc states the rule, ADR 0015 why): structuredContent's
// JSON, or an error's content, each falling back to the other form.
func renderResult(res *sdk.CallToolResult) string {
	if res.IsError {
		text := renderContent(res.Content)
		if text == "" {
			text = structuredJSON(res)
		}
		if text == "" {
			// Nothing in it at all: the model still needs a sentence,
			// and the sentinel's is the honest one.
			text = ErrToolError.Error()
		}
		return text
	}
	if text := structuredJSON(res); text != "" {
		return text
	}
	return renderContent(res.Content)
}

// structuredJSON is structuredContent as compact JSON, "" when there is
// none. The SDK decoded the field to float64, which rounds an integer
// above 2^53, so the bytes come from the text item that repeats it when
// there is one: the item whose JSON decodes to the same value.
func structuredJSON(res *sdk.CallToolResult) string {
	if res.StructuredContent == nil {
		return ""
	}
	b, err := json.Marshal(res.StructuredContent)
	if err != nil {
		return ""
	}
	var want any
	if json.Unmarshal(b, &want) != nil {
		return ""
	}
	for _, c := range res.Content {
		t, ok := c.(*sdk.TextContent)
		if !ok {
			continue
		}
		var got any
		if json.Unmarshal([]byte(t.Text), &got) != nil || !reflect.DeepEqual(got, want) {
			continue
		}
		var out bytes.Buffer
		if json.Compact(&out, []byte(t.Text)) == nil {
			return out.String()
		}
	}
	return string(b)
}

// renderContent joins the content items by newlines; non-text items
// become one-line markers — the model learns a payload existed, because
// weft's transcript carries no binary tool results and a silent drop is
// not an option.
func renderContent(content []sdk.Content) string {
	var lines []string
	for _, c := range content {
		switch c := c.(type) {
		case *sdk.TextContent:
			lines = append(lines, c.Text)
		case *sdk.ImageContent:
			// The SDK decodes the wire's base64 into Data, so its
			// length is the payload's own byte count.
			lines = append(lines, fmt.Sprintf("[image %s, %d bytes]", c.MIMEType, len(c.Data)))
		case *sdk.AudioContent:
			lines = append(lines, fmt.Sprintf("[audio %s, %d bytes]", c.MIMEType, len(c.Data)))
		case *sdk.EmbeddedResource:
			uri := ""
			if c.Resource != nil {
				uri = c.Resource.URI
			}
			lines = append(lines, "[resource "+uri+"]")
		case *sdk.ResourceLink:
			lines = append(lines, "[resource "+c.URI+"]")
		default:
			lines = append(lines, "[content]")
		}
	}
	return strings.Join(lines, "\n")
}
