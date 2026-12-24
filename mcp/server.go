package mcp

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
)

// AddTools registers weft tools on an MCP server. Each tool is listed
// under its own name, description, input schema and — for a non-string
// output — output schema, and a call runs ToolDef.Invoke: the result
// text is returned as one text content item (and, when the tool has an
// output schema, as structuredContent holding the same JSON), and
// every failure — undecodable arguments, a handler error, a panic — is
// a tool result with isError, carrying the same text weft's loop would
// show its own model (ADR 0002's pinned bytes, over the wire). Run
// policy (Timeout, MaxResultBytes, WrapTools) is not applied: the
// exposition is the tool, not an agent; AddAgent serves an agent, its
// tools running under its chain inside the agent tool.
//
// A served tool's handler reads its call with core.CallFromContext. Its
// IdempotencyKey is the client's: params._meta's MetaIdempotencyKey —
// what an imported weft tool always sends, the same on a retry — so a
// deduplicating handler applies a retried tools/call once; a request
// with no key (or one longer than 1 KiB) carries none. Its Attempt is
// the client's MetaAttempt (the fence value; 0 when absent or
// malformed), and it is never Approved: nothing on the request can
// approve a call. Its CallID is derived from the key ("mcp_" and 24 hex
// digits of its SHA-256), else "mcp_<session>_<n>": the session's id (a
// random instance id per AddTools call when the transport names none)
// and that call's count — for audit lines, not identity.
//
// AddTools serves tools that say core.NoApproval: a client's call runs
// without asking anybody. A tool whose core.ApprovalRule decides every call
// by itself can go to an agent served with AddAgent. One that needs a
// person cannot be served: nobody can approve a call over MCP.
//
// AddTools panics on a nil tool, a duplicate name within one call (the
// SDK replaces same-named tools silently and exposes no lookup, so a
// name already registered by an earlier call is replaced, not
// refused), a tool that does not say if it needs approval, or a tool
// with an approval rule (core.ApprovalRule, core.RequireApproval,
// core.RequireApprovers): running it unjudged would be a silent policy
// bypass.
func AddTools(s *sdk.Server, tools ...*core.ToolDef) {
	var unsaid []string
	for _, t := range tools {
		if seam.CheckApprovalChoice(t) != nil {
			unsaid = append(unsaid, strconv.Quote(t.Name))
		}
	}
	if len(unsaid) > 0 {
		panic(fmt.Errorf("weft/mcp: AddTools: %w; missing on %s: AddTools takes only weft.NoApproval() (calls run without asking), because nobody can approve a call over MCP; %s",
			core.ErrNoApprovalChoice, strings.Join(unsaid, ", "), ruleAdvice))
	}
	seen := map[string]bool{}
	state := &serveState{instance: instanceID()}
	for _, t := range tools {
		if t == nil {
			panic("weft/mcp: AddTools called with a nil tool")
		}
		if seen[t.Name] {
			panic(fmt.Sprintf("weft/mcp: AddTools: duplicate tool name %q", t.Name))
		}
		if seam.ToolFacts(t).RequiresApproval {
			panic(fmt.Sprintf("weft/mcp: AddTools: tool %q needs approval, and nobody can approve a call over MCP; %s", t.Name, ruleAdvice))
		}
		seen[t.Name] = true
		s.AddTool(sdkTool(t), invokeHandler(t, state))
	}
}

// ruleAdvice is what AddTools' refusals say of the tools it cannot serve.
const ruleAdvice = "a tool with a weft.ApprovalRule that decides every call by itself can go to an agent served with AddAgent, a tool that needs a person cannot be served"

// sdkTool is a ToolDef as the SDK's Tool: name, description, the input
// schema (never nil — the SDK panics on nil, and a schema-less tool
// takes every object, which the empty object schema says exactly), and
// the output schema only when the tool has one.
func sdkTool(t *core.ToolDef) *sdk.Tool {
	out := &sdk.Tool{
		Name:        t.Name,
		Description: t.Description,
		InputSchema: toSDK(t.InputSchema),
	}
	if t.OutputSchema != nil {
		out.OutputSchema = toSDK(t.OutputSchema)
	}
	return out
}

// containedInvoke runs fn with the loop's panic containment
// (invokeContained's shape), so a panicking tool is the same isError
// result over MCP it would be inside a run, not a dead server.
func containedInvoke(name string, fn func() (string, error)) (out string, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("tool %q panicked: %v", name, p)
		}
	}()
	return fn()
}

// invokeHandler adapts ToolDef.Invoke to the SDK's raw ToolHandler —
// the raw form, not the generic AddTool[In, Out], which would reflect
// a second schema and decode a second time. The arguments cross as the
// bytes the client sent; Invoke decodes (or hands them to a RawTool
// handler verbatim) and renders the result text the model-facing rule
// already defines. Panic containment matches the loop's
// invokeContained, so a panicking tool is the same isError result over
// MCP it would be inside a run, not a dead server. With a state the
// handler's Call carries the client's key and attempt (AddTools); with
// none (AddAgent's agent tool) it carries no Call: the agent's run is a
// fresh run whose calls take run-scoped keys, linked to the client by
// params._meta's caller (servedContext).
func invokeHandler(t *core.ToolDef, state *serveState) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		args := argumentBytes(req)
		ctx = servedContext(ctx, req)
		invoke := func() (string, error) { return t.Invoke(ctx, args) }
		if state != nil {
			key := servedKey(req)
			c := core.Call{CallID: servedCallID(req, key, state), IdempotencyKey: key}
			if req != nil && req.Params != nil {
				c.Attempt, _ = Attempt(req.Params.Meta)
			}
			invoke = func() (string, error) { return seam.InvokeAs(ctx, t, args, c) }
		}
		out, err := containedInvoke(t.Name, invoke)
		if err != nil {
			return errorResult(err), nil
		}
		return toolResult(t, out), nil
	}
}

// argumentBytes is the call's arguments as the bytes a weft handler
// receives — the client's own bytes, verbatim: Params.Arguments is the
// raw wire value, and re-marshalling it would compact whitespace and
// escape <, >, & (a RawTool that echoes or hashes args would see
// different bytes than the client sent). A client that omits arguments
// (the SDK's own always sends {}) would otherwise hand a RawTool
// "null" where tools/call promises an object, so empty and null
// become {} — the consume side's rule.
func argumentBytes(req *sdk.CallToolRequest) json.RawMessage {
	args := json.RawMessage(strings.TrimSpace(string(req.Params.Arguments)))
	if len(args) == 0 || string(args) == "null" {
		args = json.RawMessage("{}")
	}
	return args
}

// AddAgent registers an agent on an MCP server as exactly one tool,
// named after it (core.Name is required) and described by description
// — what MCP clients and their models read to decide when to call it.
// A call runs the agent on its {"prompt": string} and answers with the
// final text, or the JSON it submitted when it has an Output: the tool
// is core.Subagent over the wire, served as AddTools serves any tool.
// Each call is a run of its own; the client's cancellation cancels it.
//
// The agent's own tools are not listed: they run inside the agent
// tool's runs, under its chain and approval rules. A call a rule leaves
// to a person parks the run and the agent tool answers SUBAGENT_PENDING:
// nobody can approve it over MCP, so give the agent only tools with
// core.NoApproval or a rule that decides by itself. To serve tools individually, register
// them with AddTools.
//
// AddAgent panics on a nil or unnamed agent. A name an earlier
// registration on s used is replaced, not refused. docs/mcp-recipe.md
// covers caller links (params._meta) and limits.
func AddAgent(s *sdk.Server, a *core.Agent, description string) {
	if a == nil {
		panic("weft/mcp: AddAgent called with a nil agent")
	}
	if a.Name() == "" {
		panic("weft/mcp: AddAgent: the agent has no name; set one with core.Name — the exposed tool is named after the agent")
	}
	agent := core.Subagent(a.Name(), description, a)
	s.AddTool(sdkTool(agent), invokeHandler(agent, nil))
}

// serveState numbers the calls one AddTools serves with no key, so
// handlers and audit logs see distinct ids exactly as the loop's calls
// would. It hangs off the AddTools call, not the package: two servers
// in one process number independently, and the instance id keeps a
// restarted server's ids apart from the last one's.
type serveState struct {
	seq      atomic.Int64
	instance string
}

// instanceID is a random id naming one AddTools call, for call ids
// only — never an idempotency key.
func instanceID() string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// metaKeyMax bounds an idempotency key read from _meta, in bytes: a
// longer one is ignored, as a malformed caller id is.
const metaKeyMax = 1024

// servedKey is the client's idempotency key for a served call: the
// string under MetaIdempotencyKey; "" when absent, not a string, empty
// or too long. The pre-0.23 dev.weftgo/ name is not read.
func servedKey(req *sdk.CallToolRequest) string {
	if req == nil || req.Params == nil {
		return ""
	}
	k, _ := req.Params.Meta[MetaIdempotencyKey].(string)
	if len(k) > metaKeyMax {
		return ""
	}
	return k
}

// servedCallID is a served call's id: derived from its key when it has
// one (a retry reads the same id), else the session and this
// AddTools call's count.
func servedCallID(req *sdk.CallToolRequest, key string, state *serveState) string {
	if key != "" {
		h := sha256.Sum256([]byte(key))
		return "mcp_" + hex.EncodeToString(h[:12])
	}
	sid := ""
	if req != nil && req.Session != nil {
		sid = req.Session.ID()
	}
	if sid == "" {
		sid = state.instance
	}
	return fmt.Sprintf("mcp_%s_%d", sid, state.seq.Add(1))
}

// toolResult is a successful tool text as MCP sees it: one text item,
// plus structuredContent — the same JSON the text carries — when the
// tool advertises an output schema. A schema'd tool whose text is not
// JSON is a breach of the tool's own contract; it becomes an isError
// result naming the breach (data the client model reads), because a
// CallToolResult carrying unserializable structuredContent is a reply
// that never goes out — the client blocks in the call forever.
func toolResult(t *core.ToolDef, out string) *sdk.CallToolResult {
	res := &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: out}}}
	if t.OutputSchema == nil {
		return res
	}
	if json.Valid([]byte(out)) {
		res.StructuredContent = json.RawMessage(out)
		return res
	}
	return errorResult(fmt.Errorf("tool %q advertised an output schema, so its result must be JSON; got non-JSON text", t.Name))
}

// errorResult is every model-recoverable failure as MCP sees it: a
// tool result with isError and the error's own text — data the client
// model reads and corrects, never a protocol error.
func errorResult(err error) *sdk.CallToolResult {
	return &sdk.CallToolResult{
		IsError: true,
		Content: []sdk.Content{&sdk.TextContent{Text: err.Error()}},
	}
}
