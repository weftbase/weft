package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// served builds an SDK server plus a connected client session over
// in-memory transports, with a stop function that severs the
// connection (the transport-failure case). servedOpts passes
// ServerOptions through — the pagination test pages the list.
func served(t *testing.T, configure func(*sdk.Server)) (*sdk.ClientSession, func()) {
	return servedOpts(t, nil, configure)
}

func servedOpts(t *testing.T, opts *sdk.ServerOptions, configure func(*sdk.Server)) (*sdk.ClientSession, func()) {
	t.Helper()
	srv := sdk.NewServer(&sdk.Implementation{Name: "remote", Version: "0"}, opts)
	configure(srv)
	serverTransport, clientTransport := sdk.NewInMemoryTransports()
	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Run(runCtx, serverTransport) }()
	client := sdk.NewClient(&sdk.Implementation{Name: "importer", Version: "0"}, nil)
	sess, err := client.Connect(context.Background(), clientTransport, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	// stop returns once the server has stopped, so a call made after it
	// never reaches a server still draining its cancel.
	stop := sync.OnceFunc(func() { cancel(); <-done })
	return sess, stop
}

// foreignSchema carries an enum and a oneOf the core Schema type
// cannot express — the bytes must survive the import whole.
const foreignSchema = `{"type":"object","properties":{"q":{"type":"string","enum":["a","b"]},"pick":{"oneOf":[{"type":"string"},{"type":"number"}]}},"required":["q"]}`

func addRemoteTool(srv *sdk.Server, name string, readOnly bool, h sdk.ToolHandler) {
	srv.AddTool(&sdk.Tool{
		Name:        name,
		Description: "a remote tool",
		InputSchema: json.RawMessage(foreignSchema),
		Annotations: &sdk.ToolAnnotations{ReadOnlyHint: readOnly},
	}, h)
}

// C1: every listed tool is imported with the server's name,
// description and input schema bytes verbatim — an enum and a oneOf
// the core cannot express reach the model whole — and the output
// schema when present.
func TestToolsKeepsForeignSchemaWhole(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "search", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "found"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 1 {
		t.Fatalf("imported %d tools, want 1", len(tools))
	}
	got := tools[0]
	if got.Name != "search" || got.Description != "a remote tool" {
		t.Errorf("name/description = %q/%q", got.Name, got.Description)
	}
	// The SDK's client hands us the schema as decoded JSON, so the kept
	// bytes are the document in encoding/json's canonical key order —
	// every keyword the server sent, nothing degraded (P6 is about
	// what the model sees, and it sees this consistently).
	b, err := json.Marshal(got.InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var gotSchema, wantSchema any
	if err := json.Unmarshal(b, &gotSchema); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(foreignSchema), &wantSchema); err != nil {
		t.Fatal(err)
	}
	if !equalJSON(gotSchema, wantSchema) {
		t.Errorf("schema:\n got  %s\n want %s", b, foreignSchema)
	}

	// The same bytes reach the model: a scripted run's recorded
	// request carries the foreign schema unchanged.
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "search", Args: `{"q":"a"}`}),
		wefttest.Say("done"),
	)
	agt := core.New(model, core.Name("parent"), got)
	if _, err := agt.Generate(context.Background(), core.Prompt("search")); err != nil {
		t.Fatal(err)
	}
	reqSchema, err := json.Marshal(model.Requests()[0].Tools[0].InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var gotDoc, wantDoc any
	if err := json.Unmarshal(reqSchema, &gotDoc); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(foreignSchema), &wantDoc); err != nil {
		t.Fatal(err)
	}
	if !equalJSON(gotDoc, wantDoc) {
		t.Errorf("model saw:\n %s\nwant %s", reqSchema, foreignSchema)
	}
}

func equalJSON(a, b any) bool {
	ab, _ := json.Marshal(a)
	bb, _ := json.Marshal(b)
	return string(ab) == string(bb)
}

// Review 2026-09-24 §2.5: a server listing a tool with an empty name
// is untrusted input (the SDK's server-side name check only logs, and
// its list filter drops nil tools but not empty names); Tools never
// panics inside RawTool. ADR 0015's 2026-09-27 amendment: the bad tool
// fails, not the listing — the good tool beside it is imported and the
// *ImportError names the skipped one.
func TestToolsEmptyNameIsSkippedAndReported(t *testing.T) {
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "x"}}}, nil
	}
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "", true, ok)
		addRemoteTool(srv, "good", true, ok)
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	var ie *ImportError
	if !errors.As(err, &ie) {
		t.Fatalf("err = %v, want *ImportError", err)
	}
	if len(ie.Skipped) != 1 || ie.Skipped[0].Name != "" || !strings.Contains(ie.Skipped[0].Err.Error(), "empty name") {
		t.Errorf("skipped = %+v, want the empty-named entry", ie.Skipped)
	}
	if !strings.Contains(err.Error(), "empty name") {
		t.Errorf("error = %q, want it to name the empty name", err.Error())
	}
	if len(tools) != 1 || tools[0].Name != "good" {
		t.Errorf("tools = %v, want the good tool imported beside the report", tools)
	}
}

// The amendment's substance: one tool whose input schema the core
// cannot key on (a type-array root — legal JSON Schema, accepted by
// the SDK's server, rejected by every provider's tool-parameters
// contract) no longer fails the whole import. The two good tools are
// returned, callable, and the report names the bad one with
// ParseSchema's own cause reachable through errors.Is/As.
func TestToolsSkipsUnimportableSchemaAndReportsIt(t *testing.T) {
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "called"}}}, nil
	}
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "first", true, ok)
		// The Go SDK's server refuses a non-"object" root on AddTool,
		// so the shape a non-Go server sends is produced by swapping
		// the schema after registration (the server lists the tool it
		// holds by pointer, marshalling the schema at list time).
		odd := &sdk.Tool{Name: "nullable_root", Description: "odd", InputSchema: json.RawMessage(`{"type":"object"}`)}
		srv.AddTool(odd, ok)
		odd.InputSchema = json.RawMessage(`{"type":["object","null"]}`)
		addRemoteTool(srv, "last", true, ok)
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	var ie *ImportError
	if !errors.As(err, &ie) {
		t.Fatalf("err = %v, want *ImportError", err)
	}
	// Index is the listing position: the SDK lists tools sorted by
	// name (first, last, nullable_root), so the odd one is entry 2.
	if len(ie.Skipped) != 1 || ie.Skipped[0].Name != "nullable_root" || ie.Skipped[0].Index != 2 {
		t.Fatalf("skipped = %+v, want nullable_root at listing index 2", ie.Skipped)
	}
	if !strings.Contains(err.Error(), `"nullable_root"`) || !strings.Contains(err.Error(), "ParseSchema") {
		t.Errorf("error = %q, want the tool named with ParseSchema's cause", err.Error())
	}
	if len(tools) != 2 || tools[0].Name != "first" || tools[1].Name != "last" {
		t.Fatalf("tools = %v, want first and last imported in order", tools)
	}
	if out, err := tools[1].Invoke(context.Background(), json.RawMessage(`{}`)); err != nil || out != "called" {
		t.Errorf("imported tool call = %q, %v", out, err)
	}
	// A clean server reports nothing: the error is absent, not empty.
	sess2, stop2 := served(t, func(srv *sdk.Server) { addRemoteTool(srv, "only", true, ok) })
	defer stop2()
	if tools, err := Tools(context.Background(), sess2, Policy(core.NoApproval())); err != nil || len(tools) != 1 {
		t.Errorf("clean import: tools = %v, err = %v", tools, err)
	}
}

// C1: Tools follows nextCursor across pages. PageSize: 1 splits three
// tools into three server-side pages; the raw ListTools call pins that
// the first page really is partial before Tools is asked to see past
// its cursor and import the whole list.
func TestToolsListsEveryPage(t *testing.T) {
	sess, stop := servedOpts(t, &sdk.ServerOptions{PageSize: 1}, func(srv *sdk.Server) {
		for _, name := range []string{"alpha", "beta", "gamma"} {
			addRemoteTool(srv, name, true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "ok"}}}, nil
			})
		}
	})
	defer stop()
	first, err := sess.ListTools(context.Background(), &sdk.ListToolsParams{})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Tools) != 1 || first.NextCursor == "" {
		t.Fatalf("page 1 = %d tools, cursor %q; want a paged list to follow", len(first.Tools), first.NextCursor)
	}
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 3 {
		t.Errorf("imported %d tools, want all 3 across pages: %+v", len(tools), tools)
	}
	got := map[string]bool{}
	for _, tool := range tools {
		got[tool.Name] = true
	}
	for _, name := range []string{"alpha", "beta", "gamma"} {
		if !got[name] {
			t.Errorf("tool %q missing from the import", name)
		}
	}
}

// C2: the model's raw argument bytes cross to tools/call verbatim —
// no re-encoding, no key reordering.
func TestToolsCallPassesArgsVerbatim(t *testing.T) {
	var mu sync.Mutex
	var seen []byte
	sess, stop := served(t, func(srv *sdk.Server) {
		srv.AddTool(&sdk.Tool{
			Name:        "echo",
			InputSchema: json.RawMessage(`{"type":"object"}`),
		}, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			mu.Lock()
			seen = append(seen[:0], req.Params.Arguments...)
			mu.Unlock()
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "ok"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	args := json.RawMessage(`{"z":1,"a":[2,3],"nested":{"k":"v"}}`)
	if _, err := tools[0].Invoke(context.Background(), args); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if string(seen) != string(args) {
		t.Errorf("server saw %s\nwant %s", seen, args)
	}
}

// C3: a remote isError result is a tool error whose text is the
// server's, verbatim, with the sentinel reachable for middleware.
func TestToolsRemoteErrorIsData(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "fail", false, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{IsError: true,
				Content: []sdk.Content{&sdk.TextContent{Text: "rate limited: try again in 30s"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = tools[0].Invoke(context.Background(), json.RawMessage(`{}`))
	if err == nil {
		t.Fatal("remote isError must be an error")
	}
	if err.Error() != "rate limited: try again in 30s" {
		t.Errorf("text = %q, want the server's verbatim", err)
	}
	if !errors.Is(err, ErrToolError) {
		t.Errorf("errors.Is(ErrToolError) = false")
	}
	if got := errorTypeOf(err); got != "mcp_tool_error" {
		t.Errorf("ErrorType = %q, want mcp_tool_error (the execute_tool span's error.type)", got)
	}
}

// errorTypeOf reads core's ErrorType() convention off an error chain,
// as the loop's observer does for error.type.
func errorTypeOf(err error) string {
	var typed interface{ ErrorType() string }
	if errors.As(err, &typed) {
		return typed.ErrorType()
	}
	return ""
}

// C4: a transport failure is a tool error result ("mcp: <err>"),
// never a run error. The call carries its own deadline, the way a real
// run's tool Timeout would bound it: an unbounded call after the server
// side is severed can deadlock — the SDK's Close waits for the
// in-flight handler, the handler waits for a request ctx that cancels
// only when the close finishes, so the client must be the one to give
// up (jsonrpc2 closes the stream after, not before, the in-flight
// wait).
func TestToolsTransportFailureIsData(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "hang", false, func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
	})
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	stop() // sever the connection under the running tool
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_, err = tools[0].Invoke(ctx, json.RawMessage(`{}`))
	if err == nil || !strings.HasPrefix(err.Error(), "mcp: ") {
		t.Fatalf("transport failure = %v, want an mcp:-prefixed tool error", err)
	}
	if got := errorTypeOf(err); got != "mcp_transport" {
		t.Errorf("ErrorType = %q, want mcp_transport (the execute_tool span's error.type)", got)
	}
}

// C5 + C6: policy applies — Timeout bounds the remote call like any
// tool, and RequireApproval parks it at the run boundary.
func TestToolsAppliesPolicy(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "slow", false, func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(5 * time.Second):
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "finally"}}}, nil
			}
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.Timeout(100*time.Millisecond)), Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}

	// Timeout is run policy: through the loop, the capped result is an
	// error result the model sees.
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "slow"}),
		wefttest.Say("gave up"),
	)
	agt := core.New(model, core.Name("parent"), tools[0])
	res, err := agt.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(res.Messages[len(res.Messages)-2].Content[0].(core.ToolResultPart).Content, `OUTCOME_UNKNOWN: tool "slow" did not answer within`) {
		t.Errorf("timeout result = %+v", res.Messages[len(res.Messages)-2].Content[0])
	}

	// RequireApproval parks the imported call exactly like a local one.
	tools, err = Tools(context.Background(), sess, Policy(core.RequireApproval()))
	if err != nil {
		t.Fatal(err)
	}
	model2 := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "slow"}))
	agt2 := core.New(model2, core.Name("parent2"), tools[0])
	res2, err := agt2.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(res2.ToolApprovals) != 1 || res2.ToolApprovals[0].Call.Name != "slow" {
		t.Errorf("pending = %+v, want the imported call parked", res2.ToolApprovals)
	}

	// "Always" is the importer's choice, off unless given.
	if seam.ToolFacts(tools[0]).AllowAlways {
		t.Error("an imported tool permits standing approvals unasked")
	}
	tools, err = Tools(context.Background(), sess, Policy(core.RequireApproval(), core.AllowAlways()))
	if err != nil || !seam.ToolFacts(tools[0]).AllowAlways {
		t.Errorf("Policy with AllowAlways: %v, %v", tools, err)
	}
	_, err = Tools(context.Background(), sess, Policy(core.AllowAlways()), Policy(core.NoApproval()))
	if want := `mcp: Policy: AllowAlways but never asks for approval: add RequireApproval or ApprovalRule, or remove AllowAlways`; err == nil || err.Error() != want {
		t.Errorf("Tools = %v, want %q", err, want)
	}

	// Two approval rules are refused before the server is asked, naming
	// the server and the options given.
	_, err = Tools(context.Background(), sess, Server("billing"), Policy(core.RequireApproval(), core.RequireApproval()))
	if want := `mcp: Policy for server "billing": two approval rules (RequireApproval, RequireApproval): every imported tool takes one`; err == nil || err.Error() != want {
		t.Errorf("Tools = %v, want %q", err, want)
	}
}

// C6, the rest: MaxResultBytes and WrapTools ride through Policy and
// apply through the loop like Timeout and RequireApproval above — the
// cap is run policy (seam.CallTool returns uncapped output), and the
// tool-level middleware sits inside the agent's chain.
func TestToolsAppliesPolicyRunRules(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "babbler", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: strings.Repeat("x", 500)}}}, nil
		})
	})
	defer stop()
	sawCall := make(chan core.ToolCallPart, 1)
	tools, err := Tools(context.Background(), sess, Policy(
		core.MaxResultBytes(8),
		core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				sawCall <- call
				return next(ctx, call)
			}
		}),
	), Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "babbler"}),
		wefttest.Say("enough"),
	)
	agt := core.New(model, core.Name("parent"), tools[0])
	res, err := agt.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case call := <-sawCall:
		if call.Name != "babbler" {
			t.Errorf("middleware saw %q", call.Name)
		}
	default:
		t.Error("WrapTools middleware never saw the imported call")
	}
	part := res.Messages[len(res.Messages)-2].Content[0].(core.ToolResultPart)
	if want := "xxxxxxxx\n…[truncated 492 bytes]"; part.Content != want {
		t.Errorf("capped result = %q, want %q", part.Content, want)
	}
}

// C7: an imported tool without readOnlyHint is Sequential; one with
// it is not. The manifest records the per-tool policy, so this is
// visible without racing two calls.
func TestToolsAnnotationsSetSequential(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "writes", false, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "wrote"}}}, nil
		})
		addRemoteTool(srv, "reads", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "read"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	// The manifest records per-tool policy, so the annotation rule is
	// visible without racing two calls: the un-hinted tool is
	// sequential, the readOnlyHint one is not.
	var doc struct {
		Agents []struct {
			Tools []struct {
				Name       string `json:"name"`
				Sequential bool   `json:"sequential"`
			} `json:"tools"`
		} `json:"agents"`
	}
	agt := core.New(wefttest.Script(), core.Name("p"), tools[0], tools[1])
	if b, err := core.Manifest(agt); err != nil {
		t.Fatal(err)
	} else if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	byName := map[string]bool{}
	for _, tool := range doc.Agents[0].Tools {
		byName[tool.Name] = tool.Sequential
	}
	if !byName["writes"] {
		t.Error("un-hinted tool is not Sequential")
	}
	if byName["reads"] {
		t.Error("readOnlyHint tool must stay parallel")
	}
}

// C8: Prefix renames the tool for the model while the remote call
// uses the server's name.
func TestToolsPrefix(t *testing.T) {
	var mu sync.Mutex
	called := ""
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "search", true, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			mu.Lock()
			called = req.Params.Name
			mu.Unlock()
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "ok"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Prefix("gh_"), Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	if tools[0].Name != "gh_search" {
		t.Fatalf("imported name = %q, want gh_search", tools[0].Name)
	}
	if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{"q":"a"}`)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if called != "search" {
		t.Errorf("remote call used %q, want the server's own name", called)
	}
}

// C9: a ctx that ends before or during the listing fails Tools with
// the ctx error and no tools.
func TestToolsRespectsDeadline(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "search", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "ok"}}}, nil
		})
	})
	defer stop()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if tools, err := Tools(ctx, sess, Policy(core.NoApproval())); err == nil || tools != nil {
		t.Errorf("canceled ctx: tools = %v, err = %v; want the ctx error and nothing imported", tools, err)
	}
}

// C10: the manifest lists an imported tool with its name, description
// and raw schema — and no source, the RawTool rule.
func TestImportedToolInManifest(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "search", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "ok"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	agt := core.New(wefttest.Script(), core.Name("p"), tools[0])
	b, err := core.Manifest(agt)
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	if !strings.Contains(doc, `"name": "search"`) || !strings.Contains(doc, `"enum"`) || !strings.Contains(doc, `"oneOf"`) {
		t.Errorf("manifest missing the imported tool or its foreign schema:\n%s", doc)
	}
	if strings.Contains(doc, `"source"`) {
		t.Errorf("imported tool carries a source line:\n%s", doc)
	}
}

// C11: imported tools are ordinary — the loop dispatches them, a
// ToolSource serves a refreshed list, and a middleware's denial is a
// result the model sees, never a run error.
func TestImportedToolsAreOrdinary(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "search", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "found it"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}

	// Through the loop, under Parallelism, with a denying middleware.
	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "search", Args: `{"q":"a"}`}),
		wefttest.Say("alright"),
	)
	agt := core.New(model, core.Name("p"), core.Parallelism(4),
		core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				if call.Name == "search" {
					return "", errors.New("searching is disabled today")
				}
				return next(ctx, call)
			}
		}),
		tools[0])
	res, err := agt.Generate(context.Background(), core.Prompt("search"))
	if err != nil {
		t.Fatal(err)
	}
	toolMsg := res.Messages[len(res.Messages)-2]
	part := toolMsg.Content[0].(core.ToolResultPart)
	if !part.IsError || part.Content != "searching is disabled today" {
		t.Errorf("denial = %+v, want an error result the model sees", part)
	}

	// Through a ToolSource: the refreshed slice is the step's snapshot.
	fetched := 0
	src := core.New(wefttest.Script(wefttest.Say("idle")), core.Name("src"),
		core.ToolSource(func() []*core.ToolDef {
			fetched++
			return tools
		}))
	if _, err := src.Generate(context.Background(), core.Prompt("hi")); err != nil {
		t.Fatal(err)
	}
	if fetched == 0 {
		t.Error("ToolSource never fetched the imported list")
	}
}

// The rendering table (ADR 0015): a success reads structuredContent's
// JSON, an error its content, each the other form when its own is
// missing; text items join with newlines, non-text items become
// one-line markers.
func TestRenderResult(t *testing.T) {
	if got := renderResult(&sdk.CallToolResult{
		Content:           []sdk.Content{&sdk.TextContent{Text: `{"a":1}`}},
		StructuredContent: map[string]any{"a": 1},
	}); got != `{"a":1}` {
		t.Errorf("structured wins: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{
		Content:           []sdk.Content{&sdk.TextContent{Text: "one order"}},
		StructuredContent: map[string]any{"a": 1},
	}); got != `{"a":1}` {
		t.Errorf("structured beside another text: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{
		Content: []sdk.Content{&sdk.TextContent{Text: "summary"}, &sdk.TextContent{Text: "{\n  \"id\": 9007199254740993\n}"}},
		// What the SDK's client decodes the same number to.
		StructuredContent: map[string]any{"id": float64(9007199254740992)},
	}); got != `{"id":9007199254740993}` {
		t.Errorf("the repeated JSON's own number: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{
		IsError:           true,
		Content:           []sdk.Content{&sdk.TextContent{Text: "card declined"}},
		StructuredContent: map[string]any{"code": 7},
	}); got != "card declined" {
		t.Errorf("an error reads its content: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{
		IsError:           true,
		StructuredContent: map[string]any{"code": 7},
	}); got != `{"code":7}` {
		t.Errorf("an error with structuredContent alone: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{
		Content: []sdk.Content{&sdk.TextContent{Text: "one"}, &sdk.TextContent{Text: "two"}},
	}); got != "one\ntwo" {
		t.Errorf("text join: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{
		Content: []sdk.Content{
			&sdk.ImageContent{MIMEType: "image/png", Data: make([]byte, 9)}, // Data is the decoded payload
			&sdk.EmbeddedResource{Resource: &sdk.ResourceContents{URI: "file:///tmp/x"}},
			&sdk.ResourceLink{URI: "file:///tmp/y", Name: "y"},
		},
	}); got != "[image image/png, 9 bytes]\n[resource file:///tmp/x]\n[resource file:///tmp/y]" {
		t.Errorf("markers: %q", got)
	}
	if got := renderResult(&sdk.CallToolResult{}); got != "" {
		t.Errorf("empty: %q", got)
	}
}

// An isError result with no content at all still gives the model a
// sentence: the sentinel's own text, under the sentinel.
func TestToolsEmptyRemoteErrorHasText(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "mute", true, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{IsError: true}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	_, err = tools[0].Invoke(context.Background(), json.RawMessage(`{}`))
	if err == nil || err.Error() != "mcp: tool returned an error" || !errors.Is(err, ErrToolError) {
		t.Errorf("empty isError = %v, want the sentinel's text under the sentinel", err)
	}
}

// The size marker counts the payload's own bytes on both sides of the
// wire: the SDK base64-encodes Data on the way out and decodes it on
// the way in, so a 12000-byte image renders as 12000, never as the
// base64 text's length or a DecodedLen of already-decoded bytes.
func TestRenderContentSizeSurvivesTheWire(t *testing.T) {
	res := &sdk.CallToolResult{Content: []sdk.Content{
		&sdk.ImageContent{MIMEType: "image/png", Data: make([]byte, 12000)},
		&sdk.AudioContent{MIMEType: "audio/wav", Data: make([]byte, 7)},
	}}
	wire, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	var back sdk.CallToolResult
	if err := json.Unmarshal(wire, &back); err != nil {
		t.Fatal(err)
	}
	want := "[image image/png, 12000 bytes]\n[audio audio/wav, 7 bytes]"
	if got := renderResult(&back); got != want {
		t.Errorf("after the wire: %q, want %q", got, want)
	}
	if got := renderResult(res); got != want {
		t.Errorf("before the wire: %q, want %q", got, want)
	}
}

// C1, the shapes real servers send: a zod-built TypeScript server
// emits "additionalProperties": false, nullable fields as a type
// array, and $schema on every tool. None of those fit the core's
// Schema fields; all must import (the structured view is lenient) and
// cross to the model whole. Before this pin one such tool failed the
// whole import.
func TestToolsImportsZodStyleSchemas(t *testing.T) {
	const zod = `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"path":{"type":"string"},"limit":{"type":["integer","null"],"minimum":1}},"required":["path"],"additionalProperties":false}`
	sess, stop := served(t, func(srv *sdk.Server) {
		srv.AddTool(&sdk.Tool{Name: "read_file", Description: "Read a file.", InputSchema: json.RawMessage(zod)},
			func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "contents"}}}, nil
			})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatalf("Tools: %v", err)
	}
	if len(tools) != 1 || tools[0].Name != "read_file" {
		t.Fatalf("imported %+v", tools)
	}
	b, err := json.Marshal(tools[0].InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	var got, want any
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(zod), &want); err != nil {
		t.Fatal(err)
	}
	if !equalJSON(got, want) {
		t.Errorf("schema:\n got  %s\n want %s", b, zod)
	}
	out, err := tools[0].Invoke(context.Background(), json.RawMessage(`{"path":"/x"}`))
	if err != nil || out != "contents" {
		t.Errorf("call = %q, %v", out, err)
	}
}

// Edge row: a server with zero tools imports zero tools — an empty,
// non-nil slice, not an error. (A non-object input schema the SDK's
// server refuses on AddTool cannot be served; the type-array root it
// does accept is the skip-and-report pin above, and the rest of
// ParseSchema's refusals are unit-pinned by the core's
// TestParseSchemaRejects.)
func TestToolsEdges(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil || tools == nil || len(tools) != 0 {
		t.Errorf("zero tools: tools = %v (nil = %t), err = %v", tools, tools == nil, err)
	}
}

// The one loss the bridge documents (Tools' doc): the SDK's client
// decodes a listed schema before Tools sees it, so an integer beyond
// 2^53 in the document rounds through float64. Pinned so the rounding
// is a known, visible property of the import, not a surprise —
// 9007199254740993 (2^53+1) arrives as 9007199254740992.
func TestToolsSchemaIntegersRoundThroughFloat64(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		srv.AddTool(&sdk.Tool{
			Name:        "big",
			Description: "an id-keyed tool",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"id":{"type":"integer","maximum":9007199254740993}}}`),
		}, func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "x"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 1 {
		t.Fatalf("imported %d tools, want 1", len(tools))
	}
	b, err := json.Marshal(tools[0].InputSchema)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "9007199254740992") || strings.Contains(string(b), "9007199254740993") {
		t.Errorf("imported schema = %s; want the maximum rounded through float64 to 9007199254740992", b)
	}
}

// The empty-name check must look at the server's name, not the
// composed one: under Prefix("gh_") a tool listed as {"name": ""} used
// to import as a tool called "gh_" whose handler called the remote
// tool "" (a defect in the 0.3.1 fix, found reviewing mcp v0.1.4).
func TestToolsEmptyNameIsSkippedUnderPrefix(t *testing.T) {
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "x"}}}, nil
	}
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "", true, ok)
		addRemoteTool(srv, "search", true, ok)
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Prefix("gh_"), Policy(core.NoApproval()))
	var ie *ImportError
	if !errors.As(err, &ie) || len(ie.Skipped) != 1 || !strings.Contains(ie.Skipped[0].Err.Error(), "empty name") {
		t.Fatalf("err = %v, want an ImportError reporting the empty name", err)
	}
	if len(tools) != 1 || tools[0].Name != "gh_search" {
		t.Errorf("tools = %v, want only gh_search (no tool named \"gh_\")", tools)
	}
}

// A name repeated in one listing is untrusted input of the same kind:
// both used to import and core.New panicked on the duplicate later.
// The first occurrence stands, the repeat is reported, and the result
// registers with New without incident.
// A remote tool whose name no provider would accept as a function name
// (a dot, a slash, more than 64 bytes — the prefix counted) is skipped
// and reported, and the rest of the listing imports: one such tool
// must not fail every run of the agent.
func TestToolsSkipsUnportableNamesAndReportsThem(t *testing.T) {
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "x"}}}, nil
	}
	long := strings.Repeat("n", 62) // portable alone, too long under the prefix
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "fine-name_1", true, ok)
		addRemoteTool(srv, long, true, ok)
		// The Go SDK's server may vet names at AddTool; a non-Go
		// server's listing is produced by renaming after registration.
		odd := &sdk.Tool{Name: "zz_odd", Description: "a remote tool", InputSchema: json.RawMessage(foreignSchema)}
		srv.AddTool(odd, ok)
		odd.Name = "a.b/c"
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Prefix("gh_"), Policy(core.NoApproval()))
	var ie *ImportError
	if !errors.As(err, &ie) || len(ie.Skipped) != 2 {
		t.Fatalf("err = %v, want an ImportError reporting two skipped tools", err)
	}
	for _, sk := range ie.Skipped {
		if (sk.Name != "a.b/c" && sk.Name != long) || !strings.Contains(sk.Err.Error(), "not a portable tool name") {
			t.Fatalf("skipped = %+v", sk)
		}
	}
	if len(tools) != 1 || tools[0].Name != "gh_fine-name_1" {
		t.Fatalf("tools = %v, want the one portable tool", tools)
	}
}

// A listing past the bound is refused, not imported: a server whose
// pages never end cannot grow an import without limit.
func TestToolsRefusesAnOversizedListing(t *testing.T) {
	old := maxListedTools
	maxListedTools = 2
	defer func() { maxListedTools = old }()
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "x"}}}, nil
	}
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "a", true, ok)
		addRemoteTool(srv, "b", true, ok)
		addRemoteTool(srv, "c", true, ok)
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err == nil || !strings.Contains(err.Error(), "more than 2 tools") || tools != nil {
		t.Fatalf("Tools = %v, %v; want the oversized listing refused", tools, err)
	}
}

func TestToolsDuplicateNameIsSkippedAndReported(t *testing.T) {
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "x"}}}, nil
	}
	sess, stop := servedOpts(t, nil, func(srv *sdk.Server) {
		addRemoteTool(srv, "search", true, ok)
		// The SDK's server replaces a tool re-added under the same
		// name, so the repeat is produced the way a non-Go server
		// would send it: two entries in the listing.
		dup := &sdk.Tool{Name: "search_", Description: "a remote tool", InputSchema: json.RawMessage(foreignSchema)}
		srv.AddTool(dup, ok)
		dup.Name = "search"
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	var ie *ImportError
	if !errors.As(err, &ie) || len(ie.Skipped) != 1 || ie.Skipped[0].Name != "search" || !strings.Contains(ie.Skipped[0].Err.Error(), "duplicate") {
		t.Fatalf("err = %v, want an ImportError reporting the duplicate", err)
	}
	if len(tools) != 1 || tools[0].Name != "search" {
		t.Fatalf("tools = %v, want one search", tools)
	}
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("New panicked on the imported tools: %v", r)
		}
	}()
	_ = core.New(wefttest.Script(wefttest.Say("ok")), tools[0])
}

// "The first occurrence stands" means the first *importable* one: an
// earlier entry under the same name that was itself skipped claims
// nothing, so a later valid tool under that name imports. The report
// names the skipped entry with its own cause, not as a duplicate.
func TestToolsSkippedFirstEntryDoesNotBlockLaterSameName(t *testing.T) {
	ok := func(_ context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "called"}}}, nil
	}
	sess, stop := servedOpts(t, nil, func(srv *sdk.Server) {
		// Listed first (the server orders by registered name): a
		// "search" whose schema the core cannot key on.
		odd := &sdk.Tool{Name: "search", Description: "odd", InputSchema: json.RawMessage(`{"type":"object"}`)}
		srv.AddTool(odd, ok)
		odd.InputSchema = json.RawMessage(`{"type":["object","null"]}`)
		// Listed second, under the same name on the wire: a valid one.
		good := &sdk.Tool{Name: "search_", Description: "a remote tool", InputSchema: json.RawMessage(foreignSchema)}
		srv.AddTool(good, ok)
		good.Name = "search"
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	var ie *ImportError
	if !errors.As(err, &ie) || len(ie.Skipped) != 1 {
		t.Fatalf("err = %v, want an ImportError with one skipped entry", err)
	}
	if s := ie.Skipped[0]; s.Name != "search" || s.Index != 0 || strings.Contains(s.Err.Error(), "duplicate") || !strings.Contains(s.Err.Error(), "ParseSchema") {
		t.Fatalf("skipped = %+v, want entry 0 reported with ParseSchema's cause, not as a duplicate", s)
	}
	if len(tools) != 1 || tools[0].Name != "search" {
		t.Fatalf("tools = %v, want the later valid search imported", tools)
	}
	if out, err := tools[0].Invoke(context.Background(), json.RawMessage(`{}`)); err != nil || out != "called" {
		t.Fatalf("Invoke = %q, %v; want called", out, err)
	}
}

// A live server's JSON-RPC error answer — its raw handler
// returned an error, or the tool is no longer listed — is the server
// refusing the call (error.type mcp_rpc_error), never "unreachable";
// a stdio stream that hit EOF (the server process gone) stays
// mcp_transport. Each reads "mcp: <err>" for the model.
func TestToolsRPCErrorIsNotTransport(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "explode", true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return nil, errors.New("remote exploded")
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*core.ToolDef{}
	for _, td := range tools {
		byName[td.Name] = td
	}
	_, err = byName["explode"].Invoke(context.Background(), json.RawMessage(`{"q":"a"}`))
	if got := errorTypeOf(err); got != "mcp_rpc_error" || !strings.HasPrefix(err.Error(), "mcp: ") {
		t.Errorf("handler error: %v (%s), want an mcp:-prefixed mcp_rpc_error", err, got)
	}
	// A name the server does not list (it forgot the tool between the
	// listing and the call).
	unknown := callHandler(sess, "never_listed", false)
	_, err = unknown(context.Background(), json.RawMessage(`{}`))
	if got := errorTypeOf(err); got != "mcp_rpc_error" {
		t.Errorf("unknown tool: %v (%s), want mcp_rpc_error", err, got)
	}

	// stdio: the server's stream ends (EOF) — transport.
	cr, sw := io.Pipe()
	sr, cw := io.Pipe()
	srv := sdk.NewServer(&sdk.Implementation{Name: "stdio", Version: "0"}, nil)
	addRemoteTool(srv, "ping", true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		return &sdk.CallToolResult{}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = srv.Run(ctx, &sdk.IOTransport{Reader: sr, Writer: sw}) }()
	stdio, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).
		Connect(context.Background(), &sdk.IOTransport{Reader: cr, Writer: cw}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pings, err := Tools(context.Background(), stdio, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	_ = sw.Close() // the server process's stdout ends
	cctx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer ccancel()
	_, err = pings[0].Invoke(cctx, json.RawMessage(`{}`))
	if got := errorTypeOf(err); got != "mcp_transport" {
		t.Errorf("stdio EOF: %v (%s), want mcp_transport", err, got)
	}
}

// A tools/call always carries the call's idempotency key in
// _meta (MetaIdempotencyKey), with or without the caller link, and a
// transport failure is an unknown outcome, never "failed": the run
// reads OUTCOME_UNKNOWN for an imported tool (not Idempotent by default),
// since the call may have run on the server before its answer was
// lost.
func TestToolsCallCarriesItsKeyAndLostAnswersAreUnknown(t *testing.T) {
	var mu sync.Mutex
	var key any
	var calls int
	entered := make(chan struct{})
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "pay", false, func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			mu.Lock()
			key = req.Params.Meta[MetaIdempotencyKey]
			calls++
			n := calls
			mu.Unlock()
			if n > 1 {
				// The second call reaches the server and runs; its
				// answer is lost when the connection drops under it.
				close(entered)
				<-ctx.Done()
			}
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "paid"}}}, nil
		})
	})
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	var seen string
	probe := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			c, _ := core.CallFromContext(ctx)
			seen = c.IdempotencyKey
			return next(ctx, call)
		}
	}
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"q":"a"}`}),
		wefttest.Say("ok"),
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c2", Args: `{"q":"a"}`}),
		wefttest.Say("ok"),
	), core.WrapTools(probe), core.Timeout(500*time.Millisecond), tools[0])
	if _, err := agent.Generate(context.Background(), core.Prompt("pay")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	got := key
	mu.Unlock()
	if got != seen || seen == "" {
		t.Fatalf("server saw key %v, the call carried %q", got, seen)
	}
	go func() { <-entered; stop() }() // the connection drops mid-call
	res, err := agent.Generate(context.Background(), core.Prompt("pay again"))
	if err != nil {
		t.Fatal(err)
	}
	if r := res.Steps[0].Results[0]; !r.IsError || !strings.HasPrefix(r.Content, core.CodeOutcomeUnknown+`: tool "pay" `) {
		t.Fatalf("a lost answer reads %q, want OUTCOME_UNKNOWN", r.Content)
	}
}

// A call with a fence value (core.Call.Attempt, set by the journal
// engine through seam.ServeCallGated) carries it under MetaAttempt beside
// its key; a call without one (the plain loop) carries none.
func TestToolsCallCarriesItsAttempt(t *testing.T) {
	var mu sync.Mutex
	var metas []sdk.Meta
	sess, _ := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "pay", false, func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			mu.Lock()
			metas = append(metas, req.Params.Meta)
			mu.Unlock()
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "paid"}}}, nil
		})
	})
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "pay"}), wefttest.Say("ok")), tools[0])
	call := core.ToolCallPart{ID: "c1", Name: "pay", Args: json.RawMessage(`{"q":"a"}`)}
	if _, err := seam.ServeCallAs(context.Background(), agent, call, core.Call{IdempotencyKey: "K1", Attempt: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := agent.Generate(context.Background(), core.Prompt("pay")); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(metas) != 2 {
		t.Fatalf("%d calls", len(metas))
	}
	if n, ok := Attempt(metas[0]); !ok || n != 3 || metas[0][MetaIdempotencyKey] != "K1" {
		t.Fatalf("served call _meta %v", metas[0])
	}
	if _, ok := metas[1][MetaAttempt]; ok {
		t.Fatalf("loop call _meta %v carries an attempt", metas[1])
	}
}

// E5: a tools/call on a session already closed is refused by the SDK
// before anything is written: nothing can
// have run, so it is a plain "mcp: …" failure, never an unknown
// outcome (ADR 0032's 2026-11-05 amendment).
func TestToolsCallOnAClosedSessionIsNotSent(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) { AddTools(srv, echoTool()) })
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	_ = sess.Close()
	_, err = tools[0].Invoke(context.Background(), json.RawMessage(`{"text":"x"}`))
	if err == nil || errors.Is(err, core.ErrOutcomeUnknown) || !strings.HasPrefix(err.Error(), "mcp: ") {
		t.Fatalf("closed session: %v (unknown=%v), want a plain mcp: failure", err, errors.Is(err, core.ErrOutcomeUnknown))
	}
	if got := errorTypeOf(err); got != "mcp_transport" {
		t.Errorf("error.type %s, want mcp_transport", got)
	}
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "echo", ID: "c1", Args: `{"text":"x"}`}),
		wefttest.Say("ok"),
	), tools[0])
	res, err := agent.Generate(context.Background(), core.Prompt("echo"))
	if err != nil {
		t.Fatal(err)
	}
	if r := res.Steps[0].Results[0]; !r.IsError || r.Content != `mcp: connection closed: calling "tools/call"` {
		t.Errorf("result %q", r.Content)
	}
}

// A connection lost under a call may have carried it: an unknown
// outcome. Every later call on that session goes nowhere: a plain
// failure, so the model is not told to doubt a call that never left.
func TestToolsCallsAroundALostConnection(t *testing.T) {
	serverTransport, clientTransport := sdk.NewInMemoryTransports()
	srv := sdk.NewServer(&sdk.Implementation{Name: "s", Version: "0"}, nil)
	addRemoteTool(srv, "pay", false, func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		<-ctx.Done() // never answers
		return nil, ctx.Err()
	})
	if _, err := srv.Connect(context.Background(), serverTransport, nil); err != nil {
		t.Fatal(err)
	}
	link := &cuttable{Transport: clientTransport}
	sess, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(), link, nil)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	link.cutAfterWrite.Store(true)
	if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{}`)); !errors.Is(err, core.ErrOutcomeUnknown) {
		t.Fatalf("the connection lost under the call: %v, want an unknown outcome", err)
	}
	_ = sess.Wait()
	for range 2 {
		if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{}`)); err == nil || errors.Is(err, core.ErrOutcomeUnknown) {
			t.Fatalf("a call after the connection was lost: %v, want a plain failure", err)
		}
	}
}

// cuttable is a transport that counts its writes and whose connection
// can end right after one.
type cuttable struct {
	sdk.Transport
	cutAfterWrite atomic.Bool
	writes        atomic.Int32
}

func (c *cuttable) Connect(ctx context.Context) (sdk.Connection, error) {
	conn, err := c.Transport.Connect(ctx)
	return &cuttableConn{Connection: conn, link: c}, err
}

type cuttableConn struct {
	sdk.Connection
	link *cuttable
}

func (c *cuttableConn) Write(ctx context.Context, m jsonrpc.Message) error {
	c.link.writes.Add(1)
	err := c.Connection.Write(ctx, m)
	if c.link.cutAfterWrite.Load() {
		_ = c.Close()
	}
	return err
}

// A server may answer the SDK's closing code (-32004) to a request it
// received and ran: an unknown outcome, whether the session goes on, the
// server ends it or the program closes it right after. A later call on
// the ended session is a plain failure, and never reaches the server.
func TestToolsServerAnswersClosingIsUnknown(t *testing.T) {
	for _, endedBy := range []string{"nobody", "server", "program"} {
		t.Run(endedBy, func(t *testing.T) {
			var paid atomic.Int32
			var ss *sdk.ServerSession
			var sess *sdk.ClientSession
			srv := sdk.NewServer(&sdk.Implementation{Name: "s", Version: "0"}, nil)
			addRemoteTool(srv, "pay", false, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				paid.Add(1)
				switch endedBy {
				case "server":
					time.AfterFunc(20*time.Millisecond, func() { _ = ss.Close() })
				case "program":
					time.AfterFunc(20*time.Millisecond, func() { _ = sess.Close() })
				}
				return nil, &jsonrpc.Error{Code: -32004, Message: "connection is closing"}
			})
			serverTransport, clientTransport := sdk.NewInMemoryTransports()
			var err error
			if ss, err = srv.Connect(context.Background(), serverTransport, nil); err != nil {
				t.Fatal(err)
			}
			sess, err = sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(), clientTransport, nil)
			if err != nil {
				t.Fatal(err)
			}
			tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{}`)); !errors.Is(err, core.ErrOutcomeUnknown) {
				t.Errorf("the call the server ran: %v, want an unknown outcome", err)
			}
			_ = sess.Close()
			if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{}`)); err == nil || errors.Is(err, core.ErrOutcomeUnknown) {
				t.Errorf("a call on the ended session: %v, want a plain failure", err)
			}
			if n := paid.Load(); n != 1 {
				t.Errorf("the server ran %d calls, want 1", n)
			}
		})
	}
}

// Asking whether the session is over writes nothing: the server gets the
// call and no other message.
func TestToolsCallSendsNothingElse(t *testing.T) {
	serverTransport, clientTransport := sdk.NewInMemoryTransports()
	srv := sdk.NewServer(&sdk.Implementation{Name: "s", Version: "0"}, nil)
	AddTools(srv, echoTool())
	if _, err := srv.Connect(context.Background(), serverTransport, nil); err != nil {
		t.Fatal(err)
	}
	link := &cuttable{Transport: clientTransport}
	sess, err := sdk.NewClient(&sdk.Implementation{Name: "c", Version: "0"}, nil).Connect(context.Background(), link, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close() }()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	before := link.writes.Load()
	if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{"text":"x"}`)); err != nil {
		t.Fatal(err)
	}
	if n := link.writes.Load() - before; n != 1 {
		t.Errorf("one call wrote %d messages, want 1", n)
	}
}

// An imported tool's call whose ctx carries no deadline — no
// Timeout on the tool or the agent, no run deadline — is bounded by
// default (one minute; shortened here), and reads as a lost answer; a
// Timeout set through Policy replaces the default.
func TestToolsCallBoundedByDefault(t *testing.T) {
	old := defaultCallTimeout
	defaultCallTimeout = 50 * time.Millisecond
	defer func() { defaultCallTimeout = old }()
	release := make(chan struct{})
	defer close(release)
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "hang", false, func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			select {
			case <-ctx.Done():
			case <-release:
			}
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "late"}}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = tools[0].Invoke(context.Background(), json.RawMessage(`{}`))
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, core.ErrOutcomeUnknown) {
		t.Fatalf("unbounded call: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("the default bound did not hold: %v", d)
	}
	// A deadline of the caller's own replaces the default.
	tools, err = Tools(context.Background(), sess, Policy(core.Timeout(300*time.Millisecond)), Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "hang", ID: "c1", Args: `{}`}),
		wefttest.Say("ok"),
	), tools[0])
	start = time.Now()
	res, err := agent.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 250*time.Millisecond {
		t.Errorf("the Policy Timeout was cut short by the default: %v", d)
	}
	if r := res.Steps[0].Results[0]; r.Content != `OUTCOME_UNKNOWN: tool "hang" did not answer within 300ms; outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen` {
		t.Errorf("result %q", r.Content)
	}
}

// In a durable session, as in a run, a Timeout on the tool or the agent
// replaces the default bound.
func TestSessionTimeoutReplacesTheDefaultBound(t *testing.T) {
	old := defaultCallTimeout
	defaultCallTimeout = 50 * time.Millisecond
	defer func() { defaultCallTimeout = old }()
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "slow", false, func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "done"}}}, nil
		})
	})
	defer stop()
	ctx := context.Background()
	tools, err := Tools(ctx, sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	for name, opts := range map[string][]core.Option{
		"tool":  {tools[0].With(core.Timeout(10 * time.Second))},
		"agent": {tools[0], core.Timeout(10 * time.Second)},
	} {
		t.Run(name, func(t *testing.T) {
			m := wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "slow", ID: "c1", Args: `{}`}),
				wefttest.Say("ok"),
			)
			def, err := thread.Define("bot", core.New(m, opts...))
			if err != nil {
				t.Fatal(err)
			}
			st := thread.Memory()
			defer func() { _ = st.Close() }()
			w, err := thread.NewWorker(st, def)
			if err != nil {
				t.Fatal(err)
			}
			s := st.Session(thread.SessionKey{ID: "s1"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Send(ctx, core.User("go")); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				t.Fatal(err)
			}
			msgs := m.LastRequest().Messages
			if r, ok := msgs[len(msgs)-1].Content[0].(core.ToolResultPart); !ok || r.Content != "done" {
				t.Errorf("the model read %+v, want the tool's own answer", msgs[len(msgs)-1])
			}
		})
	}
}

// The default bound holds only when no Timeout was asked for: a
// Policy(core.Timeout(0)) lift is deliberate — "this call may run long"
// — and the call runs with no deadline, as core runs any tool whose
// Timeout is 0, even under an agent-wide Timeout. Without the lift the
// agent-wide Timeout is the bound.
func TestToolsTimeoutZeroLiftIsUnbounded(t *testing.T) {
	old := defaultCallTimeout
	defaultCallTimeout = 50 * time.Millisecond
	defer func() { defaultCallTimeout = old }()
	sess, stop := served(t, func(srv *sdk.Server) {
		addRemoteTool(srv, "slow", false, func(ctx context.Context, _ *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "done"}}}, nil
		})
	})
	defer stop()
	run := func(opts ...Option) string {
		t.Helper()
		tools, err := Tools(context.Background(), sess, append(opts, Policy(core.NoApproval()))...)
		if err != nil {
			t.Fatal(err)
		}
		agent := core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "slow", ID: "c1", Args: `{}`}),
			wefttest.Say("ok"),
		), core.Timeout(10*time.Second), tools[0])
		res, err := agent.Generate(context.Background(), core.Prompt("go"))
		if err != nil {
			t.Fatal(err)
		}
		return res.Steps[0].Results[0].Content
	}
	if got := run(Policy(core.Timeout(0))); got != "done" {
		t.Errorf("Timeout(0) lift: result %q, want the call to run to its answer", got)
	}
	if got := run(); got != "done" {
		t.Errorf("agent-wide Timeout: result %q, want it (not the default) to bound the call", got)
	}
	// With nothing set anywhere, the default still holds.
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tools[0].Invoke(context.Background(), json.RawMessage(`{}`)); !errors.Is(err, core.ErrOutcomeUnknown) {
		t.Errorf("no Timeout anywhere: %v, want the default bound's lost answer", err)
	}
}

// A class from Policy reaches every imported tool; one tool takes it
// back with With(core.NotIdempotent()) (the per-tool override of an
// import), and the import's other tools and the original keep it.
func TestPolicyIdempotentPerToolOverride(t *testing.T) {
	sess, stop := served(t, func(srv *sdk.Server) {
		for _, name := range []string{"read", "charge"} {
			addRemoteTool(srv, name, false, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "ok"}}}, nil
			})
		}
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.Idempotent()), Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*core.ToolDef{}
	for _, td := range tools {
		byName[td.Name] = td
	}
	charge := byName["charge"].With(core.NotIdempotent())
	for _, c := range []struct {
		td   *core.ToolDef
		want string
	}{{byName["read"], seam.ClassSafe}, {byName["charge"], seam.ClassSafe}, {charge, seam.ClassNever}} {
		if got := seam.ToolFacts(c.td).ReplayClass; got != c.want {
			t.Errorf("%s: class %q, want %q", c.td.Name, got, c.want)
		}
	}
	if out, err := charge.Invoke(context.Background(), json.RawMessage(`{}`)); err != nil || out != "ok" {
		t.Errorf("the overridden copy calls the server: %q, %v", out, err)
	}
}

// Over the wire: a server that repeats structuredContent in a text item
// (AddTools does) hands the model a large id unrounded, and an error's
// text is not lost behind structuredContent.
func TestToolsResultNumbersAndErrorText(t *testing.T) {
	type order struct {
		ID int64 `json:"id"`
	}
	sess, stop := served(t, func(srv *sdk.Server) {
		AddTools(srv, core.Tool("order", "O.", func(context.Context, struct{}) (order, error) {
			return order{9007199254740993}, nil
		}, core.NoApproval()))
		addRemoteTool(srv, "pay", true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			return &sdk.CallToolResult{IsError: true,
				Content:           []sdk.Content{&sdk.TextContent{Text: "card declined"}},
				StructuredContent: map[string]any{"code": 7}}, nil
		})
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]*core.ToolDef{}
	for _, tool := range tools {
		byName[tool.Name] = tool
	}
	out, err := byName["order"].Invoke(context.Background(), json.RawMessage(`{}`))
	if err != nil || out != `{"id":9007199254740993}` {
		t.Errorf("order = %s (%v), want the id the server answered", out, err)
	}
	_, err = byName["pay"].Invoke(context.Background(), json.RawMessage(`{}`))
	if !errors.Is(err, ErrToolError) || err.Error() != "card declined" {
		t.Errorf("pay = %v, want the server's text under the sentinel", err)
	}
}

// A listing that never ends without holding a tool is refused: one that
// repeats a cursor at once, one with a new cursor each time at the page
// bound.
func TestToolsEndlessListingIsRefused(t *testing.T) {
	defer func(n int) { maxListedPages = n }(maxListedPages)
	maxListedPages = 5
	for name, tc := range map[string]struct {
		cursor func(page int) string
		pages  int
		want   string
	}{
		"same cursor":  {func(int) string { return "same" }, 2, "repeats the cursor"},
		"cursor cycle": {func(n int) string { return string(rune('a' + n%2)) }, 3, "repeats the cursor"},
		"new cursors":  {strconv.Itoa, 5, "more than 5 pages"},
	} {
		t.Run(name, func(t *testing.T) {
			pages := 0
			sess, stop := served(t, func(srv *sdk.Server) {
				srv.AddReceivingMiddleware(func(next sdk.MethodHandler) sdk.MethodHandler {
					return func(ctx context.Context, m string, r sdk.Request) (sdk.Result, error) {
						if m != "tools/list" {
							return next(ctx, m, r)
						}
						pages++
						return &sdk.ListToolsResult{Tools: []*sdk.Tool{}, NextCursor: tc.cursor(pages)}, nil
					}
				})
			})
			defer stop()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			tools, err := Tools(ctx, sess, Policy(core.NoApproval()))
			if err == nil || tools != nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("tools %v, err %v; want no tools and %q", tools, err, tc.want)
			}
			if pages != tc.pages {
				t.Errorf("%d pages read, want %d", pages, tc.pages)
			}
		})
	}
}

// Every page of an ordinary listing imports, the last one at the page
// bound included.
func TestToolsReadsEveryPage(t *testing.T) {
	defer func(n int) { maxListedPages = n }(maxListedPages)
	maxListedPages = 3
	sess, stop := servedOpts(t, &sdk.ServerOptions{PageSize: 1}, func(srv *sdk.Server) {
		for _, name := range []string{"a", "b", "c"} {
			addRemoteTool(srv, name, true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{}, nil
			})
		}
	})
	defer stop()
	tools, err := Tools(context.Background(), sess, Policy(core.NoApproval()))
	if err != nil || len(tools) != 3 {
		t.Errorf("imported %d tools (%v), want 3", len(tools), err)
	}
}
