package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// An import says for the whole server if its tools need approval, before
// the server is asked; a single tool may differ.
func TestToolsNeedsAnApprovalChoiceForTheServer(t *testing.T) {
	listed := 0
	sess, stop := served(t, func(srv *sdk.Server) {
		for _, n := range []string{"search", "pay"} {
			addRemoteTool(srv, n, true, func(context.Context, *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
				return &sdk.CallToolResult{}, nil
			})
		}
		srv.AddReceivingMiddleware(func(next sdk.MethodHandler) sdk.MethodHandler {
			return func(ctx context.Context, method string, req sdk.Request) (sdk.Result, error) {
				if method == "tools/list" {
					listed++
				}
				return next(ctx, method, req)
			}
		})
	})
	defer stop()
	for name, opts := range map[string][]Option{
		"no Policy": {Server("shop")}, "a Policy without it": {Server("shop"), Policy(core.MaxResultBytes(10))},
	} {
		tools, err := Tools(t.Context(), sess, opts...)
		if !errors.Is(err, core.ErrNoApprovalChoice) || tools != nil || listed != 0 {
			t.Fatalf("%s: tools %v, err %v, %d listings; want ErrNoApprovalChoice before the server is asked", name, tools, err, listed)
		}
		for _, s := range []string{`"shop"`, "mcp.Policy(weft.NoApproval())", "mcp.Policy(weft.RequireApproval())", "With"} {
			if !strings.Contains(err.Error(), s) {
				t.Errorf("%s: the refusal does not name %s: %v", name, s, err)
			}
		}
	}
	for name, own := range map[string]core.ToolOption{"alone": seam.OwnTool(), "with a choice": core.ToolOptions(core.NoApproval(), seam.OwnTool())} {
		if tools, err := Tools(t.Context(), sess, Server("shop"), Policy(own)); err == nil || tools != nil || !strings.Contains(err.Error(), "OwnTool") {
			t.Errorf("OwnTool %s: tools %v, err %v; want a refusal: they are the server's tools", name, tools, err)
		}
	}
	tools, err := Tools(t.Context(), sess, Policy(core.RequireApproval()))
	if err != nil || len(tools) != 2 {
		t.Fatalf("tools %v, err %v", tools, err)
	}
	for i, tool := range tools {
		if tool.Name == "search" {
			tools[i] = tool.With(core.NoApproval())
		}
	}
	res, err := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "search", Args: `{}`}, wefttest.Call{ID: "c2", Name: "pay", Args: `{}`})), core.Tools(tools...)).
		Generate(t.Context(), core.Prompt("go"))
	if err != nil || len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.Name != "pay" {
		t.Fatalf("res %+v, err %v; want only pay waiting", res, err)
	}
}

// AddTools refuses tools without a choice and names them all; an agent
// served with AddAgent needs none for its own tool.
func TestAddToolsNeedsAnApprovalChoice(t *testing.T) {
	raw := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.RawTool(name, "", nil, func(context.Context, json.RawMessage) (string, error) { return "", nil }, opts...)
	}
	srv := sdk.NewServer(&sdk.Implementation{Name: "s", Version: "0"}, nil)
	add := func(tools ...*core.ToolDef) (p any) {
		defer func() { p = recover() }()
		AddTools(srv, tools...)
		return nil
	}
	err, _ := add(raw("refund"), raw("lookup", core.NoApproval()), raw("wire")).(error)
	if !errors.Is(err, core.ErrNoApprovalChoice) || !strings.Contains(err.Error(), `"refund", "wire"`) || strings.Contains(err.Error(), "lookup") {
		t.Errorf("AddTools: %v, want ErrNoApprovalChoice naming refund and wire", err)
	}
	if text := err.Error(); !strings.Contains(text, "weft.NoApproval()") || strings.Contains(text, "RequireApp") || !strings.Contains(text, "nobody can approve") {
		t.Errorf("AddTools offers what it does not take, or hides that nobody can approve: %s", text)
	}
	for _, ask := range []core.ToolOption{core.RequireApproval(), core.RequireApprovers(2)} {
		if p, _ := add(raw("refund", ask)).(string); !strings.Contains(p, `"refund"`) || !strings.Contains(p, "nobody can approve") {
			t.Errorf("AddTools with a tool that asks: %v, want that nobody can approve the call", p)
		}
	}
	if p := add(raw("lookup", core.NoApproval()), raw("own", seam.OwnTool())); p != nil {
		t.Errorf("AddTools refused tools that chose: %v", p)
	}
	AddAgent(srv, core.New(wefttest.Script(), core.Name("helper")), "Helps.")
}
