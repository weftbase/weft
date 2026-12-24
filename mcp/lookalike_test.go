package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
)

// A tool served over MCP refuses look-alike keys as an agent's own does:
// its handler never reads them.
func TestServedToolRefusesLookAlikeKeys(t *testing.T) {
	schema, err := core.ParseSchema(json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	ran := 0
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddTools(s, core.RawTool("read", "Read.", schema, func(context.Context, json.RawMessage) (string, error) { ran++; return "ok", nil }, core.NoApproval()))
	sess := newSession(t, s)
	for _, args := range []string{`{"path":"/ws","path":"/etc/x"}`, `{"PATH":"/etc/x"}`, `{"path":"/ws","Path":"/etc/x"}`} {
		res, err := sess.CallTool(t.Context(), &sdk.CallToolParams{Name: "read", Arguments: json.RawMessage(args)})
		if err == nil && (!res.IsError || !strings.Contains(res.Content[0].(*sdk.TextContent).Text, "INVALID_INPUT")) {
			t.Errorf("%s: %+v", args, res)
		}
		if ran != 0 {
			t.Errorf("%s: ran %d (%v)", args, ran, err)
		}
	}
}
