package mcp

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// S2: a tool the agent's ParkSource names — or any tool, when the
// source panics — parks the served agent's run, never running: the
// agent tool answers SUBAGENT_PENDING (ADR 0030, amendment 2026-11-10).
func TestAddAgentHonoursParkSource(t *testing.T) {
	for name, src := range map[string]func(context.Context) []string{
		"names_the_tool": func(context.Context) []string { return []string{"refund"} },
		"panics":         func(context.Context) []string { panic("breakpoint store down") },
	} {
		t.Run(name, func(t *testing.T) {
			var ran atomic.Int32
			agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund"}), wefttest.Say("refunded")),
				core.Name("bp"), seam.ParkSource(src),
				core.Tool("refund", "Refund.", func(context.Context, struct{}) (string, error) {
					ran.Add(1)
					return "refunded", nil
				}, core.NoApproval()))
			s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
			AddAgent(s, agt, "Breakpointed agent.")
			text, isErr, err := callAgent(t, context.Background(), newSession(t, s), "bp", "refund order 7")
			if err != nil {
				t.Fatal(err)
			}
			if !isErr || ran.Load() != 0 {
				t.Fatalf("parked tool ran over MCP: %q (handler ran %d)", text, ran.Load())
			}
			if !strings.HasPrefix(text, core.CodeSubagentPending) {
				t.Errorf("result text = %q, want a %s error", text, core.CodeSubagentPending)
			}
		})
	}
}
