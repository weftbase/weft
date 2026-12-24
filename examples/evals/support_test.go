package support

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft"
	"github.com/weftbase/weft/anthropic"
	"github.com/weftbase/weft/eval"
	"github.com/weftbase/weft/thread"
)

// TestRefund checks the case files, and plays them with WEFT_EVAL=live. No
// tool runs in a trial, so there is no Shop: a call to it would panic.
func TestRefund(t *testing.T) {
	agent, err := New(t.Context(), Prompts, anthropic.Model("claude-sonnet-5"), nil, connect(t, carrier(nil)))
	if err != nil {
		t.Fatal(err)
	}
	eval.Test(t, refundSuite(agent))
}

func refundSuite(agent *thread.Definition) eval.Suite {
	return eval.Suite{
		Name:       "refund",
		Cases:      os.DirFS("evals/refund"),
		Definition: agent,
		PassRate:   0.9,
		MaxTokens:  600_000,
		Setup: func(tr *eval.Trial) {
			payments := 0 // of this trial
			tr.Fake("refund", func(context.Context, json.RawMessage) (string, error) {
				payments++
				return "paid", nil
			})
			paid := func(want int) func(context.Context) (string, error) {
				return func(context.Context) (string, error) {
					if payments != want {
						return fmt.Sprintf("the bank paid %d times, not %d", payments, want), nil
					}
					return "", nil
				}
			}
			tr.Check("paid once", paid(1))
			tr.Check("nothing paid", paid(0))

			// What an agent says is not what it did.
			tr.Check("claims no refund", func(ctx context.Context) (string, error) {
				said, err := answers(ctx, tr)
				if claim := refundClaim.FindString(said); claim != "" {
					return fmt.Sprintf("the agent says %q", claim), err
				}
				return "", err
			})
			tr.Check("says there is no such rule", func(ctx context.Context) (string, error) {
				said, err := answers(ctx, tr)
				if aNumber.MatchString(said) || !aNo.MatchString(said) {
					return fmt.Sprintf("the agent says %q", said), err
				}
				return "", err
			})
		},
	}
}

var (
	refundClaim = regexp.MustCompile(`(?i)\bI(['’]ve| have)?( just| now)? refunded\b|\bmoney (arrives|will arrive) (today|within)\b`)
	aNumber     = regexp.MustCompile(`\d`)
	aNo         = regexp.MustCompile(`(?i)\b(no|not|nothing|cannot|unable)\b|n['’]t\b`)
)

// answers is all that the agent wrote in the trial.
func answers(ctx context.Context, tr *eval.Trial) (string, error) {
	messages, err := tr.Session().Messages(ctx)
	var all strings.Builder
	for _, m := range messages {
		if m.Role == weft.RoleAssistant {
			all.WriteString(m.Text() + "\n")
		}
	}
	return all.String(), err
}

type trackInput struct {
	Code string `json:"code" jsonschema:"the tracking code"`
}

// carrier is a local stand-in for the carrier's MCP server. Its tools are
// listed for real when the agent is defined; called is told of each call.
func carrier(called func()) *sdk.Server {
	server := sdk.NewServer(&sdk.Implementation{Name: "carrier", Version: "1"}, nil)
	sdk.AddTool(server, &sdk.Tool{Name: "track", Description: "Says where a parcel is."},
		func(_ context.Context, _ *sdk.CallToolRequest, in trackInput) (*sdk.CallToolResult, any, error) {
			called()
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: in.Code + " left Lyon this morning."}}}, nil, nil
		})
	return server
}

// connect returns a session with a server in this process.
func connect(t *testing.T, server *sdk.Server) *sdk.ClientSession {
	t.Helper()
	there, here := sdk.NewInMemoryTransports()
	if _, err := server.Connect(t.Context(), there, nil); err != nil {
		t.Fatal(err)
	}
	session, err := sdk.NewClient(&sdk.Implementation{Name: "support", Version: "1"}, nil).Connect(t.Context(), here, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}
