package conformance_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/core/wefttest/conformance"
)

// The suite fails an adapter whose requests lose the agent's
// Instructions, and passes the same one when they carry them: each run in
// a child process, as a failing suite fails its test.
func TestSuiteChecksTheSystemText(t *testing.T) {
	const env = "WEFT_CONFORMANCE_SYSTEM"
	if mode := os.Getenv(env); mode != "" {
		conformance.Run(t, conformance.Caps{ToolChoice: true}, func(*testing.T, string) core.Model {
			probe := func(id string) wefttest.Step {
				return wefttest.ToolCalls(wefttest.Call{ID: id, Name: "probe", Args: `{"n":2}`})
			}
			m := wefttest.Script(probe("c1"), wefttest.Say("4"), probe("c2"), wefttest.Say("8"), wefttest.Say("four"))
			return conformance.RecordingModel{Model: m, Bodies: func() []string {
				var out []string
				for _, r := range m.Requests() {
					body := `{"tool_choice":"any"}`
					if mode == "kept" {
						body += r.System
					}
					out = append(out, body)
				}
				return out
			}}
		})
		return
	}
	for mode, pass := range map[string]bool{"kept": true, "lost": false} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestSuiteChecksTheSystemText$/^tool_choice_forcing$", "-test.count=1")
		cmd.Env = append(os.Environ(), env+"="+mode)
		out, err := cmd.CombinedOutput()
		if (err == nil) != pass || (!pass && !strings.Contains(string(out), "does not carry the agent's Instructions")) {
			t.Errorf("%s: %v\n%s", mode, err, out)
		}
	}
}
