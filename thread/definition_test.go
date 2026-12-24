package thread

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// defAgent is an agent with one tool, "lookup".
func defAgent(opts ...core.Option) *core.Agent {
	lookup := core.Tool("lookup", "Look up.", func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval())
	return core.New(wefttest.Script(), append([]core.Option{lookup}, opts...)...)
}

// mustDefine is Define that fails the test on an error.
func mustDefine(t *testing.T, name string, agent *core.Agent, opts ...DefineOption) *Definition {
	t.Helper()
	d, err := Define(name, agent, opts...)
	if err != nil {
		t.Fatalf("Define(%q) = %v", name, err)
	}
	return d
}

// Define takes no ctx and no Storage: building a Definition is a value
// with no I/O.
var _ func(string, *core.Agent, ...DefineOption) (*Definition, error) = Define

// Every refusal of Define returns a nil Definition and an error that
// matches ErrBadInput (and the cause the row names), reads
// "thread: define "name": …" and names the offending option or subagent.
func TestDefineRefusals(t *testing.T) {
	researcher := mustDefine(t, "researcher", defAgent(), Aliases("finder"))
	writer := mustDefine(t, "writer", defAgent())
	otherResearcher := mustDefine(t, "researcher", defAgent())
	lead := mustDefine(t, "lead", defAgent(), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval())))
	prepare := core.PrepareStep(func(_ context.Context, _ int, r core.ModelRequest) (core.ModelRequest, error) { return r, nil })
	type submit struct {
		Answer string `json:"answer"`
	}
	cases := []struct {
		row   string
		name  string
		agent *core.Agent
		opts  []DefineOption
		also  error  // a second sentinel the error matches, if any
		names string // a fragment the message holds
	}{
		{"empty name", "", defAgent(), nil, journal.ErrBadID, "the name"},
		{"name with a bad first byte", "-support", defAgent(), nil, journal.ErrBadID, "the name"},
		{"name with a bad byte", "my support", defAgent(), nil, journal.ErrBadID, "the name"},
		{"name over 64 bytes", strings.Repeat("a", 65), defAgent(), nil, journal.ErrBadID, "the name"},
		{"nil agent", "support", nil, nil, nil, "nil agent"},
		{"agent with PrepareStep", "support", defAgent(prepare), nil, ErrUnsupportedAgent, "PrepareStep"},
		{"alias outside the grammar", "support", defAgent(), []DefineOption{Aliases("old support")}, journal.ErrBadID, "Aliases"},
		{"empty alias", "support", defAgent(), []DefineOption{Aliases("")}, journal.ErrBadID, "Aliases"},
		{"alias equal to the name", "support", defAgent(), []DefineOption{Aliases("support")}, nil, `Aliases: "support"`},
		{"alias given twice", "support", defAgent(), []DefineOption{Aliases("old"), Aliases("old")}, nil, `Aliases: "old"`},
		{"alias equal to a subagent definition's name", "support", defAgent(),
			[]DefineOption{Aliases("researcher"), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `"researcher" answers for two definitions`},
		{"alias equal to a subagent definition's alias", "support", defAgent(),
			[]DefineOption{Aliases("finder"), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `"finder" answers for two definitions`},
		{"subagent definition named as the definition", "researcher", defAgent(),
			[]DefineOption{Subagent("research", "Research.", otherResearcher, ToolPolicy(core.NoApproval()))}, nil, `subagent definition "researcher"`},
		{"two subagent definitions of one name", "support", defAgent(),
			[]DefineOption{Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval())), Subagent("dig", "Dig.", otherResearcher, ToolPolicy(core.NoApproval()))}, nil, `"researcher" answers for two definitions`},
		{"maxSubagents negative", "support", defAgent(), []DefineOption{MaxSubagents(-1)}, nil, "MaxSubagents(-1)"},
		{"maxSubagents invalid then valid", "support", defAgent(), []DefineOption{MaxSubagents(-1), MaxSubagents(4)}, nil, "MaxSubagents(-1)"},
		{"ApprovalExpiry negative", "support", defAgent(), []DefineOption{ApprovalExpiry(-time.Second)}, nil, "ApprovalExpiry(-1s)"},
		{"ApprovalExpiry under 1ms", "support", defAgent(), []DefineOption{ApprovalExpiry(time.Microsecond)}, nil, "ApprovalExpiry(1µs)"},
		{"ApprovalExpiry over the open-turn cap", "support", defAgent(), []DefineOption{ApprovalExpiry(journal.MaxOpenTurnAge + time.Hour)}, nil, "ApprovalExpiry("},
		{"subagent with an empty tool name", "support", defAgent(), []DefineOption{Subagent("", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, "Subagent: empty tool name"},
		{"subagent with a nil definition", "support", defAgent(), []DefineOption{Subagent("research", "Research.", nil, ToolPolicy(core.NoApproval()))}, nil, `Subagent "research": nil definition`},
		{"subagent with a zero definition", "support", defAgent(), []DefineOption{Subagent("research", "Research.", &Definition{}, ToolPolicy(core.NoApproval()))}, nil, `Subagent "research": the definition was not built by Define`},
		{"two subagents of one tool name", "support", defAgent(),
			[]DefineOption{Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval())), Subagent("research", "Write.", writer, ToolPolicy(core.NoApproval()))}, nil, `Subagent "research": two subagents`},
		{"subagent named as an agent tool", "support", defAgent(), []DefineOption{Subagent("lookup", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `Subagent "lookup": the agent has a tool`},
		{"subagent named as the output tool", "support", defAgent(core.Output[submit]()),
			[]DefineOption{Subagent("submit_output", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `Subagent "submit_output": the agent has a tool`},
		{"subagent whose definition has subagents", "support", defAgent(), []DefineOption{Subagent("delegate", "Lead.", lead, ToolPolicy(core.NoApproval()))}, ErrSubagentDepth, `Subagent "delegate": definition "lead" has subagents`},
		{"subagent tool name with a space", "support", defAgent(), []DefineOption{Subagent("re search", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `Subagent "re search": the tool name`},
		{"subagent tool name with a dot", "support", defAgent(), []DefineOption{Subagent("re.search", "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `Subagent "re.search": the tool name`},
		{"subagent tool name over 64 bytes", "support", defAgent(), []DefineOption{Subagent(strings.Repeat("r", 65), "Research.", researcher, ToolPolicy(core.NoApproval()))}, nil, `the tool name`},
		{"a Timeout on an Async subagent", "support", defAgent(),
			[]DefineOption{Subagent("research", "Research.", researcher, Async(), ToolPolicy(core.Timeout(time.Minute)), ToolPolicy(core.NoApproval()))}, nil, `Subagent "research": ToolPolicy(Timeout(1m0s)) with Async`},
		{"a Timeout above the longest child wait", "support", defAgent(),
			[]DefineOption{Subagent("research", "Research.", researcher, ToolPolicy(core.Timeout(25*time.Hour)), ToolPolicy(core.NoApproval()))}, nil, `Subagent "research": ToolPolicy(Timeout(25h0m0s)): out of range`},
	}
	for _, c := range cases {
		t.Run(c.row, func(t *testing.T) {
			d, err := Define(c.name, c.agent, c.opts...)
			if d != nil || err == nil {
				t.Fatalf("Define = %v, %v; want a refusal", d, err)
			}
			if !errors.Is(err, ErrBadInput) {
				t.Errorf("error %q does not match ErrBadInput", err)
			}
			if c.also != nil && !errors.Is(err, c.also) {
				t.Errorf("error %q does not match %v", err, c.also)
			}
			// An option out of range is ErrBadInput alone (the errors
			// table's row), never a write's ErrCap.
			if errors.Is(err, ErrCap) && !errors.Is(c.also, ErrCap) {
				t.Errorf("error %q matches ErrCap: an option out of range is ErrBadInput only", err)
			}
			prefix := `thread: define "` + c.name + `": `
			if !strings.HasPrefix(err.Error(), prefix) {
				t.Errorf("error %q does not start with %q", err, prefix)
			}
			if !strings.Contains(err.Error(), c.names) {
				t.Errorf("error %q does not name %q", err, c.names)
			}
		})
	}
}

// A subagent has one approval rule, as a tool has: two among its
// ToolPolicy options are a Define refusal naming the subagent, as every
// other subagent mistake is (core.Tool panics on them).
func TestSubagentOneRule(t *testing.T) {
	researcher := mustDefine(t, "researcher", defAgent())
	allow := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() })
	for _, c := range []struct {
		row  string
		opts []SubagentOption
	}{
		{"RequireApproval and ApprovalRule", []SubagentOption{ToolPolicy(core.RequireApproval(), allow)}},
		{"across two ToolPolicy options", []SubagentOption{ToolPolicy(allow), ToolPolicy(allow)}},
	} {
		t.Run(c.row, func(t *testing.T) {
			_, err := Define("support", defAgent(), Subagent("research", "Research.", researcher, c.opts...))
			if !errors.Is(err, ErrBadInput) || !strings.Contains(fmt2(err), `subagent "research"`) || !strings.Contains(fmt2(err), "two approval rules") {
				t.Fatalf("Define = %v, want ErrBadInput naming the subagent and its two rules", err)
			}
		})
	}
	// A negative ApprovalRuleTimeout panics where it is built, as on a
	// tool, before ToolPolicy sees it.
	func() {
		defer func() {
			if r := recover(); r == nil || !strings.Contains(fmt2(r), "ApprovalRuleTimeout(-1s)") {
				t.Fatalf("recover() = %v, want the negative-bound panic", r)
			}
		}()
		Subagent("research", "Research.", researcher, ToolPolicy(core.ApprovalRuleTimeout(-time.Second)), ToolPolicy(core.NoApproval()))
	}()
	// A quorum is no rule: it combines with either.
	mustDefine(t, "support", defAgent(), Subagent("research", "Research.", researcher, ToolPolicy(core.RequireApprovers(2), allow)))
}

// fmt2 is a recovered panic value as text.
func fmt2(r any) string {
	if err, ok := r.(error); ok {
		return err.Error()
	}
	s, _ := r.(string)
	return s
}

// What Define accepts: an unnamed agent, a nil option, one definition
// bound under two tool names, aliases given twice adding up, the last
// valid maxSubagents and ApprovalExpiry winning, and 0 as the default of
// ApprovalExpiry, maxSubagents and MaxRestarts.
func TestDefineAccepts(t *testing.T) {
	researcher := mustDefine(t, "researcher", defAgent())
	d := mustDefine(t, "support", defAgent(),
		nil,
		Aliases("support-bot"), Aliases("helpdesk"),
		Subagent("research", "Research.", researcher, nil, Async(), ToolPolicy(core.NoApproval())),
		Subagent("dig", "Dig.", researcher, ToolPolicy(core.NoApproval())),
		MaxSubagents(8), MaxSubagents(4),
		ApprovalExpiry(time.Hour), ApprovalExpiry(journal.MaxOpenTurnAge),
		RequireSignedDecisions())
	if d.Name() != "support" || !slices.Equal(d.aliases, []string{"support-bot", "helpdesk"}) {
		t.Errorf("names = %q, %q", d.Name(), d.aliases)
	}
	if len(d.subagents) != 2 || !d.subagents[0].async || d.subagents[1].async || d.subagents[0].description != "Research." {
		t.Errorf("subagents = %+v", d.subagents)
	}
	if got := d.tree(); len(got) != 2 || got[0] != d || got[1] != researcher {
		t.Errorf("tree = %v", got)
	}
	if d.maxSubagents != 4 || d.approvalExpiry != journal.MaxOpenTurnAge || !d.requireSigned {
		t.Errorf("options = %d, %v, %v", d.maxSubagents, d.approvalExpiry, d.requireSigned)
	}
	if z := mustDefine(t, "plain", core.New(wefttest.Script()), ApprovalExpiry(0), MaxSubagents(0), MaxRestarts(0)); z.approvalExpiry != 0 || z.maxSubagents != 0 || z.run.restarts != 0 || z.requireSigned {
		t.Errorf("defaults = %+v", z)
	}
}

// A session's header names the definition that serves it (ext.agent).
// The definition whose name or alias equals it, in any tree given,
// resolves it; a session the 0.26 line created recorded its agent's
// core.Name there, so a definition of another name serves it by alias.
func TestResolveDefinition(t *testing.T) {
	// The header ext as the 0.26 line's session creation wrote it: the agent's core.Name.
	ext, err := engine.HeaderExt("support-bot", []byte("salt"), "k1", time.Time{}, "")
	if err != nil {
		t.Fatal(err)
	}
	delete(ext, engine.ExtCreatedAt) // 0.26 recorded no creation time
	recorded := engine.HeaderAgent(journal.Header{ID: "s1", Ext: ext})
	if recorded != "support-bot" {
		t.Fatalf("ext.agent = %q", recorded)
	}
	agent := defAgent(core.Name("support-bot"))
	researcher := mustDefine(t, "researcher", defAgent(), Aliases("finder"))
	renamed := mustDefine(t, "support", agent, Aliases("support-bot"), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval())))
	same := mustDefine(t, "support-bot", agent)
	billing := mustDefine(t, "billing", defAgent(), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval())))

	for _, c := range []struct {
		row   string
		agent string
		roots []*Definition
		want  *Definition
	}{
		{"a 0.26 session by alias", recorded, []*Definition{billing, renamed}, renamed},
		{"a 0.26 session by name", recorded, []*Definition{same}, same},
		{"by name", "support", []*Definition{renamed}, renamed},
		{"a subagent definition by name", "researcher", []*Definition{renamed}, researcher},
		{"a subagent definition by alias", "finder", []*Definition{renamed}, researcher},
		{"a subagent shared by two roots counts once", "researcher", []*Definition{renamed, billing}, researcher},
		{"a nil root is skipped", "billing", []*Definition{nil, billing}, billing},
	} {
		got, err := resolveDefinition(c.agent, c.roots...)
		if err != nil || got != c.want {
			t.Errorf("%s: resolveDefinition(%q) = %v, %v; want %q", c.row, c.agent, got, err, c.want.Name())
		}
	}

	if got, err := resolveDefinition("orders", renamed, billing); got != nil || !errors.Is(err, ErrUnknownDefinition) || !strings.Contains(err.Error(), `"orders"`) {
		t.Errorf("unknown name = %v, %v; want ErrUnknownDefinition naming it", got, err)
	}
	if got, err := resolveDefinition("support"); got != nil || !errors.Is(err, ErrUnknownDefinition) {
		t.Errorf("no roots = %v, %v; want ErrUnknownDefinition", got, err)
	}
	got, err := resolveDefinition(recorded, renamed, same)
	if got != nil || !errors.Is(err, ErrBadInput) || !strings.Contains(err.Error(), `definition "support"; definition "support-bot"`) {
		t.Errorf("two candidates = %v, %v; want ErrBadInput naming both", got, err)
	}
}

// A Definition does not change after Define: not when the caller
// mutates the options slice, the names given to Aliases, or the subagent
// options slice, nor through the agent, whose tools New froze.
func TestDefinitionIsImmutable(t *testing.T) {
	researcher := mustDefine(t, "researcher", defAgent())
	names := []string{"old", "older"}
	hopts := []SubagentOption{Async(), ToolPolicy(core.NoApproval())}
	opts := []DefineOption{Aliases(names...), Subagent("research", "Research.", researcher, hopts...), MaxSubagents(2)}
	names[0] = "mutated" // after Aliases, before Define
	d := mustDefine(t, "support", defAgent(), opts...)

	opts[0], opts[2] = Aliases("x"), MaxSubagents(9)
	names[1] = "mutated"
	hopts[0] = nil
	tools := d.agent.Tools()
	tools[0].Name = "mutated"

	if !slices.Equal(d.aliases, []string{"old", "older"}) || d.maxSubagents != 2 || !d.subagents[0].async {
		t.Errorf("definition changed: %q, %d, %+v", d.aliases, d.maxSubagents, d.subagents)
	}
	if got := d.agent.Tools()[0].Name; got != "lookup" {
		t.Errorf("agent tool = %q", got)
	}
}

// One Definition is read from many goroutines at once, and Define reads
// a subagent definition other Defines read too (-race).
func TestDefinitionConcurrentReads(t *testing.T) {
	researcher := mustDefine(t, "researcher", defAgent(), Aliases("finder"))
	support := mustDefine(t, "support", defAgent(), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval())))
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			if support.Name() != "support" || len(support.tree()) != 2 {
				t.Error("read changed")
			}
			if got, err := resolveDefinition("finder", support); got != researcher || err != nil {
				t.Errorf("resolve = %v, %v", got, err)
			}
			if _, err := Define("lead"+string(rune('a'+i)), defAgent(), Subagent("research", "Research.", researcher, ToolPolicy(core.NoApproval()))); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// The zero and nil Definitions answer Name with "" and do not panic;
// Define refuses either as a subagent (TestDefineRefusals).
func TestDefinitionZeroValue(t *testing.T) {
	var nilDef *Definition
	if nilDef.Name() != "" || (&Definition{}).Name() != "" {
		t.Error("a nil or zero Definition has a name")
	}
	if got, err := resolveDefinition("", &Definition{}); got != nil || err == nil {
		t.Errorf("resolve of the zero Definition's name = %v, %v; want an error", got, err)
	}
}
