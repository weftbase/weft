package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/thread"
)

var describe = evalhook.Hooks.Describe.(func(*thread.Definition) ([]evalhook.Definition, error))

// suite is a folder of cases that was read and has no problem.
type suite struct {
	name  string
	cases []*testCase // by name
	hash  string      // suite_hash
}

// load reads every case of a suite and holds them against def, its real
// tools' names and schemas and its prompt's values. It calls no model and
// runs no tool; Setup is called once, and a ToolSource asked once. The
// error has one line per problem, 50 at most, in an order that does not
// change: the file with its line, the field, and the reason. What a value,
// an argument, a result, an output or a message holds is never printed, the
// names of the fields in it included: there the line tells the place.
func load(name string, cases fs.FS, def *thread.Definition, setup func(*Trial)) (*suite, error) {
	if cases == nil {
		return nil, fmt.Errorf("eval: suite %s: no folder of cases was given", quote(name))
	}
	defs, err := describe(def)
	if err != nil {
		return nil, fmt.Errorf("eval: suite %s: %w", quote(name), err)
	}
	var trial Trial
	if setup != nil {
		if why, _ := contain(context.Background(), func() error { setup(&trial); return nil }); why != "" {
			return nil, fmt.Errorf("eval: suite %s: Setup %s", quote(name), why)
		}
	}

	l := &loader{suite: name, agent: agentOf(defs), named: map[string]bool{}}
	if !caseName.MatchString(name) {
		l.problem("the suite name %s is refused: %s", quote(name), nameRule)
	}
	l.setup(&trial)
	s := &suite{name: name}
	if s.cases, err = l.folder(cases); err != nil {
		return nil, fmt.Errorf("eval: suite %s: the folder cannot be read: %w", quote(name), err)
	}
	if !l.unread {
		for _, c := range trial.checks {
			if !l.named[c.name] {
				l.problem(`Setup: Check %s: no case names it under "go"`, quote(c.name))
			}
		}
	}
	switch n := len(l.problems); {
	case n == 0:
		s.hash = suiteHash(s.cases)
		return s, nil
	case n > maxProblems:
		l.problems = append(l.problems[:maxProblems], fmt.Sprintf("and %d more", n-maxProblems))
		fallthrough
	case n > 1:
		return nil, fmt.Errorf("eval: suite %s: %d problems:\n  %s", quote(name), n, strings.Join(l.problems, "\n  "))
	default:
		return nil, fmt.Errorf("eval: suite %s: %s", quote(name), l.problems[0])
	}
}

// setup checks what Setup registered.
func (l *loader) setup(t *Trial) {
	seen := map[string]bool{}
	for _, f := range t.fakes {
		if reason := l.agent.refuse(f.name, true); reason != "" {
			l.problem("Setup: Fake: %s", reason)
		} else if seen[f.name] {
			l.problem("Setup: Fake %s is registered twice", quote(f.name))
		} else if f.fn == nil {
			l.problem("Setup: Fake %s has no function", quote(f.name))
		}
		seen[f.name] = true
	}
	for _, c := range t.checks {
		if strings.TrimSpace(c.name) == "" {
			l.problem("Setup: a Check has no name")
			l.named[c.name] = true // said once
		} else if slices.Contains(l.goChecks, c.name) {
			l.problem("Setup: Check %s is registered twice", quote(c.name))
		} else if c.fn == nil {
			l.problem("Setup: Check %s has no function", quote(c.name))
		}
		l.goChecks = append(l.goChecks, c.name)
	}
}

// agent is what the cases are held against: the tools of the definition
// and of its subagents' together, as one agent, and the definition's own
// prompt and Output.
type agent struct {
	root  evalhook.Definition
	tools map[string][]agentTool
}

// agentTool is a tool with its schema decoded, nil when it has none.
type agentTool struct {
	evalhook.Tool
	schema any
}

func agentOf(defs []evalhook.Definition) agent {
	a := agent{root: defs[0], tools: map[string][]agentTool{}}
	for _, d := range defs {
		for _, t := range d.Tools {
			a.tools[t.Name] = append(a.tools[t.Name], agentTool{t, decodeSchema(t.Schema)})
		}
	}
	return a
}

func decodeSchema(b json.RawMessage) (schema any) {
	if json.Unmarshal(b, &schema) != nil {
		return nil
	}
	return schema
}

// refuse says why a case or a fake cannot name the tool, "" when it can.
// answers is set where it would give the tool's answers.
func (a agent) refuse(name string, answers bool) string {
	is := func(k evalhook.Kind) bool {
		return slices.ContainsFunc(a.tools[name], func(t agentTool) bool { return t.Kind == k })
	}
	switch {
	case is(evalhook.KindTool), is(evalhook.KindSubagent) && !answers:
		return ""
	case is(evalhook.KindSubagent):
		return fmt.Sprintf("%s is a subagent, and a subagent runs in a trial: fake the subagent's tools", quote(name))
	case is(evalhook.KindControl):
		return fmt.Sprintf("%s controls a subagent, and weft answers it itself: fake the subagent's tools", quote(name))
	case is(evalhook.KindOutput):
		return fmt.Sprintf(`%s takes the agent's typed answer, and weft answers it itself: use the check "output"`, quote(name))
	}
	var names []string
	for n, tools := range a.tools {
		if slices.ContainsFunc(tools, func(t agentTool) bool {
			return t.Kind == evalhook.KindTool || t.Kind == evalhook.KindSubagent && !answers
		}) {
			names = append(names, n)
		}
	}
	return fmt.Sprintf("neither the agent nor a subagent has a tool %s; %s", quote(name), choice(names))
}

// approvable reports whether a call of the tool may wait for a person.
func (a agent) approvable(name string) bool {
	return slices.ContainsFunc(a.tools[name], func(t agentTool) bool { return t.Approval })
}

// schemas are those of the tools of that name a case may speak of.
func (a agent) schemas(name string) (out []any) {
	for _, t := range a.tools[name] {
		if t.Kind == evalhook.KindTool || t.Kind == evalhook.KindSubagent {
			out = append(out, t.schema)
		}
	}
	return out
}

// output is the schema of the definition's own Output; ok is false when it
// has none.
func (a agent) output() (schema any, ok bool) {
	for _, t := range a.root.Tools {
		if t.Kind == evalhook.KindOutput {
			return decodeSchema(t.Schema), true
		}
	}
	return nil, false
}

// maxProblems bounds what an error lists, maxShown a name in a problem and
// maxChoice a list of names.
const (
	maxProblems = 50
	maxShown    = 80
	maxChoice   = 12
)

// quote is a name for a problem.
func quote(name string) string {
	if r := []rune(name); len(r) > maxShown {
		name = string(r[:maxShown]) + "…"
	}
	return fmt.Sprintf("%q", name)
}

var plainName = regexp.MustCompile(`^[A-Za-z0-9_./-]+$`)

// plain is a name as it is, and quoted when it holds anything a terminal or
// a log could read as more than a name.
func plain(name string) string {
	if plainName.MatchString(name) {
		return name
	}
	return quote(name)
}

// choice says what there is instead of a wrong name.
func choice(names []string) string {
	if len(names) == 0 {
		return "none is known"
	}
	slices.Sort(names)
	more := ""
	if n := len(names) - maxChoice; n > 0 {
		names, more = names[:maxChoice], fmt.Sprintf(" and %d more", n)
	}
	for i, n := range names {
		names[i] = plain(n)
	}
	return "known: " + strings.Join(names, ", ") + more
}
