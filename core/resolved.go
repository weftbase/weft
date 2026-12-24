package core

import "fmt"

// toolSet is one read of an agent's tools (core/seam's ReadTools and
// ToolSet), kept so that several consultations resolve against that one
// read: a run under UseTools advertises it at every step, and
// ServeCallGated runs a call under the tool of its name in it. It
// belongs to the agent that read it; the zero toolSet belongs to none.
type toolSet struct {
	agent *Agent
	tools []*ToolDef
}

// readTools reads the agent's tools once: the ToolSource's answer when
// the agent has one, validated as a step's snapshot is (ErrNilTool,
// ErrDuplicateTool), and the registered set otherwise. A source that
// panics is an error naming the panic, never a crash of the caller.
func (a *Agent) readTools() (toolSet, error) {
	tools, err := a.servedTools()
	if err != nil {
		return toolSet{}, err
	}
	if tools == nil {
		tools = []*ToolDef{} // read, and empty: never "not read" (serveCall)
	}
	return toolSet{agent: a, tools: tools}, nil
}

// copies returns copies of the set's tools, in the order the read gave
// them: for inspection, never to run.
func (s toolSet) copies() []*ToolDef {
	out := make([]*ToolDef, len(s.tools))
	for i, t := range s.tools {
		out[i] = t.clone()
	}
	return out
}

// of returns the set's tools when it belongs to a, else an error
// wrapping ErrInvalidRunOption.
func (s toolSet) of(a *Agent) ([]*ToolDef, error) {
	if s.agent != a {
		return nil, fmt.Errorf("%w: the tool set was not read from this agent (ReadTools)", ErrInvalidRunOption)
	}
	return s.tools, nil
}

// useToolsOption is core/seam's UseTools: every step of the run
// resolves against s in place of a fresh fetch.
type useToolsOption struct{ s toolSet }

func (o useToolsOption) applyRun(c *runConfig) {
	s := o.s
	c.toolSet = &s
}
