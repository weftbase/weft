package core

import (
	"fmt"

	"go.opentelemetry.io/otel/attribute"
)

// A run whose instructions were rendered from a prompt file
// (seam.PromptInstructions) reports the prompt's name and version, and
// an id the host gives in place of the text in every hash: the text
// holds personal values, and a plain hash lets a reader test guesses.

const (
	attrPromptName      = attribute.Key("weft.prompt.name")
	attrPromptVersionID = attribute.Key("weft.prompt.version_id")
)

// promptRef is seam.PromptRef's shape on the hook table.
type promptRef = struct{ Name, VersionID, InstructionsID string }

type promptInstructionsOption struct {
	text string
	ref  promptRef
}

func (o promptInstructionsOption) applyRun(c *runConfig) {
	c.system, c.systemSet = o.text, true
	c.prompt = &promptRun{ref: o.ref}
	for _, f := range []struct{ name, value string }{
		{"Name", o.ref.Name}, {"VersionID", o.ref.VersionID}, {"InstructionsID", o.ref.InstructionsID},
	} {
		if f.value == "" {
			c.refuseRun(fmt.Errorf("PromptInstructions: PromptRef.%s is empty", f.name))
		}
	}
}

// promptRun is one run's prompt.
type promptRun struct{ ref promptRef }

// attrs name the prompt, beside weft.instructions.hash; none for a nil p.
func (p *promptRun) attrs() []attribute.KeyValue {
	if p == nil {
		return nil
	}
	return []attribute.KeyValue{attrPromptName.String(p.ref.Name), attrPromptVersionID.String(p.ref.VersionID)}
}

// standIn is what is hashed in place of the run's instructions. It has
// a fixed length, so no id can read as another id and a tool's snippet.
func (p *promptRun) standIn() string {
	return hashText("weft.prompt.instructions\x00" + p.ref.InstructionsID)
}

// hashedInstructions is what every hash of the run's own instructions
// is taken over: their text, or its stand-in when it came from a prompt.
func (c *runConfig) hashedInstructions() string {
	if c.prompt != nil {
		return c.prompt.standIn()
	}
	return c.system
}

// systemHash is the hash of the system text a step is sent: composed,
// the instructions with the snippets of tools; "" when the step is sent
// none. A prompt's instructions are the run's own at every step: the
// loop refuses such a run on an agent with a PrepareStep.
func (a *Agent) systemHash(c *runConfig, composed string, tools []*ToolDef) string {
	switch {
	case composed == "":
		return ""
	case c.prompt != nil:
		return hashText(composeSystem(c.prompt.standIn(), tools))
	case composed == a.system:
		return a.instructionsHash
	default:
		return hashText(composed)
	}
}
