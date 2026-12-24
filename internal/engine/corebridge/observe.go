package corebridge

import (
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
)

// Observer is the engine.Observer of a core agent (Worker.Observe): the
// session's records go through the agent's LoggerProvider under its
// name, with content captured by the agent's Content option when set
// (else by whether a destination wants message content, the core's
// rule), and a dropped record's Debug line goes to the agent's Logger.
// The agent's provider unset: the Observer emits nothing, and the
// session's metadata and identity still ride every call
// (engine.RunMetadata).
func Observer(a *core.Agent) *engine.Observer {
	o := &engine.Observer{Logs: a.LoggerProvider(), Agent: a.Name(), Logger: a.Logger()}
	if c, set := seam.ContentCapture(a); set {
		o.Content = &c
	}
	return o
}
