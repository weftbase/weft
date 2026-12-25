package engine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// Version rules (J8, J13): the stamp a turn
// runs under, the hashes of what each model step was shown, the
// min_reader a batch needs, and the narrow check an adopt runs.

// Results of the narrow check at adopt, stored in the adopt record's
// checks. An open set on read.
const (
	CheckOK            = "ok"
	CheckToolMissing   = "tool_missing"
	CheckSchemaChanged = "schema_changed"
	CheckClassChanged  = "class_changed"
	// CheckToolsChanged: a call of the last model step with no record
	// yet, chosen against a tool list other than the adopting worker's
	// (req.tools differs).
	CheckToolsChanged = "tools_changed"
)

// minReader is the min_reader a batch of records needs (J8), the highest
// of its records': ResolveProto for a person's answer to an `unknown`
// call, PromptProto for a turn start or adopt whose head
// names a prompt (an end's is for reading alone), DeliverProto for a child intent with deliver (a reader
// below it would fold the delivered answer as a plain note),
// LoopProto for a turn start, else 0. The store keeps
// the highest min_reader it was given, so the session's first turn start
// raises it to LoopProto in its own append, its first deliver intent
// to DeliverProto and its first prompt to PromptProto, and an older
// reader is refused at Claim from then on.
// A session of a test run is at EvalProto from its creation (headerReader).
// The level is per what the batch holds, never this build's top, so a
// session that never uses a level-2 record stays at level 1, open to the
// workers of the 0.26 line.
func minReader(recs []journal.Record) journal.Proto {
	var p journal.Proto
	for _, r := range recs {
		switch {
		case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult && resolved(r):
			p = max(p, ResolveProto)
		case r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent && delivers(r):
			p = max(p, DeliverProto)
		case r.Kind == journal.KindTurn && r.Phase != journal.PhaseEnd && prompted(r):
			p = max(p, PromptProto)
		case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart:
			p = max(p, LoopProto)
		}
	}
	return p
}

// prompted reports a turn record whose head names a prompt.
func prompted(r journal.Record) bool {
	var h struct {
		Prompt *journal.PromptRef `json:"prompt"`
	}
	return decodeHead(r.Head, &h) == nil && h.Prompt != nil
}

// resolved reports a result record whose head holds a person's answer.
func resolved(r journal.Record) bool {
	var h journal.ToolResultHead
	return decodeHead(r.Head, &h) == nil && h.Resolved != ""
}

// delivers reports a child intent record whose head asks delivery.
func delivers(r journal.Record) bool {
	var h journal.ChildIntentHead
	return decodeHead(r.Head, &h) == nil && h.Deliver
}

// ToolSpec is one tool as a model call is shown it: its name, its
// description and its input schema.
type ToolSpec struct {
	Name        string
	Description string
	Schema      []byte
}

// Request is what one model call is shown: the system text, the tool
// list, the model params and the transcript as recorded. Its
// hashes are stored in the model result's head.
type Request struct {
	Step   string // the model step id minted for this ask
	System string
	// Prompt, when set, names the prompt System was made from, the text
	// the run's records store: it is sent as it is, an empty one too, never
	// the program's own in its place. InstructionsID is then the run's id
	// for that text, the same at each of its model steps (SystemID with no
	// snippets): telemetry hashes it where it would hash the text. Neither
	// enters a hash or the JSON of a Request.
	Prompt         *journal.PromptRef `json:"-"`
	InstructionsID string             `json:"-"`
	Tools          []ToolSpec
	Config         json.RawMessage
	Transcript     []core.Message
	// Live, when set, receives what the model streams for this call
	// (Worker.Live): each core.TextDelta, core.ReasoningDelta and
	// core.ToolArgsDelta as it arrives. It is called on the model call's goroutine, never
	// after Respond returned, and must not block. nil: nobody listens,
	// and the call streams nothing. It enters no hash and is not data:
	// a Request marshalled to JSON leaves it out.
	Live func(core.Event) `json:"-"`
	// Index is the step's 0-based place among the turn's answered model
	// steps: what telemetry numbers it by. It enters no hash either.
	Index int `json:"-"`
}

// ProviderStamp names who answered a model step (J13): stored in the
// model result's head, never in its payload.
type ProviderStamp struct {
	Provider string
	API      string
	Model    string
}

// ToolShape is what the narrow check compares for a tool: its class
// (journal.Class*, "" read as never) and the h1 hash of its schema.
// Approval says that a first call waits for a decision (a wait, not an
// intent), for the count caps of J16. Reconcile says that the tool has a
// Reconcile, which recovery asks before `unknown`. Child says that a
// call runs as a child session (Tool.Child) in this session, which is
// not itself a child (depth 1), for the open-children cap of J16.
type ToolShape struct {
	Class    string
	Schema   string
	Approval bool
	// Input is the input schema itself, which a deny grant made under
	// another one is read against (denyApplies); not part of the narrow
	// check.
	Input []byte
	// Refuse is the tool's (Tool.Refuse); not part of the narrow check.
	Refuse func(args json.RawMessage) error
	// Unreadable is the tool's (Tool.Unreadable); not part of the narrow
	// check.
	Unreadable func(args json.RawMessage) error
	// Quorum is the tool's (Tool.Quorum): above one, a session allow
	// grant does not decide a call (capCalls); not part of the narrow
	// check.
	Quorum uint32
	// Always is the tool's (Tool.Always, standing); not part of the narrow
	// check.
	Always    bool
	Reconcile bool
	Answer    bool // an ok call ends the turn (Tool.Answer)
	Child     bool
	// Sequential: a call is a barrier in its step's dispatch
	// (Tool.Sequential); not part of the narrow check.
	Sequential bool
	// Rule: the tool has an approval rule (Tool.Rule), so a call a
	// session allow grant matches may still wait (a rule that fails
	// closed); not part of the narrow check.
	Rule bool
}

// standing reports that a standing approval may decide a call of the tool:
// it asks one person and permits it (Tool.Always).
func (t ToolShape) standing() bool { return t.Approval && t.Always && t.Quorum <= 1 }

// classOf reads a stored or declared class: "" is never.
func classOf(c string) string {
	if c == "" {
		return journal.ClassNever
	}
	return c
}

// Stamp is the version this worker writes on a turn start and adopts an
// open turn to (J13): LoopProto, the agent_rev of its prompt, tools and
// model params, and its build. Each tool enters with everything the model
// is shown of it (its name, the hashes of its description, schema and
// prompt text), its class and approval rule (Approval, a Quorum above one, Always), and for a child tool its
// mode and the agent its sessions run; the tools enter sorted by
// name, so the order they are listed in is not part of the agent; Config
// enters as its bytes (see Worker.Config).
func (w *Worker) Stamp() journal.Stamp { return w.StampFor(nil) }

// StampFor is Stamp for a run whose start stored ref's prompt: the
// prompt's name and version enter in place of the text of System, so the
// agent_rev holds no hash of a text with values in it, and a run is
// compared with the worker under its own version: a new prompt is no
// change to an open run. nil: Stamp.
func (w *Worker) StampFor(ref *journal.PromptRef) journal.Stamp {
	type toolRev struct {
		Name     string `json:"name"`
		Desc     string `json:"desc,omitempty"`
		Class    string `json:"class"`
		Schema   string `json:"schema"`
		Prompt   string `json:"prompt,omitempty"`
		Approval bool   `json:"approval"`
		Quorum   uint32 `json:"quorum,omitempty"` // above one only
		Always   bool   `json:"always,omitempty"`
		Answer   bool   `json:"answer,omitempty"`
		Child    bool   `json:"child,omitempty"`
		Async    bool   `json:"async,omitempty"`
		Deliver  bool   `json:"deliver,omitempty"`
		Runs     string `json:"runs,omitempty"` // the agent a child tool's sessions run
	}
	pre := struct {
		Sys    string             `json:"sys,omitempty"`    // with no prompt
		Prompt *journal.PromptRef `json:"prompt,omitempty"` // with one
		Tools  []toolRev          `json:"tools"`
		Cfg    string             `json:"cfg"`
	}{Prompt: ref, Tools: []toolRev{}, Cfg: journal.ChainHash(w.Config)}
	if ref == nil {
		pre.Sys = journal.ChainHash([]byte(w.System))
	}
	for _, t := range w.Tools {
		pre.Tools = append(pre.Tools, toolRev{Name: t.Name, Desc: textHash(t.Description), Class: classOf(t.Class), Schema: schemaHash(t.Schema),
			Prompt: textHash(t.Prompt), Approval: t.Approval, Quorum: quorumRev(t.Quorum), Always: t.Always, Answer: t.Answer, Child: t.Child, Async: t.Async, Deliver: t.Deliver && t.Async, Runs: t.agent})
	}
	sort.SliceStable(pre.Tools, func(i, j int) bool { return pre.Tools[i].Name < pre.Tools[j].Name })
	b, _ := journal.Marshal(pre) // plain strings and bools: never fails
	return journal.Stamp{LoopProto: LoopProto, AgentRev: journal.ChainHash(b), Build: w.Build}
}

// quorumRev is a quorum as agent_rev takes it: 0 and 1 (one approval)
// both enter as 0, omitted.
func quorumRev(q uint32) uint32 {
	if q <= 1 {
		return 0
	}
	return q
}

// textHash is the h1 hash of a text the model is shown, "" for none.
func textHash(s string) string {
	if s == "" {
		return ""
	}
	return journal.ChainHash([]byte(s))
}

// unreadable is why the tool cannot decode args, a JSON string (what the
// journal keeps of arguments that are not JSON: storableArgs); nil for any
// other arguments, for a tool that takes a string, and for one whose own
// decoder panics on it: what that tool takes is not known.
func (t ToolShape) unreadable(args json.RawMessage) (err error) {
	if t.Unreadable == nil || !bytes.HasPrefix(bytes.TrimSpace(args), []byte(`"`)) {
		return nil
	}
	defer func() {
		if recover() != nil {
			err = nil
		}
	}()
	return t.Unreadable(args)
}

// shapes returns the narrow-check shape of each tool by name; the first
// of a repeated name wins, as Worker.tool picks it.
func (w *Worker) shapes() map[string]ToolShape {
	out := make(map[string]ToolShape, len(w.Tools))
	for _, t := range w.Tools {
		if _, ok := out[t.Name]; !ok {
			out[t.Name] = ToolShape{Class: classOf(t.Class), Schema: schemaHash(t.Schema), Input: t.Schema, Refuse: t.Refuse, Unreadable: t.Unreadable, Approval: t.Approval, Quorum: t.Quorum, Always: t.Always, Reconcile: t.Reconcile != nil, Rule: t.Rule != nil,
				Answer: t.Answer, Child: t.Child, Sequential: t.Sequential}
		}
	}
	return out
}

// request builds the model call for step over transcript.
func (w *Worker) request(step string, transcript []core.Message) Request {
	tools := make([]ToolSpec, 0, len(w.Tools))
	for _, t := range w.Tools {
		tools = append(tools, ToolSpec{Name: t.Name, Description: t.Description, Schema: t.Schema})
	}
	return Request{Step: step, System: w.System, Tools: tools, Config: w.Config, Transcript: transcript}
}

// reqHashes are the tagged hashes of what req shows the model: the
// system text, the tool list and the model params as sent, the effort
// level included. The tool list enters as each tool's name, description
// hash and schema hash sorted by name (then schema hash, then description
// hash), as agent_rev takes it: the order the tools are listed in is not
// the list, so an adopt across a build that only reorders them keeps the
// calls the model chose. A model that reports the system text it
// actually sent (Response.SystemHash) overrides the system hash, and a
// run with a prompt stores SystemID in its place (ask).
func reqHashes(req Request) journal.ReqHashes {
	type shown struct {
		Name   string `json:"name"`
		Desc   string `json:"desc,omitempty"`
		Schema string `json:"schema"`
	}
	list := make([]shown, 0, len(req.Tools))
	for _, t := range req.Tools {
		list = append(list, shown{Name: t.Name, Desc: textHash(t.Description), Schema: schemaHash(t.Schema)})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Name != list[j].Name {
			return list[i].Name < list[j].Name
		}
		if list[i].Schema != list[j].Schema {
			return list[i].Schema < list[j].Schema
		}
		return list[i].Desc < list[j].Desc
	})
	b, _ := journal.Marshal(list) // plain strings: never fails
	return journal.ReqHashes{Sys: journal.ChainHash([]byte(req.System)), Tools: journal.ChainHash(b), Cfg: journal.ChainHash(req.Config)}
}

// narrowCheck is the narrow check at adopt of one open step against the tools now
// deployed: the tool is present, with the same schema hash and the same
// class as the step froze. It returns CheckOK and no reason, or the
// failure and a reason the model is shown.
func narrowCheck(tools map[string]ToolShape, name, class, schema string) (result, reason string) {
	t, ok := tools[name]
	switch {
	case !ok:
		return CheckToolMissing, "tool \"" + name + "\" is no longer available"
	case t.Schema != schema:
		return CheckSchemaChanged, "tool \"" + name + "\" input schema changed"
	case t.Class != classOf(class):
		return CheckClassChanged, "tool \"" + name + "\" replay class changed from " + classOf(class) + " to " + t.Class
	}
	return CheckOK, ""
}

// planAdopt moves the open turn to the worker's stamp: one adopt
// record, written before anything else, with the narrow check of each
// started, unfinished step. A parked call (an open wait, or an
// approval whose intent is not written) that fails is denied with the
// reason, before anyone approves it; a started call that fails is never
// re-run: it settles `unknown`, for a person. Finished steps are not
// checked, nor is a step waiting for its child session's answer. The
// last model step's calls that have no record yet (a push
// batch deferred before its intents, a crash before their append) were
// chosen against the tool list the model was shown; the model result
// stores one hash for the whole list, so when it differs from this
// worker's each such call is denied with the reason, its first record
// written beside the result, and never dispatched.
func planAdopt(s *State, x Exec, t *Turn) (Action, error) {
	from := t.Stamp
	cause := journal.CauseConfig
	if from.Build != x.Stamp.Build {
		cause = journal.CauseDeploy
	}
	head := &journal.TurnAdoptHead{TurnID: t.ID, From: from, To: x.Stamp, Cause: cause}
	var settle []Action
	for _, id := range s.Pending() {
		ts := s.Steps[id]
		if ts.awaitsChild() {
			// A child intent freezes no class or schema: the child
			// session runs on its own stamp, and its answer settles the
			// step.
			continue
		}
		cur := ts.Current()
		parked := ts.Open() || ts.awaitsIntent()
		class, schema := cur.Head.Class, cur.Head.Schema
		if parked {
			class, schema = ts.Wait.Head.Class, ts.Wait.Head.Schema
		}
		result, reason := narrowCheck(x.Tools, cur.Name, class, schema)
		head.Checks = append(head.Checks, journal.StepCheck{Step: id, Rev: cur.Rev, Result: result, Reason: reason})
		switch {
		case result == CheckOK:
		case parked, ts.neverRan(): // never ran: the model is told why
			settle = append(settle, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolDenied,
				Payload: deniedPayload(id, reason+"; the call was not run")})
		default:
			settle = append(settle, Action{Kind: ActRecordResult, Step: id, Attempt: cur.Attempt, Status: journal.ToolUnknown,
				Payload: unknownPayload(reason + ", so it is not run again; a person must decide")})
		}
	}
	var fresh []IntentSpec
	if n := len(t.Models); n > 0 && t.Models[n-1].Tools == nil && t.Models[n-1].ToolsHash != x.ToolsHash {
		in, err := firstIntents(t.Models[n-1])
		if err != nil {
			return Action{}, err
		}
		fresh = in
		const reason = "the tool list changed since the model chose this call"
		for _, sp := range in {
			head.Checks = append(head.Checks, journal.StepCheck{Step: sp.Step, Result: CheckToolsChanged, Reason: reason})
			settle = append(settle, Action{Kind: ActRecordResult, Step: sp.Step, Attempt: sp.Attempt, Status: journal.ToolDenied,
				Payload: deniedPayload(sp.Step, reason+"; the call was not run")})
		}
	}
	return Action{Kind: ActAdopt, Adopt: head, Intents: fresh, Settle: settle}, nil
}

// closeTurn ends the open turn EndModelError with payload and codes, every
// open step settled as a cancel settles it (planCancel): none is run
// again, and one that may have started reads `unknown`. adopt, when set,
// is written in the cancel record's place; prompt is the end's.
func (x *wake) closeTurn(adopt *journal.TurnAdoptHead, payload []byte, prompt *journal.PromptRef, codes ...string) error {
	acts, err := planCancel(&x.st, x.exec, x.st.Turn(), journal.InboxRow{})
	if err != nil {
		return err
	}
	if len(acts) != 1 || acts[0].Kind != ActCancel {
		return fmt.Errorf("closing the turn at its adopt plans %v, want one cancel", acts)
	}
	c := acts[0]
	c.Adopt, c.Status, c.Payload, c.Prompt, c.Causes = adopt, EndModelError, payload, prompt, codes
	return x.cancel(c)
}

// adoptRecord is a's adopt record. With Text it stores the instructions
// made for the turn from the values set when it started, its own
// message's among them, and moves the turn to the worker's stamp under
// that prompt; why is the reason they could not be made or stored. The
// message is older than the prompt, so a value of it with another type
// counts as one of every earlier message does (overlay), and fails no run
// that waits for an approval. Values over the cap fail it: no value may
// hide that the message set another.
func (x *wake) adoptRecord(a Action) (r journal.Record, why, err error) {
	if !a.Text {
		r, err = x.randomRecord(journal.KindTurn, journal.PhaseAdopt, "", 0, true, *a.Adopt, []byte(`{}`))
		return r, nil, err
	}
	t := x.st.Turn()
	made, _, why := x.makePrompt([]byte(`{}`), x.st.sets[t.Start], x.st.parentOf(t.Start), true)
	if why == nil {
		head := *a.Adopt
		head.Prompt, head.To = made.ref, x.stamp(made.ref)
		if r, err = x.randomRecord(journal.KindTurn, journal.PhaseAdopt, "", 0, true, head, made.payload); err != nil {
			return r, nil, err
		}
		if why = r.Validate(); why == nil {
			x.tellUnused(made)
			return r, nil, nil
		}
		why = x.promptError(why)
	}
	return r, why, x.ctx.Err() // cut off: that says nothing of the prompt
}

// adopt appends the adopt record, the first records of the calls it
// denies before they ran, and the results of the steps that failed its
// check, in one append. Only the adopt record grows the open
// turn's reserve: when the segment has no room left for it (free), the
// adopt record takes the place of a cancel record instead and the turn
// ends EndModelError naming the room (closeTurn), which the reserve holds
// room for. A turn that is to get its instructions with the adopt (Text)
// and cannot ends the same way, with ErrPrompt and no adopt record: it
// goes on under no worker's version.
func (x *wake) adopt(a Action) error {
	if x.free() < 1 {
		return x.closeTurn(a.Adopt, errorPayload(fmt.Errorf("the session has no room left for the adopt record (the %d-record %s cap); the turn was not continued",
			journal.CapSegmentRecords.Limit(), journal.CapSegmentRecords)), nil)
	}
	r, why, err := x.adoptRecord(a)
	if err != nil {
		return err
	}
	if why != nil {
		return x.closeTurn(nil, promptPayload(why), x.w.Prompt.ref(), causeCodes(ErrPrompt)...)
	}
	settled, _, err := x.settleRecords(a.Intents, a.Settle, false)
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: append([]journal.Record{r}, settled...)}, "")
}
