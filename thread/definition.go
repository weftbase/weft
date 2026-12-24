package thread

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// ErrSubagentDepth is depth 1's refusal: subagents are one level deep, and
// a child session cannot start a child session. Define refuses a Subagent
// whose definition has subagents of its own; Session.Delegate refuses a
// definition with subagents of its own (both match ErrBadInput too) and a
// child session's handle, which its header's lineage tells, so the
// calling process needs no definition to know it. A child session runs
// its definition without that definition's subagents, so its model is
// never offered one and starts nothing.
// Delegate from the top-level session.
var ErrSubagentDepth error = sentinel.AliasOf(engine.ErrChildDepth, "thread: "+depthRule)

// depthRule is ErrSubagentDepth's sentence; every depth refusal ends with
// it.
const depthRule = "a child session cannot start a child session (depth 1)"

// A Definition is a named session blueprint: an agent and the session
// behaviour its options set. It is a value: Define builds it, and it
// performs no I/O, holds no store and starts nothing; a Definition is
// immutable, so one value may serve any number of sessions and
// goroutines at once.
//
// The name is a durable identifier, like a table name: every session
// started from the definition records it in its header, and the
// definition that serves the session later is found by that name or by
// one of its Aliases. Sessions created by the 0.26 line recorded their
// agent's core.Name: a definition serves them when its name or an alias
// equals it. Two applications sharing one store need distinct names.
//
// Session.Start starts a session from a Definition; a Worker given the
// Definition runs it.
type Definition struct {
	name    string
	agent   *core.Agent
	aliases []string
	// subagents are the definition's subagents (Subagent), in binding order:
	// the tree its sessions delegate to.
	subagents []subagentBinding

	maxSubagents   int           // MaxSubagents; 0: no bound
	approvalExpiry time.Duration // ApprovalExpiry; 0: the default
	requireSigned  bool          // RequireSignedDecisions

	// run is the run configuration a Worker's wakes of the definition's
	// sessions apply (the run options given to Define).
	run *config
}

// subagentBinding is one subagent: the model tool name and description the
// parent's model sees, the definition the child session runs, and its
// options. tool is the subagent's tool as the parent's agent serves it
// (its schema, its ToolPolicy, its tool chain); nil for an empty name,
// which Define refuses.
type subagentBinding struct {
	name, description string
	def               *Definition
	async             bool
	policies          []core.CallPolicy
	tool              *core.ToolDef
	// negative is a negative Timeout among policies (Define refuses
	// it; the tool would ignore it); 0: none.
	negative time.Duration
	// controls are the ModelControls given, in order; modelControls is
	// set once ModelControls was given (with none: Define refuses it).
	controls      []Control
	modelControls bool
	// notify is set by NotifyWhenDone.
	notify bool
	// ctools are the control tools (controlTools), in Control order.
	ctools []*core.ToolDef
}

// Name returns the definition's name, the one Define was given; "" for
// a nil or zero Definition.
func (d *Definition) Name() string {
	if d == nil {
		return ""
	}
	return d.name
}

// names returns the names d answers to: its name, then its aliases.
func (d *Definition) names() []string {
	return append([]string{d.name}, d.aliases...)
}

// tree returns d and the distinct definitions its subagents run, d first,
// in binding order. A subagent's definition has no subagents (Define
// refuses deeper trees), so the tree is two levels at most.
func (d *Definition) tree() []*Definition {
	out := []*Definition{d}
	for _, h := range d.subagents {
		if !slices.Contains(out, h.def) {
			out = append(out, h.def)
		}
	}
	return out
}

// A DefineOption configures a Definition at Define. The family is
// sealed: the definition's own (Aliases, ApprovalExpiry,
// RequireSignedDecisions, Subagent, MaxSubagents, Instructions), and those
// that configure how a Worker runs the definition's sessions (MaxRestarts,
// MaxDeliveredTurns, ModelTimeout, Compaction). A tool's approval rule
// (weft.ApprovalRule) is the tool's, not the definition's: it comes with the
// agent. Options apply in order: of two that set one value the last wins, and
// Aliases add up.
type DefineOption interface{ defineOption(*defineConfig) }

// defineConfig is the folded options of one Define, with the first
// refusal an option met.
type defineConfig struct {
	d   Definition
	run config // the run options' configuration
	bad string // the first refusal, without the "define" prefix
	err error  // its cause beside ErrBadInput, if any
}

func (c *defineConfig) refuse(cause error, format string, args ...any) {
	if c.bad == "" {
		c.bad, c.err = fmt.Sprintf(format, args...), cause
	}
}

// nonNegative refuses n, the value given to option, when it is below
// zero, naming the accepted range: 0 (zero says what 0 means) or above.
// It reports whether n is in range.
func (c *defineConfig) nonNegative(option string, n int64, zero string) bool {
	if n < 0 {
		c.refuse(nil, "%s(%d): out of range: 0 (%s) or above", option, n, zero)
		return false
	}
	return true
}

type defineFunc func(*defineConfig)

func (f defineFunc) defineOption(c *defineConfig) { f(c) }

// Aliases returns the DefineOption giving the definition more names: a
// session that recorded any of them is served by it as by its name. A
// renamed definition lists its old name here, and a definition serving
// sessions created by the 0.26 line lists their agent's core.Name when its
// own name differs. Each alias follows the name grammar of Define;
// Define refuses an alias that is invalid, equals the definition's name
// or repeats one, and one any other definition in the tree answers to.
func Aliases(names ...string) DefineOption {
	names = slices.Clone(names)
	return defineFunc(func(c *defineConfig) {
		for _, a := range names {
			if err := journal.ValidAgentName(a); err != nil {
				c.refuse(err, "Aliases: %v", err)
				return
			}
			if a == c.d.name || slices.Contains(c.d.aliases, a) {
				c.refuse(nil, "Aliases: %q is already a name of this definition", a)
				return
			}
			c.d.aliases = append(c.d.aliases, a)
		}
	})
}

// MaxSubagents returns the DefineOption bounding the model's subagent
// calls (Subagent) by the subagent calls' child sessions of one session of
// the definition that run (created, and their turn not ended): a subagent
// call made while n run waits, its child not created, until a running
// one ends; the session's Worker judges it from the session's own
// records and those children's journals when it would create the child,
// under the session's lease. Only subagent calls count and wait: a code
// delegation (Session.Delegate) neither counts toward n nor waits for a
// slot (its child exists when Delegate returns), and neither does a
// child the 0.26 line's delegation package submitted. An Async subagent's
// call is answered with its receipt at once; only its child's creation waits.
// Session.Children lists a waiting call TurnQueued, its child not
// created; cancelling the parent's turn settles a waiting sync call
// canceled, and its child is never created. MaxSubagents(0), the
// default, is no bound; Define refuses a negative n.
func MaxSubagents(n int) DefineOption {
	return defineFunc(func(c *defineConfig) {
		if c.nonNegative("MaxSubagents", int64(n), "no bound") {
			c.d.maxSubagents = n
		}
	})
}

// ApprovalExpiry returns the DefineOption giving every approval a
// session of the definition waits on a lifetime from its wait's write;
// 0: the default, 24h. A wait always has a deadline: d is 0 or from 1ms
// to the open-turn cap (90 days); Define refuses any other. A Worker
// serving the definition gives each wait it writes this lifetime: a wait
// written keeps its deadline. The deadline is a wake time, served by a
// Worker's sweep of Due, not by a timer of its own: Run expires the
// request within one sweep interval of the deadline on the Storage's
// clock (at most a second while idle), and a host that wakes by Due
// expires it at its first Due after the deadline.
func ApprovalExpiry(d time.Duration) DefineOption {
	return defineFunc(func(c *defineConfig) {
		if err := engine.CheckRequestExpiry(d); err != nil {
			c.refuse(nil, "ApprovalExpiry(%v): out of range: 0 (the default, %v) or from 1ms to %v", d, engine.DefaultRequestExpiry, journal.MaxOpenTurnAge)
			return
		}
		c.d.approvalExpiry = d
	})
}

// RequireSignedDecisions returns the DefineOption that closes the
// unsigned door for the definition's sessions: a session started from
// it records in its header that only signed decisions decide its
// approvals, so the rule holds for every worker and every fork, whatever
// definition a later Worker serves it under. Start does not compare the
// flag on attach, and dropping the option relaxes no session started with
// it.
//
// The definition a Worker serves counts by itself too: with the option (on
// it or on a subagent's definition) the Worker applies signed decisions only,
// whatever a session's header says, also of a session started before the
// option was added. Such a session's header still takes the offer of an
// unsigned answer, which the Worker then keeps as evidence.
//
// What each point does with a session whose header carries the flag,
// whatever the configuration of the process at that point:
//
//   - An unsigned answer to an approval (any outcome, a deny included)
//     and Grant: ErrSignatureRequired, nothing offered.
//   - ToolApprovalHandle.Submit: ErrBadSignature unless the writing
//     Storage's ApproverKeys verify the signature.
//   - A Worker's wake on a Storage without ApproverKeys: ErrNoKeyring
//     (in the ErrNotServable class) before the claim; nothing is read
//     from the inbox and nothing is applied. Worker.Compact and
//     Worker.PreviewCompaction refuse the session the same way.
//   - A Worker's wake on a Storage with ApproverKeys: an unsigned
//     decision or grant row already in the inbox (offered by a process
//     that ignored the flag) is kept as evidence, never applied; a
//     signed one applies only if it verifies under that Storage's keys,
//     else it is evidence too.
//   - The decision chain of the definition's own agent is not a
//     decision offered to the session: a tool's approval rule still
//     decides a call before its approval opens (Via ViaRule), and an
//     approval that expires is denied (ApprovalExpiry).
//   - The answers to a call whose outcome is unknown
//     (UnknownCallHandle.Done and NotDone) are not covered: they are
//     taken unsigned. NotDone lets the model make the call again; that
//     new call needs its signed decision like any other, if the tool
//     needs approval.
//   - A fork (Session.Fork), an import (Storage.Import) and a child
//     session keep the flag; Session.Info reports it
//     (SessionInfo.RequireSignedDecisions). No call changes it.
//
// A session takes unsigned decisions, even on a Storage with ApproverKeys,
// where neither its header nor the definition that serves it has the option.
func RequireSignedDecisions() DefineOption {
	return defineFunc(func(c *defineConfig) { c.d.requireSigned = true })
}

// A SubagentOption configures one subagent (Subagent). The family is sealed:
// Async, NotifyWhenDone, ModelControls and ToolPolicy.
type SubagentOption interface{ subagentOption(*subagentBinding) }

type subagentFunc func(*subagentBinding)

func (f subagentFunc) subagentOption(h *subagentBinding) { f(h) }

// Async returns the SubagentOption that makes the subagent's call answer at
// once with a receipt line naming the child session
// ("background task accepted; receipt <child id>") instead of the
// child's answer: the parent's turn goes on without the child, which
// runs on its own, and a cancel of the parent's turn does not reach it.
// When the child ends, its answer (or its failure, cancel or erasure) is
// offered to the parent and kept on the call: no turn starts and the
// parent's model is not shown it. Session.Children reads how the child
// ended (State, StopReason), and the parent's Usage counts what it spent
// (Delegated). With ModelControls the parent's model checks, reads,
// steers and cancels the child itself, by the id the receipt names.
// Define refuses it with a Timeout in the subagent's ToolPolicy: the call
// is settled by its receipt, so no deadline could apply.
func Async() SubagentOption { return subagentFunc(func(h *subagentBinding) { h.async = true }) }

// NotifyWhenDone returns the SubagentOption that tells the parent's model
// when an Async subagent call's child ends, without the model asking. The
// parent's model is shown a notice, a user-role message written by weft
// that holds the subagent's name and the child session id, never the
// child's output:
//
//	[weft] Subagent "research" (session <id>) has finished. Call research_result with id "<id>" to read its answer.
//
// ("has ended without an answer" and "to read why" for a child that
// failed, was canceled or is gone), and reads the answer by calling the
// subagent's result control, which NotifyWhenDone always adds (as
// ModelControls(ControlResult) would). The notice is a steer of the
// parent's open turn (one waiting for an approval included), or starts a
// turn when none is open; its sender is the child, never a person. Each
// child's end is delivered once, whatever crashes, retries or workers
// meet it. It is not delivered, and the answer is kept on the call as
// without the option, when the turn that made the call ended canceled,
// when the call is no longer on the session's current branch, on a fork
// (a call it copied belongs to its origin), when the session is too
// close to its size cap for the notice (docs/limits.md L7), and when the
// session is at rest after MaxDeliveredTurns turns that deliveries
// started in a row (a model that calls the subagent again in each
// delivered turn: docs/limits.md L25b); the answer's note then says
// child_undelivered. The status control tells the model it will be
// notified, so it has no reason to poll.
//
// The call freezes the choice: the append that records a call with it
// raises the session's min_reader, so the 0.26 line refuses the session
// (ErrSessionTooNew) instead of reading the answer as a plain note;
// sessions whose subagents never use it stay readable by 0.26. Define
// refuses it without Async.
func NotifyWhenDone() SubagentOption {
	return subagentFunc(func(h *subagentBinding) { h.notify = true })
}

// ToolPolicy returns the SubagentOption giving the subagent's call its
// policy, as the same options give a tool's calls theirs: whether a call
// needs approval, which every subagent must say: weft.NoApproval (the
// model starts the subagent without asking), or an approval
// rule (weft.RequireApproval, weft.ApprovalRule, with
// weft.ApprovalRuleTimeout bounding it), a quorum
// (weft.RequireApprovers), weft.AllowAlways (without it a standing
// approval of the subagent's calls is refused), and weft.Timeout. The rule
// judges the parent model's call of the subagent (Name the subagent's tool
// name, Args its input, {"prompt": …}) in the parent's session, in the
// decision chain every call there meets (deny grants, then the rule, then
// allow grants, then a person), before any child exists; an approval it
// leaves to a person is an approval of the parent session, answered
// through its handle (Storage.ToolApproval) and audited there. The
// policy is the subagent call's only: the child's own tool calls meet
// the child definition's rules. The parent agent's tool middleware
// wraps the start of the call, not the child's answer (Subagent). Timeout
// is how long a sync subagent's call waits for the child's answer: past
// it the call ends unknown, the child is canceled and the parent's turn
// goes on (0: the default, 24h, also the longest; Define refuses a
// longer or negative one, and any with Async). A subagent has one approval
// rule, as a tool does: Define refuses two among its ToolPolicy options.
// Options add up across ToolPolicy calls; of two Timeouts the last wins.
func ToolPolicy(policies ...core.CallPolicy) SubagentOption {
	policies = slices.Clone(policies)
	return subagentFunc(func(h *subagentBinding) { h.policies = append(h.policies, policies...) })
}

// subagentInput is a subagent's input: the task the child session is given
// as its first message.
type subagentInput struct {
	Prompt string `json:"prompt" jsonschema:"The task, stated in full: the agent sees only this prompt, not the conversation."`
}

// admittedKey marks the context of a subagent call's pass through the
// parent's tool chain (subagentTools): the subagent's handler, reached at
// the chain's end, sets the flag it holds.
type admittedKey struct{}

// The codes of the model-visible texts a subagent call reads beside core's
// SUBAGENT_FAILED (core.CodeSubagentFailed, worded by
// core.SubagentFailed), each at the start of the call's error result
// ("CODE: …"), pinned (ADR 0014).
const (
	// CodeSubagentCanceled: the child's turn was canceled before it
	// answered (its Turn's Cancel, a cancel of the parent's turn
	// forwarded to it, or the call's deadline).
	CodeSubagentCanceled = engine.CodeSubagentCanceled
	// CodeSubagentGone: the child session was erased or deleted before
	// it answered (Session.Children reads it Gone).
	CodeSubagentGone = engine.CodeSubagentGone
)

// CodeSubagentStarted is what a subagent call's tool chain reads from its
// end (a tool middleware layer's next, weft.WrapTools): the child
// session starts. It is the whole text, no error; the model never reads
// it: the call's result is the child's answer.
const CodeSubagentStarted = "SUBAGENT_STARTED"

// subagentHandler is the end of a subagent call's tool chain: reaching it
// admits the call, and the child session is created.
func subagentHandler(ctx context.Context, _ subagentInput) (string, error) {
	if f, ok := ctx.Value(admittedKey{}).(*atomic.Bool); ok {
		f.Store(true)
	}
	return CodeSubagentStarted, nil
}

// Subagent returns the DefineOption binding def to the definition as a
// tool its sessions' model may call: name and description are what the
// model is shown, its input is {"prompt": "<the task>"}. Each call runs
// as a child session of the calling session, in its namespace, started
// from def with the prompt as its first message; the call's result is
// the child's final text, or the JSON it submitted when its agent has an
// Output (an error result reading SUBAGENT_CANCELED or SUBAGENT_GONE when
// the child was canceled, or erased or deleted, before it answered; the
// child's failure otherwise), or with Async a receipt naming the child. A child session runs def's own options
// (ApprovalExpiry, compaction, MaxRestarts, its agent's tools and their
// rules), never the parent's; its header's flags are the parent's or
// def's (RequireSignedDecisions), so they only tighten. A def with a
// prompt (Instructions) gets the values it declares from the run that
// makes the call. A Worker serving
// the definition serves def's sessions too (the definition tree).
//
// The child session keeps its own history: it survives a crash and can
// wait for a person's approval. weft.Subagent ([core.Subagent]) is the
// other kind: it runs inside the call and keeps no session, so a crash
// loses its progress and it cannot wait for a person.
//
// The call is a call of the parent's agent: ToolPolicy sets its rule,
// quorum and Timeout, the session's grants and the agent's ParkSource
// apply to it by its name. They cover the subagent call only, never the
// child's own tool calls: the child's definition is the unit of policy
// there. ToolPolicy must say if starting the subagent needs approval, with
// weft.NoApproval() when it does not (weft.ErrNoApprovalChoice), as every
// tool must. The call passes the agent's tool middleware (weft.WrapTools)
// when the child is about to be created, at least once (a wake that
// dies before it records the child runs the pass again): the middleware
// wraps the
// START of the call. A layer may refuse it or answer it itself (an
// error, or a result without calling next): that is the call's result,
// no child is created, and the call reads ended in Session.Children
// (answered or failed, with that text). A layer that calls next gets
// CodeSubagentStarted from it (so an audit layer logs a start, not an
// empty result); the call's result is the child's answer, and what the
// layer returns after next is discarded: it does not see or change the
// child's answer. Put result handling in the child's definition. The
// agent itself does not offer the subagent: a Generate of it outside a
// session shows the model no such tool.
//
// Define refuses, naming the subagent: an empty name, or one outside 1 to
// 64 ASCII letters, digits, '_' and '-' (the tool name every provider
// takes); a name another subagent or one of the agent's tools (its Output
// tool included) has; a nil def or one Define did not build; a def
// with subagents of its own (ErrSubagentDepth: subagents are one level deep);
// a name or alias two definitions of the tree answer to; the
// ToolPolicy refusals (no approval choice; a Timeout with Async, or above 24h, two approval
// rules among its ToolPolicy options); and the ModelControls refusals
// (without Async, none, the zero Control, a control tool name outside
// the grammar or taken). The same def may be bound under several
// names. A nil option is ignored.
func Subagent(name, description string, def *Definition, opts ...SubagentOption) DefineOption {
	h := subagentBinding{name: name, description: description, def: def}
	if err := each(opts, func(o SubagentOption) { o.subagentOption(&h) }); err != nil {
		return defineFunc(func(c *defineConfig) { c.refuse(nil, "subagent %q: %v", name, err) })
	}
	if name != "" {
		topts := make([]core.ToolOption, 0, len(h.policies))
		for _, p := range h.policies {
			if p == nil {
				continue
			}
			if d, ok := seam.PolicyTimeout(p); ok && d < 0 {
				h.negative = d
			}
			topts = append(topts, p)
		}
		tool, err := subagentTool(name, description, topts)
		if err != nil {
			return defineFunc(func(c *defineConfig) { c.refuse(nil, "subagent %q: %v", name, err) })
		}
		h.tool = tool
		controls := h.controls
		if h.notify && !slices.Contains(controls, ControlResult) {
			controls = append(slices.Clone(controls), ControlResult) // the notice names it
		}
		h.ctools = controlTools(name, controls, h.notify)
	}
	return defineFunc(func(c *defineConfig) { c.d.subagents = append(c.d.subagents, h) })
}

// subagentTool is the subagent's tool, built as core.Tool builds a tool's,
// core.Tool's refusal of its options (two approval rules, a panic
// there) returned as an error: Subagent refuses at Define what a tool
// refuses at core.Tool.
func subagentTool(name, description string, opts []core.ToolOption) (t *core.ToolDef, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()
	return core.Tool(name, description, subagentHandler, opts...), nil
}

// defineError is a refusal of Define: it reads "thread: define
// "name": …" and matches ErrBadInput and its cause.
type defineError struct {
	name, msg string
	errs      []error
}

func (e *defineError) Error() string { return fmt.Sprintf("thread: define %q: %s", e.name, e.msg) }

func (e *defineError) Unwrap() []error { return e.errs }

// Define returns the Definition named name that runs agent, configured
// by opts. It performs no I/O and takes no store: a Definition is a
// value.
//
// name is 1 to 64 bytes of ASCII letters, digits, '.', '_', ':' and '-'
// starting with a letter or digit: the grammar of the agent name weft
// 0.26 recorded in every session header. Every refusal returns a nil
// Definition and an error that matches ErrBadInput and reads
// "thread: define "name": …", naming the offending option or subagent: a
// name outside the grammar (also journal.ErrBadID); a nil agent; an
// agent that sets core.PrepareStep (also ErrUnsupportedAgent: a session
// records what each step is shown before the function would rewrite
// it); an option value out of its range, named with the range it
// accepts (Aliases, ApprovalExpiry, MaxRestarts, MaxSubagents,
// MaxDeliveredTurns: 0 is each one's default, a negative value is
// refused); a CompactionConfig field that cannot work, the room its
// window needs included (ErrCompactConfig, naming the field); and a
// subagent that Subagent refuses (its tool name, its definition, the tree's
// names, its ToolPolicy, its ModelControls; ErrSubagentDepth for a
// subagent's definition with subagents). A nil option is ignored.
func Define(name string, agent *core.Agent, opts ...DefineOption) (*Definition, error) {
	refuse := func(cause error, format string, args ...any) (*Definition, error) {
		errs := []error{ErrBadInput}
		if cause != nil {
			errs = append(errs, cause)
		}
		return nil, &defineError{name: name, msg: fmt.Sprintf(format, bareArgs(args)...), errs: errs}
	}
	if err := journal.ValidAgentName(name); err != nil {
		return refuse(err, "the name: %v", err)
	}
	if agent == nil {
		return refuse(nil, "nil agent")
	}
	if err := checkAgent(agent); err != nil {
		return refuse(err, "%v", err)
	}
	c := defineConfig{d: Definition{name: name, agent: agent}}
	if err := each(opts, func(o DefineOption) { o.defineOption(&c) }); err != nil {
		return refuse(nil, "%v", err)
	}
	if c.bad != "" {
		return refuse(c.err, "%s", c.bad)
	}
	d := c.d
	run := c.run
	run.expiry = d.approvalExpiry
	run.subagents = d.subagents
	run.maxSubagents = d.maxSubagents
	run.stuck = new(atomic.Pointer[engine.Observer])
	d.run = &run
	if err := d.checkSubagents(); err != nil {
		return refuse(err.cause, "%s", err.msg)
	}
	if err := d.checkPrompts(); err != nil {
		return refuse(nil, "%s", err.msg)
	}
	if err := d.checkNames(); err != nil {
		return refuse(nil, "%s", err.msg)
	}
	return &d, nil
}

// treeRefusal is one refusal of the tree checks, with its cause beside
// ErrBadInput, if any.
type treeRefusal struct {
	msg   string
	cause error
}

// checkSubagents checks d's bindings: each names a definition Define
// built that has no subagents, under a tool name in the grammar that no
// other binding and none of the agent's tools use, with a ToolPolicy
// Timeout only on a sync subagent and within the longest child wait.
func (d *Definition) checkSubagents() *treeRefusal {
	tools := map[string]bool{}
	for _, t := range d.agent.Tools() {
		tools[t.Name] = true
	}
	if out := d.agent.OutputTool(); out != "" {
		tools[out] = true
	}
	seen := map[string]bool{}
	for _, h := range d.subagents {
		timeout, timed := time.Duration(0), false
		if h.tool != nil {
			f := seam.ToolFacts(h.tool)
			timeout, timed = f.Timeout, f.HasTimeout
		}
		switch {
		case h.name == "":
			return &treeRefusal{msg: "Subagent: empty tool name"}
		case !validToolName(h.name):
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: the tool name is not 1 to 64 ASCII letters, digits, '_' and '-'", h.name)}
		case h.def == nil:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: nil definition", h.name)}
		case h.def.agent == nil:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: the definition was not built by Define", h.name)}
		case seen[h.name]:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: two subagents have this tool name", h.name)}
		case tools[h.name]:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: the agent has a tool of this name", h.name)}
		case len(h.def.subagents) > 0:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: definition %q has subagents of its own, and %s", h.name, h.def.name, depthRule), cause: ErrSubagentDepth}
		case h.negative != 0:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: ToolPolicy(Timeout(%v)): out of range: 0 (the default, %v) up to %v", h.name, h.negative, engine.DefaultChildTimeout, engine.DefaultChildTimeout)}
		case timed && h.async:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: ToolPolicy(Timeout(%v)) with Async: an Async call is settled by its receipt, so no deadline applies", h.name, timeout)}
		case timed && timeout > engine.DefaultChildTimeout:
			return &treeRefusal{msg: fmt.Sprintf("Subagent %q: ToolPolicy(Timeout(%v)): out of range: 0 (the default, %v) up to %v", h.name, timeout, engine.DefaultChildTimeout, engine.DefaultChildTimeout)}
		}
		if bad := h.checkControls(); bad != "" {
			return &treeRefusal{msg: bad}
		}
		seen[h.name] = true
	}
	for _, h := range d.subagents {
		for _, t := range h.ctools {
			switch {
			case !validToolName(t.Name):
				return &treeRefusal{msg: fmt.Sprintf("Subagent %q: ModelControls: the control tool name %q is not 1 to 64 ASCII letters, digits, '_' and '-'", h.name, t.Name)}
			case tools[t.Name]:
				return &treeRefusal{msg: fmt.Sprintf("Subagent %q: ModelControls: the agent has a tool named %q", h.name, t.Name)}
			case seen[t.Name]:
				return &treeRefusal{msg: fmt.Sprintf("Subagent %q: ModelControls: another subagent or control has the tool name %q", h.name, t.Name)}
			}
			seen[t.Name] = true
		}
	}
	var chosen []*core.ToolDef
	for _, h := range d.subagents {
		chosen = append(chosen, h.tool)
	}
	if err := seam.CheckApprovalChoice(chosen...); err != nil {
		return &treeRefusal{msg: fmt.Sprintf("Subagent: %v; a subagent takes it in thread.ToolPolicy(...)", err), cause: core.ErrNoApprovalChoice}
	}
	return nil
}

// quorumTool is the first of d's tools and subagents that needs more than
// one approver, and how many; n is 0 for none.
func (d *Definition) quorumTool() (name string, n int) {
	tools := d.agent.Tools()
	for _, h := range d.subagents {
		if h.tool != nil {
			tools = append(tools, h.tool)
		}
	}
	for _, t := range tools {
		if n := seam.ToolFacts(t).Approvals; n > 1 {
			return t.Name, n
		}
	}
	return "", 0
}

// checkNames refuses a name or alias two definitions of d's tree answer
// to.
func (d *Definition) checkNames() *treeRefusal {
	owner := map[string]*Definition{}
	for _, def := range d.tree() {
		for _, n := range def.names() {
			if o, ok := owner[n]; ok && o != def {
				return &treeRefusal{msg: fmt.Sprintf("the name %q answers for two definitions of the tree: %s and %s", n, describe(o, d), describe(def, d))}
			}
			owner[n] = def
		}
	}
	return nil
}

// validToolName reports whether name is 1 to 64 ASCII letters, digits,
// '_' and '-': a tool name every provider takes.
func validToolName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}

// describe names def for an error about root's tree.
func describe(def, root *Definition) string {
	if def == root {
		return "this definition"
	}
	return fmt.Sprintf("subagent definition %q", def.name)
}

// resolveDefinition returns the definition, among the trees of roots,
// that serves a session whose header records agent (ext.agent): the one
// whose name or alias equals it. A definition reachable from several
// roots counts once; a nil or zero root is skipped. An empty agent is
// ErrDamaged (every header a weft writes names one); no match is
// ErrUnknownDefinition; more than one is ErrBadInput naming each
// candidate by its place: a root definition, or a subagent's definition of
// a root.
func resolveDefinition(agent string, roots ...*Definition) (*Definition, error) {
	if agent == "" {
		return nil, fmt.Errorf("%w: the header records no definition (ext.%s)", ErrDamaged, engine.ExtAgent)
	}
	var found []*Definition
	var places []string
	for _, r := range roots {
		if r == nil || r.agent == nil {
			continue
		}
		for _, def := range r.tree() {
			if slices.Contains(def.names(), agent) && !slices.Contains(found, def) {
				found = append(found, def)
				places = append(places, place(def, r))
			}
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil
	case 0:
		return nil, errorf("no definition named %q: %w", agent, ErrUnknownDefinition)
	}
	return nil, fmt.Errorf("%w: %d definitions answer to %q: %s", ErrBadInput, len(found), agent, strings.Join(places, "; "))
}

// place names def, found in root's tree, by where it is: the root
// definition, or a subagent's definition of the root.
func place(def, root *Definition) string {
	if def == root {
		return fmt.Sprintf("definition %q", def.name)
	}
	return fmt.Sprintf("subagent definition %q of definition %q", def.name, root.name)
}
