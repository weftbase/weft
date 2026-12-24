// Package evalhook holds the hook table through which package thread
// hands the eval package what it needs and thread does not export: a
// Worker on which no tool of the user's runs, each call answered by a
// function instead, what a definition offers its model, and the wait
// until a session is at rest. Everything here is for test runs of an
// agent. No exported option of thread or weft reaches it, so a program
// cannot make its own Worker such a one.
//
// The eval package imports thread, so thread cannot name it: thread fills
// Hooks when it initialises. A hook whose signature names thread's types,
// which this package cannot import, is a func value of the type its
// comment gives, which the user of the table asserts when it initialises.
package evalhook

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/prompt"
)

// Table lists the hooks thread registers. Every field is set by thread's
// initialisation.
type Table struct {
	// NewWorker is func(answer Answer, st *thread.Storage, defs
	// ...*thread.Definition) (*thread.Worker, error): thread.NewWorker, and
	// on every wake of the Worker it returns, for the sessions of defs,
	// their subagents' and delegated ones, each tool call is answered by
	// answer. No handler, no tool middleware of an agent or a tool
	// (WrapTools, WrapHandler) and no Reconcile runs there. weft's own code
	// does: the Output tool and the subagent controls, which answer is not
	// asked about, and the start of a subagent, which answer is told of
	// (Call.Starts) and whose own calls are answered in turn. A nil answer
	// is refused.
	//
	// The records are those of a real run: approvals, limits, events, spans
	// and the class of each call are the tool's own. Two things differ:
	// arguments that a tool middleware would have repaired are refused
	// (INVALID_INPUT), as no middleware runs, and no call ends at its tool's
	// time limit, a subagent's neither: answer is told it (Call.Timeout).
	//
	// What still runs is the rest of the program: the model and its
	// middleware, approval rules, ToolSource, ParkSource, StopWhen, taps
	// and hooks, compaction, an UnmarshalJSON of a tool's input type.
	//
	// A tool a ToolSource gives the name of the agent's Output tool is
	// answered as that one, "recorded", and answer is not told; one with the
	// name of a subagent or a control fails the wake, as on any Worker.
	//
	// The Worker needs a Storage of its own: st is refused when a normal
	// Worker was made on it, and refuses normal ones from then on. Another
	// Storage opened over the same store is not seen; a normal Worker there
	// refuses this one's sessions by their marks (Marks).
	NewWorker any
	// Run is func(w *thread.Worker, ctx context.Context, ready func(), opts
	// ...thread.WorkerOption) error: w.Run under ctx with opts and then no
	// shutdown grace, calling ready once the Run listens for messages and
	// AtRest may be asked. It returns nil once ctx ended, and an error
	// wrapping answer's once answer stopped the Worker (ErrStop). Either way
	// it first waits for the calls being answered, so an answer must return
	// when its context ends: one that does not holds it up for an hour.
	Run any
	// AtRest is func(w *thread.Worker, ctx context.Context, s
	// *thread.Session) ([]thread.ToolApproval, error): it waits until s is
	// at rest, w being a running Worker of NewWorker, and returns the
	// approvals s then waits for, those of its subagents included (each names
	// its session). At rest: no message waits, the open turn, if any, waits
	// for a person only, no subagent or delegated session works, and no
	// report of one is still to be handled. A subagent that waits for an
	// approval is at rest, and so is a subagent call that waits for the slot
	// it holds.
	//
	// It fails, and never takes it for rest: when a wake of s or of one of
	// its subagents failed or was refused (the wake's error; the Worker would
	// try again only much later), when answer stopped the Worker (an error
	// wrapping answer's), when w does not run, and when ctx ends first (its
	// error, saying what was still going on).
	AtRest any
	// Marks is func(m Marks) thread.StartOption: the session Start creates is
	// one of a test run. m is in its header (ext.eval) from the first write,
	// and in that of every session it starts and every fork; the metadata of
	// their calls, spans and records shows it as weft.eval.run, .suite,
	// .case, .trial and .replay. Only a Worker of NewWorker wakes a session
	// with marks, and it wakes no other. Start refuses a mark that is
	// missing or malformed (thread.ErrBadInput), and to attach to a session
	// that has not these marks.
	Marks any
	// Describe is func(def *thread.Definition) ([]Definition, error): def,
	// then each distinct definition its subagents run. The tools are read as
	// a wake reads them, a ToolSource asked once. It runs no tool.
	Describe any
	// Steps is func(ctx context.Context, s *thread.Session, turn string)
	// ([]core.StepRecord, error): every answer of the model of s in the turn,
	// in order, from the records: its calls, also one that was denied,
	// refused or never ran, and the model that gave it. The turn may still be
	// open, its Worker stopped, and a compaction hides nothing. A turn s has
	// not started has none.
	Steps any
}

// Marks say which trial of a test run a session belongs to (Table.Marks).
// Case is stored for good, also after an Erase: never a customer's name.
type Marks = engine.EvalMarks

// Hooks is the table thread fills when it initialises.
var Hooks Table

// An Answer stands in for the tools of a Worker (Table.NewWorker): it is
// asked once per attempt of a call, where the tool's handler would start.
// Its text is the call's result, and its error is treated as the
// handler's: the model reads it, and is asked again. So is a panic, and so
// is runtime.Goexit, which a t.Fatal inside an Answer ends in: neither
// stops the Worker. An error wrapping ErrStop does.
//
// ctx is what the handler's would be, without the tool's time limit: it
// carries the call and the session, and ends when the Worker stops or the
// wake is lost. The calls of one model step are asked
// at the same time, so an Answer must be safe for concurrent use. A call
// of an unknown tool, or with arguments the tool does not take, is
// refused before it. What an Answer starts itself is its own: only a
// dispatch of an agent's tool under ctx (core/seam's CallTool) is refused.
// A session it starts itself carries no marks (Table.Marks): on a Storage
// of the app, a normal Worker runs its tools for real.
type Answer func(ctx context.Context, c Call) (string, error)

// ErrStop, wrapped by an Answer's error, stops the Worker: no wake of it
// starts any more, the running ones are canceled, and its Run returns, once
// the other calls being answered have returned. The Answer may return at
// once: the call is held until its wake was canceled, so its session's model
// is not asked again. Another session of the Worker may still begin a model
// call in the same moment; it is canceled. The turn stays open.
var ErrStop = errors.New("evalhook: the answer function stopped the worker")

// A Call is one tool call an Answer is asked about.
type Call struct {
	Session journal.SessionKey
	// Subagent is set for a call of a session that another one started: by a
	// subagent call, or by Session.Delegate.
	Subagent bool
	// Turn is the id of the session's turn that makes the call.
	Turn string
	// Step is the call's own step id, one per call of a session; an
	// approval's edit and a repeat keep it.
	Step string
	// CallID is the model's id for the call, which may repeat in a session.
	CallID string
	// Attempt is 1 the first time the call is asked about, and more when a
	// wake was lost and the call is repeated.
	Attempt uint32
	Tool    string
	// Args are the arguments the call runs with: a person's, after an edit.
	Args json.RawMessage
	// Timeout is the tool's time limit. The Worker does not keep it: an
	// Answer that takes longer is still the call's.
	Timeout time.Duration
	// Starts is set for a subagent call whose subagent is about to start, not
	// for one that is denied or has bad arguments. The text of the Answer is
	// not used, and an error keeps the subagent from starting. It holds up
	// the whole session, so it must not wait for another call. Step, Turn
	// and Timeout are not set.
	Starts bool
}

// A Definition is what Describe tells of one thread.Definition.
type Definition struct {
	Name string
	// Prompt is the definition's prompt (thread.Instructions); nil when it
	// has none.
	Prompt *prompt.Prompt
	// Tools are what its sessions' model is shown, in that order. The same
	// name may appear in two definitions.
	Tools []Tool
}

// A Tool is one tool of a Definition.
type Tool struct {
	Name string
	Kind Kind
	// Schema is the JSON schema of the arguments; empty when the tool has
	// none.
	Schema json.RawMessage
	// Approval is set when a call may have to wait for a person: the tool
	// has an approval rule, or the agent a ParkSource, which may name any
	// tool. Without it no call ever waits.
	Approval bool
}

// A Kind says who answers a tool's calls on a Worker of NewWorker.
type Kind string

const (
	KindTool     Kind = "tool"     // the Answer
	KindSubagent Kind = "subagent" // a subagent: the session it starts
	KindControl  Kind = "control"  // a subagent's control (thread.ModelControls): weft
	KindOutput   Kind = "output"   // the agent's Output: weft
)
