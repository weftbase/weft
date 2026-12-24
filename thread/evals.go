package thread

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/journal"
)

// The hooks of test runs (package eval, through evalhook).
func init() {
	evalhook.Hooks = evalhook.Table{
		NewWorker: newEvalWorker,
		Run:       (*Worker).runReady,
		AtRest:    (*Worker).atRest,
		Marks:     evalMarks,
		Describe:  describeTools,
		Steps:     stepsOfTurn,
	}
}

// evalMarks is evalhook's Marks.
func evalMarks(m evalhook.Marks) StartOption {
	return startFunc(func(c *startConfig) { c.marks = &m })
}

// servesMarks refuses a session of a test run, its subagents' and forks
// included, on a Worker that runs its tools, however damaged its marks; on
// a Worker that runs none, every other one, and marks it cannot read.
func (w *Worker) servesMarks(h journal.Header) error {
	_, marked, err := engine.ReadEvalMarks(h)
	switch {
	case w.evals == nil && marked:
		return fmt.Errorf("%w: it belongs to a test run (its header has ext.%s), so its tools must not run", ErrNotServable, engine.ExtEval)
	case w.evals != nil && !marked:
		return fmt.Errorf("%w: it has no marks of a test run (ext.%s), and this worker runs no tool", ErrNotServable, engine.ExtEval)
	case w.evals != nil:
		return err
	}
	return nil
}

// evalWorker is what a Worker that runs no tool of the user's has beside
// a normal one. ended and settled take nil, a normal Worker's.
type evalWorker struct {
	answer evalhook.Answer
	// stopped ends once an answer wrapped evalhook.ErrStop, with that
	// error as its cause.
	stopped context.Context
	stop    context.CancelCauseFunc

	mu sync.Mutex
	// failed holds the sessions whose last wake failed or was refused, with
	// its error, until a later wake claims the session and ends well.
	failed map[SessionKey]error
}

// newEvalWorker is evalhook's NewWorker.
func newEvalWorker(answer evalhook.Answer, store *Storage, defs ...*Definition) (*Worker, error) {
	if answer == nil {
		return nil, errorf("thread: new worker: %w: nil answer function", ErrBadInput)
	}
	e := &evalWorker{answer: answer, failed: map[SessionKey]error{}}
	e.stopped, e.stop = context.WithCancelCause(context.Background())
	return newWorker(e, store, defs...)
}

// ended is the error of the answer that stopped the Worker; nil when none
// did.
func (e *evalWorker) ended() error {
	if e == nil {
		return nil
	}
	return context.Cause(e.stopped)
}

// bound is ctx, canceled as at a shutdown once an answer stopped the
// Worker. end releases it.
func (e *evalWorker) bound(ctx context.Context) (_ context.Context, end func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	unhook := context.AfterFunc(e.stopped, func() { cancel(errShutdown) })
	return ctx, func() {
		unhook()
		cancel(nil)
	}
}

// settled notes how a wake of k ended: bad with err, or well. A wake that
// claimed nothing (another one holds the lease, a dead one included) says
// nothing of the session.
func (e *evalWorker) settled(k SessionKey, claimed, bad bool, err error) {
	if e == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case bad:
		e.failed[k] = err
	case claimed && err == nil:
		delete(e.failed, k)
	}
}

// failure is the error of k's last wake, when it failed.
func (e *evalWorker) failure(k SessionKey) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.failed[k]
}

// block replaces what the engine calls of each of tools, all a wake has
// (readTools), so that no code of the user's runs for a call: Run and
// Admit serve it without the tool chain, and Reconcile is not set. weft
// answers for the Output tool and runs the subagent controls (KindOutput,
// KindControl); any other tool is the answer function's, which is also
// told of a subagent about to start. Nothing of set is run: a ToolSource may
// give a tool of its own any name.
//
// No call ends at its time limit: the engine would record the timeout and
// ask the model again before anyone could stop the Worker. The answer
// function is told the limit (evalhook.Call.Timeout).
func (e *evalWorker) block(c *wakeCore, set seam.ToolSet, subagents []subagentBinding, tools []engine.Tool) {
	for i := range tools {
		t := &tools[i]
		t.Reconcile = nil
		kind, control := kindOf(subagents, *t)
		switch kind {
		case evalhook.KindSubagent:
			name := t.Name
			if t.Timeout > 0 {
				t.Timeout += answerBound
			}
			t.Admit = admitThrough(name, func(ctx context.Context, p core.ToolCallPart, call core.Call) (string, error) {
				return seam.AnswerCall(ctx, c.agent, set, p, call, func(ctx context.Context, _ core.ToolCallPart) (string, error) {
					if _, err := e.ask(ctx, evalhook.Call{Session: c.key(), Subagent: c.hdr.Lineage != nil, CallID: p.ID,
						Attempt: call.Attempt, Tool: name, Args: p.Args, Starts: true}); err != nil {
						return "", err
					}
					return subagentHandler(ctx, subagentInput{})
				})
			})
		case evalhook.KindOutput:
			t.Run = corebridge.Answered(c.agent, set, *t, func(context.Context, engine.ToolCall) (string, error) {
				return outputRecorded, nil
			})
		case evalhook.KindControl:
			t.Run = corebridge.Answered(c.agent, set, *t, func(ctx context.Context, call engine.ToolCall) (string, error) {
				return control.Invoke(ctx, call.Args)
			})
		default:
			name, limit := t.Name, t.Timeout
			if limit <= 0 {
				limit = engine.DefaultToolTimeout
			}
			t.Timeout = limit + answerBound
			t.Run = corebridge.Answered(c.agent, set, *t, func(ctx context.Context, call engine.ToolCall) (string, error) {
				return e.ask(ctx, evalhook.Call{Session: c.key(), Subagent: c.hdr.Lineage != nil, Turn: call.Turn, Step: call.Step,
					CallID: call.CallID, Attempt: call.Attempt, Tool: name, Args: call.Args, Timeout: limit})
			})
		}
	}
}

// answerBound is how much longer than its tool's time limit a call may
// take before the engine gives it up: longer than any test run waits.
const answerBound = time.Hour

// ask asks the answer function about c. One that stops the Worker is held
// until the wake was canceled, and so is every call after it, unasked: a
// call that returned before would let the wake ask the model again.
func (e *evalWorker) ask(ctx context.Context, c evalhook.Call) (string, error) {
	err := e.ended()
	if err == nil {
		var out string
		if out, err = e.answer(ctx, c); !errors.Is(err, evalhook.ErrStop) {
			return out, err
		}
		e.stop(err)
	}
	<-ctx.Done()
	return "", err
}

// outputRecorded is what core's Output tool, which only checks its
// arguments, answers.
const outputRecorded = "recorded"

// kindOf is the kind of t, one of the tools readTools gave with subagents;
// of a subagent control also the tool itself.
func kindOf(subagents []subagentBinding, t engine.Tool) (kind evalhook.Kind, control *core.ToolDef) {
	switch {
	case t.Child:
		return evalhook.KindSubagent, nil
	case t.Answer:
		return evalhook.KindOutput, nil
	}
	for _, h := range subagents {
		for _, d := range h.ctools {
			if d.Name == t.Name {
				return evalhook.KindControl, d
			}
		}
	}
	return evalhook.KindTool, nil
}

// describeTools is evalhook's Describe.
func describeTools(def *Definition) ([]evalhook.Definition, error) {
	if def == nil || def.agent == nil {
		return nil, errorf("thread: describe: %w: the definition was not built by Define", ErrBadInput)
	}
	var out []evalhook.Definition
	for _, d := range def.tree() {
		_, subagents, tools, err := readTools(d.agent, d.run, d != def)
		if err != nil {
			return nil, errorf("thread: describe definition %q: %w", d.name, err)
		}
		e := evalhook.Definition{Name: d.name, Prompt: d.run.prompt}
		for _, t := range tools {
			kind, _ := kindOf(subagents, t)
			e.Tools = append(e.Tools, evalhook.Tool{Name: t.Name, Kind: kind, Schema: t.Schema, Approval: t.Approval || t.Park != nil})
		}
		out = append(out, e)
	}
	return out, nil
}

// stepsOfTurn is evalhook's Steps.
func stepsOfTurn(ctx context.Context, s *Session, turn string) (out []core.StepRecord, err error) {
	err = s.read(ctx, "steps", func(v *engine.View) error {
		if t := findTurn(v.State, turn); t != nil {
			out = engine.StepRecords(v.State, t)
		}
		return nil
	})
	return out, err
}

// restPoll is how long atRest waits before it looks again at a session
// with work left and nothing the Worker can do for it now (a lease a dead
// process left).
const restPoll = 20 * time.Millisecond

// atRest is evalhook's AtRest.
func (w *Worker) atRest(ctx context.Context, s *Session) ([]ToolApproval, error) {
	if w.evals == nil {
		return nil, errorf("thread: at rest: %w: the Worker runs its tools (evalhook's NewWorker makes one that does not)", ErrBadInput)
	}
	for {
		err := w.idle(ctx)
		if ended := w.evals.ended(); ended != nil {
			return nil, errorf("thread: at rest: %w", ended)
		}
		var waits []ToolApproval
		var busy string
		if err == nil {
			waits, busy, err = w.moving(ctx, s)
		}
		switch {
		case err != nil:
			return nil, errorf("thread: at rest: %w", err)
		case busy == "":
			return waits, nil
		}
		timer := time.NewTimer(restPoll)
		select {
		case <-timer.C:
		case <-w.evals.stopped.Done():
			timer.Stop()
		case <-ctx.Done():
			timer.Stop()
			return nil, errorf("thread: at rest: %w: %s", ctx.Err(), busy)
		}
	}
}

// moving reads, the Worker being idle, whether s is at rest: the approvals
// it and its children wait for, and what still goes on, "" for nothing.
// The error of a failed wake of one of them comes first.
func (w *Worker) moving(ctx context.Context, s *Session) (waits []ToolApproval, busy string, err error) {
	var going []string
	note := func(k SessionKey, format string, args ...any) {
		going = append(going, "session "+k.String()+": "+fmt.Sprintf(format, args...))
	}
	keys := []SessionKey{s.key}
	parked, queued := false, SessionKey{}
	for c, err := range s.Children(ctx) {
		if err != nil {
			return nil, "", err
		}
		keys = append(keys, c.Key)
		switch {
		case c.Gone != "" || c.State.Final():
		case c.State == TurnAwaitingApproval:
			parked = true
		case c.State == TurnQueued:
			queued = c.Key
		default:
			note(c.Key, "its turn is %v", c.State)
		}
	}
	if queued.ID != "" && !parked { // else it waits for the slot of one that waits for a person
		note(queued, "its turn is queued")
	}
	st, err := s.Status(ctx)
	if err != nil {
		return nil, "", err
	}
	if st.QueueLen > 0 {
		note(s.key, "%d messages wait", st.QueueLen)
	}
	if st.OpenTurn != "" {
		state, err := s.Turn(st.OpenTurn).State(ctx)
		if err != nil {
			return nil, "", err
		}
		if state != TurnAwaitingApproval {
			note(s.key, "its turn is %v", state)
		}
	}
	now := s.now()
	for _, k := range keys {
		if err := w.evals.failure(k); err != nil {
			return nil, "", err
		}
		st, err := s.st.views.Stat(ctx, k)
		switch {
		case errors.Is(err, journal.ErrNotFound): // a call whose child was never created
		case err != nil:
			return nil, "", err
		case st.Holder != "" && now.Before(st.LeaseUntil):
			note(k, "a wake holds it")
		case !st.WakeAt.IsZero() && !st.WakeAt.After(now):
			note(k, "it is due")
		}
	}
	if len(going) > 0 {
		return nil, strings.Join(going, "; "), nil
	}
	waits, err = s.ToolApprovals(ctx)
	return waits, "", err
}
