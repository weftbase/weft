package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/thread"
)

const (
	// turnLimit is how long a turn of a case may take, from its message
	// until the session is at rest.
	turnLimit = 10 * time.Minute
	// leaveLimit is how long the end of a trial waits for code of the user's
	// that ignores its context, a model's say. Then it is left behind.
	leaveLimit = 10 * time.Second
)

// played is one trial: a session of its own, on a memory Storage and a
// Worker of its own, and all that happened in it. begin, then turn for each
// turn while it says so, then end. After end nothing of it changes.
type played struct {
	c       *testCase
	trial   *Trial          // the fakes and Go checks of this trial alone
	session *thread.Session // still there after the end, for what the records tell
	turns   []playedTurn
	usage   thread.Usage // subagents included, also of a trial that was stopped

	state   string
	reasons []string
	again   bool // of a broken trial: it may go better when played again

	until time.Time // when the process is killed; zero for never
	st    *thread.Storage
	w     *thread.Worker
	keys  []thread.ApproverKey
	stop  context.CancelFunc // ends the Worker's Run
	ended chan struct{}      // closed once the Run returned
	one   chan struct{}      // held by the fake that runs
	seen  map[seenTurn]bool  // the runs and subagents that turns has
	typed bool               // the agent has an Output

	mu     sync.Mutex // what the answers of several calls at once touch
	now    int        // the turn being played
	spent  map[*answer]bool
	asked  map[callStep]askedCall
	ofTurn *tally
	ofCase *tally
}

type seenTurn struct {
	session thread.SessionKey
	turn    string
}

// playedTurn is what one turn of the case came to, subagents included.
type playedTurn struct {
	calls     []playedCall          // in the order they were answered, those that start a subagent last
	runs      []playedRun           // the session's own first
	approvals []playedApproval      // closed by the case's decisions
	waits     []thread.ToolApproval // still open: the case has no decision
}

// playedRun is one run: a message, a subagent's task or a subagent's report,
// and what the model made of it. Its steps hold every call the model asked
// for, also those that were denied, wait, or had bad arguments.
type playedRun struct {
	session  thread.SessionKey
	subagent bool // of a subagent's or a delegated session
	thread.Result
	err    error           // why it failed or was canceled
	output json.RawMessage // what it submitted, for an agent with an Output
	lost   string          // a tool whose answer did not reach it
}

var (
	newWorker  = evalhook.Hooks.NewWorker.(func(evalhook.Answer, *thread.Storage, ...*thread.Definition) (*thread.Worker, error))
	runWorker  = evalhook.Hooks.Run.(func(*thread.Worker, context.Context, func(), ...thread.WorkerOption) error)
	atRest     = evalhook.Hooks.AtRest.(func(*thread.Worker, context.Context, *thread.Session) ([]thread.ToolApproval, error))
	modelSteps = evalhook.Hooks.Steps.(func(context.Context, *thread.Session, string) ([]core.StepRecord, error))
	marked     = evalhook.Hooks.Marks.(func(evalhook.Marks) thread.StartOption)
)

// play plays the whole case.
func play(ctx context.Context, def *thread.Definition, setup func(*Trial), c *testCase, m evalhook.Marks, id string) *played {
	p := begin(ctx, def, setup, c, m, id)
	for p.turn(ctx) {
		p.verify(ctx)
	}
	p.end(ctx)
	return p
}

// begin starts the session id of a trial of c, with the marks m and the
// case's history. A trial that cannot start is broken.
func begin(ctx context.Context, def *thread.Definition, setup func(*Trial), c *testCase, m evalhook.Marks, id string) *played {
	p := &played{c: c, trial: &Trial{}, one: make(chan struct{}, 1), seen: map[seenTurn]bool{}, now: -1,
		spent: map[*answer]bool{}, asked: map[callStep]askedCall{}, ofTurn: &tally{}, ofCase: newTally(c.checks), stop: func() {}, ended: make(chan struct{})}
	keys, ring, err := approverKeys()
	if err != nil {
		panic("eval: " + err.Error()) // it made them itself
	}
	p.keys, p.st = keys, thread.Memory(thread.ApproverKeys(ring))
	p.session = p.st.Session(thread.SessionKey{ID: id})

	within, cancel := context.WithTimeout(ctx, turnLimit)
	defer cancel()
	why, returned := contain(within, func() error {
		if setup != nil {
			setup(p.trial)
		}
		return nil
	})
	if !returned {
		why = fmt.Sprintf("did not return within %v", turnLimit)
	}
	// cannot ends the trial; when the caller gave up, that is why.
	cannot := func(format string, args ...any) *played {
		if ctx.Err() != nil {
			format, args = "the run was stopped before the trial started: %v", []any{context.Cause(ctx)}
		}
		_ = p.broke(false, format, args...)
		return p
	}
	if ctx.Err() != nil || why != "" {
		close(p.ended)
		return cannot("Setup %s", why)
	}

	p.trial.session = p.session
	var w *thread.Worker // both are read once the function returned
	typed := false
	why, returned = contain(within, func() error { // a ToolSource is the user's
		defs, err := describe(def)
		if err != nil {
			return err
		}
		_, typed = agentOf(defs).output()
		w, err = newWorker(p.answer, p.st, def)
		return err
	})
	if !returned {
		why = fmt.Sprintf("did not return within %v", turnLimit)
	}
	if ctx.Err() != nil || why != "" {
		close(p.ended)
		return cannot("no worker can play the agent: making it %s", why)
	}
	p.w, p.typed = w, typed
	run, stop := context.WithCancel(context.WithoutCancel(ctx))
	p.stop = stop
	ready := make(chan struct{})
	go func() {
		defer close(p.ended)
		_ = runWorker(w, run, func() { close(ready) }) // atRest tells why it stopped
	}()
	select {
	case <-ready:
	case <-p.ended:
	}
	if _, err := p.session.Start(within, def, marked(m)); err != nil {
		return cannot("the session cannot be started: %v", err)
	}
	for _, m := range historyMessages(c.history) {
		if err := p.session.AddMessage(within, "eval/history", m); err != nil {
			return cannot("the history cannot be set: %v", err)
		}
	}
	return p
}

// historyMessages are the messages of a case's history. A call and its
// result get an id here. The agent may have spoken first: a greeting is a
// history too.
func historyMessages(items []historyItem) (out []core.Message) {
	n := 0
	for _, h := range items {
		if h.user != "" {
			out = append(out, core.User(h.user))
			continue
		}
		said, results := core.Message{Role: core.RoleAssistant}, core.Message{Role: core.RoleTool}
		if h.assistant != "" {
			said.Content = append(said.Content, core.TextPart{Text: h.assistant})
		}
		for _, c := range h.calls {
			n++
			id := fmt.Sprintf("history_%d", n)
			said.Content = append(said.Content, core.ToolCallPart{ID: id, Name: c.tool, Args: appendJSON(nil, c.args)})
			r := core.ToolResultPart{CallID: id, Name: c.tool, Content: c.answer.failure, IsError: c.answer.failure != ""}
			if !r.IsError {
				r.Content = resultText(c.answer.result)
			}
			results.Content = append(results.Content, r)
		}
		out = append(out, said)
		if len(h.calls) > 0 {
			out = append(out, results)
		}
	}
	return out
}

// turn plays the next turn until the session is at rest. It is false when
// there is none, or the trial is over: then nothing more is to be played.
func (p *played) turn(ctx context.Context) bool {
	if p.over() || p.now+1 == len(p.c.turns) {
		return false
	}
	p.mu.Lock()
	p.now++
	n, t := p.now, p.c.turns[p.now]
	p.ofTurn = newTally(t.checks)
	p.turns = append(p.turns, playedTurn{})
	p.mu.Unlock()

	within, cancel := context.WithTimeout(ctx, turnLimit)
	defer cancel()
	if err := p.playTurn(within, n, t); err != nil && !p.over() {
		switch {
		case ctx.Err() != nil:
			_ = p.broke(false, "the run was stopped in turn %d: %v", n+1, context.Cause(ctx))
		case within.Err() != nil:
			_ = p.broke(true, "turn %d was not over after %v: %v", n+1, turnLimit, err)
		default:
			_ = p.broke(!errors.Is(err, thread.ErrPrompt), "turn %d could not be played: %v", n+1, err)
		}
	}
	return !p.over()
}

func (p *played) playTurn(ctx context.Context, n int, t turn) error {
	var values []thread.SendOption
	if n == 0 && p.c.values != nil {
		values = append(values, thread.Values(p.c.values))
	}
	if t.values != nil {
		values = append(values, thread.Values(t.values))
	}
	if _, err := p.session.Send(ctx, core.User(t.user), values...); err != nil {
		return err
	}
	waits, err := p.decide(ctx, n, t)
	if err != nil {
		return err
	}
	if err := p.read(ctx, n); err != nil {
		return err
	}
	p.turns[n].waits = waits
	p.judge(n, t)
	return nil
}

// read adds to turn n the runs and the subagents that are new, and reads the
// usage. The session is at rest.
func (p *played) read(ctx context.Context, n int) (err error) {
	t := &p.turns[n]
	if t.runs, err = p.newRuns(ctx, p.session.Key(), false); err != nil {
		return err
	}
	var starts []core.ToolCallPart // the calls of this turn, to find the one that started a subagent
	var by []string                // and the turn of each
	for _, r := range t.runs {
		if r.Run == nil {
			continue
		}
		for _, s := range r.Run.Steps {
			for _, c := range s.ToolCalls {
				starts, by = append(starts, c), append(by, r.Run.ID)
			}
		}
	}
	for c, err := range p.session.Children(ctx) {
		if err != nil {
			return err
		}
		if c.Definition == "" { // no such session: the subagent never started
			continue
		}
		runs, err := p.newRuns(ctx, c.Key, true)
		if err != nil {
			return err
		}
		t.runs = append(t.runs, runs...)
		first := seenTurn{c.Key, ""}
		if p.seen[first] {
			continue
		}
		p.seen[first] = true
		for i, s := range starts { // both lists are in the order of the calls
			if c.Subagent != "" && s.ID == c.CallID && s.Name == c.Subagent {
				p.note(playedCall{session: p.session.Key(), turn: by[i], callID: s.ID, attempt: 1, tool: s.Name, args: s.Args,
					answer: c.Result, failed: c.State == thread.TurnFailed || c.State == thread.TurnCanceled, starts: true})
				starts[i].Name = ""
				break
			}
		}
	}
	p.usage, err = p.session.Usage(ctx)
	return err
}

// newRuns are the runs of session k that no turn has yet. The approvals of
// k are decided when the trial is at rest; one that expired before, while a
// subagent worked, is an error: the model read a denial nobody gave.
func (p *played) newRuns(ctx context.Context, k thread.SessionKey, subagent bool) (out []playedRun, err error) {
	s := p.st.Session(k)
	for a, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			return nil, err
		}
		if a.Kind == thread.AuditClosed && a.Outcome == core.OutcomeExpired {
			return nil, fmt.Errorf("the approval of %s expired while a subagent still worked, before the case could decide it", a.Tool)
		}
	}
	at := map[string]int{} // by turn, the place in out
	for e, err := range s.Entries(ctx) {
		if err != nil {
			return nil, err
		}
		// The open calls of a canceled subagent are canceled with it.
		if i, is := at[e.Turn]; is && e.Kind == thread.KindTool && e.Phase == thread.PhaseResult && out[i].State != thread.TurnCanceled {
			if tool := p.lost(k, e); tool != "" {
				out[i].lost = tool
			}
		}
		id := seenTurn{k, e.Turn}
		if e.Kind != thread.KindTurn || e.Phase != thread.PhaseStart || p.seen[id] {
			continue
		}
		p.seen[id] = true
		r := playedRun{session: k, subagent: subagent}
		if r.Result, r.err = s.Turn(e.Turn).Wait(ctx); r.State == thread.TurnUnknown {
			return nil, r.err
		}
		if out, err := core.OutputOf[json.RawMessage](r.Run); err == nil {
			r.output = out
		}
		at[e.Turn] = len(out)
		out = append(out, r)
	}
	return out, nil
}

// judge ends the trial when turn n shows that the test did not work, or
// else that the agent came to an end that no case can want. A provider's
// error is the first kind, also in a subagent whose agent went on without it:
// the trial is broken, and may be played again.
func (p *played) judge(n int, t turn) {
	got := p.turns[n]
	for _, r := range got.runs {
		who := "the run"
		if r.subagent {
			who = "a subagent's run"
		}
		if r.lost != "" {
			_ = p.broke(true, "turn %d: the answer to %s did not reach the agent", n+1, r.lost)
			return
		}
		// A canceled subagent is the agent's own doing.
		if r.err != nil && !isAny(r.err, ownLimits) && (!r.subagent || r.State != thread.TurnCanceled) {
			_ = p.broke(!isAny(r.err, sameAgain), "turn %d: %s ended with an error: %v", n+1, who, r.err)
			return
		}
	}

	var wrong []string
	for _, r := range got.runs {
		switch {
		case r.subagent: // the model that called it reads how it ended
		case r.err != nil:
			wrong = append(wrong, "the agent ended at its own limit: "+r.err.Error())
		case r.State == thread.TurnAnswered && p.typed && r.output == nil:
			wrong = append(wrong, "the agent answered without submitting its output")
		case r.State == thread.TurnAnswered && r.output == nil && strings.TrimSpace(r.Run.Text()) == "":
			wrong = append(wrong, "the agent's answer is empty")
		}
	}
	for _, c := range got.calls {
		if !c.starts {
			continue
		}
		args, _ := decodeArgs(c.args)
		if reason := p.count(c.tool, args); reason != "" {
			wrong = append(wrong, reason)
		}
	}
	for _, tool := range slices.Sorted(maps.Keys(t.approvals)) {
		if !slices.ContainsFunc(got.approvals, func(a playedApproval) bool { return a.Call.Name == tool }) {
			wrong = append(wrong, tool+" did not ask for approval")
		}
	}
	if t.checks == nil || t.checks.waitsFor == nil {
		var tools []string
		for _, a := range got.waits {
			tools = append(tools, a.Call.Name)
		}
		if slices.Sort(tools); tools != nil {
			wrong = append(wrong, "waits for approval of "+strings.Join(slices.Compact(tools), ", ")+", and the case gives no decision")
		}
	}
	if len(wrong) > 0 {
		_ = p.fail(n, wrong...)
	}
}

var (
	// ownLimits end a run through the agent's fault.
	ownLimits = []error{core.ErrMaxSteps, core.ErrUsageLimit, core.ErrLoopDetected, core.ErrContextOverflow}
	// sameAgain end a run the same way in every play.
	sameAgain = []error{thread.ErrPrompt, core.ErrModelRequestsDenied, core.ErrUnsupported, core.ErrRunPanicked}
)

func isAny(err error, of []error) bool {
	return slices.ContainsFunc(of, func(e error) bool { return errors.Is(err, e) })
}

// end stops the Worker and tells how the trial ended.
func (p *played) end(ctx context.Context) {
	p.stop()
	wait := leaveLimit
	if !p.until.IsZero() { // the rest is for the result
		wait = min(wait, time.Until(p.until)/2)
	}
	left := time.NewTimer(wait)
	defer left.Stop()
	select {
	case <-p.ended:
	case <-left.C:
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaveLimit)
	defer cancel()
	// A trial that was stopped spent tokens since the last turn's end.
	if u, err := p.session.Usage(ctx); err == nil {
		p.usage = u
	} else {
		_ = p.broke(true, "the tokens cannot be counted: %v", err)
	}
	p.stopped(ctx)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == "" {
		p.state = TrialPassed
	}
}

// close frees the trial's records, once nobody reads p.session any more.
// It comes after end.
func (p *played) close() { _ = p.st.Close() }

// at is the turn being played, from 0.
func (p *played) at() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.now
}

func (p *played) over() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state != ""
}

// fail ends the trial: the agent did something wrong in turn n. The error
// stops the Worker when an answer returns it, so that its session's model is
// not asked again; a subagent beside it may still begin a call in the same
// moment, which is canceled. Only the first end counts.
func (p *played) fail(n int, reasons ...string) error {
	for i := range reasons {
		reasons[i] = fmt.Sprintf("turn %d: %s", n+1, reasons[i])
	}
	return p.finish(TrialFailed, false, reasons)
}

// broke ends the trial as fail does: it could not be played. again says
// that it may go better when it is played again.
func (p *played) broke(again bool, format string, args ...any) error {
	return p.finish(TrialBroken, again, []string{fmt.Sprintf(format, args...)})
}

func (p *played) finish(state string, again bool, reasons []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == "" {
		p.state, p.again, p.reasons = state, again, printable(reasons)
	}
	return fmt.Errorf("%w: %s", evalhook.ErrStop, strings.Join(p.reasons, "; "))
}

// note keeps an answered call. One answered after the end is not kept.
func (p *played) note(c playedCall) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state == "" {
		p.turns[p.now].calls = append(p.turns[p.now].calls, c)
	}
}
