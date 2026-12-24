package core

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"
)

// serveCall executes one tool call from outside any run the way the
// loop executes a call it dispatches (core/seam's ServeCallAs
// and ServeCallGated, whose documentation is the contract),
// under gate (nil: none) against tools (nil: a fresh read);
// ownDeadline leaves the tool's Timeout to the caller (ServeCallGated);
// answer, when not nil, takes the place of the chain (AnswerCall).
func (a *Agent) serveCall(ctx context.Context, tools []*ToolDef, call ToolCallPart, c Call, gate dispatchFunc, ownDeadline bool, answer ToolCaller) (string, error) {
	if tools == nil {
		var err error
		if tools, err = a.servedTools(); err != nil {
			return "", err
		}
	}
	def, _ := findTool(tools, call.Name)
	resultCap, timeout, strict := a.callCap(def), a.callTimeout(def), a.strict
	if def != nil {
		strict = strict || def.strict
	}
	c.CallID, c.Name = call.ID, call.Name
	ctx = withCall(ctx, c)
	ctx, progress := takeProgressHost(ctx, c, resultCap)
	ctx, nested := a.servedNest(ctx, c)
	// The handler runs for this agent: AgentFromContext reports it, and
	// a Subagent the handler runs (CallTool) refuses a delegation back
	// to it (the cycle guard), as in a run.
	ctx = withAncestry(ctx, append(slices.Clone(ancestryOf(ctx)), a))
	if gate != nil {
		ctx = withDispatch(ctx, gate)
	}
	report := c.RunID != ""
	endTool := func(ToolResultPart, string, toolFailure, int, retryMark, time.Time) {}
	if report {
		a.serveEvent(ctx, ToolStart{RunID: c.RunID, Seq: 1, CallID: call.ID, Name: call.Name, Args: cloneRaw(call.Args)})
		ctx, endTool = a.obs.tool(ctx, nil, c, 1, toolStartFacts{timeout: timeout, contentOff: a.content != nil && !*a.content,
			origin: def.originName()})
	}
	mark := new(handlerMark)
	var fn ToolCaller
	if answer != nil {
		fn = a.answerChain(def, strict, mark, answer)
	} else {
		fn = a.chain(def, strict, a.servedParkRule(ctx), mark, nil)
	}
	var out string
	var fail toolFailure
	if timeout <= 0 || ownDeadline {
		out, fail = invokeUntimed(ctx, fn, call, mark)
	} else {
		out, fail = invokeWithTimeout(ctx, fn, call, timeout, mark)
	}
	// The chain has returned: the loop settles the call now. A handler
	// a layer let go of before it started (a middleware that gave up on
	// next, a goroutine it left behind) never starts afterwards — the
	// answer read below stays true (enter refuses, as for a Timeout).
	mark.abandon()
	progress.close()
	nested.close()
	res := ToolResultPart{CallID: call.ID, Name: call.Name}
	var cut int
	finish := func() {
		endTool(res, "", fail, cut, retryMark{}, time.Time{})
		if report {
			a.serveEvent(ctx, ToolFinish{RunID: c.RunID, Seq: 2, CallID: call.ID, Name: call.Name, Content: res.Content, IsError: res.IsError})
		}
	}
	if fail.err == nil {
		res.Content, cut = capResultN(out, resultCap)
		finish()
		return res.Content, nil
	}
	if park := parkOf(fail, mark); park != "" {
		endTool(res, park, toolFailure{}, 0, retryMark{}, time.Time{})
		if !errors.Is(fail.err, ErrApprovalRequired) { // a layer masked it (MapErrors): the park stands
			return "", fmt.Errorf("%w: tool %q", ErrApprovalRequired, call.Name)
		}
		return "", fail.err
	}
	text, unknown := outcomeUnknown(ctx, call, def, fail, mark, timeout)
	if !unknown {
		text = fail.text
	}
	fail.text = text
	res.IsError = true
	res.Content, cut = capResultN(text, resultCap)
	finish()
	return "", &servedCallError{text: res.Content, err: fail.err, unknown: unknown}
}

// answerChain is the chain of a call answered from outside (AnswerCall):
// the base alone, over a copy of the tool with no middleware and no
// approval rule, answer standing where its handler middleware and handler
// do. So the base's refusals, and all it notes on mark, stay the served
// call's own.
func (a *Agent) answerChain(def *ToolDef, strict bool, mark *handlerMark, answer ToolCaller) ToolCaller {
	if def == nil {
		return a.chainBase(nil, strict, nil, mark)
	}
	t := *def
	t.approval, t.rule = false, nil
	t.hmw = []ToolMiddleware{func(ToolCaller) ToolCaller {
		return func(ctx context.Context, call ToolCallPart) (string, error) {
			if def.check != nil { // the decode the handler would have made
				if err := def.check(call.Args, strict); err != nil {
					return "", err
				}
			}
			c, _ := CallFromContext(ctx)
			return answer(withInner(ctx, &innerDispatch{outer: c, answered: true}), call)
		}
	}}
	return a.chainBase(&t, strict, nil, mark)
}

// servedNest is the reporting channel of one served call that names its
// run, a run's nest without the run: the events of the child run its
// handler starts (Subagent) go to the agent's taps and to the host's sink
// (seam.WithNested), each in a Nested with Seq 0, until the call returned.
// The child's usage goes to the host's sink (seam.WithUsage) until then,
// and to the run the call is served inside, if any. A call that names no
// run has a servedNest only for the usage sink: its events go where they
// went without one.
type servedNest struct {
	*nest
	mu sync.Mutex
}

func (a *Agent) servedNest(ctx context.Context, c Call) (context.Context, *servedNest) {
	send, _ := ctx.Value(nestedHostKey{}).(func(Nested))
	if send != nil {
		ctx = context.WithValue(ctx, nestedHostKey{}, (func(Nested))(nil))
	}
	spent, _ := ctx.Value(usageHostKey{}).(func(Usage))
	if spent != nil {
		ctx = context.WithValue(ctx, usageHostKey{}, (func(Usage))(nil))
	}
	if c.RunID == "" && spent == nil {
		return ctx, nil
	}
	outer := nestFromContext(ctx)
	s := &servedNest{nest: &nest{callID: c.CallID}}
	s.usage = func(u Usage) {
		outer.record(u)
		if spent == nil || u == (Usage{}) {
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.closed.Load() {
			spent(u)
		}
	}
	if c.RunID == "" {
		s.emit = outer.sink()
		return withNest(ctx, s.nest), s
	}
	tapCtx := ctx
	forward := send == nil && outer != nil // served inside a run's call: that run's stream has the events too
	tapped := false                        // and its agent, when that is a, tells a's taps
	if up := ancestryOf(ctx); forward && len(up) > 0 {
		tapped = up[len(up)-1] == a
	}
	s.emit = func(ev Event) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.closed.Load() {
			return
		}
		n := Nested{RunID: c.RunID, CallID: c.CallID, Event: ev}
		if !tapped {
			a.serveEvent(tapCtx, n)
		}
		if send != nil {
			send(n)
		}
		if forward {
			outer.emit(ev)
		}
	}
	return withNest(ctx, s.nest), s
}

// close ends the channel: the served call returned.
func (s *servedNest) close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed.Store(true)
}

type (
	nestedHostKey struct{}
	usageHostKey  struct{}
)

// withNested is seam.WithNested.
func withNested(ctx context.Context, send func(Nested)) context.Context {
	return context.WithValue(ctx, nestedHostKey{}, send)
}

type runningKey struct{}

// withRunning is seam.WithRunning.
func withRunning(ctx context.Context, start func() (done func())) context.Context {
	return context.WithValue(ctx, runningKey{}, start)
}

// running is seam.Running.
func running(ctx context.Context) (done func()) {
	if start, ok := ctx.Value(runningKey{}).(func() func()); ok {
		return start()
	}
	return func() {}
}

// withUsage is seam.WithUsage.
func withUsage(ctx context.Context, spent func(Usage)) context.Context {
	return context.WithValue(ctx, usageHostKey{}, spent)
}

// serveEvent delivers a served call's event to the agent's taps, each
// contained as in a run, and nothing once ctx has ended (the loop's
// delivery rule).
func (a *Agent) serveEvent(ctx context.Context, ev Event) {
	if ctx.Err() != nil {
		return
	}
	for _, tap := range a.taps {
		a.safeTap(ctx, tap, ev, nil)
	}
}

// servedParkRule is the park rule a served call runs under: the one on
// ctx (a ServeCall made inside a run's tool call), merged with the
// agent's ParkSources, read once for this call as a run reads them once
// at its start (ADR 0030). A source that panicked leaves its set
// unknown, so every call parks but the agent's own Output answer —
// fail closed, exactly as in a run. ctx's rule is never mutated.
func (a *Agent) servedParkRule(ctx context.Context) *parkRule {
	base := parkRuleFrom(ctx)
	if len(a.parkSources) == 0 {
		return base
	}
	names, failed := a.readParkSources(ctx, "")
	if len(names) == 0 && !failed {
		return base
	}
	rule := &parkRule{sourceFailed: failed}
	if base != nil {
		rule.all, rule.except = base.all, base.except
		rule.sourceFailed = rule.sourceFailed || base.sourceFailed
		rule.on = maps.Clone(base.on)
		rule.sourced = maps.Clone(base.sourced)
	}
	for _, name := range names {
		if rule.on[name] {
			continue
		}
		if rule.on == nil {
			rule.on = map[string]bool{}
		}
		if rule.sourced == nil {
			rule.sourced = map[string]bool{}
		}
		rule.on[name], rule.sourced[name] = true, true
	}
	return rule
}

// servedTools is dispatchTools contained: a ToolSource that panics
// fails the served call with an error naming the panic — a server
// answering calls from outside any run has no run to fail, and its
// process must outlive one bad registry read.
func (a *Agent) servedTools() (tools []*ToolDef, err error) {
	defer func() {
		if p := recover(); p != nil {
			tools, err = nil, fmt.Errorf("weft: the agent's tool source panicked: %v", p)
		}
	}()
	return a.dispatchTools()
}

// servedCallError is a ServeCall failure: its text is the result the
// loop's model would read (capped), its cause the chain's error, and an
// unknown outcome matches ErrOutcomeUnknown.
type servedCallError struct {
	text    string
	err     error
	unknown bool
}

func (e *servedCallError) Error() string { return e.text }

func (e *servedCallError) Unwrap() []error {
	if e.unknown {
		return []error{ErrOutcomeUnknown, e.err}
	}
	return []error{e.err}
}
