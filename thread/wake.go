package thread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/version"

	"go.opentelemetry.io/otel/trace"
)

// wakeCore is one wake of one session, run by a Worker: everything the
// wake runs with comes from the Storage, the agent and run configuration
// of the definition the session's header names, and the session's
// records. It keeps nothing once the wake ends.
type wakeCore struct {
	st *Storage
	// hdr is the life of the session the wake serves: a session deleted
	// and created again under its key (another Gen) is not woken (the
	// engine compares it with the header its claim returns).
	hdr    journal.Header
	signed bool // only signed decisions count (Worker.signed)
	agent  *core.Agent
	cfg    *config
	holder string // the lease holder the wake claims as
	// obs is the wake's observer (observer).
	obs *engine.Observer
	// budget and modelTimeout are the wake's push budget and model call
	// bound (WakeBudget, ModelTimeout); zero: none.
	budget, modelTimeout time.Duration
	// alone is the engine's Worker.Alone (a Run's lane); nil: none.
	alone func() (done func(), ok bool)
	// handle is the Session SessionFromContext returns in the wake's
	// tools and hooks.
	handle *Session
	// evals is set for a wake that runs no tool of the user's (Worker.evals).
	evals *evalWorker
}

func (c *wakeCore) key() SessionKey { return SessionKey{Namespace: c.hdr.Namespace, ID: c.hdr.ID} }

// view runs fn on the fold of the life of the session the wake serves
// (ofGen), read through the Storage's Views.
func (c *wakeCore) view(ctx context.Context, fn func(*engine.View) error) error {
	return c.st.views.View(ctx, c.key(), ofGen(c.key(), c.hdr.Gen, fn))
}

// run runs the wake: claim the lease, fold, run what the records and the
// inbox call for, release with the next wake. A lease another wake holds
// makes it return nil having written nothing; so does a session deleted
// since the Worker read its header (the claim finds none), and one created
// again under its key (the claim's header is of another Gen: the engine
// ends the lease it took, due now, and returns ErrNotFound, which pass
// acknowledges). Nothing is read before the claim: the session is read
// and folded once, under the lease. A wake that panicked
// returns an error wrapping errWakePanicked, its lease left to lapse.
func (c *wakeCore) run(ctx context.Context) (rep engine.Report, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", errWakePanicked, r)
		}
	}()
	if err := c.st.use(); err != nil {
		return rep, err
	}
	if c.evals != nil {
		var end func()
		ctx, end = c.evals.bound(ctx)
		defer end()
	}
	w, err := c.worker(ctx)
	if err != nil {
		return rep, err
	}
	// The turn's spans are in the turn's own trace, which several wakes
	// make: they link to the span this one runs under.
	ctx = seam.WithHostSpan(ctx, trace.SpanContextFromContext(ctx))
	rep, err = w.WakeReport(context.WithValue(ctx, sessionKey{}, c.handle), c.key())
	switch {
	case err == nil, errors.Is(err, engine.ErrClaimLost): // a lost claim: another holder's wake, nothing written here
	default:
		return rep, err
	}
	return rep, nil
}

// worker is the engine worker of the wake. The agent's tools are read
// once (seam.ReadTools) for the wake, the definition's subagents
// added (withSubagents): that read is what the
// engine hashes and records, what the model is shown and what each call
// runs under (corebridge), so a ToolSource cannot answer differently
// between them. The session's key material is checked here, before the
// claim: keys that are not the session's fail with ErrKeyMismatch.
func (c *wakeCore) worker(ctx context.Context) (engine.Worker, error) {
	if err := checkAgent(c.agent); err != nil {
		return engine.Worker{}, err
	}
	set, subagents, tools, err := readTools(c.agent, c.cfg, c.hdr.Lineage != nil)
	if err != nil {
		return engine.Worker{}, err
	}
	if c.evals != nil {
		c.evals.block(c, set, subagents, tools)
	}
	c.logRefusedEdits(tools)
	cfg, err := corebridge.Config(c.agent)
	if err != nil {
		return engine.Worker{}, err
	}
	ring, err := c.st.keyring(ctx, c.hdr, c.agent.Logger())
	if err != nil {
		return engine.Worker{}, err
	}
	w := engine.Worker{
		Store: c.st.views, Model: corebridge.Model{Agent: c.agent, Tools: set}, Tools: tools, System: c.agent.Instructions(), Config: cfg,
		Build:   version.Version, // J13: an adopt across a weft upgrade reads cause deploy
		Keyring: ring, Holder: c.holder, TTL: c.st.ttl, Header: &c.hdr,
		RequestExpiry: c.cfg.expiry,
		Observe:       c.obs, Live: &c.st.hub, Budget: c.budget, ModelTimeout: c.modelTimeout, Alone: c.alone,
		ResultCap: corebridge.ResultCap(c.agent, set),
		Stop:      corebridge.Stop(c.agent), MaxSteps: c.agent.MaxSteps(),
		Parallelism: c.agent.Parallelism(), UsageLimit: c.agent.UsageLimit(), DetectLoops: c.agent.DetectLoops(),
		MaxModelRetries: c.agent.MaxModelRetries(), MaxRestarts: c.cfg.restarts, MaxDeliveredTurns: c.cfg.delivered,
	}
	if c.st.clock != nil {
		w.Clock = engineClock{c.st.clock}
	}
	w.Offers = c.st.offers.watch
	w.Panicked = hookPanicked(c.agent, c.key())
	c.instruct(&w)
	w.DecisionKeys, w.RequireSigned = c.st.decisionKeys(), c.signed
	cc := c.cfg.compact.engine(c.agent)
	cc.Panicked = c.cfg.compact.logged(w.Panicked)
	told := cc.Failed
	cc.Failed = func(ctx context.Context, reason string, err error) {
		c.agent.Logger().Warn("thread: automatic compaction failed", "session", c.key().String(), "reason", reason, "err", err)
		if told != nil {
			told(ctx, reason, err)
		}
	}
	w.Compact = &cc
	return w, nil
}

// readTools reads the agent's tools once, for a session of the definition
// cfg configures, and adds the definition's subagents, which it returns.
// child says that the session is a child: it starts no child (depth 1), so
// its model is not shown its definition's subagents.
func readTools(a *core.Agent, cfg *config, child bool) (set seam.ToolSet, subagents []subagentBinding, tools []engine.Tool, err error) {
	if set, err = seam.ReadTools(a); err != nil {
		return set, nil, nil, err
	}
	if !child {
		subagents = cfg.subagents
	}
	if set, err = withSubagents(set, subagents); err != nil {
		return set, nil, nil, err
	}
	if tools, err = corebridge.Tools(a, set); err != nil {
		return set, nil, nil, err
	}
	subagentTools(a, set, subagents, cfg.maxSubagents, tools)
	return set, subagents, tools, nil
}

// logRefusedEdits makes each tool's input check log what it refused: an
// edit kept as evidence records no cause, so the one Warn line through
// the agent's logger names the session, the tool and why. The cause can
// quote the arguments: under the agent's Content(false) the line has its
// length and its code in its place, as mw.Audit's has.
func (c *wakeCore) logRefusedEdits(tools []engine.Tool) {
	capture, set := seam.ContentCapture(c.agent)
	for i, t := range tools {
		if t.Check == nil {
			continue
		}
		check, name := t.Check, t.Name
		tools[i].Check = func(args json.RawMessage) error {
			err := check(args)
			if err == nil {
				return nil
			}
			attrs := []any{"session", c.key().String(), "tool", name}
			if set && !capture {
				attrs = append(attrs, "err_bytes", len(err.Error()))
				if te, ok := errors.AsType[*core.ToolError](err); ok && te.Code != "" {
					attrs = append(attrs, "code", te.Code)
				}
			} else {
				attrs = append(attrs, "err", err)
			}
			c.agent.Logger().Warn("thread: an edit was kept as evidence: the tool does not take its arguments", attrs...)
			return err
		}
	}
}

// notify tells the Storage's OnApproval of each approval change the
// wake itself wrote, in record order: the changes recorded in its own
// records (rep.From, rep.To] (engine.ApprovalChanges), read after it
// released the lease, so a later wake's records are not its own. It
// reads the session only when there is a hook and the wake wrote
// something, under ctx without its cancellation for at most a lease
// TTL: a read that fails is logged and tells nothing. A process that dies
// before this call, or whose read failed, never tells those changes, and
// no later wake tells them: delivery is at most once. Nothing is kept
// between wakes.
func (c *wakeCore) notify(ctx context.Context, rep engine.Report) {
	fn := c.st.onApproval
	if fn == nil || !rep.Wrote {
		return
	}
	hctx := context.WithoutCancel(ctx)
	rctx, cancel := context.WithTimeout(hctx, c.st.ttl)
	defer cancel()
	var changed []ToolApproval
	if err := c.view(rctx, func(v *engine.View) error {
		for _, ch := range engine.ApprovalChanges(v, rep.From, rep.To) {
			changed = append(changed, toolApprovalOf(v, ch.Approval))
		}
		return nil
	}); err != nil {
		c.agent.Logger().Warn("thread: reading the session after the wake failed: the approval changes it wrote are not told (OnApproval)",
			"session", c.key().String(), "err", err)
		return
	}
	c.tell(changed, func(a ToolApproval) { fn(hctx, a) })
}

// tell calls fn with each of changed, in order. The rest is deferred, so a
// call that ends the goroutine (contained) does not keep the others from
// being told.
func (c *wakeCore) tell(changed []ToolApproval, fn func(ToolApproval)) {
	if len(changed) == 0 {
		return
	}
	defer c.tell(changed[1:], fn)
	contained(c.agent, c.key(), "OnApproval", func() { fn(changed[0]) })
}

// flush waits until the wake's observability records reach their
// provider, for at most a lease TTL on the Storage's clock and until ctx
// ends: a provider that does not take them by then keeps them in its
// emitter, and the wake goes on without waiting for it. Later wakes of
// the definition then use that emitter (observer).
func (c *wakeCore) flush(ctx context.Context) {
	idle := c.obs.Idle()
	select {
	case <-idle:
		return // nothing left to emit: no bound to arm
	default:
	}
	clock := c.st.localClock()
	bound := clock.TimerAt(clock.Now().Add(c.st.ttl))
	defer bound.Stop()
	select {
	case <-idle:
	case <-bound.C():
		c.cfg.stuck.Store(c.obs)
	case <-ctx.Done():
		c.cfg.stuck.Store(c.obs)
	}
}

// observer is the wake's observer: one of its own, so that flush waits for
// the wake's records alone, or the one a provider holds stuck, so that a
// provider that takes nothing keeps an emitter goroutine per wake running
// at that time, not one per wake; the queue of that one is bounded
// (engine.Observer.MaxQueue).
func (c *wakeCore) observer() *engine.Observer {
	if o := c.cfg.stuck.Load(); o != nil {
		select {
		case <-o.Idle():
			c.cfg.stuck.CompareAndSwap(o, nil)
		default:
			return o
		}
	}
	return corebridge.Observer(c.agent)
}

// errWakeEnded is a wake, or a hook in one, whose goroutine the caller's code
// ended.
var errWakeEnded = errors.New("code the wake called ended its goroutine (runtime.Goexit)")

// contained runs the caller's hook fn, logging a panic (hookPanicked)
// instead of passing it on: a hook never breaks a wake. A hook that ends
// the goroutine (runtime.Goexit) is logged alike; nothing can stop that, so
// what must still happen after a hook is deferred.
func contained(agent *core.Agent, k SessionKey, what string, fn func()) {
	returned := false
	defer func() {
		if r := recover(); r != nil {
			hookPanicked(agent, k)(what, r)
		} else if !returned {
			hookPanicked(agent, k)(what, errWakeEnded)
		}
	}()
	fn()
	returned = true
}

// hookPanicked is the report of a contained panic of a user hook of
// session k: one Warn line through agent's logger naming the hook, the
// session and the panic (hookPanickedTo).
func hookPanicked(agent *core.Agent, k SessionKey) func(hook string, p any) {
	return hookPanickedTo(agent.Logger(), k)
}

// hookPanickedTo is hookPanicked through log: the one log line of every
// contained user-hook panic. A call no definition is in (a Fork, a read)
// logs through slog.Default, the logger an agent's defaults to.
func hookPanickedTo(log *slog.Logger, k SessionKey) func(hook string, p any) {
	return func(hook string, p any) {
		log.Warn("thread: hook panicked", "hook", hook, "session", k.String(), "panic", p)
	}
}

// ofGen is fn run only on a fold of life gen of session k: another Gen
// is the session gone (engine.Recreated).
func ofGen(k journal.SessionKey, gen string, fn func(*engine.View) error) func(*engine.View) error {
	return func(v *engine.View) error {
		if v.Header.Gen != gen {
			return engine.Recreated(k)
		}
		return fn(v)
	}
}

// withSubagents is set, one read of an agent's tools, with the tool of
// each subagent and then its control tools (ModelControls) added after the
// agent's own: the model is shown them, and a subagent call passes the
// agent's tool chain (subagentTools), as a control call does. A subagent or
// control whose name a ToolSource now gives one of the agent's tools
// fails the wake (core.ErrDuplicateTool): Define checked only the tools
// the agent had then.
func withSubagents(set seam.ToolSet, subagents []subagentBinding) (seam.ToolSet, error) {
	if len(subagents) == 0 {
		return set, nil
	}
	var defs []*core.ToolDef
	for _, h := range subagents {
		defs = append(append(defs, h.tool), h.ctools...)
	}
	return seam.WithTools(set, defs...)
}

// subagentTools replaces each subagent's tool among tools with the engine
// child tool it stands for: its calls run as child sessions of the
// subagent's definition (recorded in each child's header), with the
// prompt as the child's input, Async when the subagent is, and require
// signed decisions in the child when the subagent's definition does.
// The replacement keeps what the model is shown of the tool, its
// approval rule, quorum, AllowAlways, rule bound, the agent's ParkSource and its
// input check, so the decision chain judges the call as any tool's,
// in this session, before any child exists; its deadline is the
// subagent's own Timeout (none: the engine's DefaultChildTimeout), never
// the agent's default tool Timeout. A call whose child does not exist
// yet waits while max children of the session run (MaxSubagents; 0: no
// bound). Its Admit passes the call through the agent's tool chain when
// the child would be created (admitThrough).
func subagentTools(a *core.Agent, set seam.ToolSet, subagents []subagentBinding, max int, tools []engine.Tool) {
	for _, h := range subagents {
		i := slices.IndexFunc(tools, func(t engine.Tool) bool { return t.Name == h.name })
		if i < 0 {
			continue
		}
		t := tools[i]
		opts := []engine.ChildOption{engine.RunsAgent(h.def.name), engine.ChildInput(subagentPrompt), engine.MaxSubagents(max)}
		if h.async {
			opts = append(opts, engine.Async())
		}
		if h.async && h.notify {
			opts = append(opts, engine.Deliver())
		}
		opts = append(opts, engine.ChildPrompt(runPrompt(h.def.run.prompt)))
		if h.def.requireSigned {
			opts = append(opts, engine.SignedChild())
		}
		ct := engine.ChildTool(t.Name, t.Schema, opts...)
		ct.Description, ct.Prompt, ct.Approval, ct.Quorum, ct.Always, ct.Rule, ct.RuleTimeout, ct.Park, ct.Check, ct.Refuse, ct.Unreadable = t.Description, t.Prompt, t.Approval, t.Quorum, t.Always, t.Rule, t.RuleTimeout, t.Park, t.Check, t.Refuse, t.Unreadable
		ct.Timeout = seam.ToolFacts(h.tool).Timeout
		ct.Admit = admitThrough(h.name, func(ctx context.Context, p core.ToolCallPart, c core.Call) (string, error) {
			return seam.ServeCallGated(ctx, a, set, p, c, nil)
		})
		tools[i] = ct
	}
}

// subagentPrompt is a subagent call's child input (engine.ChildInput): the
// call's prompt argument; the arguments as text when they are not a JSON
// object.
func subagentPrompt(args json.RawMessage) string {
	var in subagentInput
	if err := json.Unmarshal(args, &in); err != nil {
		return string(args)
	}
	return in.Prompt
}

// admitThrough is the Admit of subagent name: the call served by serve,
// through the agent's tool chain under the subagent's tool in the wake's set
// (seam.ServeCallGated), its handler only marking that the chain
// reached it (subagentHandler). Reached: the child is created. Otherwise the
// chain's answer is the call's: its error, or its text as the result. The
// pass is silent (no ToolStart, ToolFinish or execute_tool span of its own):
// the call's events are the session's, its result the child's answer.
func admitThrough(name string, serve func(context.Context, core.ToolCallPart, core.Call) (string, error)) func(context.Context, engine.ToolCall) (bool, json.RawMessage, error) {
	return func(ctx context.Context, c engine.ToolCall) (bool, json.RawMessage, error) {
		reached := new(atomic.Bool)
		out, err := serve(seam.WithUsage(context.WithValue(ctx, admittedKey{}, reached), c.Spent),
			core.ToolCallPart{ID: c.CallID, Name: name, Args: c.Args},
			core.Call{IdempotencyKey: c.Key, Attempt: c.Attempt, Approved: c.Approved})
		switch {
		case reached.Load():
			return true, nil, nil
		case err != nil:
			return false, nil, err
		}
		b, err := journal.Marshal(out)
		return false, b, err
	}
}
