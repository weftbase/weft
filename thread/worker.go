package thread

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread/internal/runhook"
)

// The defaults of Run and its sweep of Due.
const (
	defaultConcurrency   = 64
	defaultShutdownGrace = 30 * time.Second
	defaultSweepMin      = 100 * time.Millisecond
	defaultSweepMax      = time.Second
)

// A Worker runs sessions. It serves the sessions of one Storage whose
// header names one of its definitions (the name Define was given, or
// one of its Aliases): each wake runs the definition's agent under the definition's options.
// A child session runs the definition its header names (a subagent's
// definition, a definition the Worker serves, or one of their aliases),
// under that definition's own options, never offering its subagents: a
// child session starts no child (depth 1).
// Run is the loop of one process; Wake runs one pass over one session,
// for a queue consumer or a function invocation; Due lists the sessions
// to wake.
//
// A Worker holds no session state: every wake starts from the store, a
// lease per wake keeps one writer at a time, and any number of Workers,
// in any number of processes, may serve the same sessions. A key
// delivered twice is woken twice, the second wake finding the lease
// held or nothing to do; a key never delivered is found by Due. A Worker
// woken key by key (Wake) remembers nothing of a key between wakes; only
// a running Run keeps, for the keys its sweeps list, when each may be
// woken again (a key refused as not servable, a failed wake, an empty
// claim), and forgets a key its sweep no longer lists.
//
// A Worker is safe for concurrent use.
type Worker struct {
	st    *Storage
	roots []*Definition

	// sweepMin and sweepMax bound the interval of Run's sweep of Due:
	// sweepMin after a sweep that found work, doubling while idle up to
	// sweepMax.
	sweepMin, sweepMax time.Duration

	// testHookOwed, when set, runs when the kit's WaitIdle waits for the
	// Run to take a sweep the clock reached (owed).
	testHookOwed func()

	mu  sync.Mutex
	run *workerRun // the running Run; nil when none

	// evals is set for a Worker that runs no tool of the user's and has
	// each call answered from outside, a test run's (evalhook); nil for
	// every Worker NewWorker returns.
	evals *evalWorker
}

// NewWorker returns the Worker that serves the sessions of store whose
// header names one of defs or of the definitions their subagents run. It
// validates and starts nothing. It fails with an error matching
// ErrBadInput when defs is empty, holds a nil Definition or one Define
// did not build, when two distinct definitions of the trees answer to
// one name or alias, or when store's journal store has no wake index
// (journal.Store.Wakes returns nil: nothing could list the due
// sessions); with one matching ErrNoKeyring when store has no
// ApproverKeys and a tool of a definition it serves, or a subagent's
// ToolPolicy, needs more than one approver (weft.RequireApprovers): only
// signed approvals count there, so none could ever be given (a tool a
// ToolSource adds later is not seen here); with one wrapping ErrClosed on
// a closed Storage.
//
// It logs one Warn line, through the agent's logger, for each definition
// whose agent's model has no context window in its CompactionConfig
// (Window, ModelWindows): automatic compaction is off for its sessions.
// A 0 for the model in ModelWindows says that is meant, and logs nothing.
// Build a Worker once per process, not per request: each one logs it.
//
// A Worker it returns registers with store for the Storage's life: from
// then on the writes through store that a wake applies (Send, an
// approval's answer, …)
// have a Worker in this process to run them and do not fail with
// ErrNoWorker, whether the Worker is run (Run) or woken key by key (Wake)
// and after its Run has returned.
func NewWorker(store *Storage, defs ...*Definition) (*Worker, error) {
	return newWorker(nil, store, defs...)
}

// newWorker is NewWorker; evals is the Worker's.
func newWorker(evals *evalWorker, store *Storage, defs ...*Definition) (*Worker, error) {
	if err := store.use(); err != nil {
		return nil, errorf("thread: new worker: %w", err)
	}
	if store.views.Wakes() == nil {
		return nil, errorf("thread: new worker: %w: the Storage's store has no wake index (its Wakes returns nil), so no due session could be found", ErrBadInput)
	}
	if len(defs) == 0 {
		return nil, errorf("thread: new worker: %w: no definition to serve", ErrBadInput)
	}
	owner := map[string]*Definition{}
	for i, root := range defs {
		if root == nil || root.agent == nil {
			return nil, errorf("thread: new worker: %w: definition %d was not built by Define", ErrBadInput, i)
		}
		for _, def := range root.tree() {
			for _, n := range def.names() {
				if o, ok := owner[n]; ok && o != def {
					return nil, errorf("thread: new worker: %w: the name %q answers for two definitions, %q and %q", ErrBadInput, n, o.name, def.name)
				}
				owner[n] = def
			}
			if tool, n := def.quorumTool(); n > 1 && store.approvers == nil {
				return nil, errorf("thread: new worker: %w: definition %q: tool %q needs %d approvals (RequireApprovers), which count only signed: give the Storage ApproverKeys", ErrNoKeyring, def.name, tool, n)
			}
		}
	}
	w := &Worker{st: store, roots: slices.Clone(defs), sweepMin: defaultSweepMin, sweepMax: defaultSweepMax, evals: evals}
	if err := store.serving.add(w); err != nil {
		return nil, errorf("thread: new worker: %w", err)
	}
	store.worker.Store(true)
	if evals == nil { // a test run makes a Worker per trial: the line would drown its report
		warnWindowless(defs)
	}
	return w, nil
}

// warnWindowless logs the definitions whose sessions are never compacted by
// themselves (NewWorker).
func warnWindowless(defs []*Definition) {
	warned := map[*Definition]bool{}
	for _, root := range defs {
		for _, def := range root.tree() {
			if !warned[def] && def.run.compact.windowless(core.InfoOf(def.agent.Model())) {
				warned[def] = true
				def.agent.Logger().Warn("thread: automatic compaction is off: no context window known for the model (set CompactionConfig.Window or ModelWindows; a 0 for the model there says none is wanted)",
					"definition", def.name)
			}
		}
	}
}

// The test kit's hooks (thread/threadtest, through runhook).
func init() {
	runhook.Hooks = runhook.Table{
		Run:   (*Worker).runReady,
		Idle:  (*Worker).idle,
		Busy:  (*Worker).busy,
		Clock: func(w *Worker) Clock { return w.st.localClock() },
		Listening: func(t *Turn, ctx context.Context) error {
			return t.s.st.hub.listening(ctx, t.s.key, t.id)
		},
	}
}

// runReady is Run with no shutdown grace, calling ready once the Run
// listens for offers and has swept once.
func (w *Worker) runReady(ctx context.Context, ready func(), opts ...WorkerOption) error {
	opts = append(slices.Clone(opts), ShutdownGrace(0), workerFunc(func(c *runConfig) { c.ready = ready }))
	return w.Run(ctx, opts...)
}

// A WorkerOption configures Worker.Run. The family is sealed:
// Concurrency, ShutdownGrace, and every WakeOption, which applies to
// each wake Run starts.
type WorkerOption interface{ workerOption(*runConfig) }

// A WakeOption configures a wake: Worker.Wake's, or each of Run's. The
// family is sealed: WakeBudget. (A model call's bound is the
// definition's: ModelTimeout, a DefineOption.)
type WakeOption interface {
	WorkerOption
	wakeOption(*wakeConfig)
}

// wakeConfig is the folded WakeOptions of a wake.
type wakeConfig struct {
	budget time.Duration
	// alone, set by a Run, lets one suspect turn at a time ask the model
	// (workerRun.alone).
	alone func() (done func(), ok bool)
}

// runConfig is the folded WorkerOptions of a Run.
type runConfig struct {
	concurrency int
	grace       time.Duration
	wake        wakeConfig
	// ready, when set, is called once the Run listens for offers and
	// has swept once: the test kit's and this package's tests' start
	// signal; no exported option sets it.
	ready func()
}

type workerFunc func(*runConfig)

func (f workerFunc) workerOption(c *runConfig) { f(c) }

type wakeFunc func(*wakeConfig)

func (f wakeFunc) wakeOption(c *wakeConfig) { f(c) }

func (f wakeFunc) workerOption(c *runConfig) { f(&c.wake) }

// Concurrency returns the WorkerOption bounding the wakes Run runs at
// once (0: the default, 64). Run refuses a negative n with ErrBadInput.
func Concurrency(n int) WorkerOption {
	return workerFunc(func(c *runConfig) {
		if n != 0 {
			c.concurrency = n
		}
	})
}

// ShutdownGrace returns the WorkerOption giving the wakes running when
// Run's context ends d, on the Storage's clock, to finish (default 30s):
// past it they are canceled with the cause weft.CancelCause(ShutdownKind). 0 is not the
// default here: it is no grace, the wakes are canceled at once. The host
// must leave more time than d before it kills the process (Kubernetes'
// terminationGracePeriodSeconds is 30 s by default): a canceled wake
// still writes its answers and gives up its lease. Run refuses a negative
// d with ErrBadInput.
func ShutdownGrace(d time.Duration) WorkerOption {
	return workerFunc(func(c *runConfig) { c.grace = d })
}

// WakeBudget returns the WakeOption bounding a wake by d (zero, the
// default: no bound), the shape of a queue consumer or a function
// invocation that must return in time: a step (a model call, or a
// parallel batch of tool calls) starts only if its timeout fits the
// time left, and a wake that stops with work left reports again. The
// approval rules of a batch's calls are asked before it, all at once,
// each within its own bound (core.ApprovalRuleTimeout): the batch starts
// only if its longest rule bound and its timeout fit the time left. A
// rule still deciding at its bound gives no verdict (evidence "timeout")
// and its call waits for a person. The default rule bound (10 s) counts
// against d for every call a rule is asked about: set
// core.ApprovalRuleTimeout lower for a small d. Under a budget the
// definition's ModelTimeout and every tool's timeout (plus its rule's
// bound) must be set and fit d, or the wake fails with
// ErrWakeBudgetTooSmall before it claims. An automatic compaction gets
// the time left less the ModelTimeout of the call after it: with d no
// more than ModelTimeout, none runs before a step. Run refuses up front
// (ErrBadInput and ErrWakeBudgetTooSmall) a WakeBudget that a definition
// the Worker serves (a subagent's included) has no ModelTimeout for, or
// one longer than d; Wake, which serves one session, refuses it for that
// session's definition alone, as any wake under a budget does. Run and
// Wake refuse a negative d with ErrBadInput.
func WakeBudget(d time.Duration) WakeOption {
	return wakeFunc(func(c *wakeConfig) { c.budget = d })
}

// Wake runs one pass over session key: it reads the session's Stat and
// header, finds the definition that serves it, claims the lease, runs
// what the records and the inbox call for, and releases with the
// session's next wake time. Once the lease is
// released Wake runs the wake's post-wake work: when the Storage has an
// OnApproval hook and the wake wrote something, one read of the session
// (bounded by a lease TTL; a failed read is logged and tells nothing)
// and OnApproval for each approval change the wake wrote; then it waits for
// the wake's observability records to reach their provider, for at most
// a lease TTL on the Storage's clock (bounded by ctx too), so a function
// invocation may freeze once Wake returned; a provider that has not
// taken them by then keeps them in its emitter. The checks before the
// claim cost a Stat, a List and the session's read through the
// Storage's cache at that Stat, and call the KeySource once.
//
// A nil error is an acknowledgement, whatever the wake found:
//   - the work done, or nothing to do;
//   - a session missing (never started, or deleted): nothing read
//     further, nothing written;
//   - a key no session can be stored under (outside the session id
//     grammar): nothing read, nothing written, and a warning logged,
//     so a queue does not redeliver it forever;
//   - an erased session: nothing written;
//   - the lease held by another wake: the claim fails, nothing is
//     written, and that wake does the work;
//   - a write fenced mid-wake, the store having let another wake claim
//     the lease: what this wake wrote before stays, and the other wake
//     goes on from it;
//   - the session created again under its key since the wake read its
//     header: nothing written, the lease it took ended, and again true.
//
// again is true when a WakeBudget ran out with work left, and when the wake met a life created again under
// its key (that life's own push may have found this wake's lease and
// been acknowledged): wake the key again at once (a queue re-enqueues
// it). A wake whose budget went before its first step (a slow claim)
// wrote nothing and says again too, with a warning logged. Wake cannot
// tell a slow moment from a store that is always that slow, or a budget
// with too little to spare: a host that wakes a key again at once bounds
// how often it does so in a row, or waits in between, as Run does.
//
// A wake that lost its lease mid-wake on its own timer (it could not
// renew within 0.9 of the lease TTL, so it stopped writing), or on the
// store's clock with no other wake having claimed the session (the host
// was suspended), returns an error wrapping ErrLeaseLost: transient,
// retry it; the lease lapses at its TTL and the next wake recovers what
// this one left.
//
// Errors are of two classes. One matching ErrNotServable is a session
// this Worker can never serve, so retrying here never helps:
// ErrUnknownDefinition (no definition of the header's name, nothing
// written), ErrKeyMismatch (the Storage's key material is not the
// session's), ErrNoKeyring (the header requires signed decisions and
// the Storage has no ApproverKeys), a session of a test run, whose tools
// must not run (its header has ext.eval), ErrWakeBudgetTooSmall, ErrDamaged
// (a header that records no definition included), ErrSessionTooNew and
// ErrFormat (a *FormatError: a session of an older format, to finish on
// the weft that wrote it). Wake keeps nothing of a
// refusal and logs nothing: the caller has the error (Run keeps the key
// out of its sweeps, see Run). Any other error is transient: retry with
// backoff.
//
// OnApproval (a StorageOption) is told each approval change this wake
// wrote (an open, a counted approval, a close), once it is durable and
// the lease released: a change is told by the wake that wrote it, so a
// change whose wake died before telling it is never told (at most
// once). A child session's changes are told by the Worker that runs the
// child, the parent named in ToolApproval.Parent.
func (w *Worker) Wake(ctx context.Context, key SessionKey, opts ...WakeOption) (again bool, err error) {
	var wc wakeConfig
	if err := each(opts, func(o WakeOption) { o.wakeOption(&wc) }); err != nil {
		return false, wakeError(key, err)
	}
	if err := wc.check(); err != nil {
		return false, wakeError(key, err)
	}
	if err := validKey(key); err != nil {
		w.logger().Warn("thread: a wake of a key no session can be stored under is acknowledged", "session", key.String(), "err", err)
		return false, nil
	}
	rep, err := w.wake(ctx, key, wc)
	return rep.Again, err
}

// wake is Wake under wc, with the engine's report of the wake, its
// post-wake work included.
func (w *Worker) wake(ctx context.Context, key SessionKey, wc wakeConfig) (engine.Report, error) {
	p, err := w.pass(ctx, key, wc, false)
	p.after(ctx)
	return p.report, err
}

// passed is what pass did: the engine's report of the wake, the life of
// the session it read (the header's Gen; "" when it read none), and
// after, the wake's post-wake work: OnApproval for the approval changes
// it wrote (notify), then the flush of its observability records, bounded
// by ctx and by a lease TTL on the Storage's clock (flush); after runs
// nothing for a wake that never ran.
type passed struct {
	report engine.Report
	gen    string
	after  func(context.Context)
}

// pass runs a wake of key under wc up to the release of its lease. With
// onlyDue (Run's wakes), a session whose Stat shows nothing due
// (wakeDue) is acknowledged with nothing further read: another wake
// served it, or serves it now. Its error reads as a wake's (wakeError).
func (w *Worker) pass(ctx context.Context, key SessionKey, wc wakeConfig, onlyDue bool) (passed, error) {
	p := passed{after: func(context.Context) {}}
	if err := w.st.use(); err != nil {
		return p, wakeError(key, err)
	}
	if err := w.evals.ended(); err != nil {
		return p, wakeError(key, err)
	}
	stat, err := w.st.views.Stat(ctx, key)
	if err == nil && onlyDue && !wakeDue(stat, w.st.localClock().Now()) {
		return p, nil
	}
	var hdr journal.Header
	if err == nil {
		hdr, err = journal.ReadHeader(ctx, w.st.views, key)
	}
	switch {
	case err != nil && acked(err):
		return p, nil
	case err != nil:
		return p, wakeError(key, err)
	case stat.Status == journal.StatusErased:
		return p, nil // whoever could have served it
	case hdr.Gen != stat.Gen:
		return p, nil // created again since the Stat: that life is due on its own
	}
	p.gen = hdr.Gen
	agent, cfg, err := w.serving(hdr)
	if err != nil {
		return p, wakeError(key, err)
	}
	c := &wakeCore{st: w.st, hdr: hdr, signed: w.signed(hdr), agent: agent, cfg: cfg, holder: "thread/" + NewSessionID(),
		budget: wc.budget, alone: wc.alone, modelTimeout: cfg.modelTimeout, handle: w.st.Session(key), evals: w.evals}
	c.obs = c.observer()
	rctx, done := w.st.running.start(ctx, hdr, c.obs)
	ran := false
	defer func() {
		if !ran {
			done() // the caller's code ended this goroutine (runtime.Goexit)
		}
	}()
	rep, err := c.run(rctx)
	ran = true
	p.report = rep
	if rep.Late != "" {
		w.logger().Warn("thread: the wake had no time left for a step and wrote nothing", "session", key.String(), "why", rep.Late)
	}
	p.after = func(ctx context.Context) {
		func() {
			defer done() // the records flush waits for count on their own
			c.notify(rctx, rep)
		}()
		c.flush(ctx)
	}
	if errors.Is(err, journal.ErrFenced) && !errors.Is(err, engine.ErrLeaseLost) && w.holds(ctx, key, c.holder) {
		err = fmt.Errorf("%w: %w", engine.ErrLeaseLost, err)
	}
	if ended := w.evals.ended(); err != nil && ended != nil {
		return p, wakeError(key, ended)
	}
	if acked(err) {
		return p, nil
	}
	return p, wakeError(key, err)
}

// wakeError is err, the failure of a wake of key, under the one prefix
// a wake's errors read: `thread: wake of "key": <cause>`, in the classes
// of what it wraps (verbError). Nil for nil.
func wakeError(key SessionKey, err error) error {
	if err == nil {
		return nil
	}
	return verbError("thread: wake of "+quoted(key), &key, err)
}

// wakeDue reports whether a wake of the session st describes may find
// work: a wake time is set (an offered row sets one, and so does every
// append that leaves work; a release clears it when nothing waits) and
// no lease is live at now, on the Storage's clock (the wake that holds
// the lease does the work: the store refuses its release while a row is
// unread). A session whose wake time is still ahead passes: its wake
// writes nothing and releases with the same wake time.
func wakeDue(st journal.Stat, now time.Time) bool {
	return !st.WakeAt.IsZero() && (st.Holder == "" || !now.Before(st.LeaseUntil))
}

// holds reports whether the wake of holder, whose write to key the store
// fenced, is still the last one to have claimed the session: its lease
// expired on the store's clock before its own timer ran out (the host
// was suspended, or its clock ran slow) and no other wake goes on with
// its work. A read that fails says yes: a retry of the wake is safe, an
// acknowledgement is not.
func (w *Worker) holds(ctx context.Context, key SessionKey, holder string) bool {
	stat, err := w.st.views.Stat(ctx, key)
	if err != nil {
		return !acked(err)
	}
	return stat.Status != journal.StatusErased && stat.Holder == holder
}

// acked reports a wake's error that a Worker acknowledges with nil: a
// session missing (never started, or deleted) or erased, or a write the
// store fenced because another wake claimed the lease. A wake that lost
// its lease with no other wake there to go on (the engine's lease-lost
// error, which is a journal.ErrFenced inside the engine: its own timer
// ran out, or the store's clock passed the lease, see holds) is not
// acknowledged: it stopped part way, and its error (ErrLeaseLost, which
// is not journal.ErrFenced) asks for a retry.
func acked(err error) bool {
	if errors.Is(err, engine.ErrLeaseLost) {
		return false
	}
	return errors.Is(err, ErrNotFound) || errors.Is(err, ErrErased) || errors.Is(err, journal.ErrFenced)
}

// serving is the agent and the configuration that run the session hdr
// heads: the definition of the name its header records, which must be
// there (ErrDamaged); ErrNotServable for a session of a test run on a
// Worker that runs its tools, and for any other on one that does not
// (servesMarks); ErrUnknownDefinition when the Worker has none;
// ErrNoKeyring when the session requires signed decisions (signed) and the
// Storage has no approver keys.
func (w *Worker) serving(hdr journal.Header) (*core.Agent, *config, error) {
	if err := w.servesMarks(hdr); err != nil {
		return nil, nil, err
	}
	def, err := resolveDefinition(engine.HeaderAgent(hdr), w.roots...)
	if err != nil {
		return nil, nil, err
	}
	if w.signed(hdr) && w.st.approvers == nil {
		return nil, nil, fmt.Errorf("%w (ApproverKeys)", ErrNoKeyring)
	}
	return def.agent, def.run, nil
}

// signed reports whether only signed decisions count in the session hdr
// heads: its header says so, or RequireSignedDecisions is on a definition
// the Worker serves it under, a definition its agent is a subagent of
// included. The header is what the store says; the definition is the
// Worker's own, so a header changed in the store relaxes nothing.
func (w *Worker) signed(hdr journal.Header) bool {
	return engine.RequiresSigned(hdr) || slices.ContainsFunc(w.roots, func(r *Definition) bool {
		tree := r.tree()
		def, err := resolveDefinition(engine.HeaderAgent(hdr), tree...)
		return err == nil && (r.requireSigned || def.requireSigned)
	})
}

// fitsBudget refuses a WakeBudget b that a definition the Worker serves
// (a subagent's included) has no ModelTimeout for, or one longer than b
// (ErrBadInput and ErrWakeBudgetTooSmall), naming the definition.
func (w *Worker) fitsBudget(b time.Duration) error {
	if b <= 0 {
		return nil
	}
	for _, r := range w.roots {
		for _, d := range r.tree() {
			if m := d.run.modelTimeout; m <= 0 || m > b {
				return errorf("%w: %w: WakeBudget(%v) needs definition %q to set a ModelTimeout from 1ns to %v, got %v", ErrBadInput, ErrWakeBudgetTooSmall, b, d.name, b, m)
			}
		}
	}
	return nil
}

// logger is the logger of the Worker's own lines: its first root's
// agent's.
func (w *Worker) logger() *slog.Logger { return w.roots[0].agent.Logger() }

// Due returns the sessions due now: those whose wake time has come by
// the Storage's clock and whose lease the store does not hold live on
// its own clock, in no order and with no limit (one call to the store's
// Wakes). It lists every namespace and every definition, and keeps
// nothing: Wake refuses the sessions this Worker does not serve
// (ErrNotServable), which a host keeps out of its queue.
//
// The wake time is judged by the Storage's clock: the store's Wakes
// takes the time to judge by from its caller, and the store's interface
// has no read of its own clock. The two clocks are one for Memory and
// SQLite. Under NewStorage a Storage clock d behind the store's lists
// every session d late: an approval's expiry and a child's deadline
// fire d after their time, and a row offered through another Storage or
// process is swept d after it lands (Run wakes a row offered through its
// own Storage at once). A Storage clock d ahead lists a session up to d
// before its wake time: its wake claims, writes nothing and releases
// with the same wake time, and Run rests the key until that time, for
// at most a second, so each wait costs up to one empty claim per second
// of the skew.
func (w *Worker) Due(ctx context.Context) ([]SessionKey, error) {
	if err := w.st.use(); err != nil {
		return nil, errorf("thread: due: %w", err)
	}
	wakes := w.st.views.Wakes()
	if wakes == nil {
		return nil, errorf("thread: due: %w: the Storage's store has no wake index", ErrBadInput)
	}
	ks, err := wakes.Due(ctx, w.st.localClock().Now())
	if err != nil {
		return nil, errorf("thread: due: %w", err)
	}
	return ks, nil
}

// Run wakes the Worker's sessions until ctx ends: every session a row is
// offered to through the Storage at once, as the row is offered (no
// store call while nothing happens), and every session Due lists, swept
// on the Storage's clock 100ms after a wake that wrote something,
// backing off to every second while idle, for rows offered through
// another Storage or process and for wake times (an approval's expiry, a
// child's deadline, a lease a dead writer left): a wake time is served
// by the sweep, not by an exact timer, so within one sweep interval
// after it comes (at most a second). It runs at most Concurrency wakes
// at once, each under the WakeOptions given, and wakes a session again
// at once when its wake reports again, or when a row reached it while it
// ran: a row the wake itself consumed (the store refuses a release while
// a row is unread) leaves nothing due, and that pass costs one Stat: Run
// reads a session's header and claims it only when its Stat shows a wake
// time set and no lease live by the Storage's clock, so a session
// another Worker served meanwhile, or whose lease another wake holds,
// costs one Stat too. A wake that claimed the session, wrote nothing
// and released with its wake time ahead of the store's clock (the
// Storage's clock ahead of the store's) leaves the session out of the
// sweeps until that time, for at most a second; a wake that fails
// transiently is logged and leaves it out for a lease TTL (one that lost
// its lease: until the lease lapses, as any held session); an offered
// row wakes either at once. A
// session not servable here (ErrNotServable) is logged once for each
// life Run refuses (at Debug for ErrUnknownDefinition: another Worker on
// the store may serve it; at Warn otherwise) and woken again, by a
// sweep, at most once per lease TTL, to see whether it is still the
// session refused (one Stat and one header read). Run forgets a key its
// sweep no longer lists. A wake's post-wake work (OnApproval, the flush
// of its records, bounded by a lease TTL as in Wake) runs once the
// session's lease is released and the key is free: a row reaching the
// session meanwhile wakes it again at once, in another slot, while that
// work keeps its own slot until it returns.
//
// Turns that two more cut model calls would end (MaxRestarts: by default
// those cut off four times in a row) are asked one at a time, beside the
// Run's other work: one of them may be what kills the process, and alone it
// cannot spend the last restarts of the others. The others wait for that one model
// call each. Wake, called by a host, has no such order.
//
// When ctx ends Run stops starting wakes, lets the running ones finish
// for up to ShutdownGrace, then cancels them with the cause weft.CancelCause(ShutdownKind), mid
// step if need be (an effect in flight then reads unknown on recovery),
// and returns once every wake has returned: nil. A wake cut off waits
// for its canceled tool handlers, offers their answers, and ends its
// lease (each store call within 5s), the session due at once, so another
// Worker goes on without waiting out the lease TTL: it releases the
// lease or, with rows unread (which the store's release refuses), renews
// it for a millisecond; a lease whose store call fails lapses at its
// TTL. A tool handler that ignores its context, or an OnApproval hook that
// does not return, holds Run until it returns. A Storage closed under
// Run ends it the same way, with an error wrapping ErrClosed. One Run at
// a time per Worker: a second fails with ErrBadInput, as does an option
// out of its range and a WakeBudget a served definition's ModelTimeout
// does not fit (that one wrapping ErrWakeBudgetTooSmall too).
func (w *Worker) Run(ctx context.Context, opts ...WorkerOption) error {
	cfg := runConfig{concurrency: defaultConcurrency, grace: defaultShutdownGrace}
	if err := each(opts, func(o WorkerOption) { o.workerOption(&cfg) }); err != nil {
		return errorf("thread: run: %w", err)
	}
	if err := cfg.check(); err != nil {
		return errorf("thread: run: %w", err)
	}
	if err := w.fitsBudget(cfg.wake.budget); err != nil {
		return errorf("thread: run: %w", err)
	}
	if err := w.st.use(); err != nil {
		return errorf("thread: run: %w", err)
	}
	if w.evals != nil {
		var end func()
		ctx, end = w.evals.bound(ctx)
		defer end()
	}
	r := newWorkerRun(w, ctx, cfg)
	w.mu.Lock()
	if w.run != nil {
		w.mu.Unlock()
		return errorf("thread: run: %w: the Worker is already running", ErrBadInput)
	}
	w.run = r
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.run = nil
		w.mu.Unlock()
	}()
	err := r.loop(ctx)
	if ended := w.evals.ended(); ended != nil {
		return errorf("thread: run: %w", ended)
	}
	return err
}

// workerRun is one Run of a Worker.
type workerRun struct {
	w   *Worker
	cfg runConfig
	// base is the context of every wake the Run starts: ctx's values,
	// not its end; stop cancels it with cause errShutdown once the grace
	// has passed.
	base context.Context
	stop context.CancelCauseFunc

	ready chan struct{} // closed once the Run hears offers and swept once
	kick  chan struct{} // a key was queued or a wake ended
	wakes sync.WaitGroup

	mu       sync.Mutex
	stopped  bool
	queue    []SessionKey
	state    map[SessionKey]runState
	after    map[SessionKey]int // the keys whose wake ended and whose post-wake work runs
	running  int
	claimed  uint64                  // wakes that claimed their session
	quiet    map[SessionKey]quietKey // the keys out of the sweeps (quietKey)
	wrote    bool                    // a wake wrote something since the loop last looked
	lane     *SessionKey             // the suspect that may ask the model (alone); nil: none
	suspects []SessionKey            // the suspects put off until the lane is free, in turn
	idle     chan struct{}           // closed while nothing is queued or running
	idleNow  bool                    // idle is closed
	sweeping int                     // sweeps in progress
	tick     time.Time               // the time of the loop's sweep timer
	ticked   chan struct{}           // closed when the loop arms its sweep timer again, or the Run stops
}

// runState is where a key is in a Run.
type runState int

const (
	keyQueued  runState = iota + 1 // in the queue
	keyRunning                     // its wake runs
	keyAgain                       // its wake runs, and it is due again once it ends
)

// quietKey is a key a Run leaves out of its sweeps until a time on the
// Storage's clock: refused as not servable, for a lease TTL, with the
// life it refused (gen); its wake failed (but by a lost lease, which
// keeps the key from being due until it lapses), for a lease TTL; its wake
// claimed, wrote nothing and released with its next wake ahead of the
// store's clock, until that wake time, counted from the wake's start
// (so never past it on the store's clock, the clocks running at one
// rate), and for at most the sweep maximum (a second); its wake had no
// time left for a step under the WakeBudget and wrote nothing, for that
// maximum. An
// offered row wakes a key at once unless it is refused (but see serves). A key is
// forgotten once its time has passed and it is touched (a refusal is
// kept until its next wake settles, to log each life once), and once a
// sweep no longer lists it.
type quietKey struct {
	until   time.Time
	refused bool
	// serves: refused for its count of unread rows alone
	// (engine.Report.Unfound), so an offered row wakes it.
	serves bool
	gen    string
}

func newWorkerRun(w *Worker, ctx context.Context, cfg runConfig) *workerRun {
	base, stop := context.WithCancelCause(context.WithoutCancel(ctx))
	idle := make(chan struct{})
	close(idle)
	return &workerRun{w: w, cfg: cfg, base: base, stop: stop, ready: make(chan struct{}), kick: make(chan struct{}, 1),
		state: map[SessionKey]runState{}, after: map[SessionKey]int{}, quiet: map[SessionKey]quietKey{}, idle: idle, idleNow: true, ticked: make(chan struct{})}
}

// loop is Run's body.
func (r *workerRun) loop(ctx context.Context) error {
	stopListening := r.w.st.offers.listen(r.offered)
	defer stopListening()
	err := r.sweep(ctx)
	close(r.ready)
	if r.cfg.ready != nil {
		r.cfg.ready()
	}
	clock := r.w.st.localClock()
	interval := r.w.sweepMin
	next := clock.Now().Add(interval)
	timer := r.armSweep(clock, next)
	defer func() { timer.Stop() }()
	for !errors.Is(err, ErrClosed) {
		r.start()
		select {
		case <-ctx.Done():
			r.shutdown()
			return nil
		case <-r.kick:
			// A write brings the next sweep forward, never back: a timer
			// that fired already keeps its tick, which the next select
			// takes.
			if r.tookWrote() {
				interval = r.w.sweepMin
				if at := clock.Now().Add(interval); at.Before(next) && timer.Stop() {
					next = at
					timer = r.armSweep(clock, next)
				}
			}
			continue
		case <-timer.C():
		}
		err = r.sweep(ctx)
		if r.tookWrote() {
			interval = r.w.sweepMin
		} else {
			interval = min(2*interval, r.w.sweepMax)
		}
		next = clock.Now().Add(interval)
		timer = r.armSweep(clock, next)
	}
	r.shutdown()
	return errorf("thread: run: %w", err)
}

// armSweep arms the loop's sweep timer at next and tells a drain that
// waits for the loop to take the timer the clock reached (owed).
func (r *workerRun) armSweep(clock Clock, next time.Time) Timer {
	t := clock.TimerAt(next)
	r.mu.Lock()
	r.tick = next
	close(r.ticked)
	r.ticked = make(chan struct{})
	r.mu.Unlock()
	return t
}

// owed returns, while the loop's sweep timer is due at now and the loop
// has not taken it (an Advance of a test's clock fired it, and the loop
// has not run since), a channel closed once the loop arms the next one;
// nil once it did, or once the Run stopped.
func (r *workerRun) owed(now time.Time) <-chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || r.tick.After(now) {
		return nil
	}
	return r.ticked
}

// tookWrote reports whether a wake wrote something since the last call.
func (r *workerRun) tookWrote() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	wrote := r.wrote
	r.wrote = false
	return wrote
}

// sweep queues the sessions Due lists but the quiet ones and those
// queued or running already, and forgets the quiet keys Due no longer
// lists. A failed Due is logged unless the Storage is closed or ctx
// ended, and returned.
func (r *workerRun) sweep(ctx context.Context) error {
	r.mu.Lock()
	r.sweeping++
	r.update()
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.sweeping--
		r.update()
		r.mu.Unlock()
	}()
	keys, err := r.w.Due(ctx)
	if err != nil {
		if ctx.Err() == nil && !errors.Is(err, ErrClosed) {
			r.w.logger().Warn("thread: the worker's sweep of due sessions failed", "err", err)
		}
		return err
	}
	now := r.w.st.localClock().Now()
	listed := make(map[SessionKey]bool, len(keys))
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range keys {
		listed[k] = true
		// A key whose wake runs is left to that wake: it is listed until the
		// claim, and queued again it would skip the rest a failed wake
		// sets. What the wake leaves due is for the next sweep.
		if _, busy := r.state[k]; !busy && r.wakeable(k, now, false) {
			r.add(k)
		}
	}
	maps.DeleteFunc(r.quiet, func(k SessionKey, _ quietKey) bool { return !listed[k] })
	return nil
}

// offered queues k, a session a row was offered to through the Storage,
// unless k is refused as not servable (quietKey.serves aside).
func (r *workerRun) offered(k SessionKey) {
	now := r.w.st.localClock().Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wakeable(k, now, true) {
		r.add(k)
	}
}

// wakeable reports whether k may be queued at now, by a sweep or, when
// offered, for an offered row: k is not quiet then, or only resting and
// offered. It forgets a quiet entry of k that no longer holds it back,
// but a refusal, which keeps the life it refused. r.mu is held.
func (r *workerRun) wakeable(k SessionKey, now time.Time, offered bool) bool {
	q, ok := r.quiet[k]
	switch {
	case !ok:
		return true
	case now.Before(q.until) && (!offered || q.refused && !q.serves):
		return false
	case !q.refused:
		delete(r.quiet, k)
	}
	return true
}

// add queues k unless the Run stopped or k is queued already; a key
// whose wake runs is woken again once it ends. r.mu is held.
func (r *workerRun) add(k SessionKey) {
	if r.stopped {
		return
	}
	switch r.state[k] {
	case keyQueued, keyAgain:
		return
	case keyRunning:
		r.state[k] = keyAgain
		return
	}
	r.state[k] = keyQueued
	r.queue = append(r.queue, k)
	r.update()
	r.signal()
}

// alone lets one suspect at a time ask the model: a session whose open
// turn's model call was cut off again and again (engine.Worker.Alone). One
// such turn may be what kills the worker (an input that exhausts its
// memory), and every turn asking beside it would count a restart each time,
// up to ErrRestartLimit. Alone in the lane it spends only its own. The
// lane is held for the model call only, and other sessions go on beside it.
// A suspect it refuses is put off (settle).
func (r *workerRun) alone(k SessionKey) (done func(), ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.lane != nil && *r.lane != k {
		return nil, false
	}
	r.lane = &k
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.leaveLane(k)
		r.nextSuspect()
	}, true
}

// leaveLane frees the lane if it is k's. r.mu is held.
func (r *workerRun) leaveLane(k SessionKey) {
	if r.lane != nil && *r.lane == k {
		r.lane = nil
	}
}

// nextSuspect gives a free lane to the suspect put off first and queues
// it: the lane is its own until its wake asked or ended. r.mu is held.
func (r *workerRun) nextSuspect() {
	if r.lane != nil || len(r.suspects) == 0 {
		return
	}
	k := r.suspects[0]
	r.suspects = r.suspects[1:]
	r.lane = &k
	delete(r.quiet, k)
	r.add(k)
}

// signal tells the loop a key was queued or a wake ended. r.mu is held.
func (r *workerRun) signal() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

// update makes idle match the Run's work after a change. r.mu is held.
func (r *workerRun) update() {
	busy := len(r.queue) > 0 || r.running > 0 || r.sweeping > 0
	switch {
	case busy && r.idleNow:
		r.idle, r.idleNow = make(chan struct{}), false
	case !busy && !r.idleNow:
		close(r.idle)
		r.idleNow = true
	}
}

// start starts the queued wakes the concurrency bound allows.
func (r *workerRun) start() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for !r.stopped && r.running < r.cfg.concurrency && len(r.queue) > 0 {
		k := r.queue[0]
		r.queue = r.queue[1:]
		r.state[k] = keyRunning
		r.running++
		r.wakes.Add(1)
		go r.wakeOne(k)
	}
	r.update()
}

// wakeOne runs one wake of k and settles it. k is settled as soon as the
// wake released its lease, so a row that reaches k while the wake's
// post-wake work runs (OnApproval, the flush of its records) wakes k
// again at once; that work holds the wake's Concurrency slot until it
// returns.
//
// The caller's code that runs on this goroutine (a ToolSource, the
// KeySource, a hook, the Clock, the Logger) may end it (runtime.Goexit, a
// test's FailNow). So each step here is deferred: the wake then settles as
// one that failed (errWakeEnded), and its slot is free again.
func (r *workerRun) wakeOne(k SessionKey) {
	defer r.wakes.Done()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.after[k]--; r.after[k] == 0 {
			delete(r.after, k)
		}
		r.running--
		r.update()
		r.signal()
	}()
	p := passed{after: func(context.Context) {}} // stays, when the pass ends the goroutine
	defer func() { p.after(r.base) }()
	r.wakeAndSettle(k, &p)
}

// wakeAndSettle is one wake of k up to the release of its lease, settled
// however it ended. What is left to do after it is in p, also when settling
// ends the goroutine.
func (r *workerRun) wakeAndSettle(k SessionKey, p *passed) {
	var started time.Time
	err := wakeError(k, errWakeEnded) // unless the pass returns
	defer func() {
		r.mu.Lock()
		r.after[k]++
		r.mu.Unlock()
		r.settle(k, started, *p, err)
	}()
	started = r.w.st.localClock().Now()
	wc := r.cfg.wake
	wc.alone = func() (func(), bool) { return r.alone(k) }
	*p, err = r.w.pass(r.base, k, wc, true)
}

// settle records the end of k's wake, which started at started on the
// Storage's clock, did p and returned err: k goes quiet after a refused,
// failed or empty wake (quietKey), the refusal logged once for each
// life, and is queued again when the wake reports again or k was due
// again while it ran, unless it was refused.
func (r *workerRun) settle(k SessionKey, started time.Time, p passed, err error) {
	refused := errors.Is(err, ErrNotServable)
	failed := err != nil && !refused && context.Cause(r.base) == nil && r.w.evals.ended() == nil
	r.w.evals.settled(k, p.report.Claimed, refused || failed, err)
	var now time.Time
	defer func() { r.settled(k, started, now, p, err, refused, failed) }() // also when the Logger or the Clock ends the goroutine
	if failed && !errors.Is(err, ErrClosed) {
		r.w.logger().Warn("thread: wake failed", "session", k.String(), "err", err)
	}
	now = r.w.st.localClock().Now()
}

// settled is settle's change of the Run's books, at now.
func (r *workerRun) settled(k SessionKey, started, now time.Time, p passed, err error, refused, failed bool) {
	r.mu.Lock()
	last := r.quiet[k]
	switch {
	case refused:
		r.quiet[k] = quietKey{until: now.Add(r.w.st.ttl), refused: true, serves: p.report.Unfound, gen: p.gen}
	case failed && !errors.Is(err, ErrLeaseLost): // a lost lease rests by itself: k is not due before it lapsed
		r.quiet[k] = quietKey{until: now.Add(r.w.st.ttl)}
	case p.report.PutOff:
		// Woken when its turn in the lane comes; until then a sweep looks
		// once per lease TTL for a row another process offered (a cancel).
		r.quiet[k] = quietKey{until: now.Add(r.w.st.ttl)}
	case p.report.Late != "":
		// Again at once, a wake that finds the store slow each time, or a
		// budget with too little to spare, would spin.
		r.quiet[k] = quietKey{until: now.Add(defaultSweepMax)}
	case err == nil && p.report.Claimed && !p.report.Wrote && p.report.Ahead > 0:
		r.quiet[k] = quietKey{until: started.Add(min(p.report.Ahead, defaultSweepMax))}
	default:
		delete(r.quiet, k)
	}
	r.wrote = r.wrote || p.report.Wrote
	if p.report.Claimed {
		r.claimed++
	}
	st := r.state[k]
	delete(r.state, k)
	r.leaveLane(k)
	if i := slices.Index(r.suspects, k); i < 0 && p.report.PutOff {
		r.suspects = append(r.suspects, k)
	} else if i >= 0 && !p.report.PutOff {
		r.suspects = slices.Delete(r.suspects, i, i+1)
	}
	r.nextSuspect()
	if (!refused || p.report.Unfound) && (p.report.Again && p.report.Late == "" || st == keyAgain) {
		r.add(k)
	}
	r.update()
	r.signal()
	r.mu.Unlock()
	if refused && (!last.refused || last.gen != p.gen) {
		level := slog.LevelWarn
		if errors.Is(err, ErrUnknownDefinition) {
			level = slog.LevelDebug
		}
		r.w.logger().Log(r.base, level, "thread: the worker cannot serve this session and skips it", "session", k.String(), "err", err)
	}
}

// shutdown stops the Run starting wakes and waits for the running ones:
// for up to the grace on the Storage's clock, then it cancels them with
// cause errShutdown and waits for them to return.
func (r *workerRun) shutdown() {
	r.mu.Lock()
	r.stopped = true
	close(r.ticked)
	r.ticked = make(chan struct{})
	for _, k := range r.queue {
		delete(r.state, k)
	}
	r.queue, r.suspects = nil, nil
	r.update()
	r.mu.Unlock()
	done := make(chan struct{})
	go func() {
		r.wakes.Wait()
		close(done)
	}()
	if r.cfg.grace > 0 {
		clock := r.w.st.localClock()
		grace := clock.TimerAt(clock.Now().Add(r.cfg.grace))
		select {
		case <-done:
		case <-grace.C():
		}
		grace.Stop()
	}
	r.stop(errShutdown)
	<-done
}

// waitIdle blocks until the Run has swept once and has nothing queued,
// running or being swept, or ctx ends.
func (r *workerRun) waitIdle(ctx context.Context) error {
	select {
	case <-r.ready:
	case <-ctx.Done():
		return ctx.Err()
	}
	for {
		r.mu.Lock()
		idle := r.idle
		r.mu.Unlock()
		select {
		case <-idle:
			r.mu.Lock()
			still := r.idleNow
			r.mu.Unlock()
			if still {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// idle waits until the Worker's running Run has nothing to do at the
// Storage clock's current time (drain), or ctx ends; it fails at once
// when no Run of the Worker runs. It speaks for this Run only: another
// Worker, on this Storage or in another process, may still have work.
func (w *Worker) idle(ctx context.Context) error {
	w.mu.Lock()
	r := w.run
	w.mu.Unlock()
	if r == nil {
		return errors.New("the Worker is not running")
	}
	return r.drain(ctx)
}

// drain waits until the Run has nothing to do at the Storage clock's
// current time, or ctx ends: it sweeps Due now (the sessions due and not
// resting are queued), waits until nothing is queued, running (a wake's
// post-wake work included) or being swept, and does both again until a
// pass in which no wake claimed its session, so the work a wake left due
// (a child it started, a parent its answer reached) is run too. A
// session resting after a failed or empty wake (quietKey) is not due
// until its time; one whose lease another wake holds is that wake's.
// While the loop's own sweep timer is due (a test's Advance fired it)
// and the loop has not taken it, drain waits for the loop to take it and
// passes again: else that sweep would run after drain returned, and
// start a wake the test did not ask for (a row another Storage offered
// next, due at once) before the clock moves.
func (r *workerRun) drain(ctx context.Context) error {
	for {
		r.mu.Lock()
		claimed := r.claimed
		r.mu.Unlock()
		if err := r.sweep(ctx); err != nil {
			return err
		}
		if err := r.waitIdle(ctx); err != nil {
			if busy := r.busy(); busy != "" {
				return fmt.Errorf("%w; still busy: %s", err, busy)
			}
			return err
		}
		r.mu.Lock()
		more := r.claimed != claimed
		r.mu.Unlock()
		if more {
			continue
		}
		owed := r.owed(r.w.st.localClock().Now())
		if owed == nil {
			return nil
		}
		if f := r.w.testHookOwed; f != nil {
			f()
		}
		select {
		case <-owed:
		case <-ctx.Done():
			return fmt.Errorf("%w; still busy: the Run has not taken its sweep due at %s", ctx.Err(), r.tickAt().Format(time.RFC3339Nano))
		}
	}
}

// tickAt is the time of the loop's sweep timer.
func (r *workerRun) tickAt() time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tick
}

// busy is what the Worker's running Run is busy with now; "" when it
// runs none or is idle.
func (w *Worker) busy() string {
	w.mu.Lock()
	r := w.run
	w.mu.Unlock()
	if r == nil {
		return ""
	}
	return r.busy()
}

// busy lists what the Run is busy with: each key queued, waking or
// running its post-wake work, sorted, and a sweep in progress.
func (r *workerRun) busy() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for k, st := range r.state {
		switch st {
		case keyQueued:
			out = append(out, fmt.Sprintf("session %s: queued", k.String()))
		case keyRunning:
			out = append(out, fmt.Sprintf("session %s: its wake runs", k.String()))
		case keyAgain:
			out = append(out, fmt.Sprintf("session %s: its wake runs, and it is due again", k.String()))
		}
	}
	for k := range r.after {
		if _, waking := r.state[k]; !waking {
			out = append(out, fmt.Sprintf("session %s: its post-wake work runs (OnApproval, the flush of its records)", k.String()))
		}
	}
	slices.Sort(out)
	if r.sweeping > 0 {
		out = append(out, "a sweep of due sessions runs")
	}
	return strings.Join(out, "; ")
}
