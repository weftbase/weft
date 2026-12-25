package journaltest

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

var (
	ctx    = context.Background()
	t0     = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	salt   = []byte("journaltest-salt")
	decKey = []byte("journaltest-decision-key")
)

const (
	ttl = 30 * time.Second
	// modelLatency is how far the store clock moves at every model.after
	// boundary: time passes inside a wake, so deadlines and leases are
	// judged with a moving clock. It stays well under ttl: a
	// lease lost to it alone is reported (see run.fenced).
	modelLatency = 5 * time.Second
	// pushBudget is a FaaS invocation's budget: one model call (its
	// timeout is modelLatency + 1 s) and its tool batch fit, a second
	// model call does not.
	pushBudget = 2 * modelLatency
)

// errInjected is the failed-append row's store error.
var errInjected = errors.New("journaltest: injected append failure")

// clock is the store's injected clock: the only time in the harness.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// path is one scenario path of the matrix.
type path struct {
	name   string
	b      bool   // scenario B: email waits for approval
	answer string // what the outside world answers a parked wait with: engine.OutcomeApprove, engine.OutcomeDeny or "cancel"
	expire bool   // nobody decides: the outside world moves the store clock past the wait's deadline
	lose   bool   // B-late: the worker running email loses its lease after the effect
	push   bool   // FaaS shape: pushBudget per invocation
	// cancelFirst: a cancel for the first turn is offered with its
	// message, before any wake.
	cancelFirst bool
	// queue: a second message is offered when the first turn first parks;
	// it becomes turn 2 once turn 1 ends.
	queue bool
	// cancelAt: at the first pass of this boundary kind (any worker), the
	// outside world cancels the turn.
	cancelAt string
	// par is the workers' Parallelism (0: none). Under 1 the calls run
	// one at a time and each release of the queue writes its own started
	// mark, so the crash points between the intents and a mark,
	// and between a mark and its handler, are in the matrix.
	par int
	// timeout is each tool's timeout; 0: one second. A timeout past the
	// lease lets a call that never started be dispatched again within
	// its frozen deadline after a kill, rather than end canceled.
	timeout time.Duration
}

var (
	pathA         = path{name: "A"}
	pathBApprove  = path{name: "B-approve", b: true, answer: engine.OutcomeApprove}
	pathBCancel   = path{name: "B-cancel", b: true, answer: "cancel"}
	pathBLate     = path{name: "B-late", b: true, answer: engine.OutcomeApprove, lose: true}
	pathFaaSA     = path{name: "FaaS-A", push: true}
	pathFaaSB     = path{name: "FaaS-B-approve", b: true, answer: engine.OutcomeApprove, push: true}
	pathBDeny     = path{name: "B-deny", b: true, answer: engine.OutcomeDeny}
	pathBExpire   = path{name: "B-expire", b: true, expire: true}
	pathCancel0   = path{name: "cancel-before-start", cancelFirst: true}
	pathTwoTurns  = path{name: "two-turns-queued", b: true, answer: engine.OutcomeApprove, queue: true}
	pathCancelRun = path{name: "cancel-while-running", cancelAt: engine.BToolBefore}
	pathSeq       = path{name: "A-sequential", par: 1, timeout: 10 * time.Minute}
)

// user is the sender of the harness's messages, decisions and cancels.
var user = engine.Verified("user")

// sk signs the harness's decisions.
var sk = engine.SigningKey{ID: "dk1", Key: decKey}

// ident names a boundary across runs: kind, a stable label for its step
// (the tool name, "model", or ""), and its occurrence among same-kind,
// same-label boundaries over all wakes of the run.
type ident struct {
	Kind, Label string
	Occ         int
}

func (i ident) String() string {
	if i.Label == "" {
		return fmt.Sprintf("%s#%d", i.Kind, i.Occ)
	}
	return fmt.Sprintf("%s[%s]#%d", i.Kind, i.Label, i.Occ)
}

type event struct {
	worker string
	id     ident
}

// call is one handler invocation seen by the harness.
type call struct {
	worker, step, name string
	attempt            uint32
}

// run is one session in a fresh backing store with a fresh World.
type run struct {
	t     *testing.T
	b     backend
	p     path
	open  Opener            // handles on the run's backing store
	store journal.Store     // the harness's own handle
	turn1 string            // the first turn's id, minted by Send
	rows  map[string]uint64 // dedupe key -> the seq its first offer got (sameRow)
	ws    journal.Store     // what workers use; r.store unless wrapped
	clk   *clock
	hdr   journal.Header
	k     journal.SessionKey
	world *enginetest.World

	// on, when set, is called at every boundary after it is identified.
	// Returning true kills the worker there.
	on func(worker string, id ident) bool
	// tune, when set, adjusts every worker value the run makes.
	tune func(w *engine.Worker)

	ids *boundaryIDs // names every boundary of the run's wakes

	mu       sync.Mutex
	nworkers int
	events   []event
	calls    []call
	viol     []string        // I1/I2 seen at call time
	zombies  map[string]bool // workers whose calls after a commit are observations, not violations
	zcalls   []string        // such observations
	lost     bool
	answered map[string]bool // waits (or turns, for a cancel) the outside world answered
	wait     *engine.Wait    // the wait the outside world answered
	wakes    int
	queued   bool // path.queue: the second message was offered
	canceled bool // path.cancelAt: the cancel was offered
	fenced   int  // wakes that ended ErrFenced/ErrConflict in drive
	row      string
}

// newRun creates the session of path p in a fresh backing store of b and
// offers its first message.
func newRun(t *testing.T, b backend, p path) *run {
	t.Helper()
	clk := &clock{t: t0}
	open := b.new(t, clk.Now)
	return newRunIn(t, b, p, open, open(t), clk, "s1")
}

// newRunIn is newRun for session id in a backing store prepared already:
// open and its handle s, on the store clock clk. Runs that share a backing
// store share its clock.
func newRunIn(t *testing.T, b backend, p path, open Opener, s journal.Store, clk *clock, id string) *run {
	t.Helper()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	r := &run{t: t, b: b, p: p, open: open, store: s, ws: s, clk: clk, hdr: h, k: journal.SessionKey{Namespace: h.Namespace, ID: h.ID},
		world: enginetest.NewWorld(), ids: newBoundaryIDs(s, journal.SessionKey{Namespace: h.Namespace, ID: h.ID}),
		zombies: map[string]bool{}, answered: map[string]bool{}, rows: map[string]uint64{}}
	turn1, row, err := engine.Inbox{Store: s}.Send(ctx, r.k, user, "msg1", core.User("refund order 7"))
	if err != nil {
		t.Fatal(err)
	}
	r.turn1 = turn1
	if !r.sameRow("msg1", row) {
		t.Fatalf("offer msg1: row %d is not the row the inbox holds, or has no seq", row.Seq)
	}
	if p.cancelFirst {
		if _, err := (engine.Inbox{Store: s}).Cancel(ctx, r.k, user, "c0", turn1); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

// sameRow reports whether row is the one the first offer under dedupe key
// got, in this run: the first call for a key sets it. The seqs themselves
// are the store's (gaps are allowed): never 0, above every earlier key's,
// and the ones Inbox gives.
func (r *run) sameRow(key string, row journal.InboxRow) bool {
	seq := row.Seq
	in, err := r.store.Inbox(ctx, r.k, 0)
	if err != nil {
		return false
	}
	for _, i := range in {
		if i.DedupeKey == row.DedupeKey && i.Seq != seq {
			return false
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if first, ok := r.rows[key]; ok {
		return seq == first
	}
	for _, earlier := range r.rows {
		if seq <= earlier {
			return false
		}
	}
	r.rows[key] = seq
	return seq != 0
}

// second opens another handle on the run's backing store: another
// connection on SQLite, the same value on the memory store (Opener).
func (r *run) second() journal.Store {
	r.t.Helper()
	return r.open(r.t)
}

// worker returns a new worker value on store s. Its tools and model report
// every call to the harness.
func (r *run) worker(s journal.Store, hooked bool) engine.Worker {
	r.mu.Lock()
	r.nworkers++
	name := fmt.Sprintf("w%d", r.nworkers)
	r.mu.Unlock()
	tools, script := pathTools(r.p, r.world)
	for i := range tools {
		tools[i] = r.watchTool(name, tools[i])
	}
	w := newWorker(r.p, name, s, tools, watchModel{r: r, worker: name, m: enginetest.ScriptedModel{World: r.world, Script: script}})
	if hooked {
		w.Hook = func(b engine.Boundary) bool { return r.boundary(name, b) }
	}
	if r.tune != nil {
		r.tune(&w)
	}
	return w
}

func (r *run) fold() engine.State {
	r.t.Helper()
	s, err := r.tryFold()
	if err != nil {
		r.t.Fatal(err)
	}
	return s
}

// tryFold is fold for a goroutine that is not the test's: Fatal would end
// that goroutine alone, and what waits for it would wait forever.
func (r *run) tryFold() (engine.State, error) {
	rs, err := r.store.Read(ctx, r.k, 0, 0)
	if err != nil {
		return engine.State{}, err
	}
	return engine.Fold(r.k.ID, rs)
}

// pathTools returns path p's tools on world w and its model script.
func pathTools(p path, w *enginetest.World) ([]engine.Tool, func(pos, ask int) engine.Response) {
	if p.b {
		return enginetest.ScenarioBTools(w), enginetest.ScenarioB
	}
	return enginetest.ScenarioATools(w), enginetest.ScenarioA
}

// newWorker is the one worker configuration of the harness, in process
// and in a child process: holder on store s with path p's tools (each
// given p's timeout, 1 s by default) and model m, a seeded Rand, p's
// Parallelism and p's push budget.
// The harness moves the store's clock only. A worker's own clock stands
// still, so no lease timer or tool deadline fires and a worker never
// notices its own pause: the store's fencing alone stops a zombie's
// writes (the strict case of self-fencing).
func newWorker(p path, holder string, s journal.Store, tools []engine.Tool, m engine.Model) engine.Worker {
	timeout := p.timeout
	if timeout == 0 {
		timeout = time.Second
	}
	for i := range tools {
		tools[i].Timeout = timeout
	}
	seed := sha256.Sum256([]byte(p.name + "/" + holder))
	w := engine.Worker{Store: s, Model: m, Tools: tools, Keyring: map[string][]byte{"key1": salt}, Holder: holder, TTL: ttl,
		Clock: enginetest.NewManualClock(t0), RequestExpiry: time.Hour, DecisionKeys: map[string][]byte{"dk1": decKey},
		Rand: rand.NewChaCha8(seed), Parallelism: p.par}
	if p.push {
		w.Budget, w.ModelTimeout = pushBudget, modelLatency+time.Second
	}
	return w
}

// boundaryIDs names the boundaries of a session's wakes (ident): each
// step's label from the journal, and the occurrences per kind and label.
// Boundaries pass on handler goroutines too; it is safe for concurrent
// use.
type boundaryIDs struct {
	s journal.Store
	k journal.SessionKey

	mu     sync.Mutex
	labels map[string]string
	occ    map[string]int
}

func newBoundaryIDs(s journal.Store, k journal.SessionKey) *boundaryIDs {
	return &boundaryIDs{s: s, k: k, labels: map[string]string{}, occ: map[string]int{}}
}

// label is a step's stable name: its tool's name if the journal holds a
// record for it, else "model" (model step ids never have tool records).
// A journal it cannot read or fold is an error.
func (b *boundaryIDs) label(step string) (string, error) {
	if step == "" {
		return "", nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if l, ok := b.labels[step]; ok {
		return l, nil
	}
	rs, err := b.s.Read(ctx, b.k, 0, 0)
	if err != nil {
		return "", fmt.Errorf("label %s: %w", step, err)
	}
	st, err := engine.Fold(b.k.ID, rs)
	if err != nil {
		return "", fmt.Errorf("label %s: %w", step, err)
	}
	for id, ts := range st.Steps {
		b.labels[id] = ts.Current().Name
	}
	if l, ok := b.labels[step]; ok {
		return l, nil
	}
	return "model", nil
}

// ident names boundary bd: its kind, its step's label, and its occurrence.
func (b *boundaryIDs) ident(bd engine.Boundary) (ident, error) {
	l, err := b.label(bd.Step)
	if err != nil {
		return ident{}, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	key := bd.Kind + "\x00" + l
	b.occ[key]++
	return ident{Kind: bd.Kind, Label: l, Occ: b.occ[key]}, nil
}

func (r *run) boundary(worker string, b engine.Boundary) bool {
	id, err := r.ids.ident(b)
	if err != nil {
		r.t.Error(err) // a boundary may pass on a handler goroutine
	}
	l := id.Label
	r.mu.Lock()
	r.events = append(r.events, event{worker: worker, id: id})
	lose := r.p.lose && !r.lost && b.Kind == engine.BToolAfter && l == enginetest.ToolEmail
	if lose {
		r.lost = true
	}
	cancel := r.p.cancelAt != "" && !r.canceled && b.Kind == r.p.cancelAt
	if cancel {
		r.canceled = true
	}
	on := r.on
	r.mu.Unlock()
	if lose {
		r.clk.Add(ttl + time.Second) // the email worker stalls past its lease
	}
	if b.Kind == engine.BModelAfter {
		r.clk.Add(modelLatency) // the model took a while
	}
	if cancel {
		if _, err := (engine.Inbox{Store: r.store}).Cancel(ctx, r.k, user, "cw", r.turn1); err != nil {
			r.violate("offer cancel at %s: %v", id, err)
		}
	}
	return on != nil && on(worker, id)
}

func (r *run) idents() []ident {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ident, len(r.events))
	for i, e := range r.events {
		out[i] = e.id
	}
	return out
}

func (r *run) trace() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var b strings.Builder
	for i, e := range r.events {
		fmt.Fprintf(&b, "  %3d %s %s\n", i+1, e.worker, e.id)
	}
	return b.String()
}

func (r *run) violate(format string, args ...any) {
	r.mu.Lock()
	r.viol = append(r.viol, fmt.Sprintf(format, args...))
	r.mu.Unlock()
}

// watchModel checks I1 at call time: the model is never asked for a turn
// position whose model result has committed.
type watchModel struct {
	r      *run
	worker string
	m      enginetest.ScriptedModel
}

func (m watchModel) Respond(c context.Context, req engine.Request) (engine.Response, error) {
	pos := 0
	for _, msg := range req.Transcript {
		switch msg.Role {
		case core.RoleUser:
			pos = 0
		case core.RoleAssistant:
			pos++
		}
	}
	st := m.r.fold()
	if t := st.Turn(); t != nil && len(t.Models) > pos {
		m.r.mu.Lock()
		if m.r.zombies[m.worker] {
			m.r.zcalls = append(m.r.zcalls, fmt.Sprintf("model asked by %s for position %d after it committed", m.worker, pos))
			m.r.mu.Unlock()
		} else {
			m.r.mu.Unlock()
			m.r.violate("I1: %s asked the model for turn position %d, already committed (%d model results)", m.worker, pos, len(t.Models))
		}
	}
	return m.m.Respond(c, req)
}

// watchTool checks I2 (and so I5) at call time: a handler never starts for
// a step whose result has committed. It logs every invocation.
func (r *run) watchTool(worker string, t engine.Tool) engine.Tool {
	run := t.Run
	name := t.Name
	t.Run = func(c context.Context, tc engine.ToolCall) (json.RawMessage, error) {
		r.mu.Lock()
		r.calls = append(r.calls, call{worker: worker, step: tc.Step, name: name, attempt: tc.Attempt})
		r.mu.Unlock()
		st, err := r.tryFold()
		if err != nil {
			err = fmt.Errorf("check of the running tool %s: %w", name, err)
			r.t.Error(err)
			return nil, err
		}
		ts := st.Steps[tc.Step]
		gated := false
		if ts != nil {
			for _, in := range ts.Intents {
				gated = gated || (in.Attempt == tc.Attempt && in.Head.Key == tc.Key)
			}
		}
		if !gated {
			r.violate("J9: %s handler for %s attempt %d started with no committed intent for that attempt", name, tc.Step, tc.Attempt)
		}
		if ts != nil {
			if res, ok := ts.Settled(); ok {
				r.mu.Lock()
				z := r.zombies[worker]
				if z {
					r.zcalls = append(r.zcalls, fmt.Sprintf("%s handler started by %s after its result committed", name, worker))
				}
				r.mu.Unlock()
				if !z {
					r.violate("I2: %s handler for %s attempt %d started after its result (%s) committed", name, tc.Step, tc.Attempt, res.Status)
				}
			}
		}
		return run(c, tc)
	}
	return t
}

// due reports whether the store says the session should be woken now.
func (r *run) due() bool {
	r.t.Helper()
	ks, err := r.store.Wakes().Due(ctx, r.clk.Now())
	if err != nil {
		r.t.Fatal(err)
	}
	for _, k := range ks {
		if k == r.k {
			return true
		}
	}
	return false
}

func (r *run) inbox() []journal.InboxRow {
	r.t.Helper()
	in, err := r.store.Inbox(ctx, r.k, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	return in
}

func (r *run) stat() journal.Stat {
	r.t.Helper()
	st, err := r.store.Stat(ctx, r.k)
	if err != nil {
		r.t.Fatal(err)
	}
	return st
}

func parked(s engine.State) bool {
	t := s.Turn()
	if t == nil || t.Ended {
		return false
	}
	p := s.Pending()
	if len(p) == 0 {
		return false
	}
	for _, id := range p {
		if !s.Steps[id].Open() {
			return false
		}
	}
	return true
}

// finished: the last turn ended, nothing is queued or unconsumed, and no
// live lease is held.
func (r *run) finished(s engine.State) bool {
	t := s.Turn()
	if t == nil || !t.Ended || len(s.Queued) > 0 || len(r.inbox()) > 0 {
		return false
	}
	st := r.stat()
	return st.Holder == "" || !st.LeaseUntil.After(r.clk.Now())
}

// answer plays the outside world for a parked session: the path's scripted
// decision or cancel, once per wait (once per turn for a cancel). It
// reports whether it offered something. r.wait is the first wait answered,
// under dedupe key "d1".
func (r *run) answer(s engine.State) bool {
	if r.p.queue && !r.queued {
		r.queued = true
		if _, _, err := (engine.Inbox{Store: r.store}).Send(ctx, r.k, user, "msg2", core.User("and order 8")); err != nil {
			r.t.Fatal(err)
		}
		return true
	}
	if r.p.answer == "" && !r.p.expire {
		return false
	}
	var w *engine.Wait
	for _, id := range s.Pending() {
		w = s.Steps[id].Wait
	}
	key := s.Turn().ID
	if r.p.answer != "cancel" {
		key = w.Head.WaitID
	}
	if r.answered[key] {
		return false
	}
	r.answered[key] = true
	if r.p.expire {
		// Nobody decides: the store clock passes the wait's deadline.
		r.clk.Add(time.Duration(w.Head.DeadlineMs) * time.Millisecond)
		return true
	}
	var err error
	if r.p.answer == "cancel" {
		_, err = engine.Inbox{Store: r.store}.Cancel(ctx, r.k, user, fmt.Sprintf("c%d", len(r.answered)), s.Turn().ID)
	} else {
		if r.wait == nil {
			r.wait = w
		}
		key := fmt.Sprintf("d%d", len(r.answered))
		var row journal.InboxRow
		row, err = engine.Inbox{Store: r.store}.Decide(ctx, r.k, user, key, engine.DecisionFor(w, r.p.answer), sk)
		if err == nil && !r.sameRow(key, row) {
			r.violate("offer %s: row %d is no new row", key, row.Seq)
		}
	}
	if err != nil {
		r.t.Fatal(err)
	}
	return true
}

// drive runs the session to its end with new worker values on store s.
// It wakes the session only when the store says it is due, the way a host
// fed by Due would; after a worker dies it moves the clock past the lease.
// Between wakes it plays the outside world. I7 is checked before every
// wake: an unconsumed row always has a wake pending.
func (r *run) drive(s journal.Store) {
	r.t.Helper()
	for n := 0; ; n++ {
		if n > 80 {
			r.t.Fatalf("no end after 80 wakes (%d lost the lease)\n%s", r.fenced, r.trace())
		}
		st := r.fold()
		if r.finished(st) {
			return
		}
		due := r.due()
		if len(r.inbox()) > 0 && !due {
			r.violate("I7: unconsumed inbox row and no wake pending (stat %+v)", r.stat())
			return
		}
		if !due {
			if parked(st) && r.answer(st) {
				continue
			}
			if parked(st) {
				return // parked on an open wait nobody will answer: I7 holds
			}
			r.violate("I7: session neither ended nor parked, and no wake pending (stat %+v)", r.stat())
			return
		}
		r.wakes++
		err := r.worker(s, true).Wake(ctx, r.k)
		switch {
		case err == nil:
		case errors.Is(err, journal.ErrFenced), errors.Is(err, journal.ErrConflict):
			r.fenced++
			r.clk.Add(ttl + time.Second)
		case errors.Is(err, engine.ErrKilled), errors.Is(err, errInjected):
			r.clk.Add(ttl + time.Second) // the dead worker's lease runs out
		default:
			r.t.Fatalf("wake: %v\n%s", err, r.trace())
		}
	}
}

// outcome is what I8 compares with the clean run.
// Tools holds, per turn, each tool step's "name=status" in call order:
// what separates B-approve from B-deny and B-expire.
type outcome struct {
	Turns   int
	Reasons []string
	Final   []string
	Tools   [][]string
}

func outcomeOf(s engine.State) outcome {
	var o outcome
	for _, t := range s.Turns {
		o.Turns++
		o.Reasons = append(o.Reasons, t.Reason)
		final := ""
		if n := len(t.Models); n > 0 && len(t.Models[n-1].Response.Calls()) == 0 {
			final = t.Models[n-1].Response.Message.Text()
		}
		o.Final = append(o.Final, final)
		var tools []string
		for _, m := range t.Models {
			for _, id := range m.Tools {
				ts := s.Steps[id]
				res, _ := ts.Settled()
				status := res.Status
				if unstarted(ts, res) {
					status = statusUnstarted
				}
				tools = append(tools, ts.Current().Name+"="+status)
			}
		}
		o.Tools = append(o.Tools, tools)
	}
	return o
}

// statusUnstarted stands in an outcome for a `canceled` result of a
// call that never started (unstarted).
const statusUnstarted = "canceled(not started)"

// unstarted reports a step whose applied result res is `canceled` and
// none of whose attempts up to that one may have started: a
// kill before each mark, and its frozen deadline passed before
// recovery.
func unstarted(ts *engine.ToolStep, res engine.Result) bool {
	return res.Status == journal.ToolCanceled && !mayHaveStarted(ts, res.Attempt)
}

// mayHaveStarted reports a step with an attempt up to attempt whose
// handler may have run: one with a started mark, or a fork's copy (the
// origin's call).
func mayHaveStarted(ts *engine.ToolStep, attempt uint32) bool {
	for _, in := range ts.Intents {
		if in.Attempt <= attempt && (in.Started || in.Head.Origin != nil) {
			return true
		}
	}
	return false
}

// differs compares an outcome with the clean run's (I8): turns, end
// reasons and final answers equal; tool statuses equal per call, except a
// step that ended unknown or never started (a kill can leave either),
// and except in a canceled turn (where a kill legitimately turns a
// finished call into canceled or unknown).
func (o outcome) differs(want outcome) bool {
	if fmt.Sprint(o.Turns, o.Reasons, o.Final) != fmt.Sprint(want.Turns, want.Reasons, want.Final) || len(o.Tools) != len(want.Tools) {
		return true
	}
	for i := range o.Tools {
		if o.Reasons[i] == engine.EndCanceled {
			continue
		}
		if len(o.Tools[i]) != len(want.Tools[i]) {
			return true
		}
		for j, got := range o.Tools[i] {
			if got != want.Tools[i][j] && !strings.HasSuffix(got, "="+journal.ToolUnknown) && !strings.HasSuffix(want.Tools[i][j], "="+journal.ToolUnknown) &&
				!strings.HasSuffix(got, "="+statusUnstarted) {
				return true
			}
		}
	}
	return false
}

var classOf = map[string]string{enginetest.ToolLookup: journal.ClassSafe, enginetest.ToolCharge: journal.ClassKeyed, enginetest.ToolEmail: journal.ClassNever}

// check verifies I1–I9 after a run and returns every violation. want is
// the clean run's outcome (nil: no comparison).
func (r *run) check(want *outcome) []string {
	r.t.Helper()
	r.mu.Lock()
	v := append([]string(nil), r.viol...)
	r.mu.Unlock()
	bad := func(format string, args ...any) { v = append(v, fmt.Sprintf(format, args...)) }

	rs, err := r.store.Read(ctx, r.k, 0, 0)
	if err != nil {
		r.t.Fatal(err)
	}
	s, err := engine.Fold(r.k.ID, rs)
	if err != nil {
		return append(v, "I6: fold: "+err.Error())
	}
	st := r.stat()
	led := r.world.Snapshot()

	// I6: seq dense from 1; prev chain over stored bytes; results have a
	// prior record; at most one first and one late result per attempt;
	// every inbox row consumed at most once.
	hb, _ := journal.CanonicalHeader(r.hdr)
	prev := journal.ChainHash(hb)
	prior := map[string]bool{}
	first := map[string]int{}
	late := map[string]int{}
	queued := map[string]bool{}
	closed := map[string]bool{}
	inputs := map[string]uint64{}
	for i, rec := range rs {
		if rec.Seq != uint64(i+1) {
			bad("I6: record %d has seq %d", i+1, rec.Seq)
		}
		if rec.Prev != prev {
			bad("I6: seq %d prev %s, want %s", rec.Seq, rec.Prev, prev)
		}
		prev = journal.ChainHash(rec.Envelope)
		var hd struct {
			InputID string `json:"input_id"`
			Late    bool   `json:"late"`
		}
		_ = json.Unmarshal(rec.Head, &hd)
		consumes := hd.InputID != ""
		switch {
		case rec.Kind == journal.KindTool && rec.Phase == journal.PhaseIntent, rec.Kind == journal.KindWait:
			prior[rec.Step] = true
		case rec.Kind == journal.KindTool && rec.Phase == journal.PhaseResult:
			if !prior[rec.Step] {
				bad("I6: seq %d: result for %s with no intent or wait before it", rec.Seq, rec.Step)
			}
			k := fmt.Sprintf("%s#%d", rec.Step, rec.Attempt)
			if hd.Late {
				late[k]++
				if late[k] > 1 {
					bad("I6: seq %d: second late result for %s", rec.Seq, k)
				}
				if strings.Contains(rec.ID, "/") {
					bad("I6: seq %d: late result has a step record id %q", rec.Seq, rec.ID)
				}
			} else {
				first[k]++
				if first[k] > 1 {
					bad("I6: seq %d: second applied result for %s", rec.Seq, k)
				}
				if want, _ := journal.StepRecordID(rec.Step, journal.PhaseResult, 0, rec.Attempt); rec.ID != want {
					bad("I6: seq %d: first result id %q, want %q", rec.Seq, rec.ID, want)
				}
			}
		case rec.Kind == journal.KindTurn && rec.Phase == journal.PhaseQueued:
			queued[hd.InputID] = true
		case rec.Kind == journal.KindTurn && rec.Phase == journal.PhaseStart && queued[hd.InputID]:
			if closed[hd.InputID] {
				bad("I6: seq %d: queued input %s started twice", rec.Seq, hd.InputID)
			}
			closed[hd.InputID] = true
			consumes = false
		}
		if consumes {
			if at, dup := inputs[hd.InputID]; dup {
				bad("I6: inbox row %s consumed at seq %d and again at seq %d", hd.InputID, at, rec.Seq)
			}
			inputs[hd.InputID] = rec.Seq
		}
	}
	if len(rs) > 0 && st.HeadHash != prev {
		bad("I6: head hash %s, chain ends at %s", st.HeadHash, prev)
	}

	// I7: ended, or parked on an open wait; an unconsumed row has a wake.
	in := r.inbox()
	if t := s.Turn(); t == nil || (!t.Ended && !parked(s)) {
		bad("I7: session ended in neither state: turn %+v", t)
	}
	if len(in) > 0 && st.WakeAt.IsZero() {
		bad("I7: %d unconsumed rows and no wake pending", len(in))
	}

	// I3, I4, I5: the outside world against the journal.
	effects := map[string]bool{}
	for id, ts := range s.Steps {
		name := ts.Current().Name
		res, settled := ts.Settled()
		switch classOf[name] {
		case journal.ClassNever:
			n := led.Never[id]
			switch {
			case n > 1:
				bad("I3: never tool %s invoked %d times", id, n)
			case n == 1 && settled && res.Status != journal.ToolOK && res.Status != journal.ToolUnknown:
				bad("I3: never tool %s ran but ended %s", id, res.Status)
			case n == 0 && settled && res.Status == journal.ToolOK:
				bad("I3: never tool %s has an ok result and never ran", id)
			}
		case journal.ClassKeyed:
			keys := led.KeyedCalls[id]
			for _, in := range ts.Intents {
				if in.Head.Key != ts.Intents[0].Head.Key {
					bad("I4: %s attempt %d has key %s, attempt 1 %s", id, in.Attempt, in.Head.Key, ts.Intents[0].Head.Key)
				}
			}
			for _, k := range keys {
				if len(ts.Intents) == 0 || k != ts.Intents[0].Head.Key {
					bad("I4: %s invoked with key %s, not its stored key", id, k)
				}
			}
			if len(ts.Intents) > 0 {
				effects[ts.Intents[0].Head.Key] = true
			}
			if settled && res.Status == journal.ToolOK && len(keys) == 0 {
				bad("I4: keyed %s has an ok result and no effect", id)
			}
			if settled && res.Status == journal.ToolCanceled && len(keys) > 0 {
				bad("I4: keyed %s ran but ended canceled", id)
			}
			if len(keys) > len(ts.Intents) {
				bad("I4: keyed %s invoked %d times over %d attempts", id, len(keys), len(ts.Intents))
			}
		case journal.ClassSafe:
			if n := led.Safe[id]; n > len(ts.Intents) {
				bad("I5: safe %s invoked %d times over %d attempts", id, n, len(ts.Intents))
			}
		}
	}

	// I8 (relaxed, the model is not deterministic): the run is valid. No ledger effect for
	// a call the journal does not hold; every turn that ended on the
	// model's answer saw all its tools settle first; a canceled turn
	// settled every step; the outcome matches the clean run's.
	for _, m := range []map[string]int{led.Safe, led.Never} {
		for id := range m {
			if ts := s.Steps[id]; ts == nil || len(ts.Intents) == 0 {
				bad("I8: ledger has an invocation of %s, which has no intent in the journal", id)
			}
		}
	}
	for id := range led.KeyedCalls {
		if ts := s.Steps[id]; ts == nil || len(ts.Intents) == 0 {
			bad("I8: ledger has a keyed call of %s, which has no intent in the journal", id)
		}
	}
	for k := range led.Effects {
		if !effects[k] {
			bad("I8: ledger effect under key %s, which no intent holds", k)
		}
	}
	for ti, t := range s.Turns {
		if !t.Ended {
			continue
		}
		var finalSeq uint64
		if n := len(t.Models); n > 0 && len(t.Models[n-1].Response.Calls()) == 0 {
			finalSeq = t.Models[n-1].Seq
		}
		if t.Reason == "" && finalSeq == 0 {
			bad("I8: turn %d ended without a final model answer", ti+1)
		}
		for _, m := range t.Models {
			for _, id := range m.Tools {
				ts := s.Steps[id]
				var firstSeq uint64
				for _, res := range ts.Results {
					if res.Attempt == ts.Current().Attempt && (firstSeq == 0 || res.Seq < firstSeq) {
						firstSeq = res.Seq
					}
				}
				switch {
				case firstSeq == 0:
					bad("I8: turn %d ended with %s unsettled", ti+1, id)
				case t.Reason == "" && firstSeq > finalSeq:
					bad("I8: turn %d: final answer at seq %d before %s settled at %d", ti+1, finalSeq, id, firstSeq)
				}
			}
		}
	}
	// I8 (strong): recovery re-runs what it may. In every ended turn that
	// was not canceled, every Safe and every Keyed step ends with an applied result that is not `unknown`. (A denied or
	// expired step is the Never call's wait: not in this set.)
	for ti, t := range s.Turns {
		if !t.Ended || t.Reason == engine.EndCanceled {
			continue
		}
		for _, m := range t.Models {
			for _, id := range m.Tools {
				ts := s.Steps[id]
				cur := ts.Current()
				switch cur.Head.Class {
				case journal.ClassSafe, journal.ClassKeyed:
				default:
					continue
				}
				if res, ok := ts.Settled(); !ok || res.Status == journal.ToolUnknown {
					bad("I8: turn %d: %s step %s (%s) ended %q, not re-run to an answer", ti+1, cur.Head.Class, id, cur.Name, res.Status)
				}
			}
		}
	}
	// I9: `unknown` only for a call that may have
	// started. A tool step whose applied result is `unknown` has an
	// attempt up to that one with a started mark, or a fork's copy; a call none of whose attempts has a mark never ran, so recovery
	// dispatches it again or, past its deadline, cancels it.
	for id, ts := range s.Steps {
		res, ok := ts.Settled()
		if !ok || res.Status != journal.ToolUnknown || len(ts.Intents) == 0 || ts.Current().Child != "" {
			continue
		}
		if !mayHaveStarted(ts, res.Attempt) {
			bad("I9: %s (%s) attempt %d ended unknown and no attempt has a started mark: it never ran", id, ts.Current().Name, res.Attempt)
		}
	}
	// A lease lost inside a wake with no stall: time passing inside the
	// wake (modelLatency) expired it.
	if r.fenced > 0 && !r.p.lose {
		bad("lease: %d wake(s) lost the lease with no stall", r.fenced)
	}

	if want != nil {
		if got := outcomeOf(s); got.differs(*want) {
			bad("I8: outcome %+v, clean run %+v", got, *want)
		}
	}
	return v
}

// expect fails the test with every violation, the path, the boundary and
// the run's trace.
func (r *run) expect(where string, want *outcome) {
	r.t.Helper()
	row := r.row
	if row == "" {
		row = r.b.row + " " + r.p.name
	}
	r.b.counts.add(row)
	if v := r.check(want); len(v) > 0 {
		r.t.Errorf("path %s, %s: %d violation(s):\n  %s\ntrace:\n%s", r.p.name, where, len(v), strings.Join(v, "\n  "), r.trace())
	}
}

// clean runs path p with no fault and returns its boundary identities
// (over all wakes) and outcome.
func clean(t *testing.T, b backend, p path) ([]ident, outcome) {
	t.Helper()
	return cleanRun(t, newRun(t, b, p))
}

// cleanRun is clean on a prepared run r, whose r.ws may wrap the store
// with a wrapper that injects no fault.
func cleanRun(t *testing.T, r *run) ([]ident, outcome) {
	t.Helper()
	p := r.p
	r.row = "clean " + p.name
	r.drive(r.ws)
	r.expect("clean run", nil)
	if err := shapeOf(p, r.fold()); err != "" {
		t.Fatalf("path %s: the clean run does not do what the path says: %s\n%s", p.name, err, r.trace())
	}
	ids := r.idents()
	if len(ids) == 0 {
		t.Fatal("clean run passed no boundary")
	}
	return ids, outcomeOf(r.fold())
}

// shapeOf checks that a clean run of p does what the path claims.
func shapeOf(p path, s engine.State) string {
	o := outcomeOf(s)
	email := ""
	for _, m := range s.Turns[0].Models { // turn 1's email call
		for _, id := range m.Tools {
			if ts := s.Steps[id]; ts.Current().Name == enginetest.ToolEmail {
				res, _ := ts.Settled()
				email = res.Status + " " + string(res.Payload)
			}
		}
	}
	switch {
	case p.cancelFirst && (o.Turns != 1 || o.Reasons[0] != engine.EndCanceled || len(s.Turns[0].Models) != 0):
		return fmt.Sprintf("want one turn canceled before its first model call: %+v", o)
	case p.cancelAt != "" && (o.Turns != 1 || o.Reasons[0] != engine.EndCanceled || len(s.Turns[0].Models) != 1):
		return fmt.Sprintf("want one turn canceled after its tools started: %+v", o)
	case p.queue && (o.Turns != 2 || o.Reasons[0] != "" || o.Reasons[1] != ""):
		return fmt.Sprintf("want two turns that end on the model's answer: %+v", o)
	case p.answer == engine.OutcomeDeny && !strings.HasPrefix(email, journal.ToolDenied+" ") || p.answer == engine.OutcomeDeny && strings.Contains(email, engine.OutcomeExpired):
		return "want email denied, got " + email
	case p.expire && (!strings.HasPrefix(email, journal.ToolDenied+" ") || !strings.Contains(email, engine.OutcomeExpired)):
		return "want email denied by expiry, got " + email
	case p.answer == engine.OutcomeApprove && !strings.HasPrefix(email, journal.ToolOK+" "):
		return "want email ok, got " + email
	}
	return ""
}

func kindsOf(ids []ident) string {
	n := map[string]int{}
	for _, id := range ids {
		n[id.Kind]++
	}
	var ks []string
	for k := range n {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	var b strings.Builder
	for _, k := range ks {
		fmt.Fprintf(&b, "%s=%d ", k, n[k])
	}
	return strings.TrimSpace(b.String())
}
