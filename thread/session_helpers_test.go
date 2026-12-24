package thread_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/internal/runhook"
)

// The session helpers: the tests start a session, attach to one, wake
// it, wait for it and stop it through these, by what they mean to do,
// so how a session is started and driven is written here once.
//
// A Storage stands for one process. What a process runs is its
// definitions: every helper that starts or attaches defines the agent
// it is given (under the agent's core.Name, with the helper's
// DefineOptions) as that process's definition of the name. A session is
// either auto, run by the process's one Worker Run (one Run per Storage,
// serving the definitions of its auto sessions, restarted when one is
// added), or manual: nothing runs it until the test wakes it (wakeOK,
// wakeOnce: one Worker.Wake by a Worker of the process's definitions).
//
// One name is one agent and one way of running, as in a real process:
// a helper that starts a session under a name the process defined for
// another agent, or ran the other way (auto or manual), fails the test,
// since the other agent would answer the earlier session, or the Run
// would run the manual one. Give different agents different names. Only
// a reattach (mustOpen, mustOpenManual, reopen, reopenManual, attachAuto)
// may define a name again, as a process restarted with another build
// does; a manual reattach takes the name out of the Run.
//
// The helpers' options are DefineOptions (they configure the
// definition) and StartOptions (they configure the start).

// process is what one Storage runs: its definitions and its Run.
type process struct {
	mu  sync.Mutex
	st  *thread.Storage
	all []*thread.Definition // every definition, by name, the latest winning
	// names is how the process runs each name it defined: its agent and
	// whether its Run serves it.
	names map[string]nameUse
	// auto are the definitions of the auto sessions, which the Run serves.
	auto []*thread.Definition
	w    *thread.Worker
	stop context.CancelFunc // ends the Run; nil when none runs
	done func() error       // waits for the Run to return
}

// nameUse is the agent a process defined under a name and whether its
// Run serves the name.
type nameUse struct {
	agent *core.Agent
	auto  bool
}

// processes holds the process of each Storage a helper used.
var processes sync.Map // *thread.Storage -> *process

// processOf returns st's process, made the first time; it stops its Run
// and is forgotten at the end of t.
func processOf(t testing.TB, st *thread.Storage) *process {
	t.Helper()
	p := &process{st: st, names: map[string]nameUse{}}
	if old, loaded := processes.LoadOrStore(st, p); loaded {
		return old.(*process)
	}
	t.Cleanup(func() {
		_ = p.halt(context.Background())
		processes.Delete(st)
	})
	return p
}

// add returns defs with d in place of every definition sharing a name or
// an alias with d's tree.
func add(defs []*thread.Definition, d *thread.Definition) []*thread.Definition {
	names := thread.TreeNames(d)
	out := slices.DeleteFunc(slices.Clone(defs), func(o *thread.Definition) bool {
		for _, n := range thread.TreeNames(o) {
			if slices.Contains(names, n) {
				return true
			}
		}
		return false
	})
	return append(out, d)
}

// define makes d one of the process's definitions; an auto one is served
// by its Run, restarted on it once the Run has nothing left to do (a
// Run that serves d already is left as it is). Unless reattach, d's name
// must be new to the process or defined for d's agent and run the same
// way, else the test fails; a manual reattach takes the name out of the
// Run.
func (p *process) define(t testing.TB, d *thread.Definition, auto, reattach bool) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	name, agent := d.Name(), thread.AgentOf(d)
	if u, seen := p.names[name]; seen && !reattach {
		switch {
		case u.agent != agent:
			t.Fatalf("definition %q: defined again for another agent while a session of it is live; give the agent a name of its own", name)
		case u.auto != auto:
			t.Fatalf("definition %q: a session of it is run both by the Run and by hand; give the manual session's agent a name no Run serves", name)
		}
	}
	p.names[name] = nameUse{agent: agent, auto: auto}
	p.all = add(p.all, d)
	if !auto {
		// The test wakes it by hand, as a Wake-only process does: the
		// process builds its Worker now, so its writes have one.
		if _, err := thread.NewWorker(p.st, d); err != nil {
			t.Fatalf("NewWorker: %v", err)
		}
		if served := slices.ContainsFunc(p.auto, func(o *thread.Definition) bool { return o.Name() == name }); served {
			p.auto = slices.DeleteFunc(p.auto, func(o *thread.Definition) bool { return o.Name() == name })
			p.restart(t)
		}
		return
	}
	if p.stop != nil && slices.Contains(p.auto, d) {
		return
	}
	p.auto = add(p.auto, d)
	p.restart(t)
}

// restart replaces the Run with one serving p.auto, once the Run has
// nothing left to do; with no auto definition left no Run runs. p.mu is
// held.
func (p *process) restart(t testing.TB) {
	t.Helper()
	if p.stop != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err := drainRun(p.w, ctx)
		cancel()
		if err != nil && ctx.Err() != nil {
			t.Fatalf("the process's Run never came to rest to serve another definition: %v", err)
		}
		_ = p.stopRun(context.Background())
	}
	if len(p.auto) == 0 {
		return
	}
	w, err := thread.NewWorker(p.st, p.auto...)
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.w, p.stop, p.done = w, cancel, thread.RunWorkerSweeping(ctx, w, thread.ShutdownGrace(0))
}

// stopRun ends the Run, its running wakes canceled, and waits for it to
// return or ctx to end. A Run its Storage's Close ended is no error.
// p.mu is held.
func (p *process) stopRun(ctx context.Context) error {
	if p.stop == nil {
		return nil
	}
	p.stop()
	errc := make(chan error, 1)
	done := p.done
	go func() { errc <- done() }()
	p.stop, p.done, p.w = nil, nil, nil
	select {
	case err := <-errc:
		if errors.Is(err, thread.ErrClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// halt waits for the Run to come to rest, then ends it, as the process
// going away; the next auto session on the Storage starts a Run again.
// When ctx ends first the Run's running wakes are canceled (the process
// dies) and ctx's error returned.
func (p *process) halt(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stop == nil {
		return nil
	}
	_ = drainRun(p.w, ctx)
	if err := ctx.Err(); err != nil {
		_ = p.stopRun(ctx) // the Run's wakes are canceled; it is not waited for
		return err
	}
	return p.stopRun(ctx)
}

// running is the process's Worker while its Run runs, else nil.
func (p *process) running() *thread.Worker {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.w
}

// worker is a Worker of every definition of the process.
func (p *process) worker() (*thread.Worker, error) {
	p.mu.Lock()
	defs := slices.Clone(p.all)
	p.mu.Unlock()
	return thread.NewWorker(p.st, defs...)
}

// options sorts opts into the definition's and the start's; any other
// value fails the test.
func options(t testing.TB, opts []any) ([]thread.DefineOption, []thread.StartOption) {
	t.Helper()
	var def []thread.DefineOption
	var start []thread.StartOption
	for _, o := range opts {
		switch o := o.(type) {
		case nil:
		case thread.DefineOption:
			def = append(def, o)
		case thread.StartOption:
			start = append(start, o)
		default:
			t.Fatalf("session helper: %T is neither a DefineOption nor a StartOption", o)
		}
	}
	return def, start
}

// start defines agent in st's process under the agent's name and starts
// the session at k from it, auto or manual; want is whether Start must
// create it (attach: false).
func start(t testing.TB, ctx context.Context, st *thread.Storage, k thread.SessionKey, agent *core.Agent, auto, want bool, opts []any) *thread.Session {
	t.Helper()
	dopts, sopts := options(t, opts)
	d := mustDefine(t, agent, dopts...)
	return startDef(t, ctx, st, k, d, auto, want, sopts...)
}

// startDef is start of definition d.
func startDef(t testing.TB, ctx context.Context, st *thread.Storage, k thread.SessionKey, d *thread.Definition, auto, want bool, opts ...thread.StartOption) *thread.Session {
	t.Helper()
	s := st.Session(k)
	created, err := s.Start(ctx, d, opts...)
	if err != nil {
		t.Fatalf("Start %s: %v", k.String(), err)
	}
	if created != want {
		t.Fatalf("Start %s: created = %v, want %v", k.String(), created, want)
	}
	processOf(t, st).define(t, d, auto, !want)
	return s
}

// mustCreate starts a new auto session in st for agent, or fails the
// test.
func mustCreate(t *testing.T, ctx context.Context, st *thread.Storage, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, thread.SessionKey{ID: thread.NewSessionID()}, agent, true, true, opts)
}

// mustCreateManual starts a new manual session in st for agent: it runs
// only when the test wakes it (wakeOK, wakeOnce).
func mustCreateManual(t *testing.T, ctx context.Context, st *thread.Storage, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, thread.SessionKey{ID: thread.NewSessionID()}, agent, false, true, opts)
}

// mustCreateAt is mustCreate of the session at key k.
func mustCreateAt(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, k, agent, true, true, opts)
}

// mustCreateManualAt is mustCreateManual of the session at key k.
func mustCreateManualAt(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, k, agent, false, true, opts)
}

// mustOpen attaches to session id of st for agent, as a process that
// runs it by itself: st's process runs it with agent from now on.
func mustOpen(t *testing.T, ctx context.Context, st *thread.Storage, id string, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, thread.SessionKey{ID: id}, agent, true, false, opts)
}

// mustOpenManual is mustOpen of a manual session: it runs only when the
// test wakes it.
func mustOpenManual(t *testing.T, ctx context.Context, st *thread.Storage, id string, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, thread.SessionKey{ID: id}, agent, false, false, opts)
}

// mustOpenAt is mustOpen of the session at key k.
func mustOpenAt(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey, agent *core.Agent, opts ...any) *thread.Session {
	t.Helper()
	return start(t, ctx, st, k, agent, true, false, opts)
}

// mustFork forks s at entry id, or fails the test: the fork runs as s
// does in s's process (auto when its process runs a Run). Its
// DefineOptions, when given, define the origin's agent again with them,
// auto.
func mustFork(t *testing.T, ctx context.Context, s *thread.Session, id string, opts ...thread.DefineOption) *thread.Session {
	t.Helper()
	return fork(t, ctx, s, id, true, opts)
}

// mustForkManual is mustFork of a fork the test wakes itself.
func mustForkManual(t *testing.T, ctx context.Context, s *thread.Session, id string, opts ...thread.DefineOption) *thread.Session {
	t.Helper()
	return fork(t, ctx, s, id, false, opts)
}

func fork(t *testing.T, ctx context.Context, s *thread.Session, id string, auto bool, opts []thread.DefineOption) *thread.Session {
	t.Helper()
	f, err := s.Fork(ctx, id)
	if err != nil {
		t.Fatalf("Fork: %v", err)
	}
	st := thread.StorageOf(s)
	p := processOf(t, st)
	p.mu.Lock()
	var origin *thread.Definition
	name := info(t, ctx, f).Definition
	for _, d := range p.all {
		if slices.Contains(thread.TreeNames(d), name) {
			origin = d
		}
	}
	p.mu.Unlock()
	if origin == nil {
		t.Fatalf("Fork: the process has no definition %q", name)
	}
	if len(opts) > 0 {
		origin = mustDefineAs(t, name, thread.AgentOf(origin), opts...)
	}
	p.define(t, origin, auto, false)
	return f
}

// info is s.Info, failing the test on an error.
func info(t testing.TB, ctx context.Context, s *thread.Session) thread.SessionInfo {
	t.Helper()
	in, err := s.Info(ctx)
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	return in
}

// reopen attaches to s from st on a fresh scripted agent defined under
// the name s's header records, auto: what another process reads back.
func reopen(t *testing.T, ctx context.Context, st *thread.Storage, s *thread.Session, opts ...any) *thread.Session {
	t.Helper()
	return reattach(t, ctx, st, s, true, opts)
}

// reopenManual is reopen of a manual session: another process that
// reads the session and runs nothing unless the test wakes it.
func reopenManual(t *testing.T, ctx context.Context, st *thread.Storage, s *thread.Session, opts ...any) *thread.Session {
	t.Helper()
	return reattach(t, ctx, st, s, false, opts)
}

func reattach(t *testing.T, ctx context.Context, st *thread.Storage, s *thread.Session, auto bool, opts []any) *thread.Session {
	t.Helper()
	name := info(t, ctx, st.Session(s.Key())).Definition
	dopts, sopts := options(t, opts)
	d := mustDefineAs(t, name, core.New(wefttest.Script(), core.Name(name)), dopts...)
	return startDef(t, ctx, st, s.Key(), d, auto, false, sopts...)
}

// child is the reference to s's child session id, in s's process.
func child(s *thread.Session, id string) *thread.Session {
	return thread.StorageOf(s).Session(thread.SessionKey{Namespace: s.Key().Namespace, ID: id})
}

// wakeOK runs one wake of s by its process, failing the test on an
// error.
func wakeOK(t *testing.T, s *thread.Session) {
	t.Helper()
	if err := wakeOnce(context.Background(), s); err != nil {
		t.Fatalf("Wake: %v", err)
	}
}

// wakeOnce runs one wake of s under ctx by a Worker of its process's
// definitions, and returns its error. A session its process's Run
// serves is an error and is not woken: the Run wakes it on its own, so
// a test's wake would race it and prove nothing about who ran what.
func wakeOnce(ctx context.Context, s *thread.Session) error {
	if err := servedByRun(ctx, s); err != nil {
		return err
	}
	w, err := workerOf(s)
	if err != nil {
		return err
	}
	_, err = w.Wake(ctx, s.Key())
	return err
}

// servedByRun is an error when the Run of s's process serves s: a
// session the test wakes by hand must be manual (mustCreateManual,
// mustOpenManual, reopenManual, mustForkManual).
func servedByRun(ctx context.Context, s *thread.Session) error {
	v, ok := processes.Load(thread.StorageOf(s))
	if !ok {
		return nil
	}
	w := v.(*process).running()
	if w == nil {
		return nil
	}
	h, err := journal.ReadHeader(ctx, thread.JournalOf(thread.StorageOf(s)), s.Key())
	if err != nil {
		return nil // the wake reports what is wrong with the session
	}
	if thread.WorkerServes(w, h) {
		return fmt.Errorf("session %s: a manual wake of a session its process's Run serves races the Run; start it manual", s.Key().String())
	}
	return nil
}

// crashWake runs one wake of s in a process that crashes during it: the
// wake fails, and nothing more of it reaches the storage.
func crashWake(t *testing.T, s *thread.Session, p *proc) {
	t.Helper()
	err := wakeOnce(context.Background(), s)
	if !p.crashed() {
		t.Fatalf("the process did not crash (wake = %v)", err)
	}
	if err == nil {
		t.Fatal("a wake whose process crashed returned no error")
	}
}

// mustDefine is the definition of agent under its own name (core.Name),
// configured by opts, or fails the test.
func mustDefine(t testing.TB, agent *core.Agent, opts ...thread.DefineOption) *thread.Definition {
	t.Helper()
	return mustDefineAs(t, agent.Name(), agent, opts...)
}

// mustDefineAs is the definition named name of agent, configured by
// opts, or fails the test.
func mustDefineAs(t testing.TB, name string, agent *core.Agent, opts ...thread.DefineOption) *thread.Definition {
	t.Helper()
	d, err := thread.Define(name, agent, opts...)
	if err != nil {
		t.Fatalf("Define: %v", err)
	}
	return d
}

// mustWorker is the Worker of st serving defs, or fails the test.
func mustWorker(t testing.TB, st *thread.Storage, defs ...*thread.Definition) *thread.Worker {
	t.Helper()
	w, err := thread.NewWorker(st, defs...)
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	return w
}

// workerWake runs one wake of session k of st as a worker process
// serving defs does, and returns its error.
func workerWake(ctx context.Context, st *thread.Storage, k thread.SessionKey, defs ...*thread.Definition) error {
	w, err := thread.NewWorker(st, defs...)
	if err != nil {
		return err
	}
	_, err = w.Wake(ctx, k)
	return err
}

// idle waits until s's process has nothing left to do (at once when no
// Run runs), failing the test when it does not within a minute or ctx
// ends first.
func idle(t *testing.T, ctx context.Context, s *thread.Session) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := waitIdle(ctx, s); err != nil {
		t.Fatalf("idle: %v", err)
	}
}

// drainRun is threadtest.WaitIdle's wait, under ctx and returning its error
// in place of failing the test: until w's running Run has nothing to do
// at the Storage clock's time.
var drainRun = runhook.Hooks.Idle.(func(*thread.Worker, context.Context) error)

// untilIdle blocks until s's process has nothing left to do.
func untilIdle(s *thread.Session) { _ = waitIdle(context.Background(), s) }

// waitIdle waits until s's process Run has nothing to do at the
// Storage clock's time (threadtest.WaitIdle's drain), or ctx ends; nil
// at once when no Run runs.
func waitIdle(ctx context.Context, s *thread.Session) error {
	v, ok := processes.Load(thread.StorageOf(s))
	if !ok {
		return nil
	}
	w := v.(*process).running()
	if w == nil {
		return nil
	}
	return drainRun(w, ctx)
}

// mustClose stops s's process, failing the test on an error: its Run
// finishes what it has to do and ends, for a test whose next step needs
// this process to be done with the session.
func mustClose(t *testing.T, ctx context.Context, s *thread.Session) {
	t.Helper()
	if err := closeSession(ctx, s); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// closeSession stops s's process, bounded by ctx, and returns ctx's
// error when it ends first.
func closeSession(ctx context.Context, s *thread.Session) error {
	v, ok := processes.Load(thread.StorageOf(s))
	if !ok {
		return nil
	}
	return v.(*process).halt(ctx)
}

// openChild is the reference to s's child session id once a read of it
// succeeds: an error wrapping thread.ErrNotFound for a child not created
// yet.
func openChild(ctx context.Context, s *thread.Session, id string) (*thread.Session, error) {
	c := child(s, id)
	if _, err := c.Info(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

// workerCompact is Worker.Compact of s by a Worker of its process's
// definitions.
func workerCompact(ctx context.Context, s *thread.Session, opts ...thread.CompactOption) error {
	w, err := workerOf(s)
	if err != nil {
		return err
	}
	_, err = w.Compact(ctx, s.Key(), opts...)
	return err
}

// previewCompaction is Worker.PreviewCompaction of s by a Worker of its
// process's definitions.
func previewCompaction(ctx context.Context, s *thread.Session, opts ...thread.PreviewOption) (thread.CompactionPlan, error) {
	w, err := workerOf(s)
	if err != nil {
		return thread.CompactionPlan{}, err
	}
	return w.PreviewCompaction(ctx, s.Key(), opts...)
}

// workerOf is a Worker of the definitions of s's process.
func workerOf(s *thread.Session) (*thread.Worker, error) {
	v, ok := processes.Load(thread.StorageOf(s))
	if !ok {
		return nil, errors.New("the session's Storage runs no definition")
	}
	return v.(*process).worker()
}

// continueTurn runs one wake of s by its process, as a host does to
// resume the work s holds, and returns the turn that runs first: the
// open turn, else the first queued one; nil when there is none.
func continueTurn(ctx context.Context, s *thread.Session) (*thread.Turn, error) {
	st, err := s.Status(ctx)
	if err != nil {
		return nil, err
	}
	id := st.OpenTurn
	if id == "" {
		q, err := s.Queue(ctx)
		if err != nil {
			return nil, err
		}
		if len(q) > 0 {
			id = q[0].Turn
		}
	}
	if err := wakeOnce(ctx, s); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, nil
	}
	return s.Turn(id), nil
}

// attach attaches to session id of st from the definition of agent
// under its own name, with opts, as Start does in a process that only
// attaches: a session st does not hold is an error wrapping
// thread.ErrNotFound. Its errors are Define's and Start's.
func attach(ctx context.Context, st *thread.Storage, id string, agent *core.Agent, opts ...any) (*thread.Session, error) {
	return attachAt(ctx, st, thread.SessionKey{ID: id}, agent, opts...)
}

// attachAt is attach of the session at key k.
func attachAt(ctx context.Context, st *thread.Storage, k thread.SessionKey, agent *core.Agent, opts ...any) (*thread.Session, error) {
	var dopts []thread.DefineOption
	var sopts []thread.StartOption
	for _, o := range opts {
		switch o := o.(type) {
		case thread.DefineOption:
			dopts = append(dopts, o)
		case thread.StartOption:
			sopts = append(sopts, o)
		}
	}
	d, err := thread.Define(agent.Name(), agent, dopts...)
	if err != nil {
		return nil, err
	}
	s := st.Session(k)
	if _, err := s.Info(ctx); errors.Is(err, thread.ErrNotFound) {
		return nil, err
	}
	if _, err := s.Start(ctx, d, sopts...); err != nil {
		return nil, err
	}
	manual(st, d)
	return s, nil
}

// manual makes d one of the definitions st's process wakes its manual
// sessions with. It claims no name: startNew and attach return their
// errors and have no test to fail, and startNewAuto claims the name as
// the Run's right after.
func manual(st *thread.Storage, d *thread.Definition) {
	v, _ := processes.LoadOrStore(st, &process{st: st, names: map[string]nameUse{}})
	p := v.(*process)
	p.mu.Lock()
	p.all = add(p.all, d)
	p.mu.Unlock()
	// The process wakes them by hand, as a Wake-only process does: it
	// builds its Worker now, so its writes have one. A Storage that
	// refuses it (closed) refuses the writes too.
	_, _ = thread.NewWorker(st, d)
}

// startNew starts a new session in st from the definition of agent
// under its own name, with opts, and returns Define's or Start's error.
func startNew(ctx context.Context, st *thread.Storage, agent *core.Agent, opts ...any) (*thread.Session, error) {
	var dopts []thread.DefineOption
	var sopts []thread.StartOption
	for _, o := range opts {
		switch o := o.(type) {
		case thread.DefineOption:
			dopts = append(dopts, o)
		case thread.StartOption:
			sopts = append(sopts, o)
		}
	}
	d, err := thread.Define(agent.Name(), agent, dopts...)
	if err != nil {
		return nil, err
	}
	s := st.Session(thread.SessionKey{ID: thread.NewSessionID()})
	if _, err := s.Start(ctx, d, sopts...); err != nil {
		return nil, err
	}
	manual(st, d)
	return s, nil
}

// startNewAuto is startNew of an auto session: st's process's Run
// serves its definition.
func startNewAuto(t testing.TB, ctx context.Context, st *thread.Storage, agent *core.Agent, opts ...any) (*thread.Session, error) {
	t.Helper()
	s, err := startNew(ctx, st, agent, opts...)
	if err == nil {
		serveAuto(t, st, agent, opts, false)
	}
	return s, err
}

// attachAuto is attach of an auto session: st's process's Run serves
// its definition.
func attachAuto(t testing.TB, ctx context.Context, st *thread.Storage, id string, agent *core.Agent, opts ...any) (*thread.Session, error) {
	t.Helper()
	s, err := attach(ctx, st, id, agent, opts...)
	if err == nil {
		serveAuto(t, st, agent, opts, true)
	}
	return s, err
}

// serveAuto makes the definition of agent under its name, with opts,
// one st's process's Run serves; reattach as define's.
func serveAuto(t testing.TB, st *thread.Storage, agent *core.Agent, opts []any, reattach bool) {
	t.Helper()
	dopts, _ := options(t, opts)
	processOf(t, st).define(t, mustDefine(t, agent, dopts...), true, reattach)
}

// headerOf reads s's stored header, failing the test on an error.
func headerOf(t testing.TB, s *thread.Session) journal.Header {
	t.Helper()
	h, err := journal.ReadHeader(context.Background(), thread.JournalOf(thread.StorageOf(s)), s.Key())
	if err != nil {
		t.Fatalf("ReadHeader: %v", err)
	}
	return h
}
