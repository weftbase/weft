// New tests drive a Worker through thread/threadtest (RunWorker,
// WaitIdle, Clock); the Worker hooks here (RunWorker, RunWorkerSweeping,
// WorkerQuiet, SweepWorker, WorkerKeys) serve the sweep-schedule tests
// only.

package thread

import (
	"context"
	"errors"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// SetTestHookAfterWrite sets s's hook run by Send between its Storage
// check and its inbox offer.
func SetTestHookAfterWrite(s *Session, f func()) { s.testHookAfterWrite = f }

// StorageOf returns the Storage s is a reference into.
func StorageOf(s *Session) *Storage { return s.st }

// AgentOf returns the agent d runs.
func AgentOf(d *Definition) *core.Agent { return d.agent }

// TreeNames returns every name and alias the definitions of d's tree
// answer to.
func TreeNames(d *Definition) []string {
	var out []string
	for _, def := range d.tree() {
		out = append(out, def.names()...)
	}
	return out
}

// SetTestHookWaiting sets s's hook run by Turn.Wait, Turn.Events (on a
// handle of s) and Watch each time they have read all there is, before
// they wait. It may be set and reset while readers of s run (nil
// removes it).
func SetTestHookWaiting(s *Session, f func()) {
	if f == nil {
		s.testHookWaiting.Store(nil)
		return
	}
	s.testHookWaiting.Store(&f)
}

// RunWorker starts w.Run(ctx, opts...) on a goroutine with its sweep of
// Due pushed 1000 hours away on the Storage's clock (tests sweep with
// SweepWorker), and returns once the Run listens for offers and has
// swept once, with the function that returns Run's error once Run
// returned. A Run that fails at once returns that function at once.
func RunWorker(ctx context.Context, w *Worker, opts ...WorkerOption) (wait func() error) {
	w.sweepMin, w.sweepMax = 1000*time.Hour, 1000*time.Hour
	return RunWorkerSweeping(ctx, w, opts...)
}

// RunWorkerSweeping is RunWorker with w's own sweep intervals.
func RunWorkerSweeping(ctx context.Context, w *Worker, opts ...WorkerOption) (wait func() error) {
	ready := make(chan struct{})
	opts = append(opts, workerFunc(func(c *runConfig) { c.ready = func() { close(ready) } }))
	errc := make(chan error, 1)
	go func() { errc <- w.Run(ctx, opts...) }()
	select {
	case <-ready:
		return func() error { return <-errc }
	case err := <-errc:
		return func() error { return err }
	}
}

// WorkerQuiet blocks until w's running Run has nothing queued, running
// or being swept, or ctx ends, without a sweep of its own: for the tests
// of the sweeps' schedule, which sweep by hand (SweepWorker).
func WorkerQuiet(ctx context.Context, w *Worker) error {
	w.mu.Lock()
	r := w.run
	w.mu.Unlock()
	if r == nil {
		return errors.New("the worker is not running")
	}
	return r.waitIdle(ctx)
}

// WorkerIdle is the test kit's WaitIdle of w without a testing.TB: it
// waits until w's running Run has nothing to do at its clock's time.
func WorkerIdle(ctx context.Context, w *Worker) error { return w.idle(ctx) }

// SetTestHookOwed sets w's hook run when WorkerIdle (the kit's WaitIdle)
// waits for w's Run to take the sweep its clock reached. Set it before
// the Run starts.
func SetTestHookOwed(w *Worker, f func()) { w.testHookOwed = f }

// SweepWorker runs one sweep of Due by w's running Run now: the due
// sessions are queued before it returns (WorkerQuiet waits for them).
func SweepWorker(ctx context.Context, w *Worker) error {
	w.mu.Lock()
	r := w.run
	w.mu.Unlock()
	if r == nil {
		return errors.New("the worker is not running")
	}
	return r.sweep(ctx)
}

// WorkerKeys returns the number of keys w's running Run holds out of
// its sweeps (quiet) and the number it has queued or running (state); 0
// and 0 when w does not run.
func WorkerKeys(w *Worker) (quiet, state int) {
	w.mu.Lock()
	r := w.run
	w.mu.Unlock()
	if r == nil {
		return 0, 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.quiet), len(r.state)
}

// HubReaders returns the number of Turn.Events readers listening in
// st's event hub.
func HubReaders(st *Storage) int { return st.hub.readers() }

// WorkerServes reports whether w would run the session hdr heads: a
// definition of w answers to the name it records (a pool child's
// included), and nothing refuses it.
func WorkerServes(w *Worker, hdr journal.Header) bool {
	_, _, err := w.serving(hdr)
	return err == nil
}

// ShutdownCause is the cancellation cause a Worker's Run gives a wake
// cut off at the end of its ShutdownGrace.
var ShutdownCause = errShutdown

// WakePanicked is wrapped by the error of a wake that panicked.
var WakePanicked = errWakePanicked
