package thread

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// endWait is how long Erase and Delete wait for the work of the session
// they ended.
const endWait = 10 * time.Second

// ErrStillRunning is an Erase or a Delete whose session is erased or
// deleted while a model call, a tool, a hook or a telemetry provider of it
// still runs in this process: it was canceled and did not stop within 10
// seconds, or before ctx ended. What it still has may reach your telemetry
// and event taps until it stops. Call Erase or Delete again: it waits
// again, and returns nil once nothing runs.
var ErrStillRunning = errors.New("thread: canceled work of the session has not stopped")

// running is the work with sessions' content that runs through a Storage:
// the wakes of its Workers, the plans of a compaction and a Branch's
// summary, each until the last of what it started has ended. Erase and
// Delete end it.
type running struct {
	mu   sync.Mutex
	runs map[*run]struct{}
}

// run is one piece of work on session key, a child of parent ("": none).
// It lives from start until nothing of it is left: the work itself, the
// goroutines it left behind (seam.WithRunning) and its session records that
// no provider has taken yet (engine.Observer). Then it leaves the registry
// for good, and what starts under its context later counts nowhere.
type run struct {
	of     *running
	key    SessionKey
	parent string
	cancel context.CancelCauseFunc
	outer  *run             // the one it was started inside of; nil: none
	obs    *engine.Observer // nil: none
	n      int              // what is left of it, under of.mu; 0: it has ended, and stays 0
	ended  chan struct{}    // closed as n reaches 0
}

type runKey struct{}

// start registers work on the session hdr heads, whose records obs emits
// (nil: none). The work runs under the context returned, and calls done when
// it returned.
func (r *running) start(ctx context.Context, hdr journal.Header, obs *engine.Observer) (_ context.Context, done func()) {
	outer, _ := ctx.Value(runKey{}).(*run)
	ctx, cancel := context.WithCancelCause(ctx)
	w := &run{of: r, key: SessionKey{Namespace: hdr.Namespace, ID: hdr.ID}, parent: hdr.ParentSession(), cancel: cancel, outer: outer, obs: obs, n: 1, ended: make(chan struct{})}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.runs == nil {
		r.runs = map[*run]struct{}{}
	}
	r.runs[w] = struct{}{}
	return seam.WithRunning(context.WithValue(ctx, runKey{}, w), w.more), sync.OnceFunc(w.less)
}

// more counts one more thing of w until done is called; none once w has
// ended.
func (w *run) more() (done func()) {
	w.of.mu.Lock()
	defer w.of.mu.Unlock()
	if w.n == 0 {
		return func() {}
	}
	w.n++
	return sync.OnceFunc(w.less)
}

func (w *run) less() {
	w.of.mu.Lock()
	defer w.of.mu.Unlock()
	if w.n--; w.n == 0 {
		delete(w.of.runs, w)
		w.cancel(nil)
		close(w.ended)
	}
}

// ending is work that Erase or Delete ends.
type ending struct {
	cause error
	runs  []*run
	// own is the work the call itself runs in (a tool that erases its own
	// session): it cannot be waited for.
	own []*run
}

// end ends, with cause, the work on session k and on its child sessions: it
// is canceled, and what its providers have not taken yet is dropped. The
// call's own work goes on until ending.self.
func (r *running) end(ctx context.Context, k SessionKey, cause error) *ending {
	own := map[*run]bool{}
	for w, _ := ctx.Value(runKey{}).(*run); w != nil; w = w.outer {
		own[w] = true
	}
	e := &ending{cause: cause}
	r.mu.Lock()
	for w := range r.runs {
		switch {
		case w.key != k && (w.key.Namespace != k.Namespace || w.parent != k.ID):
		case own[w]:
			e.own = append(e.own, w)
		default:
			e.runs = append(e.runs, w)
		}
	}
	r.mu.Unlock()
	for _, w := range e.runs {
		w.cancel(cause)
		w.obs.Drop(w.key)
	}
	return e
}

// self ends the work the call runs in; the call does nothing after it.
func (e *ending) self() {
	for _, w := range e.own {
		w.cancel(e.cause)
		w.obs.Drop(w.key)
	}
}

// wait returns once the work has ended: nil, or ErrStillRunning after
// endWait or when ctx ends first.
func (e *ending) wait(ctx context.Context) error {
	limit, stop := context.WithTimeout(ctx, endWait) // not on the Storage's clock: what ends is a goroutine
	defer stop()
	for _, w := range e.runs {
		select {
		case <-w.ended:
			continue // also when ctx has ended
		default:
		}
		select {
		case <-w.ended:
		case <-limit.Done():
			if ctx.Err() != nil {
				return fmt.Errorf("%w: %w", ErrStillRunning, ctx.Err())
			}
			return fmt.Errorf("%w within %v", ErrStillRunning, endWait)
		}
	}
	return nil
}

// errErasedRun and errDeletedRun are the causes work ends with when its session
// is erased or deleted: a wake acknowledges both (acked).
var (
	errErasedRun  = fmt.Errorf("the session was erased while it ran: %w", journal.ErrErased)
	errDeletedRun = fmt.Errorf("the session was deleted while it ran: %w", journal.ErrNotFound)
)

// runOn is start for a verb that reads session k and asks a model beside
// any wake.
func (st *Storage) runOn(ctx context.Context, k SessionKey) (context.Context, func(), error) {
	h, err := journal.ReadHeader(ctx, st.views, k)
	if err != nil {
		return nil, nil, err
	}
	ctx, done := st.running.start(ctx, h, nil)
	return ctx, done, nil
}

// endedOr is err, or, once Erase or Delete ended the work ctx is the
// context of, what it ended with.
func endedOr(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); err != nil && (errors.Is(cause, errErasedRun) || errors.Is(cause, errDeletedRun)) {
		return cause
	}
	return err
}
