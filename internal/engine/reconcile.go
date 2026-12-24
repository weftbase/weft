package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/journal"
)

// MaxAutoRetries bounds the engine's own re-runs of one call: a Safe
// call, a Keyed one, or one after a Reconcile "not
// found", counted together, from the call's
// intents in the journal, so a handler that takes the worker down every
// time it runs cannot loop across restarts; past it the call ends
// `unknown`.
const MaxAutoRetries = 3

// reconciled is a Reconcile answer, or the ask's timeout.
type reconciled struct {
	found   bool
	out     json.RawMessage
	err     error
	timeout bool
}

// reconcile is the recovery step before `unknown`: it
// asks the tool's Reconcile whether the maybe-started attempt of a.Step
// took effect, with the stored key and the attempt. Found, it appends an
// ordinary `ok` tool result for the attempt with the reconciled payload.
// Not found, it writes nothing and notes the answer in Exec.Missing with
// the attempt's landing moment: the plan runs the call again (a new
// attempt, same key) once the ask started past that moment, at most
// MaxAutoRetries times, else waits for it (nextWake). An
// error, a panic, an answer over MaxInlineBytes, or no answer within the
// tool's timeout (DefaultToolTimeout when it declares none) leave the
// call `unknown`, its payload saying why. The handler never runs here. The ask runs on the lease's
// context while the lease is kept in the background; once that context
// ends (the lease lost, the host gone) nothing is written, and the next
// wake asks again. An ask past its timeout is abandoned with its context
// canceled.
func (x *wake) reconcile(a Action) error {
	cur := x.st.Steps[a.Step].Current()
	if err := x.asIntended(a.Step); err != nil {
		return err
	}
	t, _ := x.w.tool(cur.Name)
	if err := x.lease.keep(); err != nil {
		return err
	}
	limit := t.Timeout
	if limit <= 0 {
		limit = DefaultToolTimeout
	}
	rctx, cancel := context.WithCancel(x.ctx)
	defer cancel()
	c := make(chan reconciled, 2) // buffered: an abandoned ask never blocks
	at := x.lease.clock.Now().Add(limit)
	timer := x.lease.clock.TimerAt(at)
	defer timer.Stop()
	go func() {
		select {
		case <-timer.C():
			c <- reconciled{timeout: true}
		case <-rctx.Done():
		}
	}()
	asked := x.lease.now
	call := ToolCall{Step: a.Step, Attempt: a.Attempt, Key: cur.Head.Key, Args: bytes.Clone(cur.Args)}
	ended := seam.Running(rctx)
	go func() {
		defer ended()
		r := reconciled{err: errGoexit} // unless it returns
		defer func() { c <- r }()
		r = ask(withBound(rctx, x.lease.clock, at), t.Reconcile, call, x.w.panicked)
	}()
	r, err := await(x.lease, c)
	if err != nil {
		return err
	}
	status, payload := journal.ToolUnknown, []byte(nil)
	past := r.err != nil && x.ctx.Err() == nil && !x.lease.clock.Now().Before(at) // its context told it the deadline
	switch {
	case r.timeout || past:
		payload = unknownPayload(fmt.Sprintf("reconcile: tool %q did not answer within %v", t.Name, limit))
	case r.err != nil && x.ctx.Err() != nil:
		return context.Cause(x.ctx)
	case r.err != nil:
		payload = unknownPayload("reconcile: " + r.err.Error())
	case !r.found:
		// No write: the plan decides (Exec.Missing).
		x.exec.Missing[a.Step] = Missing{Attempt: a.Attempt, Asked: asked, Landing: landing(cur, x.w.TTL)}
		return nil
	case journal.CapInlineBytes.Check(int64(len(r.out))) != nil:
		payload = unknownPayload(fmt.Sprintf("reconcile: tool %q answered %d bytes, over the %d-byte %s cap",
			t.Name, len(r.out), journal.MaxInlineBytes, journal.CapInlineBytes))
	default:
		status, payload = journal.ToolOK, r.out
	}
	return x.recordResult(Action{Kind: ActRecordResult, Step: a.Step, Attempt: a.Attempt, Status: status, Payload: payload})
}

// landing is the moment an attempt can no longer land (Reconcile):
// its intent's At plus its ttl_ms (the handler's fixed deadline,
// counted from the intent's send, which is no later than At, and
// covering the calls dispatched ahead of it: freezeDeadlines) plus the
// lease TTL, on the store clock. Past it the attempt's handler was
// canceled and its worker has lost its lease, so a "not found" asked
// after it is final.
func landing(cur Intent, leaseTTL time.Duration) time.Time {
	return cur.At.Add(time.Duration(cur.Head.TTLMs)*time.Millisecond + leaseTTL)
}

// ask calls fn, a panic contained as its error and reported to
// panicked (Worker.Panicked).
func ask(ctx context.Context, fn func(context.Context, ToolCall) (bool, json.RawMessage, error), call ToolCall, panicked func(string, any)) (r reconciled) {
	defer func() {
		if p := recover(); p != nil {
			panicked("Reconcile", p)
			r = reconciled{err: fmt.Errorf("reconcile panicked: %v", p)}
		}
	}()
	found, out, err := fn(ctx, call)
	return reconciled{found: found, out: out, err: err}
}
