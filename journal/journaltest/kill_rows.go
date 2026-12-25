package journaltest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// zombieWriter, row ZombieWriter: worker A is paused at each boundary
// of scenario A; the clock moves past its lease; worker B, on a second
// store handle (run.second), claims and runs the session to its end;
// then A resumes. A writes no record and its renew/release write nothing;
// every answer A's handlers give that A could not record reaches the
// journal through Offer; I1–I9 hold, with A's calls after a commit
// counted as observations (fencing stops writes, not calls). Since item 6
// A renews before each dispatch and model call, so only a pause at
// renew.after (between the check and the call) still yields observations:
// 5 in 41 runs (13 in 31 before); sometimes a 6th, a handler goroutine
// started before the pause whose start check runs after B's commit.
//
// On B-approve, A is the worker of whichever wake passes the boundary: the
// wakes before it run to their end (the outside world answers between
// them, as in drive).
func zombieWriter(t *testing.T, b backend) {
	for _, p := range []path{pathA, pathBApprove} {
		t.Run(p.name, func(t *testing.T) {
			t.Parallel()
			zombieRow(t, b, p)
		})
	}
}

func zombieRow(t *testing.T, b backend, p path) {
	ids, want := clean(t, b, p)
	var mu sync.Mutex
	var zcalls []string
	// The subtests are parallel: they run after this function returns, and
	// the cleanup after all of them.
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		t.Logf("%s zombie row %s: %d runs; calls by A after a commit (observations, not violations): %d\n  %s",
			b.name, p.name, len(ids), len(zcalls), strings.Join(zcalls, "\n  "))
	})
	for i, target := range ids {
		t.Run(fmt.Sprintf("%02d_%s", i+1, target), func(t *testing.T) {
			t.Parallel()
			r := newRun(t, b, p)
			paused, resume := make(chan struct{}), make(chan struct{})
			hit := false
			r.on = func(w string, id ident) bool {
				if id == target && !hit {
					hit = true
					close(paused)
					<-resume
				}
				return false
			}
			var zname string
			var errA chan error
			for zname == "" {
				if !r.due() {
					if st := r.fold(); !parked(st) || !r.answer(st) {
						t.Fatalf("boundary %s never reached\n%s", target, r.trace())
					}
					continue
				}
				a := r.worker(r.store, true)
				errA = make(chan error, 1)
				go func() { errA <- a.Wake(ctx, r.k) }()
				select {
				case <-paused:
					zname = a.Holder
				case err := <-errA:
					if err != nil {
						t.Fatalf("wake before boundary %s: %v", target, err)
					}
				}
			}
			r.clk.Add(ttl + time.Second)
			r.mu.Lock()
			r.zombies[zname] = true
			r.mu.Unlock()
			r.drive(r.second())
			before := r.stat()
			close(resume)
			err := <-errA
			after := r.stat()
			switch {
			case err == nil:
				// A released before the pause, or claimed only after B ended.
				if target.Kind != engine.BClaimBefore && target.Kind != engine.BReleaseAfter {
					t.Errorf("A returned nil after resuming at %s", target)
				}
			case errors.Is(err, journal.ErrFenced), errors.Is(err, journal.ErrConflict):
				if before.Epoch != after.Epoch || before.Holder != after.Holder || !before.LeaseUntil.Equal(after.LeaseUntil) {
					t.Errorf("fenced A changed the lease: %+v -> %+v", before, after)
				}
			default:
				t.Errorf("A: %v", err)
			}
			if after.HeadSeq != before.HeadSeq || after.HeadHash != before.HeadHash {
				t.Errorf("A wrote records: head %d -> %d", before.HeadSeq, after.HeadSeq)
			}
			r.drive(r.store) // consume A's late answers
			// Every handler A ran has a result record for its attempt.
			s := r.fold()
			for _, c := range r.calls {
				if c.worker != zname {
					continue
				}
				found := false
				for _, res := range s.Steps[c.step].Results {
					found = found || res.Attempt == c.attempt
				}
				if !found {
					t.Errorf("A's answer for %s attempt %d never reached the journal", c.name, c.attempt)
				}
			}
			r.expect("zombie paused at "+target.String(), &want)
			mu.Lock()
			for _, z := range r.zcalls {
				zcalls = append(zcalls, target.String()+": "+z)
			}
			mu.Unlock()
		})
	}
}

// duplicateWake, row DuplicateWake: at each boundary of worker A (scenario A), worker B is
// woken for the same session on a second handle. While A's lease is live
// B exits with no error and no write; otherwise (before A claims, after it
// released) B is an ordinary wake. I1–I9 after each run.
func duplicateWake(t *testing.T, b backend) {
	ids, want := clean(t, b, pathA)
	for i, target := range ids {
		t.Run(fmt.Sprintf("%02d_%s", i+1, target), func(t *testing.T) {
			t.Parallel()
			r := newRun(t, b, pathA)
			h2 := r.second()
			live, hit := false, false
			r.on = func(w string, id ident) bool {
				if w != "w1" {
					return false
				}
				switch id.Kind {
				case engine.BClaimAfter:
					live = true
				case engine.BReleaseAfter:
					live = false
				}
				if id != target || hit {
					return false
				}
				hit = true
				st0, in0 := r.stat(), len(r.inbox())
				switch err := r.worker(h2, false).Wake(ctx, r.k); {
				case live && !errors.Is(err, engine.ErrClaimLost):
					r.violate("duplicate wake at %s under A's lease: B returned %v, want ErrClaimLost", id, err)
				case !live && err != nil && !errors.Is(err, engine.ErrClaimLost):
					r.violate("duplicate wake at %s: B returned %v", id, err)
				}
				if st1, in1 := r.stat(), len(r.inbox()); live && (st0 != st1 || in0 != in1) {
					r.violate("duplicate wake at %s: B wrote while A's lease was live: %+v -> %+v", id, st0, st1)
				}
				return false
			}
			r.drive(r.ws)
			if !hit {
				t.Fatalf("boundary %s never reached", target)
			}
			r.expect("duplicate wake at "+target.String(), &want)
		})
	}
}

// lostWakeup, row LostWakeup: a message is offered at each boundary around the
// writer's inbox reads and its release (inbox.read, release.before,
// release.after), on scenarios A, B-approve and FaaS-A. Either the release fails
// and the writer goes on, or a wake is pending; the message becomes a
// second turn that ends (I7).
func lostWakeup(t *testing.T, b backend) {
	for _, p := range []path{pathA, pathBApprove, pathFaaSA} {
		ids, _ := clean(t, b, p)
		for i, target := range ids {
			if target.Kind != engine.BInboxRead && target.Kind != engine.BReleaseBefore && target.Kind != engine.BReleaseAfter {
				continue
			}
			t.Run(fmt.Sprintf("%s/%02d_%s", p.name, i+1, target), func(t *testing.T) {
				t.Parallel()
				r := newRun(t, b, p)
				offered := false
				r.on = func(_ string, id ident) bool {
					if id == target && !offered {
						offered = true
						if _, _, err := (engine.Inbox{Store: r.store}).Send(ctx, r.k, user, "msg2", core.User("and order 8")); err != nil {
							r.violate("offer: %v", err)
						}
					}
					return false
				}
				r.drive(r.ws)
				if !offered {
					t.Fatalf("boundary %s never reached", target)
				}
				r.expect("offer at "+target.String(), nil)
				if s := r.fold(); len(s.Turns) != 2 || !s.Turn().Ended {
					t.Errorf("the second message did not become an ended turn: %d turns", len(s.Turns))
				}
			})
		}
	}
}

// duplicateOffer, row DuplicateOffer: the message and the decision of B-approve are
// offered three times before they are consumed and again at every
// boundary and after the end: one row each, one turn, one decision record,
// email once. The same key with another body is a conflict. The variant
// with kills runs the same at every boundary of the clean run.
func duplicateOffer(t *testing.T, b backend) {
	ids, want := clean(t, b, pathBApprove)
	dup := func(r *run) {
		r.t.Helper()
		_, row, err := engine.Inbox{Store: r.store}.Send(ctx, r.k, user, "msg1", core.User("refund order 7"))
		if err != nil || !r.sameRow("msg1", row) {
			r.violate("re-offer msg1: row %d, %v", row.Seq, err)
		}
		if r.wait != nil {
			row, err := engine.Inbox{Store: r.store}.Decide(ctx, r.k, user, "d1", engine.DecisionFor(r.wait, engine.OutcomeApprove), sk)
			if err != nil || !r.sameRow("d1", row) {
				r.violate("re-offer d1: row %d, %v", row.Seq, err)
			}
		}
	}
	finish := func(t *testing.T, r *run) {
		t.Helper()
		dup(r)
		if _, _, err := (engine.Inbox{Store: r.store}).Send(ctx, r.k, user, "msg1", core.User("another body")); !errors.Is(err, journal.ErrConflict) {
			t.Errorf("msg1 with another body: %v, want ErrConflict", err)
		}
		if _, err := (engine.Inbox{Store: r.store}).Decide(ctx, r.k, user, "d1", engine.DecisionFor(r.wait, engine.OutcomeDeny), sk); !errors.Is(err, journal.ErrConflict) {
			t.Errorf("d1 with another body: %v, want ErrConflict", err)
		}
		if in := r.inbox(); len(in) != 0 {
			t.Errorf("re-offers after the end left rows: %+v", in)
		}
		s := r.fold()
		n := 0
		rs, _ := r.store.Read(ctx, r.k, 0, 0)
		for _, rec := range rs {
			if rec.Kind == journal.KindDecision {
				n++
			}
		}
		if len(s.Turns) != 1 || n != 1 {
			t.Errorf("turns %d, decision records %d; want 1 and 1", len(s.Turns), n)
		}
		r.expect("duplicate offers", &want)
	}
	t.Run("plain", func(t *testing.T) {
		r := newRun(t, b, pathBApprove)
		dup(r)
		dup(r)
		r.on = func(string, ident) bool { dup(r); return false }
		r.drive(r.ws)
		finish(t, r)
	})
	for i, target := range ids {
		t.Run(fmt.Sprintf("kill/%02d_%s", i+1, target), func(t *testing.T) {
			t.Parallel()
			r := newRun(t, b, pathBApprove)
			dup(r)
			killed := false
			r.on = func(_ string, id ident) bool {
				dup(r)
				if !killed && id == target {
					killed = true
					return true
				}
				return false
			}
			r.drive(r.ws)
			if !killed {
				t.Fatalf("boundary %s never reached", target)
			}
			finish(t, r)
		})
	}
}

// failStore injects one store I/O error (C-9): the at-th
// Append fails before it reaches the store, or after it committed with
// the reply lost. Either way the writer sees errInjected and cannot tell
// which happened, so the outcome is unknown. After the failure it checks
// that no write (Append, Renew, Release) comes before a new Claim: the
// writer stops, and only a writer that claimed again, and so re-read the
// journal, goes on. at 0 injects nothing and only counts appends.
type failStore struct {
	journal.Store
	r         *run
	at        int
	committed bool

	mu      sync.Mutex
	n       int  // appends seen
	fired   bool // the failure was injected
	claimed bool // a Claim succeeded after the failure
}

// Claim marks a successful claim after the failure.
func (f *failStore) Claim(c context.Context, k journal.SessionKey, holder string, ttl time.Duration, rr journal.ReaderRange) (journal.Lease, error) {
	l, err := f.Store.Claim(c, k, holder, ttl, rr)
	if err == nil {
		f.mu.Lock()
		f.claimed = f.fired
		f.mu.Unlock()
	}
	return l, err
}

// Append injects the failure at the at-th call.
func (f *failStore) Append(c context.Context, k journal.SessionKey, ac journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	f.mu.Lock()
	f.n++
	hit := f.n == f.at
	f.wrote("append")
	f.fired = f.fired || hit
	f.mu.Unlock()
	if hit && !f.committed {
		return nil, time.Time{}, errInjected
	}
	seqs, at, err := f.Store.Append(c, k, ac, b)
	if hit && err == nil {
		return nil, time.Time{}, errInjected
	}
	return seqs, at, err
}

// Renew checks the writer did not go on after the failure.
func (f *failStore) Renew(c context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	f.mu.Lock()
	f.wrote("renew")
	f.mu.Unlock()
	return f.Store.Renew(c, k, token, ttl)
}

// Release checks the writer did not go on after the failure.
func (f *failStore) Release(c context.Context, k journal.SessionKey, token string, wake time.Time) error {
	f.mu.Lock()
	f.wrote("release")
	f.mu.Unlock()
	return f.Store.Release(c, k, token, wake)
}

// wrote records a violation for a fenced write after the failure and
// before a new claim. f.mu is held.
func (f *failStore) wrote(op string) {
	if f.fired && !f.claimed {
		f.r.violate("C-9: %s after append %d failed with an unknown outcome, before a new claim re-read the journal", op, f.at)
	}
}

// failedAppend, row FailedAppend (C-9): on scenarios A and B-approve,
// each Append in turn fails once, before commit and after commit with the
// reply lost. The writer treats the outcome as unknown: it stops without
// another write and hands off what it holds; a new worker claims, re-reads
// and continues; I1–I9.
func failedAppend(t *testing.T, b backend) {
	for _, p := range []path{pathA, pathBApprove} {
		cr := newRun(t, b, p)
		counter := &failStore{Store: cr.store, r: cr}
		cr.ws = counter
		_, want := cleanRun(t, cr)
		appends := counter.n
		t.Logf("%s path %s: %d appends", b.name, p.name, appends)
		for at := 1; at <= appends; at++ {
			for _, committed := range []bool{false, true} {
				name := fmt.Sprintf("%s/append%02d_before", p.name, at)
				if committed {
					name = fmt.Sprintf("%s/append%02d_after", p.name, at)
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					r := newRun(t, b, p)
					f := &failStore{Store: r.store, r: r, at: at, committed: committed}
					r.ws = f
					r.drive(r.ws)
					if !f.fired {
						t.Fatalf("append %d never happened", at)
					}
					r.expect(name, &want)
				})
			}
		}
	}
}

// fenceValue, row FenceValue (T-pause-dispatch): worker A pauses at tool.before[charge]
// past its lease; B, on a second handle, recovers charge as attempt 2 and
// ends the turn; then A resumes. The keyed receiver checks the fence value
// (the call's Attempt).
//   - A's own clock stood still through the pause (a suspended machine):
//     A's lease timer says the lease is live, so A calls charge with
//     attempt 1; the receiver rejects it (no effect) and its answer
//     reaches the journal as a late, unapplied result. A also calls
//     email, which B settled `unknown` without running it: email takes
//     effect once, late (fencing stops writes, not calls).
//   - A's own clock saw the pause: its lease timer ran out, so A starts
//     no handler at all.
func fenceValue(t *testing.T, b backend) {
	_, want := clean(t, b, pathA)
	for _, sees := range []bool{false, true} {
		t.Run(fmt.Sprintf("clock sees pause %v", sees), func(t *testing.T) {
			target := ident{engine.BToolBefore, enginetest.ToolCharge, 1}
			r := newRun(t, b, pathA)
			r.world.CheckAttempts()
			paused, resume := make(chan struct{}), make(chan struct{})
			hit := false
			r.on = func(w string, id ident) bool {
				if w == "w1" && id == target && !hit {
					hit = true
					close(paused)
					<-resume
				}
				return false
			}
			a := r.worker(r.store, true) // w1
			aclk := enginetest.NewManualClock(t0)
			a.Clock = aclk
			errA := make(chan error, 1)
			go func() { errA <- a.Wake(ctx, r.k) }()
			select {
			case <-paused:
			case err := <-errA:
				t.Fatalf("A ended (%v) before %s", err, target)
			}
			pause := ttl + time.Second
			r.clk.Add(pause)
			if sees {
				aclk.Add(pause)
			}
			r.mu.Lock()
			r.zombies["w1"] = true
			r.mu.Unlock()
			r.drive(r.second())
			close(resume)
			// A's first append after the pause is refused: by the token
			// (ErrFenced), or, when A's email handler answers before
			// charge's, by the id check that comes first (Append's
			// order of checks): B already stored email's attempt-1 result,
			// `unknown`, under the same deterministic id, so A's
			// result is "stored with other content" (ErrConflict).
			// Both say another writer has the session (the
			// handlers' finishing order once made this flake).
			if err := <-errA; !errors.Is(err, journal.ErrFenced) && (sees || !errors.Is(err, journal.ErrConflict)) {
				t.Fatalf("A: want ErrFenced (or ErrConflict over B's result), got %v", err)
			}
			r.drive(r.store) // consume A's late answers
			s := r.fold()
			charge := stepByName(t, s, enginetest.ToolCharge)
			email := stepByName(t, s, enginetest.ToolEmail)
			led := r.world.Snapshot()
			var aCalls []string
			for _, c := range r.calls {
				if c.worker == "w1" {
					aCalls = append(aCalls, fmt.Sprintf("%s#%d", c.name, c.attempt))
				}
			}
			if len(charge.Intents) != 2 || len(led.KeyedCalls[charge.Step]) != 1 {
				t.Fatalf("charge: %d intents, receiver applied %d calls", len(charge.Intents), len(led.KeyedCalls[charge.Step]))
			}
			if led.Never[email.Step] > 1 {
				t.Errorf("email ran %d times", led.Never[email.Step])
			}
			if !sees {
				if led.Rejected[charge.Step] != 1 {
					t.Errorf("receiver rejected %d stale calls, want 1 (A's calls %v)", led.Rejected[charge.Step], aCalls)
				}
				late := false
				for _, res := range charge.Results {
					late = late || (res.Attempt == 1 && res.Late)
				}
				if !late {
					t.Errorf("A's rejected attempt-1 answer is not in the journal as a late result: %+v", charge.Results)
				}
			} else if led.Rejected[charge.Step] != 0 || strings.Contains(strings.Join(aCalls, " "), enginetest.ToolCharge) ||
				strings.Contains(strings.Join(aCalls, " "), enginetest.ToolEmail) {
				t.Errorf("A started a handler after its lease timer ran out: calls %v, rejected %d", aCalls, led.Rejected[charge.Step])
			}
			r.expect(fmt.Sprintf("fence value, A's clock sees the pause: %v", sees), &want)
		})
	}
}

func stepByName(t *testing.T, s engine.State, name string) *engine.ToolStep {
	t.Helper()
	for _, ts := range s.Steps {
		if ts.Current().Name == name {
			return ts
		}
	}
	t.Fatalf("no step for %s", name)
	return nil
}
