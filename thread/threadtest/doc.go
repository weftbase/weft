// Package threadtest runs thread's Workers in a test: deterministic
// time, a Worker that stops with the test, and a wait for the Worker to
// have nothing left to do. Nothing in it sleeps or polls.
//
// Reach for it when the run does real I/O (an httptest tool server, MCP
// over HTTP, a network store). A test whose every dependency is in the
// process (a memory or SQLite store, a scripted model) is simpler in a
// testing/synctest bubble with no kit at all
// (docs/testing-your-agent.md). Never mix the two in one test: inside a
// bubble the kit cannot be used.
//
//   - Clock is a thread.Clock that moves only when the test calls
//     Advance. A Storage given it (thread.WithClock) reads every time
//     from it: the store's, the leases', approval expiries, the back-off
//     of a failed wake and the Worker's sweeps of due sessions.
//     WaitArmed waits until a running wake has armed a timer of its own.
//   - RunWorker runs a Worker until the test ends and stops it at the
//     test's cleanup.
//   - WaitIdle waits until a running Worker has nothing to do at the
//     clock's current time: every due session woken, every wake and its
//     post-wake work returned.
//   - WaitListening waits until a reader of a turn's events is attached,
//     so it gets the live events (deltas, tool progress) of the run that
//     follows.
//
// The model comes from wefttest (github.com/weftbase/weft/wefttest): a
// scripted, deterministic model with no network.
//
// A test of an approval that expires:
//
//	clock := threadtest.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
//	store := thread.Memory(thread.WithClock(clock))
//	t.Cleanup(func() { _ = store.Close() }) // runs after the Run ended
//	def, _ := thread.Define("deployer", agent, thread.ApprovalExpiry(24*time.Hour))
//	w, _ := thread.NewWorker(store, def)
//	threadtest.RunWorker(t, w)
//	s := store.Session(thread.SessionKey{ID: "t1"})
//	_, _ = s.Start(ctx, def)
//	turn, _ := s.Send(ctx, weft.User("deploy to prod"))
//	res, _ := turn.Wait(ctx)      // res.State == thread.TurnAwaitingApproval
//	clock.Advance(25 * time.Hour) // the approval's expiry passes
//	threadtest.WaitIdle(t, w)     // the Worker expired it and the turn went on
//	st, _ := turn.State(ctx)      // thread.TurnAnswered
//
// Never wait for a Worker by sleeping or by a wall-clock timer: a wait
// long enough on a quiet machine is too short on a loaded one, and every
// such wait makes the suite slower. Move the Clock instead, and wait
// with WaitArmed, WaitIdle or turn.Wait. The kit's one use of the wall
// clock is the bound after which WaitIdle and RunWorker's cleanup fail
// a test that would otherwise hang; it never makes a test pass.
package threadtest
