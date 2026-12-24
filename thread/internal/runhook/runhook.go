// Package runhook holds the hook table through which package thread
// hands its test kit, thread/threadtest, what the kit needs of a Worker
// and that thread does not export: a Run with no shutdown grace that
// reports when it is ready, the wait for idle, and a description of what
// a Run is busy with. threadtest imports thread, so thread cannot name
// the kit; thread fills Hooks when it initialises and threadtest reads
// it. A hook's signature names thread's types, which this package cannot
// import, so each field holds a func value whose exact type threadtest
// asserts when it initialises: a hook thread registered with another
// type stops every test binary that imports threadtest at start-up.
package runhook

// Table lists the hooks thread registers. Every field is set by
// thread's initialisation.
type Table struct {
	// Run is func(w *thread.Worker, ctx context.Context, ready func(),
	// opts ...thread.WorkerOption) error: w.Run under ctx with opts and
	// then no shutdown grace, calling ready once the Run listens for
	// offers and has swept once.
	Run any
	// Idle is func(w *thread.Worker, ctx context.Context) error: waits
	// until w's running Run has nothing to do at the Storage clock's
	// current time; when ctx ends first, its error names what the Run is
	// still busy with.
	Idle any
	// Busy is func(w *thread.Worker) string: what w's running Run is
	// busy with now ("" when idle or not running).
	Busy any
	// Clock is func(w *thread.Worker) thread.Clock: the clock of w's
	// Storage, whose pending timers a failed wait lists.
	Clock any
	// Listening is func(t *thread.Turn, ctx context.Context) error:
	// returns once a reader of t's live events (Turn.Events) is attached
	// on the Storage t was reached through, or with ctx's error.
	Listening any
}

// Hooks is the table thread fills when it initialises.
var Hooks Table
