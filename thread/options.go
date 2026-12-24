package thread

import (
	"fmt"
	"reflect"
	"sync/atomic"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/prompt"
)

// config is the run configuration of a definition's sessions: what a
// Worker's wakes of them apply, folded from the DefineOptions that
// configure a run.
type config struct {
	// prompt makes the instructions of each run (Instructions); nil: they
	// are the agent's own.
	prompt *prompt.Prompt

	restarts int
	// delivered bounds the turns deliveries start in a row
	// (MaxDeliveredTurns); 0: the default.
	delivered int

	expiry time.Duration

	// compact is the Compaction option's configuration.
	compact CompactionConfig
	// subagents are the definition's subagents, offered to its sessions'
	// model (subagentTools).
	subagents []subagentBinding
	// maxSubagents bounds the running children a subagent call waits under
	// (MaxSubagents); 0: none.
	maxSubagents int
	// modelTimeout bounds each model call (ModelTimeout); 0: none.
	modelTimeout time.Duration
	// stuck is the observer whose records a provider had not taken when
	// its wake stopped waiting (wakeCore.flush), nil for none: until they
	// are through, later wakes queue behind it (wakeCore.observer).
	stuck *atomic.Pointer[engine.Observer]
}

// check refuses a WakeOption value out of its range, naming the option
// and the range: a negative WakeBudget. It matches ErrBadInput.
func (c wakeConfig) check() error {
	if c.budget < 0 {
		return fmt.Errorf("%w: WakeBudget(%v): out of range: 0 (the default: no bound) or above", ErrBadInput, c.budget)
	}
	return nil
}

// check refuses a Run's options out of their range (a negative
// Concurrency or ShutdownGrace, a WakeOption's). It matches
// ErrBadInput. (Worker.fitsBudget checks the budget against the
// definitions' ModelTimeout.)
func (c runConfig) check() error {
	switch {
	case c.concurrency < 1:
		return fmt.Errorf("%w: Concurrency(%d): out of range: 0 (the default, %d) or above", ErrBadInput, c.concurrency, defaultConcurrency)
	case c.grace < 0:
		return fmt.Errorf("%w: ShutdownGrace(%v): out of range: 0 (no grace) or above", ErrBadInput, c.grace)
	}
	return c.wake.check()
}

// DefaultLeaseTTL is a wake's lease when the Storage has no LeaseTTL: a
// writer that dies holding it leaves the session to the next wake this
// long after its last renew.
const DefaultLeaseTTL = 30 * time.Second

// DefaultMaxRestarts is a turn's restart bound when MaxRestarts is not
// given.
const DefaultMaxRestarts = engine.DefaultMaxRestarts

// MaxRestarts returns the DefineOption bounding the restarts of a
// turn's model step (0: the default, DefaultMaxRestarts). Define refuses
// a negative n. A model call that leaves no recorded
// answer — its wake crashed or was killed while the model ran, or the
// append after the model answered failed — is asked again by the next
// wake: a restart. A turn that has restarted n times in a row and would
// ask the model again ends instead, its Wait failing with
// ErrRestartLimit (outcome TurnFailed, end reason "restart_limit"). The
// count is read from the session's records, so it holds across
// processes; a recorded model answer resets it. The re-ask after a
// context overflow (the step compacts, reason ReasonOverflow, and is
// asked again) is not a restart. A process that dies counts a restart for
// every turn whose model call it was making, so does a
// shutdown whose ShutdownGrace ends first. Worker.Run asks the turns that
// two more would end one at a time.
func MaxRestarts(n int) DefineOption {
	return defineFunc(func(c *defineConfig) {
		if c.nonNegative("MaxRestarts", int64(n), fmt.Sprintf("the default, %d", DefaultMaxRestarts)) {
			c.run.restarts = n
		}
	})
}

// ModelTimeout returns the DefineOption bounding each model call of the
// definition's sessions by d, on the Storage's clock (0, the default: no
// bound; a WakeBudget needs one): past it the call is canceled, nothing
// it answered is recorded, and the turn ends with a model error. An
// automatic compaction, its hooks and summarizers together, is bounded by
// d too (less under a WakeBudget, which keeps d for the model call after
// it): past it the compaction fails and the step is asked. It is
// the definition's, so every Worker serving it bounds the call alike;
// it is not part of the agent's revision (agent_rev), as no other
// DefineOption is. Define refuses a negative d with ErrBadInput.
func ModelTimeout(d time.Duration) DefineOption {
	return defineFunc(func(c *defineConfig) {
		if d < 0 {
			c.refuse(nil, "ModelTimeout(%v): out of range: 0 (the default: no bound) or above", d)
			return
		}
		c.run.modelTimeout = d
	})
}

// DefaultMaxDeliveredTurns is the bound MaxDeliveredTurns sets when it
// is not given.
const DefaultMaxDeliveredTurns = engine.DefaultMaxDeliveredTurns

// MaxDeliveredTurns returns the DefineOption bounding the turns that
// NotifyWhenDone deliveries start one after another in a session of the
// definition (0: the default, DefaultMaxDeliveredTurns, 8). Define
// refuses a negative n. A delivery that finds the session at rest starts
// a turn, and the model may call the subagent again there, whose answer
// starts the next: each such turn is bounded on its own (MaxSteps, a
// usage limit, loop detection), the chain is bounded here. The count is
// the turns since the last one a person's or code's input started (a
// Send, a follow-up, a child's task), read from the session's records,
// so it holds across wakes, processes, compactions and forks; a turn a
// person's or code's input starts resets it, and a delivery that steers
// an open turn does not count. A delivery that would start turn n+1
// starts none: the answer is kept as its note with reason
// child_undelivered, the model is not told, and the answer stays
// readable through <subagent>_result and Session.Children. Like the other
// limits it is not part of the definition's agent_rev.
func MaxDeliveredTurns(n int) DefineOption {
	return defineFunc(func(c *defineConfig) {
		if c.nonNegative("MaxDeliveredTurns", int64(n), fmt.Sprintf("the default, %d", DefaultMaxDeliveredTurns)) {
			c.run.delivered = n
		}
	})
}

// A Clock is a Storage's clock (WithClock): the lease timer, the tool
// deadlines, an approval rule's bound and the Worker
// Runs' sweeps of Due on the
// Storage read it and wait on its timers. The engine only
// subtracts its readings, so every time rule stays on the store's clock.
type Clock interface {
	Now() time.Time
	// TimerAt returns a timer that fires once the clock reads at or
	// later.
	TimerAt(at time.Time) Timer
}

// Timer is a one-shot timer of a Clock.
type Timer interface {
	C() <-chan time.Time
	Stop() bool // reports whether the call stopped a pending timer
}

// threadPkg is the import path of this package: every option type of
// every option family is declared in it.
var threadPkg = reflect.TypeFor[config]().PkgPath()

// each calls apply on every option of opts in order, nil options
// skipped. The option families are sealed: an option whose type another
// package declares (a struct embedding an option interface, whose
// method has nothing to run) is ErrBadInput, naming its type, and opts
// is not applied further.
func each[O any](opts []O, apply func(O)) error {
	for _, o := range opts {
		v := any(o)
		if v == nil {
			continue
		}
		t := reflect.TypeOf(v)
		if t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.PkgPath() != threadPkg {
			return fmt.Errorf("%w: option %T is not one of thread's", ErrBadInput, v)
		}
		apply(o)
	}
	return nil
}
