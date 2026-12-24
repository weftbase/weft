package eval

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/thread"
)

const (
	defaultRepeats = 3
	maxReplays     = 2 // of one broken trial
)

// suiteRun plays the trials of one run and counts their tokens together.
type suiteRun struct {
	id    string
	suite string
	def   *thread.Definition
	setup func(*Trial) // may be nil
	rules Rules
	until time.Time // when the process is killed; zero for never

	mu      sync.Mutex
	tokens  int64  // of every trial so far, a running one's up to its last turn
	stopped string // why no trial starts any more, "" while they do
}

// check refuses rules that make no sense.
func (r Rules) check() error {
	switch {
	case r.Repeats < 0:
		return fmt.Errorf("it has %d Repeats", r.Repeats)
	case r.MinCases < 0:
		return fmt.Errorf("MinCases is %d", r.MinCases)
	case r.MaxTokens < 0:
		return fmt.Errorf("MaxTokens is %d", r.MaxTokens)
	case !(r.PassRate >= 0 && r.PassRate <= 1): // NaN too
		return fmt.Errorf("PassRate is %v, and it is a share from 0 to 1: 0.9 for 90%%", r.PassRate)
	}
	return nil
}

// newRun refuses rules that make no sense, and a run without a token cap:
// it calls a paid model.
func newRun(id, suite string, def *thread.Definition, setup func(*Trial), rules Rules) (*suiteRun, error) {
	if err := rules.check(); err != nil {
		return nil, err
	}
	if rules.MaxTokens == 0 {
		return nil, errors.New("MaxTokens is not set: a run calls the model, so it needs a limit")
	}
	if rules.Repeats == 0 {
		rules.Repeats = defaultRepeats
	}
	return &suiteRun{id: id, suite: suite, def: def, setup: setup, rules: rules}, nil
}

// play plays repeat (from 1) of c, a broken trial again when that may help.
// n is the trial's number in the run, from 1, and names its session. done
// gets each play once it ended, to read its session; then it is closed. It
// may be called for several trials at once.
//
// At the token cap no play starts, a replay included, and a trial does not
// go on to its next turn. So the run goes over the cap by the turns that are
// being played, no more.
func (r *suiteRun) play(ctx context.Context, c *testCase, repeat, n int, done func(*played)) TrialResult {
	res := TrialResult{Case: c.name, Must: c.must, Repeat: repeat, State: TrialNotPlayed, Reasons: []string{}}
	for replay := 0; replay <= maxReplays && r.goesOn(ctx); replay++ {
		id := "eval-" + strconv.Itoa(n)
		if replay > 0 {
			id += "r" + strconv.Itoa(replay)
		}
		p := begin(ctx, r.def, r.setup, c, evalhook.Marks{Run: r.id, Suite: r.suite, Case: c.name, Trial: strconv.Itoa(repeat), Replay: strconv.Itoa(replay)}, id)
		p.until = r.until
		had := int64(0)
		count := func() {
			used := tokensOf(p.usage)
			r.spend(used - had)
			had = used
		}
		for p.turn(ctx) {
			p.verify(ctx)
			count()
			if p.at()+1 < len(c.turns) && r.atCap() {
				_ = p.broke(false, "the token cap was reached after turn %d", p.at()+1)
			}
		}
		p.end(ctx)
		count()
		if done != nil {
			done(p)
		}
		p.close()
		res.State, res.Session, res.Replays = p.state, id, replay
		res.Reasons = append([]string{}, p.reasons...)
		res.Tokens += had
		if p.state != TrialBroken || !p.again {
			break
		}
	}
	return res
}

// goesOn reports whether another play may start.
func (r *suiteRun) goesOn(ctx context.Context) bool {
	if ctx.Err() != nil {
		r.stop("the run was stopped (" + context.Cause(ctx).Error() + ")")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stopped == ""
}

// stop lets no trial start any more; why is the first reason given.
func (r *suiteRun) stop(why string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped == "" {
		r.stopped = printable([]string{why})[0]
	}
}

func (r *suiteRun) spend(tokens int64) {
	r.mu.Lock()
	r.tokens += tokens
	r.mu.Unlock()
	if r.atCap() {
		r.stop("the token cap was reached")
	}
}

func (r *suiteRun) atCap() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tokens >= r.rules.MaxTokens
}

func tokensOf(u thread.Usage) int64 {
	return u.Turns.Total() + u.Summaries.Total() + u.Delegated.Total()
}
