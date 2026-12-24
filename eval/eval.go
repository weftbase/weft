package eval

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/thread"
)

// A Suite is a folder of cases, the agent they are for, and the limits a
// run is held to.
type Suite struct {
	Name       string             // as in the folder's name; the result file has it
	Cases      fs.FS              // the case files: os.DirFS("evals/refund"), or an embedded folder
	Definition *thread.Definition // the agent as the app defines it, with its real tools

	// Setup registers the Go fakes and checks of one trial. It may be nil.
	// It is called for every trial, of which two are played at a time, so
	// what fakes and checks share, a counter say, is declared in it. It is
	// also called once to learn their names, so it only registers.
	Setup func(*Trial)

	Repeats  int     // trials of each case; 0 is 3
	MinCases int     // a smaller suite is incomplete; 0 is no minimum
	PassRate float64 // the share of all trials that must pass, 0.9 for 90%; 0 is no limit

	// MaxTokens is required to play: no trial starts, and none goes on to
	// its next turn, once the run used so many. Turns being played then are
	// finished, so an agent needs a limit of its own too (weft.UsageLimit).
	// A model that reports no tokens is not limited: the result says so.
	MaxTokens int64
}

// Test checks the case files of s and fails t with all that is wrong. With
// WEFT_EVAL=live it then plays them, and returns the result; else nil.
//
// Each case is a subtest, which only logs: a case that fails now and then
// may be within the limits. t itself fails when the verdict is "fail" or
// "incomplete", with the report as its message; -v shows the report always.
// A -run that picks some of the cases plays those and is "incomplete".
// Luck plays a part when an agent is right about as often as PassRate asks:
// more cases help, not another run.
// Under -short nothing is played, and t is skipped.
//
// The run stops shortly before the time limit of go test (-timeout, 10
// minutes unless set): the trials left are "not_played".
func Test(t *testing.T, s Suite) *Result {
	t.Helper()
	live, err := isLive()
	if err != nil {
		t.Fatalf("eval: suite %s: %v", quote(s.Name), err)
	}
	ctx := t.Context()
	until, limited := t.Deadline()
	if limited {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadlineCause(ctx, until.Add(-min(endMargin, time.Until(until)/10)), errTimeout)
		defer cancel()
	}
	if !live || testing.Short() {
		cases, err := s.read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if live {
			t.Skipf("eval: suite %s: not played under -short", s.Name)
		}
		t.Logf("eval: suite %s: %s fine, none was played (WEFT_EVAL=live plays them)", s.Name, counted(len(cases.cases), "case file"))
		return nil
	}
	r, err := s.start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r.until = until
	n := len(r.cases.cases)
	t.Logf("%s: %s x %d = %s, at most %s tokens", s.Name, counted(n, "case"), r.rules.Repeats, counted(n*r.rules.Repeats, "trial"), thousands(r.rules.MaxTokens))
	for _, c := range r.cases.cases {
		t.Run(c.name, func(t *testing.T) {
			played := false
			for _, res := range r.playCase(ctx, c) {
				if played = played || res.State != TrialNotPlayed; res.State != TrialNotPlayed {
					t.Logf("repeat %d %s, %s tokens", res.Repeat, strings.Join(append([]string{res.State}, res.Reasons...), ": "), thousands(res.Tokens))
				}
			}
			if !played {
				t.Skip("not played: " + r.whyStopped())
			}
		})
	}
	res, err := r.result()
	if err != nil {
		t.Error(err)
	}
	if res.Verdict == VerdictFail || res.Verdict == VerdictIncomplete {
		t.Error("\n" + report(res))
	} else {
		t.Log("\n" + report(res))
	}
	return res
}

// Run is Test for a program: it checks the case files of s, plays every
// case and returns the result, whatever its verdict. It always plays, so a
// call costs money: WEFT_EVAL is only for Test. When ctx ends, the result
// has the trials that were not played as such. An error with a result says
// that a file for WEFT_EVAL_OUT could not be written.
func Run(ctx context.Context, s Suite) (*Result, error) {
	r, err := s.start(ctx)
	if err != nil {
		return nil, err
	}
	for _, c := range r.cases.cases {
		r.playCase(ctx, c)
	}
	return r.result()
}

// endMargin is how long before go test's time limit a run stops: a trial
// takes a moment to end, much longer when code of the user's is deaf.
const endMargin = 30 * time.Second

var errTimeout = errors.New("the time limit of go test, -timeout, is near")

// isLive reads the switch of Test. Any other value than "live" is an error: a
// green test would seem to have played.
func isLive() (bool, error) {
	switch v := os.Getenv("WEFT_EVAL"); v {
	case "":
		return false, nil
	case "live":
		return true, nil
	default:
		return false, fmt.Errorf("WEFT_EVAL is %s: set it to live to play the cases, or not at all", quote(v))
	}
}

func (s Suite) rules() Rules {
	return Rules{Repeats: s.Repeats, MinCases: s.MinCases, PassRate: s.PassRate, MaxTokens: s.MaxTokens}
}

// read is load, bounded by ctx, for a suite whose rules make sense. The
// folder is the user's code, and may panic.
func (s Suite) read(ctx context.Context) (*suite, error) {
	var out *suite // read once load returned
	var err error
	why, returned := contain(ctx, func() error {
		out, err = load(s.Name, s.Cases, s.Definition, s.Setup)
		return nil
	})
	switch {
	case !returned:
		return nil, fmt.Errorf("eval: suite %s: reading it was stopped: %w", quote(s.Name), context.Cause(ctx))
	case why != "":
		return nil, fmt.Errorf("eval: suite %s: reading it %s", quote(s.Name), why)
	case err != nil:
		return nil, err
	}
	if err := s.rules().check(); err != nil {
		return nil, fmt.Errorf("eval: suite %s: %w", s.Name, err)
	}
	return out, nil
}

// A Trial is one play of one case. Suite.Setup registers on it what is
// written in Go. Fake and Check are for Setup, while it runs, and not for
// use from several goroutines.
type Trial struct {
	fakes   []registered[func(context.Context, json.RawMessage) (string, error)]
	checks  []registered[func(context.Context) (string, error)]
	session *thread.Session // nil while Setup runs
}

type registered[F any] struct {
	name string
	fn   F
}

// Fake answers the calls of tool that the case file has no answer for. fn
// gets the call's arguments; its text is the result the model reads. When it
// returns an error, panics, ends its goroutine (t.Fatal) or does not return
// within the tool's weft.Timeout (5 minutes without one), the trial stops
// and cannot be judged: an error the model shall read is an "error" in the
// case file. The fakes of a trial run one at a time, so none may wait for
// another. A subagent is not faked: it runs, so fake the subagent's tools.
//
// A session that fn starts itself is not part of the trial and does not
// carry its marks: on a Storage of the app, a Worker runs its tools for
// real.
func (t *Trial) Fake(tool string, fn func(ctx context.Context, args json.RawMessage) (string, error)) {
	t.fakes = append(t.fakes, registered[func(context.Context, json.RawMessage) (string, error)]{tool, fn})
}

// Check registers a check that cases name under "go": of a turn it runs
// when the turn is over, of the case after the last turn. fn returns ""
// when it finds nothing wrong, else why the trial failed. When it returns
// an error, panics, ends its goroutine (t.Fatal) or does not return within
// 10 minutes, the trial cannot be judged. A check that no case names is a
// problem of the suite.
func (t *Trial) Check(name string, fn func(ctx context.Context) (why string, err error)) {
	t.checks = append(t.checks, registered[func(context.Context) (string, error)]{name, fn})
}

// Session is the trial's session, for a check to read what the agent did:
// its Messages, which begin with the case's history, its Entries, its
// Children. Read it only: a message sent to it is not part of the case. It
// has a Storage in memory of its own, which is closed when the trial is
// over: reads fail with thread.ErrClosed then.
//
// There is no session while Setup runs, and Session panics: call it inside
// the check. So the mistake shows in a plain go test, and not as a nil
// session in one that costs money.
func (t *Trial) Session() *thread.Session {
	if t.session == nil {
		panic("eval: Trial.Session was called while Setup runs, and there is no session yet: call it inside the check")
	}
	return t.session
}
