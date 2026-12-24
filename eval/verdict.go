package eval

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// The values of Result.Verdict, as the result file has them.
const (
	// VerdictPass: a limit was set, and it held.
	VerdictPass = "pass"
	// VerdictFail: a trial of a "must" case failed, or fewer trials passed
	// than Suite.PassRate wants.
	VerdictFail = "fail"
	// VerdictIncomplete: a trial could not be judged, cases are missing, or
	// a prompt ran in two versions.
	VerdictIncomplete = "incomplete"
	// VerdictNoLimit: no case is "must" and no PassRate is set, so nothing
	// could fail.
	VerdictNoLimit = "no_limit"
)

// The values of TrialResult.State, as the result file has them.
const (
	// TrialPassed: every turn was played, and nothing was wrong.
	TrialPassed = "passed"
	// TrialFailed: the agent did something wrong.
	TrialFailed = "failed"
	// TrialBroken: the trial could not be played or judged, so it says
	// nothing of the agent.
	TrialBroken = "broken"
	// TrialNotPlayed: the run ended before.
	TrialNotPlayed = "not_played"
)

// A Result is what a run of a suite came to. Its JSON is the result file,
// format 1.
type Result struct {
	Format    int    `json:"weft_eval_result"` // 1
	Run       string `json:"run"`              // a random id, also in the marks of the sessions
	Suite     string `json:"suite"`
	SuiteHash string `json:"suite_hash"`
	// Verdict is VerdictPass, VerdictFail, VerdictIncomplete or
	// VerdictNoLimit. Why says it in sentences, and also when a model
	// reported no tokens.
	Verdict string   `json:"verdict"`
	Why     []string `json:"why"`
	Partial bool     `json:"partial"` // only some cases were chosen
	Rules   Rules    `json:"rules"`
	Totals  Totals   `json:"totals"`
	Agent   string   `json:"agent"` // the definition's name
	// Prompts and Models are those that ran, subagents' included, sorted.
	Prompts []PromptVersion `json:"prompts"`
	Models  []string        `json:"models"`
	Weft    string          `json:"weft"`   // weft's version
	Tokens  int64           `json:"tokens"` // subagents' and replays' included
	Started time.Time       `json:"started"`
	Ended   time.Time       `json:"ended"`
	Trials  []TrialResult   `json:"trials"` // by case, then repeat
}

// Rules are the limits a run was held to; 0 is not set.
type Rules struct {
	Repeats   int     `json:"repeats"`    // trials of each case
	MinCases  int     `json:"min_cases"`  // a smaller suite is incomplete
	PassRate  float64 `json:"pass_rate"`  // the share of all trials that must pass, 0.9 for 90%
	MaxTokens int64   `json:"max_tokens"` // no trial starts, and none goes on to its next turn, once so many are used
}

// Totals count a Result's trials: Trials is Cases times the repeats, and
// the sum of Passed, Failed, Broken and NotPlayed.
type Totals struct {
	Cases     int `json:"cases"`
	Trials    int `json:"trials"`
	Passed    int `json:"passed"`
	Failed    int `json:"failed"`
	Broken    int `json:"broken"`
	NotPlayed int `json:"not_played"`
	Replays   int `json:"replays"`
}

// A PromptVersion is a prompt file that ran.
type PromptVersion struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

// A TrialResult is one trial of a case. State is TrialPassed, TrialFailed,
// TrialBroken or TrialNotPlayed, and Reasons say why.
type TrialResult struct {
	Case    string   `json:"case"`
	Must    bool     `json:"must"`
	Repeat  int      `json:"repeat"` // from 1
	State   string   `json:"state"`
	Reasons []string `json:"reasons"`
	Tokens  int64    `json:"tokens"`  // replays' included
	Replays int      `json:"replays"` // how often it was played again, being broken
	Session string   `json:"session"` // of the play that counted, "" when not played
}

// verdictOf judges a run by its trials, which are in case order. cases is
// how many the suite has, chosen or not, stopped says why trials were not
// played, "" when nothing stopped the run, and prompts are those that ran,
// sorted. The first rule that applies decides:
//
//  1. fail: a trial of a "must" case failed, whatever else is missing.
//  2. incomplete: not every case was chosen, the suite is under MinCases, one
//     prompt ran in several versions, or a trial is broken or was not
//     played.
//  3. fail: a PassRate is set, and too few trials passed.
//  4. pass: a PassRate is set, or a case is "must".
//  5. no_limit: neither, so nothing could fail.
func verdictOf(rules Rules, trials []TrialResult, cases int, stopped string, prompts []PromptVersion) (t Totals, verdict string, why []string) {
	var mustFailed, missing []string
	mustTrials := 0
	for i := 0; i < len(trials); {
		c, n, bad := trials[i], 0, 0
		for ; i < len(trials) && trials[i].Case == c.Case; i++ {
			n++
			t.Replays += trials[i].Replays
			switch trials[i].State {
			case TrialPassed:
				t.Passed++
			case TrialFailed:
				t.Failed++
				bad++
			case TrialBroken:
				t.Broken++
				missing = append(missing, brokenTrial(trials[i]))
			default:
				t.NotPlayed++
			}
		}
		t.Cases++
		t.Trials += n
		if c.Must {
			mustTrials += n
			if bad > 0 {
				mustFailed = append(mustFailed, fmt.Sprintf("%s failed in %d of %s, and it must never fail", c.Case, bad, counted(n, "trial")))
			}
		}
	}
	if mustFailed != nil {
		return t, VerdictFail, mustFailed
	}

	if t.Cases < cases {
		why = append(why, fmt.Sprintf("only %d of %s %s chosen", t.Cases, counted(cases, "case"), was(t.Cases)))
	}
	if cases < rules.MinCases {
		why = append(why, fmt.Sprintf("the suite has %s, and at least %d are wanted", counted(cases, "case"), rules.MinCases))
	}
	versions := map[string]int{}
	for _, p := range prompts {
		if versions[p.Name]++; versions[p.Name] == 2 {
			why = append(why, "the prompt "+plain(p.Name)+" ran in more than one version, so the result is of none")
		}
	}
	why = append(why, missing...)
	if t.NotPlayed > 0 {
		s := fmt.Sprintf("%s %s not played", counted(t.NotPlayed, "trial"), was(t.NotPlayed))
		if stopped != "" {
			s = stopped + ": " + s
		}
		why = append(why, s)
	}
	if why != nil {
		return t, VerdictIncomplete, why
	}

	limit := percent(rules.PassRate)
	switch need := needed(rules.PassRate, t.Trials); {
	case t.Passed < need:
		return t, VerdictFail, []string{fmt.Sprintf("%d of %s passed, and the limit of %s needs %d", t.Passed, counted(t.Trials, "trial"), limit, need)}
	case rules.PassRate == 0 && mustTrials == 0:
		return t, VerdictNoLimit, []string{fmt.Sprintf("no case is must and no pass rate is set, so nothing could fail; %d of %s failed", t.Failed, counted(t.Trials, "trial"))}
	case t.Failed == 0:
		return t, VerdictPass, []string{}
	case rules.PassRate == 0:
		return t, VerdictPass, []string{fmt.Sprintf("the must cases held; %d of %s failed, and no limit is set", t.Failed, counted(t.Trials-mustTrials, "other trial"))}
	}
	return t, VerdictPass, []string{fmt.Sprintf("%d of %s failed, and the limit of %s holds", t.Failed, counted(t.Trials, "trial"), limit)}
}

// needed is how many of so many trials a rate wants: the next whole number,
// where a product that is whole but for the rounding of floats counts as
// whole. Any rate that is set wants one.
func needed(rate float64, trials int) int {
	if rate == 0 {
		return 0
	}
	return max(1, int(math.Ceil(rate*float64(trials)-1e-9)))
}

func percent(rate float64) string { return strconv.FormatFloat(rate*100, 'g', 6, 64) + "%" }

func brokenTrial(t TrialResult) string {
	return fmt.Sprintf("%s, repeat %d: %s", t.Case, t.Repeat, strings.Join(t.Reasons, "; "))
}

func counted(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

func was(n int) string {
	if n == 1 {
		return "was"
	}
	return "were"
}
