package eval

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// trialsOf makes trials from one line per case: its name, "must" or not, and
// a letter for each trial: passed, failed, broken or not played.
func trialsOf(cases ...string) (out []TrialResult) {
	for _, line := range cases {
		f := strings.Fields(line)
		for i, l := range f[len(f)-1] {
			t := TrialResult{Case: f[0], Must: len(f) == 3, Repeat: i + 1, Reasons: []string{},
				State: map[rune]string{'p': TrialPassed, 'f': TrialFailed, 'b': TrialBroken, 'n': TrialNotPlayed}[l]}
			if l == 'f' || l == 'b' {
				t.Reasons = append(t.Reasons, "why")
			}
			out = append(out, t)
		}
	}
	return out
}

// rate20 is 20 cases of 3 trials, of which so many failed.
func rate20(failed int) (out []TrialResult) {
	for i := range 20 {
		n := min(failed, 3)
		failed -= n
		out = append(out, trialsOf(fmt.Sprintf("c%02d %s", i, strings.Repeat("f", n)+strings.Repeat("p", 3-n)))...)
	}
	return out
}

func TestVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rules   Rules
		trials  []TrialResult
		cases   int
		stopped string
		verdict string
		why     []string
	}{
		// 1. fail
		{"a must trial failed", Rules{}, trialsOf("a ppp", "b must pfp"), 2, "", "fail", []string{"b failed in 1 of 3 trials, and it must never fail"}},
		{"under a rate that holds", Rules{PassRate: 0.5}, trialsOf("a ppp", "b must pfp"), 2, "", "fail", []string{"b failed in 1 of 3 trials, and it must never fail"}},
		{"with a broken one, in a partial run, stopped, under MinCases", Rules{MinCases: 9}, trialsOf("a must f", "b must b", "c must f", "d n"), 5, "the token cap was reached", "fail",
			[]string{"a failed in 1 of 1 trial, and it must never fail", "c failed in 1 of 1 trial, and it must never fail"}},
		// 2. incomplete
		{"partial", Rules{}, trialsOf("a must ppp"), 2, "", "incomplete", []string{"only 1 of 2 cases was chosen"}},
		{"partial, two", Rules{PassRate: 0.1}, trialsOf("a p", "b f"), 3, "", "incomplete", []string{"only 2 of 3 cases were chosen"}},
		{"too few cases", Rules{MinCases: 3}, trialsOf("a must p", "b p"), 2, "", "incomplete", []string{"the suite has 2 cases, and at least 3 are wanted"}},
		{"enough cases", Rules{MinCases: 2}, trialsOf("a must p", "b p"), 2, "", "pass", []string{}},
		{"broken, must", Rules{}, trialsOf("a must pbp"), 1, "", "incomplete", []string{"a, repeat 2: why"}},
		{"broken, without a limit", Rules{}, trialsOf("a pbf"), 1, "", "incomplete", []string{"a, repeat 2: why"}},
		{"broken, under the rate", Rules{PassRate: 1}, trialsOf("a fbf"), 1, "", "incomplete", []string{"a, repeat 2: why"}},
		{"not played", Rules{PassRate: 1}, trialsOf("a fn", "b nn"), 2, "the token cap was reached", "incomplete", []string{"the token cap was reached: 3 trials were not played"}},
		{"not played, no reason", Rules{}, trialsOf("a pn"), 1, "", "incomplete", []string{"1 trial was not played"}},
		{"stopped after the last trial", Rules{}, trialsOf("a must p"), 1, "the token cap was reached", "pass", []string{}},
		// 3. the rate
		{"54 of 60", Rules{PassRate: 0.9}, rate20(6), 20, "", "pass", []string{"6 of 60 trials failed, and the limit of 90% holds"}},
		{"53 of 60", Rules{PassRate: 0.9}, rate20(7), 20, "", "fail", []string{"53 of 60 trials passed, and the limit of 90% needs 54"}},
		{"53 of 60, must held", Rules{PassRate: 0.9}, append(rate20(7), trialsOf("m must ppp")...), 21, "", "fail", []string{"56 of 63 trials passed, and the limit of 90% needs 57"}},
		{"all must pass", Rules{PassRate: 1}, trialsOf("a ppf"), 1, "", "fail", []string{"2 of 3 trials passed, and the limit of 100% needs 3"}},
		// 4. pass
		{"the rate, none failed", Rules{PassRate: 0.9}, rate20(0), 20, "", "pass", []string{}},
		{"must held, others failed", Rules{}, trialsOf("a must ppp", "b fff"), 2, "", "pass", []string{"the must cases held; 3 of 3 other trials failed, and no limit is set"}},
		// 5. no_limit
		{"nothing set", Rules{}, trialsOf("a pp"), 1, "", "no_limit", []string{"no case is must and no pass rate is set, so nothing could fail; 0 of 2 trials failed"}},
		{"nothing set, all failed", Rules{}, trialsOf("a ff"), 1, "", "no_limit", []string{"no case is must and no pass rate is set, so nothing could fail; 2 of 2 trials failed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			totals, verdict, why := verdictOf(tc.rules, tc.trials, tc.cases, tc.stopped, nil)
			if verdict != tc.verdict || !reflect.DeepEqual(why, tc.why) {
				t.Errorf("got %s %q\nwant %s %q", verdict, why, tc.verdict, tc.why)
			}
			if n := totals.Passed + totals.Failed + totals.Broken + totals.NotPlayed; n != len(tc.trials) || totals.Trials != n {
				t.Errorf("the totals are %+v", totals)
			}
		})
	}
}

// A result is of one version of each prompt; a failed "must" case is worse.
func TestVerdictPromptVersions(t *testing.T) {
	one, two := PromptVersion{"support", "p1:a"}, PromptVersion{"support", "p1:b"}
	other := PromptVersion{"research", "p1:a"}
	const why = "the prompt support ran in more than one version, so the result is of none"
	for _, tc := range []struct {
		trials  []TrialResult
		prompts []PromptVersion
		verdict string
		why     []string
	}{
		{trialsOf("a must p"), []PromptVersion{other, one}, "pass", []string{}},
		{trialsOf("a must p"), []PromptVersion{other, one, two, {"support", "p1:c"}}, "incomplete", []string{why}},
		{trialsOf("a must b"), []PromptVersion{one, two}, "incomplete", []string{why, "a, repeat 1: why"}},
		{trialsOf("a must f"), []PromptVersion{one, two}, "fail", []string{"a failed in 1 of 1 trial, and it must never fail"}},
	} {
		if _, verdict, got := verdictOf(Rules{}, tc.trials, 1, "", tc.prompts); verdict != tc.verdict || !reflect.DeepEqual(got, tc.why) {
			t.Errorf("%v: got %s %q\nwant %s %q", tc.prompts, verdict, got, tc.verdict, tc.why)
		}
	}
}

// A limit is a whole number of trials: every share k of n is met by k and
// not by k-1.
func TestNeeded(t *testing.T) {
	for n := 1; n <= 300; n++ {
		for k := range n + 1 {
			if got := needed(float64(k)/float64(n), n); got != k {
				t.Fatalf("%d of %d: %d are needed", k, n, got)
			}
		}
	}
	for _, tc := range []struct {
		rate      float64
		n, needed int
	}{{0.9, 60, 54}, {0.9, 61, 55}, {0.07, 100, 7}, {0.29, 100, 29}, {0.95, 20, 19}, {0.9, 1, 1}, {0.001, 3, 1}, {1e-10, 3, 1}, {0.90000005, 10000, 9001}} {
		if got := needed(tc.rate, tc.n); got != tc.needed {
			t.Errorf("%v of %d: %d; want %d", tc.rate, tc.n, got, tc.needed)
		}
	}
}

// The two results of the format, as WEFT-EVAL-FORMATS.md has them: they are
// read and written without a loss, and their totals, verdict and why are
// what verdictOf says.
func TestResultFormat(t *testing.T) {
	for file, cap := range map[string]string{"result-pass.json": "", "result-incomplete.json": "the token cap was reached"} {
		b, err := os.ReadFile("testdata/" + file)
		if err != nil {
			t.Fatal(err)
		}
		var r Result
		var want, got any
		for _, err := range []error{json.Unmarshal(b, &r), json.Unmarshal(b, &want)} {
			if err != nil {
				t.Fatal(err)
			}
		}
		totals, verdict, why := verdictOf(r.Rules, r.Trials, 2, cap, r.Prompts)
		if totals != r.Totals || verdict != r.Verdict || !slices.Equal(why, r.Why) {
			t.Errorf("%s: got %+v %s %q\nwant %+v %s %q", file, totals, verdict, why, r.Totals, r.Verdict, r.Why)
		}
		if b, err = json.Marshal(r); err != nil || json.Unmarshal(b, &got) != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s is written as\n%s\n%v", file, b, err)
		}
	}
}

// The report of a run with everything in it, and the short ones.
func TestReport(t *testing.T) {
	full := Result{Suite: "refund", Agent: "support", Weft: "v0.29.0", Prompts: []PromptVersion{{"research", "p1:77ab01"}, {"support", "p1:9c41e0"}},
		Models: []string{"claude-opus-5-6"}, Partial: true, Rules: Rules{Repeats: 3, PassRate: 0.9, MaxTokens: 600000}, Tokens: 412300,
		Trials: trialsOf("angry-customer pfp", "closes-account must pfp", "late-parcel ppp", "no-answer pbn", "two-orders ffp", "wrong-order fff")}
	why := map[string][]string{
		"angry-customer": {`turn 1: the answer lacks "40"`},
		"closes-account": {`turn 2: delete_account was called with {"id":7}, and is never to be called`},
		"no-answer":      {`no answer for find_order {"id":8}`},
		"two-orders":     {`turn 1: refund was called with {"amount":95}, wanted {"amount":40} (amount is 95, not 40)`},
		"wrong-order":    {"turn 1: refund was not called", "turn 1: the agent's answer is empty"},
	}
	for i := range full.Trials {
		if c := &full.Trials[i]; len(c.Reasons) > 0 {
			c.Reasons = why[c.Case]
		}
	}
	full.Trials[10].Replays = 2
	var out strings.Builder
	add := func(r Result, cases int, stopped string) {
		r.Totals, r.Verdict, r.Why = verdictOf(r.Rules, r.Trials, cases, stopped, r.Prompts)
		out.WriteString("== " + r.Verdict + "\n" + report(&r))
	}
	add(full, 8, "the token cap was reached")
	full.Trials = slices.DeleteFunc(slices.Clone(full.Trials), func(t TrialResult) bool { return t.Must })
	add(full, 8, "the token cap was reached")
	short := Result{Suite: "refund", Agent: "support", Weft: "v0.29.0", Rules: Rules{Repeats: 1, MaxTokens: 900}, Tokens: 30, Started: time.Now()}
	short.Trials = trialsOf("a must p")
	add(short, 1, "")
	short.Trials = trialsOf("a f")
	add(short, 1, "")
	short.Trials = trialsOf("a b")
	add(short, 1, "")

	want, err := os.ReadFile("testdata/report.txt")
	if err != nil || out.String() != string(want) {
		t.Errorf("the reports are\n%s\nwant testdata/report.txt (%v)", out.String(), err)
	}
}

func TestThousands(t *testing.T) {
	for n, want := range map[int64]string{0: "0", 999: "999", 1000: "1,000", 412300: "412,300", 1234567: "1,234,567", -1234: "-1,234", -123: "-123"} {
		if got := thousands(n); got != want {
			t.Errorf("%d is %s", n, got)
		}
	}
}
