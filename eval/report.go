package eval

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// report is a Result as people read it: what went wrong first, the worst
// case on top, then the numbers, then the verdict.
func report(r *Result) string {
	var b strings.Builder
	line := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }

	line("%s: %s x %d = %s", r.Suite, counted(r.Totals.Cases, "case"), r.Rules.Repeats, counted(r.Totals.Trials, "trial"))
	prompts := make([]string, 0, len(r.Prompts))
	for _, p := range r.Prompts {
		prompts = append(prompts, plain(p.Name)+" "+p.Version)
	}
	models := make([]string, 0, len(r.Models))
	for _, m := range r.Models {
		models = append(models, plain(m))
	}
	line("agent: %s, weft %s", plain(r.Agent), r.Weft)
	line("prompt: %s", cmp.Or(strings.Join(prompts, ", "), "no prompt version"))
	line("model: %s", cmp.Or(strings.Join(models, ", "), "none answered"))
	line("no tool ran for real; the model, approval rules, tool sources and hooks did")
	line("")

	good, bad := caseLines(r.Trials)
	for _, s := range bad {
		line("%s", s)
	}
	var told []string
	for _, t := range r.Trials {
		if t.State == TrialBroken {
			told = append(told, brokenTrial(t))
			line("BROKEN  %s", brokenTrial(t))
		}
	}
	if len(bad)+len(told) > 0 {
		line("")
	}

	sum := fmt.Sprintf("%d of %s good, %d of %s passed", good, counted(r.Totals.Cases, "case"), r.Totals.Passed, counted(r.Totals.Trials, "trial"))
	for _, x := range []struct {
		n    int
		what string
	}{{r.Totals.Failed, "failed"}, {r.Totals.Broken, "broken"}, {r.Totals.NotPlayed, "not played"}} {
		if x.n > 0 {
			sum += fmt.Sprintf(", %d %s", x.n, x.what)
		}
	}
	line("%s", sum)
	if r.Partial {
		line("only some cases of the suite were chosen")
	}
	line("%s of at most %s tokens used, %s", thousands(r.Tokens), thousands(r.Rules.MaxTokens), counted(r.Totals.Replays, "replay"))
	line("")

	// The broken trials stand above.
	why := slices.DeleteFunc(slices.Clone(r.Why), func(s string) bool { return slices.Contains(told, s) })
	if len(why) < len(r.Why) {
		why = append(why, counted(r.Totals.Broken, "trial")+" could not be judged")
	}
	line("%s", strings.TrimSpace(strings.ToUpper(strings.ReplaceAll(r.Verdict, "_", " "))+"  "+strings.Join(why, "; ")))
	return b.String()
}

// caseLines are the cases with a failed trial, a "must" case first, then
// those with the fewest passed trials, each with its reasons. good is how
// many cases passed every trial.
func caseLines(trials []TrialResult) (good int, lines []string) {
	type tested struct {
		TrialResult
		passed, failed, all int
		reasons             []string
		times               map[string]int
	}
	var bad []*tested
	for i := 0; i < len(trials); {
		c := &tested{TrialResult: trials[i], times: map[string]int{}}
		for ; i < len(trials) && trials[i].Case == c.Case; i++ {
			c.all++
			switch trials[i].State {
			case TrialPassed:
				c.passed++
			case TrialFailed:
				c.failed++
				for _, why := range trials[i].Reasons {
					if c.times[why]++; c.times[why] == 1 {
						c.reasons = append(c.reasons, why)
					}
				}
			}
		}
		if c.passed == c.all {
			good++
		}
		if c.failed > 0 {
			bad = append(bad, c)
		}
	}
	slices.SortStableFunc(bad, func(a, b *tested) int {
		if a.Must != b.Must {
			if a.Must {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.passed, b.passed)
	})
	for _, c := range bad {
		word, must := "FAILED", ""
		if c.passed > 0 {
			word = "FLAKY"
		}
		if c.Must {
			must = ", and it must never fail"
		}
		lines = append(lines, fmt.Sprintf("%s  %s: %d of %s passed%s", word, c.Case, c.passed, counted(c.all, "trial"), must))
		for _, why := range c.reasons {
			if n := c.times[why]; n > 1 {
				why += fmt.Sprintf(" (%d times)", n)
			}
			lines = append(lines, "  "+why)
		}
	}
	return good, lines
}

// thousands is n with commas: 412,300.
func thousands(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0 && s[i-1] != '-'; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}
