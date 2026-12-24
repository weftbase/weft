package eval

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/version"
)

// atOnce is how many trials of a case are played at a time.
const atOnce = 2

// liveRun plays a suite and gathers its Result.
type liveRun struct {
	*suiteRun
	cases   *suite
	started time.Time
	dir     string // WEFT_EVAL_OUT; "" writes nothing
	file    string // the result's name in dir
	trials  []TrialResult

	seen    sync.Mutex // two trials may end at once
	prompts map[PromptVersion]bool
	models  map[string]int64 // with the tokens they reported
	errs    []error
}

// start reads the cases and makes a run of them. It fails before anything
// is paid for, also when WEFT_EVAL_OUT cannot take the result. An older
// result is gone first: it is not that of a run that is refused.
func (s Suite) start(ctx context.Context) (*liveRun, error) {
	dir, file := os.Getenv("WEFT_EVAL_OUT"), ""
	if dir != "" && caseName.MatchString(s.Name) { // read refuses any other name
		var err error
		if dir, err = filepath.Abs(dir); err == nil {
			file, err = claim(dir, s.Name)
		}
		if err != nil {
			return nil, fmt.Errorf("eval: suite %s: WEFT_EVAL_OUT cannot take the result: %w", s.Name, err)
		}
	}
	cases, err := s.read(ctx)
	if err != nil {
		return nil, err
	}
	id := make([]byte, 16)
	_, _ = rand.Read(id) // never fails
	r, err := newRun(hex.EncodeToString(id), s.Name, s.Definition, s.Setup, s.rules())
	if err != nil {
		return nil, fmt.Errorf("eval: suite %s: %w", s.Name, err)
	}
	return &liveRun{suiteRun: r, cases: cases, started: time.Now(), trials: []TrialResult{}, dir: dir, file: file,
		prompts: map[PromptVersion]bool{}, models: map[string]int64{}}, nil
}

// playCase plays every repeat of c, atOnce at a time, and keeps the
// results. Cases are played one after the other.
func (l *liveRun) playCase(ctx context.Context, c *testCase) []TrialResult {
	out := make([]TrialResult, l.rules.Repeats)
	before := len(l.trials)
	slots := make(chan struct{}, atOnce)
	var wg sync.WaitGroup
	for i := range out {
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			out[i] = l.play(ctx, c, i+1, before+i+1, func(p *played) { l.ended(ctx, c, p) })
		})
	}
	wg.Wait()
	l.trials = append(l.trials, out...)
	return out
}

// ended reads the session of a play before it is closed.
func (l *liveRun) ended(ctx context.Context, c *testCase, p *played) {
	for _, t := range p.turns {
		for _, r := range t.runs {
			if errors.Is(r.err, core.ErrModelRequestsDenied) {
				l.stop("WEFT_MODEL_REQUESTS=deny refused a model call")
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), leaveLimit)
	defer cancel()
	err := l.readRuns(ctx, p)
	if err == nil && p.state == TrialFailed && l.dir != "" {
		err = writeWhole(l.dir, l.suite+"."+l.id+"."+p.session.Key().ID+".jsonl", func(w io.Writer) error { return p.session.Export(ctx, w) })
	}
	if err != nil && !errors.Is(err, thread.ErrNotFound) { // one that could not start has no session
		l.seen.Lock()
		defer l.seen.Unlock()
		l.errs = append(l.errs, fmt.Errorf("eval: suite %s: the session %s of %s: %w", l.suite, p.session.Key().ID, c.name, err))
	}
}

// readRuns notes the prompts and models of p's runs, subagents' included,
// from the records: they have those of a turn that was stopped too.
func (l *liveRun) readRuns(ctx context.Context, p *played) error {
	sessions, err := p.sessions(ctx)
	if err != nil {
		return err
	}
	for _, s := range sessions {
		for e, err := range s.Entries(ctx) {
			if err != nil {
				return err
			}
			if e.Kind != thread.KindTurn || e.Phase != thread.PhaseStart {
				continue
			}
			steps, err := modelSteps(ctx, s, e.Turn)
			if err != nil {
				return err
			}
			l.seen.Lock()
			if e.PromptName != "" {
				l.prompts[PromptVersion{e.PromptName, e.PromptVersion}] = true
			}
			for _, step := range steps {
				l.models[step.Answered.Name] += step.Usage.Total()
			}
			l.seen.Unlock()
		}
	}
	return nil
}

func (l *liveRun) whyStopped() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stopped
}

// result judges the trials played and writes the result file. The Result is
// there also with an error.
func (l *liveRun) result() (*Result, error) {
	res := &Result{Format: 1, Run: l.id, Suite: l.suite, SuiteHash: l.cases.hash, Rules: l.rules,
		Agent: l.def.Name(), Weft: version.Runtime(), Tokens: l.tokens, Trials: l.trials,
		Started: l.started.UTC().Truncate(time.Second), Ended: time.Now().UTC().Truncate(time.Second),
		Prompts: slices.AppendSeq([]PromptVersion{}, maps.Keys(l.prompts)), Models: []string{}}
	slices.SortFunc(res.Prompts, func(a, b PromptVersion) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.Version, b.Version))
	})
	res.Totals, res.Verdict, res.Why = verdictOf(l.rules, l.trials, len(l.cases.cases), l.whyStopped(), res.Prompts)
	for _, m := range slices.Sorted(maps.Keys(l.models)) {
		who := "a model without a name"
		if m != "" {
			res.Models, who = append(res.Models, m), "the model "+plain(m)
		}
		if l.models[m] == 0 {
			res.Why = append(res.Why, who+" reported no tokens, so MaxTokens could not limit it")
		}
	}
	res.Partial = res.Totals.Cases < len(l.cases.cases)
	if l.dir != "" {
		if err := writeWhole(l.dir, l.file, func(w io.Writer) error {
			e := json.NewEncoder(w)
			e.SetEscapeHTML(false)
			e.SetIndent("", "  ")
			return e.Encode(res)
		}); err != nil {
			l.errs = append(l.errs, fmt.Errorf("eval: suite %s: the result was not written: %w", l.suite, err))
		}
	}
	return res, errors.Join(l.errs...)
}

// claimed counts the runs of this process by the path of their result.
var claimed = struct {
	sync.Mutex
	runs map[string]int
}{runs: map[string]int{}}

// claim gives a run of suite its file name in dir, one per run of this
// process, and removes the results of an older process: a run that is
// killed must not leave yesterday's as its own. It fails when dir takes no
// file.
func claim(dir, suite string) (name string, err error) {
	if err := os.MkdirAll(dir, 0o777); err != nil {
		return "", err
	}
	probe, err := os.CreateTemp(dir, ".weft-eval-*")
	if err != nil {
		return "", err
	}
	_ = probe.Close()
	if err := os.Remove(probe.Name()); err != nil {
		return "", err
	}
	claimed.Lock()
	defer claimed.Unlock()
	path := filepath.Join(dir, suite)
	claimed.runs[path]++
	name = suite + ".result.json"
	if n := claimed.runs[path]; n > 1 {
		name = suite + "." + strconv.Itoa(n) + ".result.json"
	} else if err := removeNumbered(dir, suite); err != nil {
		return "", err
	}
	if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return name, nil
}

// removeNumbered removes what the second and later runs of an older process
// wrote.
func removeNumbered(dir, suite string) error {
	numbered := regexp.MustCompile("^" + regexp.QuoteMeta(suite) + `\.[1-9][0-9]*\.result\.json$`)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if numbered.MatchString(e.Name()) {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

// writeWhole writes dir/name whole or not at all: under another name first,
// one that starts with a dot, which is all a killed process can leave.
func writeWhole(dir, name string, write func(io.Writer) error) (err error) {
	temp := filepath.Join(dir, "."+name+"."+rand.Text()+".tmp")
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o666) // less the umask, as other tools' files
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(temp)
		}
	}()
	err = write(f)
	if err == nil {
		err = f.Sync() // else a crash of the machine may leave the name without its content
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err == nil {
		err = os.Rename(temp, filepath.Join(dir, name))
	}
	return err
}
