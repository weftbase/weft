package thread

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/corebridge"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Errors of compaction. Match with errors.Is.
var (
	// ErrNothingToCompact is Worker.Compact, Worker.PreviewCompaction or
	// ApplyCompaction of a session with nothing to summarize: nothing is
	// written; talk more first.
	ErrNothingToCompact error = sentinel.AliasOf(engine.ErrNothingToCompact, "thread: nothing to compact")
	// ErrCompactionSkipped is Worker.Compact or Worker.PreviewCompaction
	// of a session whose CompactionConfig.Before hook returned
	// SkipCompaction: nothing is written.
	ErrCompactionSkipped error = sentinel.AliasOf(engine.ErrCompactCanceled, "thread: compaction skipped by CompactionConfig.Before")
	// ErrSummaryTruncated is a compaction whose summary the model cut off
	// at its output cap, after its retries: nothing is stored; give the
	// summary model more output room or SummaryInstructions asking for less.
	ErrSummaryTruncated error = sentinel.AliasOf(engine.ErrSummaryTruncated, "thread: summary truncated at the output cap")
	// ErrInvalidCompaction is ApplyCompaction of a CompactionPlan that
	// does not fit the session (another branch tip, a record off its path,
	// no summary): nothing is written; preview a new plan.
	ErrInvalidCompaction error = sentinel.AliasOf(engine.ErrInvalidCompaction, "thread: invalid compaction")
	// ErrCompactConfig is a CompactionConfig that cannot work, refused
	// by Define naming the field: fix the field. It wraps ErrBadInput.
	ErrCompactConfig error = sentinel.AliasOf(engine.ErrCompactConfig, "thread: invalid compaction configuration").In(ErrBadInput)
)

// Reason is why a compaction ran (ADR 0020 §1), as its record holds it.
type Reason string

// The compaction reasons.
const (
	ReasonManual    Reason = journal.CompactManual
	ReasonThreshold Reason = journal.CompactThreshold
	ReasonTrim      Reason = journal.CompactTrim
	ReasonHook      Reason = journal.CompactHook
	ReasonOverflow  Reason = journal.CompactOverflow
)

// CompactionPlan is one computed compaction: the plan
// Worker.PreviewCompaction and Worker.Compact return and ApplyCompaction
// offers, and what a compaction record holds.
// Applying writes exactly these fields; nothing is recomputed.
type CompactionPlan struct {
	// ID is the record's id once written (CompactionConfig.After); "" in a plan.
	ID string `json:"-"`
	// Leaf is the leaf the plan was made at: it applies only there.
	Leaf string `json:"leaf,omitempty"`
	// Reason is why it runs.
	Reason Reason `json:"reason"`
	// Summary is the summarizer's text; empty only on a trim.
	Summary string `json:"summary,omitempty"`
	// FirstKept is the first record the model is still shown raw. A
	// trim keeps the boundary in force.
	FirstKept string `json:"first_kept,omitempty"`
	// Pinned lists the pinned records below FirstKept: shown, raw, after
	// the summary.
	Pinned []string `json:"pinned,omitempty"`
	// TokensBefore is the estimated size of the context it replaces.
	TokensBefore int64 `json:"tokens_before,omitempty"`
	// FilesRead lists the file URLs the summarized range carried,
	// sorted, without repeats.
	FilesRead []string `json:"files_read,omitempty"`
	// Stubs is a trim's: required on a trim, forbidden otherwise.
	Stubs []TrimStub `json:"stubs,omitempty"`
	// Provider, Model and Usage are the summarizer's, absent on a trim.
	Provider string     `json:"provider,omitempty"`
	Model    string     `json:"model,omitempty"`
	Usage    core.Usage `json:"usage,omitzero"`
}

// engine is c as the engine takes it.
func (c CompactionPlan) engine() engine.Compaction {
	e := engine.Compaction{ID: c.ID, Leaf: c.Leaf, Reason: string(c.Reason), Summary: c.Summary, FirstKept: c.FirstKept,
		Pinned: c.Pinned, TokensBefore: c.TokensBefore, FilesRead: c.FilesRead, Provider: c.Provider, Model: c.Model, Usage: c.Usage}
	for _, st := range c.Stubs {
		e.Stubs = append(e.Stubs, engine.TrimStub(st))
	}
	return e
}

// compactionOf is the engine's compaction e.
func compactionOf(e engine.Compaction) CompactionPlan {
	c := CompactionPlan{ID: e.ID, Leaf: e.Leaf, Reason: Reason(e.Reason), Summary: e.Summary, FirstKept: e.FirstKept,
		Pinned: e.Pinned, TokensBefore: e.TokensBefore, FilesRead: e.FilesRead, Provider: e.Provider, Model: e.Model, Usage: e.Usage}
	for _, st := range e.Stubs {
		c.Stubs = append(c.Stubs, TrimStub(st))
	}
	return c
}

// TrimStub is one stubbed tool result of a trim: the record whose
// message holds the result, the call it answers, and what the model sees
// in its place.
type TrimStub struct {
	Record  string `json:"record"`
	CallID  string `json:"call_id"`
	Content string `json:"content"`
	IsError bool   `json:"is_error,omitempty"`
}

// TriggerInput is what CompactionConfig.Trigger decides on: the provider-reported
// input of the last model step, the estimated tokens added since, and
// the window and reserve in force.
type TriggerInput struct {
	LastInput int64
	Estimated int64
	Window    int64
	Reserve   int64
}

// Estimator estimates the token weight of messages: the trigger's delta,
// the cut's walk and TokensBefore. The default is a quarter of the wire
// bytes.
type Estimator interface {
	Estimate(msgs []core.Message) int64
}

// SummaryInput is what a Summarizer is asked to summarize: Messages is
// the range as the summarizer sees it, PrevSummary the previous summary
// (the iterative chain), SystemPrompt the prompt to send, MaxTokens the
// output cap. Messages is the range alone: it mostly ends with the
// model's own answer and may hold tool calls and results. A Summarizer
// that sends it to a model adds a last user message that asks for the
// summary (Claude 4.6 and later refuse a request that ends with an
// assistant message), and declares the tools or writes their calls and
// results as text; weft's own summary request does both.
type SummaryInput struct {
	Messages     []core.Message
	PrevSummary  string
	Instructions string
	MaxTokens    int64
	Reason       Reason
	SystemPrompt string
}

// Summary is a summarizer's output: the text and what it cost.
type Summary struct {
	Text     string
	Usage    core.Usage
	Provider string
	Model    string
}

// Summarizer produces a summary's text. A summarizer that knows its
// output was cut short returns an error wrapping ErrSummaryTruncated.
type Summarizer interface {
	Summarize(ctx context.Context, in SummaryInput) (Summary, error)
}

// summarizer is a Summarizer as the engine takes it.
type summarizer struct{ s Summarizer }

func (s summarizer) Summarize(ctx context.Context, in engine.SummaryInput) (engine.Summary, error) {
	out, err := s.s.Summarize(ctx, SummaryInput{Messages: in.Messages, PrevSummary: in.PrevSummary, Instructions: in.Instructions,
		MaxTokens: in.MaxTokens, Reason: Reason(in.Reason), SystemPrompt: in.SystemPrompt})
	return engine.Summary(out), err
}

// Preparation is a computed compaction on its way to becoming one: what
// a CompactionConfig.Before hook sees. The hook may edit Messages
// (redact here), Instructions, Pinned and FirstKept; a moved FirstKept
// must be a valid cut past the boundary in force, and when the hook
// leaves Messages or Pinned alone they are rebuilt for it. Reason,
// Context, PrevSummary and TokensBefore are the session's facts: edits
// to them are ignored.
type Preparation struct {
	Reason       Reason
	Context      []core.Message // what the model is shown now
	Messages     []core.Message // the range to summarize, as recorded
	PrevSummary  string
	FirstKept    string
	TokensBefore int64
	Instructions string
	Pinned       []string
}

// preparationOf is the thread form of the engine's e.
func preparationOf(e engine.Preparation) Preparation {
	return Preparation{Reason: Reason(e.Reason), Context: e.Context, Messages: e.Messages, PrevSummary: e.PrevSummary,
		FirstKept: e.FirstKept, TokensBefore: e.TokensBefore, Instructions: e.Instructions, Pinned: e.Pinned}
}

// engine is p as the engine takes it.
func (p Preparation) engine() engine.Preparation {
	return engine.Preparation{Reason: string(p.Reason), Context: p.Context, Messages: p.Messages, PrevSummary: p.PrevSummary,
		FirstKept: p.FirstKept, TokensBefore: p.TokensBefore, Instructions: p.Instructions, Pinned: p.Pinned}
}

// Trimmer is the cheap pre-pass of the trigger: it gets the context the
// model is shown (a copy) and returns it with old tool results stubbed.
// Only a tool result's content (and IsError) may change; the difference
// is recorded as a trim's stubs, which later contexts replay.
type Trimmer interface {
	Trim(ctx context.Context, msgs []core.Message) ([]core.Message, error)
}

// clearOldToolResults is ClearOldToolResults's Trimmer: keepLast, the
// tool results kept raw.
type clearOldToolResults int

func (n clearOldToolResults) Trim(ctx context.Context, msgs []core.Message) ([]core.Message, error) {
	return engine.ClearOldToolResults(int(n)).Trim(ctx, msgs)
}

// ClearOldToolResults returns the built-in Trimmer: every tool result in
// the context but the newest keepLast reads "[cleared tool result NAME
// CALLID]". 0 keeps none: every tool result is stubbed. Compaction
// refuses a negative keepLast (ErrCompactConfig).
func ClearOldToolResults(keepLast int) Trimmer { return clearOldToolResults(keepLast) }

// CompactionVerdict is a CompactionConfig.Before hook's answer:
// KeepPlan (the zero value), SkipCompaction or ReplacePlan.
type CompactionVerdict struct {
	skip    bool
	replace *CompactionPlan
}

// engine is v as the engine takes it.
func (v CompactionVerdict) engine() engine.CompactVerdict {
	switch {
	case v.skip:
		return engine.Cancel()
	case v.replace != nil:
		return engine.Replace(v.replace.engine())
	}
	return engine.Proceed()
}

// KeepPlan runs the compaction as prepared, with the hook's edits.
func KeepPlan() CompactionVerdict { return CompactionVerdict{} }

// SkipCompaction stops the compaction: nothing is written
// (ErrCompactionSkipped).
func SkipCompaction() CompactionVerdict { return CompactionVerdict{skip: true} }

// ReplacePlan writes c instead, without asking the summarizer. A plan
// of the trigger's it replaces is recorded with reason ReasonHook;
// one of Worker.Compact keeps ReasonManual (it never counts toward
// MaxPerSession or MinTurnsBetween), and one of the overflow re-run
// keeps ReasonOverflow (its re-ask is not counted as a restart:
// MaxRestarts). c's Leaf and
// Reason are set for it; the rest is written as given, and a plan that
// does not fit the session fails the compaction (ErrInvalidCompaction).
func ReplacePlan(c CompactionPlan) CompactionVerdict { return CompactionVerdict{replace: &c} }

// CompactionConfig is the compaction of a definition's sessions, given
// to Define as one option (Compaction). The zero value is the default:
// no window, so nothing compacts on its own; Worker.Compact and the
// overflow re-run still compact, summarizing with the agent's model.
// Every numeric field takes 0 as its default and refuses a negative
// value; Define refuses a configuration that cannot work with
// ErrCompactConfig (it wraps ErrBadInput), naming the field.
//
// The hooks (Trigger, Estimator, Summarizer, Trimmer, Before, After,
// Failed, CheckSummary) run in an automatic compaction under the
// session's lease, on the wake's goroutine, with the wake's ctx; in
// Worker.Compact and Worker.PreviewCompaction on the caller's goroutine
// with the caller's ctx. A panic in one is contained and logged once
// (docs/thread-operations.md section 15) and fails that compaction only
// (Failed), never the wake; a hook that blocks holds the wake. Each may
// read the session it is told about.
type CompactionConfig struct {
	// Window is the context window the automatic trigger budgets
	// against, in tokens. 0, the default, is none: the trigger and the
	// Trimmer are off (no model or adapter supplies a window; with
	// ModelWindows unset too, only Worker.Compact, ApplyCompaction and
	// the overflow re-run compact); NewWorker logs one Warn line that says
	// so.
	// It must hold Reserve and KeepRecent: under their defaults it is
	// above 36384.
	Window int64
	// ModelWindows sets per-model windows, in tokens: the agent's model
	// listed here is budgeted against its own window in place of Window
	// (0: none, the trigger off for that model, and no line about it in
	// the log).
	ModelWindows map[core.ModelInfo]int64
	// ModelReserves sets per-model reserves, in tokens: the agent's model
	// listed here keeps its own headroom in place of Reserve (0: the
	// default reserve).
	ModelReserves map[core.ModelInfo]int64
	// Reserve is the trigger's headroom below Window, in tokens; it also
	// sizes the summary's output cap. 0: the default, 16384.
	Reserve int64
	// KeepRecent is roughly how many tokens of the tail stay raw past a
	// summary. 0: the default, 20000.
	KeepRecent int64
	// Trigger replaces the trigger's condition (the default fires when
	// the last step's reported input plus the estimate since crosses
	// Window − Reserve). It is asked before each model step while a
	// window is set; a panic fires nothing.
	Trigger func(TriggerInput) bool
	// MinTurnsBetween rate-limits automatic compaction to one per n
	// turns started since the latest automatic one (a manual compaction,
	// Worker.Compact or ApplyCompaction, counts for nothing). 0, the
	// default: no limit.
	MinTurnsBetween int
	// MaxPerSession caps the automatic compactions on the session's
	// path: every reason but ReasonManual (a manual compaction never
	// counts, whatever its Before hook returned). 0, the default: no
	// cap.
	MaxPerSession int
	// Estimator replaces the token estimate (the trigger's delta, the
	// cut's walk, TokensBefore); nil, the default, is a quarter of the
	// wire bytes. A wake reports its estimator's first failure once,
	// through Failed and the log, whether or not a compaction
	// would have fired, and asks it no more: automatic compaction is
	// off for the rest of that wake, and every model step is still
	// asked. Worker.Compact and PreviewCompaction return its failure as
	// their error.
	Estimator Estimator
	// NoReRunOnOverflow ends the turn when a model step fails with
	// core.ErrContextOverflow. By default (false) the step compacts
	// (reason ReasonOverflow) and is asked again once.
	NoReRunOnOverflow bool
	// SummaryModel is the model summaries are asked of (a cheaper one);
	// nil, the default, is the agent's model.
	SummaryModel core.Model
	// SummaryPrompt replaces the summary prompt; "": the built-in one.
	SummaryPrompt string
	// SummaryInstructions is appended to the summary prompt of every
	// compaction, before a call's own SummaryInstructions option.
	SummaryInstructions string
	// SummaryMaxTokens overrides the summary's output cap. 0: the
	// default, 80% of the reserve in force.
	SummaryMaxTokens int64
	// Summarizer replaces text production: it gets the range, the
	// previous summary and the prompt, and returns the text (SummaryInput
	// says what a request made of them needs). It replaces
	// the summary model, so Define refuses it beside SummaryModel. A
	// summarizer that knows its output was cut short
	// returns an error wrapping ErrSummaryTruncated.
	Summarizer Summarizer
	// Trimmer is the trigger's cheap pre-pass (ClearOldToolResults(n) is
	// the built-in one): when the trigger fires it runs first, and a
	// trim that brings the context under the line is written in place of
	// a summary (reason ReasonTrim). nil, the default: none.
	Trimmer Trimmer
	// Before sees every planned summary compaction and decides: KeepPlan
	// (with its edits of the Preparation), SkipCompaction or
	// ReplacePlan. An error fails that compaction. An automatic
	// compaction a crash cut off asks it again at the next wake.
	Before func(ctx context.Context, p *Preparation) (CompactionVerdict, error)
	// After runs once a compaction record is appended, with the record's
	// id: at most once, under the lease of the wake that appended it, on
	// its goroutine, with its ctx (a crash between the append and the
	// call skips it).
	After func(ctx context.Context, c CompactionPlan)
	// Failed runs when a compaction that was to be written is not
	// (not for ErrNothingToCompact, ErrCompactionSkipped or ErrBusy, and
	// never for a preview), or when the token estimate the automatic
	// trigger needs failed (once per wake), on the goroutine and with
	// the ctx of the wake or call that failed. A wake's failures are
	// logged too, one Warn line each, with or without this hook.
	Failed func(ctx context.Context, r Reason, err error)
	// CheckSummary validates each summary: a rejected one is asked again
	// once, then the compaction fails.
	CheckSummary func(Summary) error
}

// Compaction returns the DefineOption configuring the compaction of the
// definition's sessions with cfg (its maps copied). Given twice, the
// last wins whole. Define refuses a negative numeric field (a
// ModelWindows or ModelReserves value included), a ClearOldToolResults
// trimmer with a negative keepLast, a Summarizer beside SummaryModel,
// and a Window that cannot hold Reserve and KeepRecent
// (for the base window and every ModelWindows / ModelReserves model),
// each with ErrCompactConfig naming the field.
func Compaction(cfg CompactionConfig) DefineOption {
	cfg.ModelWindows, cfg.ModelReserves = maps.Clone(cfg.ModelWindows), maps.Clone(cfg.ModelReserves)
	return defineFunc(func(c *defineConfig) {
		if field, err := cfg.check(); err != nil {
			c.refuse(ErrCompactConfig, "Compaction: %s: %v", field, err)
			return
		}
		c.run.compact = cfg
	})
}

// check refuses a field of c out of its range, naming it: a negative
// number, a negative ClearOldToolResults, a Summarizer beside the
// summary model's fields, a window that leaves Reserve and KeepRecent
// no room (engine.CompactConfig.Room: the base window and every
// ModelWindows / ModelReserves model).
func (c CompactionConfig) check() (string, error) {
	negative := func(n int64, zero string) error {
		if n < 0 {
			return fmt.Errorf("%d: out of range: 0 (%s) or above", n, zero)
		}
		return nil
	}
	for _, f := range []struct {
		name string
		n    int64
		zero string
	}{
		{"Window", c.Window, "no window: the trigger is off"},
		{"Reserve", c.Reserve, "the default"},
		{"KeepRecent", c.KeepRecent, "the default"},
		{"MinTurnsBetween", int64(c.MinTurnsBetween), "no limit"},
		{"MaxPerSession", int64(c.MaxPerSession), "no cap"},
		{"SummaryMaxTokens", c.SummaryMaxTokens, "the default cap"},
	} {
		if err := negative(f.n, f.zero); err != nil {
			return f.name, err
		}
	}
	for _, f := range []struct {
		name string
		m    map[core.ModelInfo]int64
		zero string
	}{
		{"ModelWindows", c.ModelWindows, "no window: the trigger is off for the model"},
		{"ModelReserves", c.ModelReserves, "the default reserve"},
	} {
		for _, m := range slices.SortedFunc(maps.Keys(f.m), func(a, b core.ModelInfo) int {
			return cmp.Or(cmp.Compare(a.Provider, b.Provider), cmp.Compare(a.Name, b.Name))
		}) {
			if err := negative(f.m[m], f.zero); err != nil {
				return fmt.Sprintf("%s[%s/%s]", f.name, m.Provider, m.Name), err
			}
		}
	}
	if n, ok := c.Trimmer.(clearOldToolResults); ok && n < 0 {
		return "Trimmer", fmt.Errorf("ClearOldToolResults(%d): out of range: 0 (every tool result stubbed) or above", int(n))
	}
	if c.Summarizer != nil && c.SummaryModel != nil {
		return "Summarizer", errors.New("it replaces the summary model: set Summarizer or SummaryModel, not both")
	}
	return c.engine(nil).Room()
}

// engine is the worker's compaction for agent: c's knobs and hooks, and
// the summary chain (the Summarizer, else the summary model, else the
// agent's model). The session always compacts: with no window only
// Compact and the overflow re-run do. A nil agent leaves the chain
// empty (config.check validates the knobs alone).
func (c CompactionConfig) engine(agent *core.Agent) engine.CompactConfig {
	cc := engine.CompactConfig{Window: c.Window, ModelWindows: maps.Clone(c.ModelWindows), ModelReserves: maps.Clone(c.ModelReserves),
		Reserve: c.Reserve, KeepRecent: c.KeepRecent, MinTurnsBetween: c.MinTurnsBetween, MaxPerSession: c.MaxPerSession,
		Estimator: c.Estimator, NoOverflowReRun: c.NoReRunOnOverflow,
		Prompt: c.SummaryPrompt, Focus: c.SummaryInstructions, SummaryMaxTokens: c.SummaryMaxTokens, Trimmer: c.Trimmer}
	if fn := c.Trigger; fn != nil {
		cc.Trigger = func(in engine.TriggerInput) bool { return fn(TriggerInput(in)) }
	}
	if fn := c.Before; fn != nil {
		cc.Before = func(ctx context.Context, ep *engine.Preparation) (engine.CompactVerdict, error) {
			p := preparationOf(*ep)
			v, err := fn(ctx, &p)
			*ep = p.engine()
			return v.engine(), err
		}
	}
	if fn := c.After; fn != nil {
		cc.After = func(ctx context.Context, ec engine.Compaction) { fn(ctx, compactionOf(ec)) }
	}
	if fn := c.Failed; fn != nil {
		cc.Failed = func(ctx context.Context, r string, err error) { fn(ctx, Reason(r), err) }
	}
	if fn := c.CheckSummary; fn != nil {
		cc.Check = func(s engine.Summary) error { return fn(Summary(s)) }
	}
	switch {
	case c.Summarizer != nil:
		cc.Summarizers = []engine.CompactSummarizer{summarizer{c.Summarizer}}
	case c.SummaryModel != nil:
		cc.Summarizers = []engine.CompactSummarizer{corebridge.Summarizer{Model: c.SummaryModel}}
	case agent != nil:
		cc.Summarizers = []engine.CompactSummarizer{corebridge.Summarizer{Model: agent.Model()}}
	}
	return cc
}

// windowless reports whether nothing sets a context window for model m:
// the automatic trigger is off, and not by a 0 of m's own in
// ModelWindows, which says so on purpose.
func (c CompactionConfig) windowless(m core.ModelInfo) bool {
	if _, ok := c.ModelWindows[m]; ok {
		return false
	}
	return c.Window == 0
}

// logged is log under the names of c's fields: the engine tells of a
// contained panic by the hook's plain words (engine.HookBefore …, the
// words a stored error carries); the one log line names the field that
// set the hook.
func (c CompactionConfig) logged(log func(hook string, p any)) func(hook string, p any) {
	return func(hook string, p any) { log(c.field(hook), p) }
}

// field is the CompactionConfig field that set engine hook h: the
// summarizer is the Summarizer, else the SummaryModel, else the agent's
// model.
func (c CompactionConfig) field(h string) string {
	switch h {
	case engine.HookBefore:
		return "CompactionConfig.Before"
	case engine.HookAfter:
		return "CompactionConfig.After"
	case engine.HookFailed:
		return "CompactionConfig.Failed"
	case engine.HookEstimator:
		return "CompactionConfig.Estimator"
	case engine.HookCheck:
		return "CompactionConfig.CheckSummary"
	case engine.HookTrimmer:
		return "CompactionConfig.Trimmer"
	case engine.HookTrigger:
		return "CompactionConfig.Trigger"
	case engine.HookSummarizer:
		switch {
		case c.Summarizer != nil:
			return "CompactionConfig.Summarizer"
		case c.SummaryModel != nil:
			return "CompactionConfig.SummaryModel"
		}
		return "Agent.Model"
	}
	return h
}

// CompactOption configures one Worker.Compact: SummaryInstructions,
// Actor (who offers the compaction, recorded as the compaction record's
// actor; the Storage's Actor when none) and IdempotencyKey. The set is
// closed.
type CompactOption interface{ applyCompact(*compactCall) }

// PreviewOption configures one Worker.PreviewCompaction:
// SummaryInstructions. A preview writes nothing, so it takes no Actor.
// The set is closed.
type PreviewOption interface{ applyPreview(*compactCall) }

// compactCall is one compaction call's configuration.
type compactCall struct {
	instructions string
	actor        Actor
	key          string
	keySet       bool
}

func (a Actor) applyCompact(c *compactCall) {
	if a != "" {
		c.actor = a
	}
}

// SummaryInstructionsOption is SummaryInstructions's option: a
// CompactOption and a PreviewOption.
type SummaryInstructionsOption interface {
	CompactOption
	PreviewOption
}

type summaryInstructions string

func (s summaryInstructions) applyCompact(c *compactCall) { c.instructions = string(s) }
func (s summaryInstructions) applyPreview(c *compactCall) { c.instructions = string(s) }

// SummaryInstructions returns the option appending per-call
// instructions to this compaction's summary prompt, after the
// CompactionConfig's SummaryInstructions. "" appends none, the default.
func SummaryInstructions(text string) SummaryInstructionsOption { return summaryInstructions(text) }

// engine is c as the engine's compaction options.
func (c compactCall) engine() []engine.CompactOption {
	return []engine.CompactOption{engine.SummaryInstructions(c.instructions)}
}

// compactConfig is the compaction configuration of session key, from
// the definition this Worker serves it under (Worker.serving), resolved
// for its agent's model: the CompactionConfig its wakes run, so a manual
// compaction and an automatic one plan alike (one planner).
func (w *Worker) compactConfig(ctx context.Context, key SessionKey) (engine.CompactConfig, error) {
	if err := w.st.use(); err != nil {
		return engine.CompactConfig{}, err
	}
	if err := validKey(key); err != nil {
		return engine.CompactConfig{}, err
	}
	h, err := journal.ReadHeader(ctx, w.st.views, key)
	if err != nil {
		return engine.CompactConfig{}, err
	}
	agent, cfg, err := w.serving(h)
	if err != nil {
		return engine.CompactConfig{}, err
	}
	cc := cfg.compact.engine(agent)
	cc.Panicked = cfg.compact.logged(hookPanicked(agent, key))
	return cc.Resolve(core.InfoOf(agent.Model()))
}

// PreviewCompaction computes the compaction Compact would offer now for
// session key, under the CompactionConfig of the definition that serves
// it here, and writes nothing: no row, no record, no hook but those the
// plan runs (Before, the Estimator, the Summarizer or summary model,
// CheckSummary; never After or Failed). The plan is what the record
// would hold: the summary (so the summary model is asked, and paid,
// once per preview: CompactionPlan.Usage), the first record kept raw,
// the pinned records, the estimated tokens it replaces, the files read;
// ApplyCompaction applies it as it is. A preview's spend is recorded
// only once it is applied (the record carries its Usage, which
// Session.Usage counts): the spend of a preview never applied is in
// its plan's Usage alone, and nowhere in the session. It reads the session (one fold),
// takes no lease and needs no rest: a turn in flight is no refusal here
// (Compact and ApplyCompaction refuse it). Nothing to do is an error
// saying why: ErrNothingToCompact (the tail past the boundary in force
// fits inside KeepRecent), ErrCompactionSkipped (the Before hook
// skipped it). A key outside the session id grammar fails with an error
// matching ErrBadInput and journal.ErrBadID before any store call; a
// session no definition of the Worker serves with ErrUnknownDefinition;
// a session too new for this build with ErrSessionTooNew.
func (w *Worker) PreviewCompaction(ctx context.Context, key SessionKey, opts ...PreviewOption) (CompactionPlan, error) {
	var call compactCall
	if err := each(opts, func(o PreviewOption) { o.applyPreview(&call) }); err != nil {
		return CompactionPlan{}, errorf("thread: preview compaction of %s: %w", quoted(key), err)
	}
	cc, err := w.compactConfig(ctx, key)
	if err != nil {
		return CompactionPlan{}, verbError("thread: preview compaction of "+quoted(key), &key, err)
	}
	ctx, done, err := w.st.runOn(ctx, key)
	if err != nil {
		return CompactionPlan{}, verbError("thread: preview compaction of "+quoted(key), &key, err)
	}
	defer done()
	c, err := engine.Inbox{Store: w.st.views}.PreviewCompaction(ctx, key, cc, call.engine()...)
	if err = endedOr(ctx, err); err != nil {
		return CompactionPlan{}, verbError("thread: preview compaction of "+quoted(key), &key, err)
	}
	return compactionOf(c), nil
}

// Compact computes the next compaction of session key as
// PreviewCompaction does (the same planner the automatic trigger runs,
// under the same CompactionConfig, reason ReasonManual whatever the
// Before hook returned), offers it, and returns the plan offered; the
// session's next wake appends it if the leaf has not moved, the same
// record ApplyCompaction of that plan writes. It plans again, so it asks
// and pays for a summary again: to apply a plan already previewed (and
// paid for), call Session.ApplyCompaction(preview); a preview gone
// stale (the session's leaf moved since) is refused there with
// ErrInvalidCompaction. It is a between-turns call: ErrBusy while a turn is open or a
// message waits, nothing offered. A plan that fails past the refusals
// reaches CompactionConfig.Failed. ErrUnknownDefinition for a session
// no definition of the Worker serves; a key outside the session id
// grammar fails as PreviewCompaction's does, before any store call. The
// compaction is offered, and recorded, under the option's Actor, else
// the Storage's. Each call computes its plan: with IdempotencyKey a
// retry that computes the same plan is the first compaction and returns
// it; one whose plan comes out otherwise (another summary, or the first
// one applied already: ErrNothingToCompact) reports that and offers
// nothing, so it is never applied twice. Such a refusal does not tell
// whether the first was applied: once the session is at rest,
// Session.Entries holds its compaction record when it was.
func (w *Worker) Compact(ctx context.Context, key SessionKey, opts ...CompactOption) (CompactionPlan, error) {
	call := compactCall{actor: w.st.actor}
	if err := each(opts, func(o CompactOption) { o.applyCompact(&call) }); err != nil {
		return CompactionPlan{}, errorf("thread: compact of %s: %w", quoted(key), err)
	}
	if err := call.actor.check(); err != nil {
		return CompactionPlan{}, verbError("thread: compact of "+quoted(key), &key, err)
	}
	cc, err := w.compactConfig(ctx, key)
	if err != nil {
		return CompactionPlan{}, verbError("thread: compact of "+quoted(key), &key, err)
	}
	row, err := w.st.Session(key).rowKey(call.key, call.keySet)
	if err != nil {
		return CompactionPlan{}, verbError("thread: compact of "+quoted(key), &key, err)
	}
	ctx, done, err := w.st.runOn(ctx, key)
	if err != nil {
		return CompactionPlan{}, verbError("thread: compact of "+quoted(key), &key, err)
	}
	defer done()
	c, _, err := engine.Inbox{Store: w.st.views, CheckReader: true}.Compact(ctx, key, engine.Verified(string(call.actor)), row, cc, call.engine()...)
	if err = endedOr(ctx, err); err != nil {
		return CompactionPlan{}, verbError("thread: compact of "+quoted(key), &key, reused("compact", call.keySet, err))
	}
	return compactionOf(c), nil
}

// ApplyCompaction offers c, a plan Worker.PreviewCompaction (or the
// host) made, as the session's next compaction. ReasonOverflow is the overflow
// re-run's alone (it tells a restart from a re-ask): a plan of that
// reason is ErrInvalidCompaction. With IdempotencyKey a retry is the
// first compaction; once it applied, the plan no longer fits and a
// retry reports that (ErrNothingToCompact, ErrInvalidCompaction): it is
// never applied twice. Such a refusal does not tell whether the first
// was applied: once the session is at rest, Session.Entries holds the
// compaction record with the plan's boundary when it was. The key with
// another plan is ErrConflict.
func (s *Session) ApplyCompaction(ctx context.Context, c CompactionPlan, opts ...CommandOption) error {
	return s.record("apply compaction", opts, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		return in.ApplyCompaction(ctx, s.key, from, key, c.engine())
	})
}

// Uncompact offers the undoing of the latest compaction on the leaf's
// path: only the latest. There is no undo of an older one by id: to
// undo an older compaction, Branch to the record before it, its parent.
// That Branch also takes every turn after that compaction off the path:
// the model no longer sees them, and they stay in the session
// (Entries), reachable by another Branch. With IdempotencyKey a retry is the first undo: once it applied,
// a retry reports ErrNoEntry when no compaction is left on the path,
// and ErrConflict when an earlier one is (it would undo that one), so
// it never undoes a second compaction. Such a refusal does not tell
// whether the first undo was applied: once the session is at rest,
// Session.Entries holds the leaf record the undo wrote when it was.
// Without one each call undoes the latest compaction on the path then.
func (s *Session) Uncompact(ctx context.Context, opts ...CommandOption) error {
	return s.record("uncompact", opts, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		return in.Uncompact(ctx, s.key, from, key)
	})
}
