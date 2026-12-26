package engine

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/compaction"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Compaction (ADR 0020). A compaction record names the
// first record the model is still shown raw and carries the summary of
// what came before it; the model context (Transcript) is the latest
// summary compaction on the path, the records it pinned, then the
// records from its first kept one on, with the trims recorded above it
// replayed. No record is rewritten: Uncompact branches back to before
// the compaction. The algorithm (the cut, the summarizer's view, the
// prompt, the trimmer) is internal/compaction's, shared with thread.
//
// A compaction is written by the writer only. The trigger (before a
// model step) and the overflow re-run plan and append it inside the
// wake; Inbox.Compact plans it outside and offers it as a row the
// writer consumes on the leaf it was made for. The summary is a model
// call with no effect: nothing is recorded before it, and a wake that
// dies between the call and the append leaves no trace, so the next
// wake plans and asks again. The summary lands in the compaction
// record, whole, in one append.

// Errors of compaction. Match with errors.Is.
var (
	// ErrNothingToCompact is a compaction that would summarize nothing:
	// the tail fits inside KeepRecent, nothing new sits past the
	// previous boundary, or the plan names the boundary in force.
	ErrNothingToCompact = sentinel.New("nothing to compact")
	// ErrCompactCanceled is a Before hook's Cancel.
	ErrCompactCanceled = sentinel.New("compaction canceled")
	// ErrSummaryTruncated is a summary the model cut off at its output
	// cap. It is never stored: the summarizer is asked once more, then
	// the chain falls back.
	ErrSummaryTruncated = sentinel.New("summary truncated at the output cap")
	// ErrInvalidCompaction is a compaction that cannot be written as
	// given: a first kept record off the path or before the boundary in
	// force, a summary-less plan that is not a trim, a trim with no
	// stubs or one naming a record off the path, a plan made for
	// another leaf, a trimmer's change a trim cannot hold.
	ErrInvalidCompaction = sentinel.New("invalid compaction")
	// ErrCompactConfig is a CompactConfig whose knobs cannot work
	// together (with a window: Reserve below it, KeepRecent below
	// window − Reserve), or one with nothing to summarize with.
	ErrCompactConfig = sentinel.New("invalid compaction configuration")
)

// RowCompaction is the inbox row of a compaction planned outside the
// writer (Inbox.Compact, ApplyCompaction): its payload is the
// Compaction, its head the leaf it was made for. It applies between
// turns on that leaf only; otherwise it is evidence.
const RowCompaction = "compaction"

// The compaction boundaries: the crash points around the summary call.
const (
	BCompactBefore = "compact.before" // the plan (and its summary) is about to be made
	BCompactAfter  = "compact.after"  // the plan is made, its record not appended
)

// TrimStub is one stubbed tool result of a trim: the record whose
// message holds the result (a tool message's model step), the call it
// answers, and what the model sees in its place.
type TrimStub struct {
	Record  string `json:"record"`
	CallID  string `json:"call_id"`
	Content string `json:"content"`
	IsError bool   `json:"is_error,omitempty"`
}

// Compaction is one computed compaction: the plan PreviewCompaction
// returns and ApplyCompaction offers, and what a compaction record
// holds. Applying writes exactly these fields; nothing is recomputed.
type Compaction struct {
	// ID is the record's id once written (After); "" in a plan.
	ID string `json:"-"`
	// Leaf is the leaf the plan was made at: it applies only there.
	Leaf string `json:"leaf,omitempty"`
	// Reason is why it runs: a journal.Compact* reason.
	Reason string `json:"reason"`
	// Summary is the summarizer's text; empty only on a trim.
	Summary string `json:"summary,omitempty"`
	// FirstKept is the first record the model is still shown raw. A
	// trim keeps the boundary in force.
	FirstKept string `json:"first_kept,omitempty"`
	// Pinned lists the pinned records below FirstKept: shown, raw,
	// after the summary.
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

// Summary is a summarizer's output: the text and what it cost.
type Summary struct {
	Text     string
	Usage    core.Usage
	Provider string
	Model    string
}

// SummaryInput is what a summarizer is asked to summarize: Messages is
// the range in the summarizer's view (compaction.View), PrevSummary the
// previous summary (the iterative chain), SystemPrompt the prompt to
// send, MaxTokens the output cap.
type SummaryInput struct {
	Messages     []core.Message
	PrevSummary  string
	Instructions string
	MaxTokens    int64
	Reason       string
	SystemPrompt string
}

// CompactSummarizer produces a summary's text. A summarizer that knows
// its output was cut short returns an error wrapping
// ErrSummaryTruncated. corebridge.Summarizer is the one over a core
// model, provider-native compaction included.
type CompactSummarizer interface {
	Summarize(ctx context.Context, in SummaryInput) (Summary, error)
}

// Preparation is a computed compaction on its way to becoming one: what
// the Before hook sees. The hook may edit
// Messages (redact here), Instructions, Pinned and FirstKept; a moved
// FirstKept must be a valid cut past the boundary in force, and when
// the hook leaves Messages or Pinned alone they are rebuilt for it.
// Reason, Context, PrevSummary and TokensBefore are the session's
// facts: edits to them are ignored.
type Preparation struct {
	Reason       string
	Context      []core.Message // what the model is shown now
	Messages     []core.Message // the range to summarize, as recorded
	PrevSummary  string
	FirstKept    string
	TokensBefore int64
	Instructions string
	Pinned       []string
}

// Trimmer is the cheap pre-pass of the trigger: it gets the context the
// model is shown (a copy) and returns it with old tool results stubbed.
// Only a tool result's content (and IsError) may change; the difference
// is recorded as a trim's stubs, which later contexts replay.
type Trimmer interface {
	Trim(ctx context.Context, msgs []core.Message) ([]core.Message, error)
}

// ClearOldToolResults is the built-in Trimmer: every tool result in the
// context but the newest keepLast reads "[cleared tool result NAME
// CALLID]" (compaction.ClearedStub).
func ClearOldToolResults(keepLast int) Trimmer { return clearResults(max(keepLast, 0)) }

type clearResults int

func (t clearResults) Trim(_ context.Context, msgs []core.Message) ([]core.Message, error) {
	return compaction.ClearResults(msgs, int(t)), nil
}

// Estimator estimates the token weight of messages: the trigger's
// delta, the cut's walk and TokensBefore. The default is a quarter of
// the wire bytes (compaction.EstimateMessage).
type Estimator interface {
	Estimate(msgs []core.Message) int64
}

// TriggerInput is what the trigger decides on (compaction.TriggerInput).
type TriggerInput = compaction.TriggerInput

// CompactVerdict is a Before hook's answer: Proceed (the zero value),
// Cancel, or Replace.
type CompactVerdict struct {
	cancel  bool
	replace *Compaction
}

// Proceed runs the compaction as prepared, with the hook's edits.
func Proceed() CompactVerdict { return CompactVerdict{} }

// Cancel stops the compaction: nothing is written (ErrCompactCanceled).
func Cancel() CompactVerdict { return CompactVerdict{cancel: true} }

// Replace writes c instead, recorded with reason hook (reason overflow
// on the overflow re-run, which the restart count reads).
func Replace(c Compaction) CompactVerdict { return CompactVerdict{replace: &c} }

// CompactConfig is a session's compaction configuration, the worker's
// (Worker.Compact) and Inbox.Compact's. Zero values take the defaults
// (compaction.DefaultReserve, DefaultKeepRecent); with no Window the
// trigger stays off and only Compact and the overflow re-run compact.
type CompactConfig struct {
	// Window is the context window the trigger budgets against, in
	// tokens; ModelWindows overrides it per model (Resolve).
	Window        int64
	ModelWindows  map[core.ModelInfo]int64
	ModelReserves map[core.ModelInfo]int64
	Reserve       int64 // trigger headroom; sizes the summary cap
	KeepRecent    int64 // roughly how much of the tail stays raw
	// Trigger replaces the trigger's condition (compaction.FiresAt).
	Trigger func(TriggerInput) bool
	// MinTurnsBetween: no automatic compaction within n turns of the
	// last compaction on the path. MaxPerSession: at most n automatic
	// compactions on the path. 0: no limit.
	MinTurnsBetween int
	MaxPerSession   int
	Estimator       Estimator
	// NoOverflowReRun: a model step that fails with
	// core.ErrContextOverflow ends the turn; otherwise it compacts
	// (reason overflow) and is asked again once.
	NoOverflowReRun bool
	// Summarizers is the summary chain, tried in order: each gets one
	// retry when its summary is rejected (Check) or truncated, an error
	// falls back to the next.
	Summarizers []CompactSummarizer
	// Prompt replaces the summary prompt (compaction.Skeleton); Focus is
	// appended to it; SummaryMaxTokens overrides the output cap
	// (SummaryCapShare × Reserve).
	Prompt           string
	Focus            string
	SummaryMaxTokens int64
	Trimmer          Trimmer
	// Before sees every planned summary compaction and decides; After
	// runs once a compaction record is appended (the writer's); Failed
	// runs when a compaction that was to be written is not (not for
	// ErrNothingToCompact, ErrCompactCanceled or ErrBusy). Check
	// validates each summary. Panics in them, and in the Trigger, the
	// Estimator, the Trimmer and the summarizers, are
	// contained and reported to Panicked.
	Before func(ctx context.Context, p *Preparation) (CompactVerdict, error)
	After  func(ctx context.Context, c Compaction)
	Failed func(ctx context.Context, reason string, err error)
	Check  func(Summary) error
	// Panicked, when set, is told of each contained panic of a user hook
	// above, with the hook's Hook* word and the panic's value, once per
	// panic.
	Panicked func(hook string, p any)
}

// The user hooks of a CompactConfig in plain words: the words an error
// of theirs carries, and the hook Panicked is told. An error of a
// compaction can be stored (the overflow re-run ends its turn with it),
// so its text names no Go identifier: it stays the same whatever the
// option that set the hook is called.
const (
	HookBefore     = "the before hook"
	HookAfter      = "the after hook"
	HookFailed     = "the failed hook"
	HookEstimator  = "the estimator"
	HookSummarizer = "the summarizer"
	HookCheck      = "the summary check"
	HookTrimmer    = "the trimmer"
	HookTrigger    = "the trigger"
)

// Resolve returns c with the windows and reserves for model m applied,
// validated (ErrCompactConfig).
func (c CompactConfig) Resolve(m core.ModelInfo) (CompactConfig, error) {
	if n, ok := c.ModelWindows[m]; ok {
		c.Window = n
	}
	if n, ok := c.ModelReserves[m]; ok {
		c.Reserve = n
	}
	if field, err := c.room(); err != nil {
		return c, fmt.Errorf("%w: %s: %w", ErrCompactConfig, field, err)
	}
	return c, nil
}

// Room checks c as Resolve does, for the base knobs and for every model
// ModelWindows or ModelReserves names: what a definition checks once, up
// front, so no wake fails on it. It names the field that leaves no
// room: Reserve or KeepRecent, or for a model's own window or reserve
// ModelWindows[provider/name] or ModelReserves[provider/name].
func (c CompactConfig) Room() (field string, err error) {
	if field, err := c.room(); err != nil {
		return field, err
	}
	models := slices.Collect(maps.Keys(c.ModelWindows))
	for m := range c.ModelReserves {
		if _, ok := c.ModelWindows[m]; !ok {
			models = append(models, m)
		}
	}
	slices.SortFunc(models, func(a, b core.ModelInfo) int {
		return cmp.Or(cmp.Compare(a.Provider, b.Provider), cmp.Compare(a.Name, b.Name))
	})
	for _, m := range models {
		r := c
		if n, ok := c.ModelWindows[m]; ok {
			r.Window = n
		}
		if n, ok := c.ModelReserves[m]; ok {
			r.Reserve = n
		}
		if knob, err := r.room(); err != nil {
			which := "ModelWindows"
			if _, ok := c.ModelWindows[m]; !ok {
				which = "ModelReserves"
			}
			return fmt.Sprintf("%s[%s/%s]", which, m.Provider, m.Name), fmt.Errorf("%s %w", knob, err)
		}
	}
	return "", nil
}

func (c *CompactConfig) reserve() int64 {
	if c.Reserve > 0 {
		return c.Reserve
	}
	return compaction.DefaultReserve
}

func (c *CompactConfig) keepRecent() int64 {
	if c.KeepRecent > 0 {
		return c.KeepRecent
	}
	return compaction.DefaultKeepRecent
}

// room refuses knobs that leave no room for each other (compaction
// could never bring the context under the line), naming the knob.
func (c *CompactConfig) room() (string, error) {
	if c.Window <= 0 {
		return "", nil
	}
	if r := c.reserve(); r >= c.Window {
		return "Reserve", fmt.Errorf("%d must be below the context window %d", r, c.Window)
	}
	if k, line := c.keepRecent(), c.Window-c.reserve(); k >= line {
		return "KeepRecent", fmt.Errorf("%d must be below the context window − Reserve (%d)", k, line)
	}
	return "", nil
}

// errEstimate wraps an Estimator's failure (it panicked): a wake that
// meets it reports it once and asks the Estimator no more
// (wake.compactFailed).
var errEstimate = errors.New("the token estimate failed")

// estimate is the token weight of msgs: the Estimator's, a panic in it
// contained (reported to Panicked) as the estimate's error, which fails
// the compaction that asked; else a quarter of the wire bytes.
func (c *CompactConfig) estimate(msgs []core.Message) (int64, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	if c.Estimator != nil {
		n, err := contained(c, HookEstimator, func() (int64, error) { return c.Estimator.Estimate(msgs), nil })
		if err != nil {
			return 0, fmt.Errorf("%w: %w", errEstimate, err)
		}
		return n, nil
	}
	var n int64
	for _, m := range msgs {
		n += compaction.EstimateMessage(m)
	}
	return n, nil
}

// CompactOption configures one Compact or PreviewCompaction call.
type CompactOption func(*compactCall)

type compactCall struct{ instructions string }

// SummaryInstructions appends per-call instructions to this
// compaction's summary prompt.
func SummaryInstructions(text string) CompactOption {
	return func(c *compactCall) { c.instructions = text }
}

// compactRec is a folded compaction record.
type compactRec struct {
	seq uint64
	c   Compaction
}

// trim reports a trim: stubs, no summary.
func (c *Compaction) trim() bool { return c.Reason == journal.CompactTrim }

// item is one message of the transcript with the record that owns it.
type item struct {
	shown
	// id is "" for a message no record owns, so none can be named by a
	// compaction, a trim or a pin: the summary a compaction shows, and
	// the news of a late answer.
	id string
	// about is, for the news of a late answer, the seq of the call's model
	// step. 0 for any other message.
	about uint64
}

// isSummary reports the summary a compaction shows.
func (it item) isSummary() bool { return it.id == "" && it.about == 0 }

// indexOf is the first message of record id in its, or -1; no message is
// the empty id's.
func indexOf(its []item, id string) int {
	if id == "" {
		return -1
	}
	return slices.IndexFunc(its, func(it item) bool { return it.id == id })
}

// boundary is the compaction in force on the path to a leaf: the latest
// summary compaction whose first kept record the transcript shows, and
// the trims above it, newest first.
type boundary struct {
	gov   *compactRec
	start int // gov's first kept message in the raw transcript; 0: none
	trims []*compactRec
}

func (s *State) boundary(leaf string, raw []item) boundary {
	var b boundary
	if len(s.compacts) == 0 {
		return b
	}
	for id := leaf; id != ""; id = s.node(id).parent {
		c, ok := s.compacts[id]
		if !ok {
			continue
		}
		if c.c.trim() {
			b.trims = append(b.trims, c)
			continue
		}
		if i := indexOf(raw, c.c.FirstKept); i >= 0 {
			b.gov, b.start = c, i
			return b
		}
	}
	return b
}

// kept is the transcript at leaf as far as modelContext shows it, and the
// boundary in it: when the compaction in force pins nothing, only the end
// of the transcript, from its first kept record or a little before it.
func (s *State) kept(leaf string) ([]item, boundary) {
	for id := leaf; id != "" && len(s.compacts) > 0; id = s.node(id).parent {
		c, ok := s.compacts[id]
		if !ok || c.c.trim() {
			continue
		}
		if first, ok := s.nodes[c.c.FirstKept]; ok && len(c.c.Pinned) == 0 {
			raw := s.tail(leaf, first.seq)
			if b := s.boundary(leaf, raw); b.gov == c {
				return raw, b
			}
		}
		break // not in force, or it shows pinned records from before
	}
	raw := s.items(leaf)
	return raw, s.boundary(leaf, raw)
}

// modelContext is what the model is shown at leaf (Transcript): the
// governing summary behind the marker, the messages of the records it
// pinned, then the transcript from its first kept record on. The news of
// a pinned call's late answer that stood before the first kept record
// follows the call's results (without it the model would read a bare
// `unknown` again), and that of a call a pinned branch summary tells of
// comes after the summary, in record order; later news keeps its own
// place. A message
// recorded before the latest compaction or trim drops its signed
// reasoning (its prefix changed) and reads the trims' stubs. A message
// of the open turn keeps its signed reasoning: a compaction or trim
// inside a turn never strips it, so the turn's last assistant message
// keeps the reasoning a provider with thinking requires beside its tool
// call.
func (s *State) modelContext(leaf string) []item {
	raw, b := s.kept(leaf)
	mute := func(it item) bool { return silent(it.msg) }
	if b.gov == nil && len(b.trims) == 0 {
		return slices.DeleteFunc(raw, mute)
	}
	stubs := map[string][]compaction.Stub{}
	for i := len(b.trims) - 1; i >= 0; i-- { // oldest first: a later stub wins
		for _, st := range b.trims[i].c.Stubs {
			list := stubs[st.Record]
			list = slices.DeleteFunc(list, func(x compaction.Stub) bool { return x.CallID == st.CallID })
			stubs[st.Record] = append(list, compaction.Stub{CallID: st.CallID, Content: st.Content, IsError: st.IsError})
		}
	}
	var strip uint64
	if len(b.trims) > 0 {
		strip = b.trims[0].seq
	} else {
		strip = b.gov.seq
	}
	open := uint64(math.MaxUint64) // the open turn's first seq
	if t := s.open(); t != nil {
		open = s.node(t.Start).seq
	}
	fix := func(it item) item {
		if it.seq < strip {
			if it.seq < open {
				it.msg = compaction.StripSigned(it.msg)
			}
			it.msg = compaction.ApplyStubs(it.msg, stubs[it.id])
		}
		return it
	}
	var out []item
	if b.gov != nil {
		out = append(out, item{shown: shown{seq: b.gov.seq, msg: compaction.SummaryMessage(b.gov.c.Summary)}})
	}
	if b.gov != nil && len(b.gov.c.Pinned) > 0 {
		pinned := make(map[string]bool, len(b.gov.c.Pinned))
		for _, id := range b.gov.c.Pinned {
			pinned[s.owner(id)] = true
		}
		told := s.summarized(s.line(leaf), pinned)
		for i, it := range raw[:b.start] {
			if by, ok := told[it.about]; ok && by < it.seq {
				out = append(out, it) // news of a call a pinned branch summary tells of
				continue
			}
			if !pinned[it.id] {
				continue
			}
			out = append(out, fix(it))
			if raw[i+1].id == it.id {
				continue // the call's results are next
			}
			for _, n := range raw[:b.start] {
				if n.about == it.seq {
					out = append(out, n)
				}
			}
		}
	}
	for _, it := range raw[b.start:] {
		out = append(out, fix(it))
	}
	return slices.DeleteFunc(out, mute)
}

// compaction applies a compaction record (compactionOK).
func (s *State) compaction(r journal.Record) error {
	var h journal.CompactionHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var p Compaction
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
		return err
	}
	c := Compaction{ID: r.ID, Reason: h.Reason, Summary: p.Summary, FirstKept: h.FirstKept, Pinned: h.Pinned,
		TokensBefore: h.TokensBefore, FilesRead: p.FilesRead, Stubs: p.Stubs, Provider: h.Provider, Model: h.Model}
	c.Usage = coreUsage(h.Usage)
	if err := s.compactionOK(c, s.parentOf(r.ID)); err != nil {
		return err
	}
	if s.compacts == nil {
		s.compacts = map[string]*compactRec{}
	}
	s.compacts[r.ID] = &compactRec{seq: r.Seq, c: c}
	if t := s.open(); t != nil && c.Reason == journal.CompactOverflow && t.Asks > 0 {
		// The overflow re-run: the model intent before it was
		// answered, with the overflow, so its re-ask is no restart.
		t.Asks--
	}
	return nil
}

// compactionOK checks c against the path to leaf, the line it attaches
// to: a reason; a trim has stubs naming messages on the path and no
// summary; a summary compaction has a summary, no stubs, and a first
// kept record whose message the transcript shows; pinned records carry
// a message.
func (s *State) compactionOK(c Compaction, leaf string) error {
	on := pathWalk{s: s, next: leaf}
	switch {
	case c.Reason == "":
		return errors.New("compaction with no reason")
	case c.trim():
		if c.Summary != "" || len(c.Stubs) == 0 {
			return errors.New("a trim carries stubs and no summary")
		}
		for i, st := range c.Stubs {
			shown := i > 0 && c.Stubs[i-1].Record == st.Record || on.shows(st.Record) // the calls of one step follow each other
			if st.CallID == "" || !shown {
				return fmt.Errorf("trim stub of %q call %q, no message on the path", st.Record, st.CallID)
			}
		}
	default:
		if c.Summary == "" || len(c.Stubs) > 0 {
			return errors.New("a summary compaction carries a summary and no stubs")
		}
		if !on.shows(c.FirstKept) {
			return fmt.Errorf("compaction keeps from %q, no message on the path", c.FirstKept)
		}
	}
	for _, id := range c.Pinned {
		if n, ok := s.nodes[id]; !ok || !n.msg {
			return fmt.Errorf("compaction pins %q, no record that carries a message", id)
		}
	}
	return nil
}

// messageOf finds the message record id owns in the transcript (items): the
// record's seq, and that of the first record of its turn (its own, for a
// message of no turn); false when it owns none. The transcript along a path
// shows the message when both records are on it. Turns, their steps and
// steers, and the messages between turns are each in record order, so it
// searches and scans nothing.
func (s *State) messageOf(id string) (seq, start uint64, ok bool) {
	n, ok := s.nodes[id]
	if id == "" || !ok {
		return 0, 0, false
	}
	seq = n.seq
	if _, ok := slices.BinarySearchFunc(s.extras, seq, func(e shown, seq uint64) int { return cmp.Compare(e.seq, seq) }); ok {
		return seq, seq, true
	}
	i, ok := slices.BinarySearchFunc(s.Turns, seq, func(t Turn, seq uint64) int { return cmp.Compare(t.StartSeq, seq) })
	if ok {
		return seq, seq, true
	}
	if i == 0 {
		return 0, 0, false
	}
	t := &s.Turns[i-1] // the turn open at seq, if one was
	if _, ok = slices.BinarySearchFunc(t.Models, seq, func(m ModelStep, seq uint64) int { return cmp.Compare(m.Seq, seq) }); !ok {
		_, ok = slices.BinarySearchFunc(t.Steers, seq, func(st Steer, seq uint64) int { return cmp.Compare(st.Seq, seq) })
	}
	return seq, t.StartSeq, ok
}

// pathWalk walks a path back from its leaf, each run of it (node.run) once
// and no further than it was asked about: a compaction names many records,
// and a session holds many compactions.
type pathWalk struct {
	s    *State
	next string    // the record to read next; "": the root was reached
	runs []pathRun // the runs read, the last on the path first
}

// pathRun is a run on a path: every record from seq first to seq last.
type pathRun struct{ first, last uint64 }

// has reports that the record at seq is on the path.
func (w *pathWalk) has(seq uint64) bool {
	for w.next != "" && (len(w.runs) == 0 || w.runs[len(w.runs)-1].first > seq) { // a record's parent is always an earlier one
		n, ok := w.s.nodes[w.next]
		if !ok {
			w.next = ""
			break
		}
		first := n
		if n.run != nil {
			first = n.run
		}
		w.runs = append(w.runs, pathRun{first.seq, n.seq})
		w.next = first.parent
	}
	i, _ := slices.BinarySearchFunc(w.runs, seq, func(r pathRun, seq uint64) int { return cmp.Compare(seq, r.first) })
	return i < len(w.runs) && seq <= w.runs[i].last // the last run that starts at seq or before it
}

// shows reports that the transcript along the path holds a message record
// id owns.
func (w *pathWalk) shows(id string) bool {
	seq, start, ok := w.s.messageOf(id)
	return ok && w.has(seq) && w.has(start)
}

// writable checks a plan against the session as it is now, before it
// is offered or written: made at the current leaf, well formed
// (compactionOK, ErrInvalidCompaction), and a summary compaction keeps
// from past the boundary in force (before it is ErrInvalidCompaction,
// at it ErrNothingToCompact).
func (s *State) writable(c Compaction) error {
	if c.Leaf != s.Leaf {
		return fmt.Errorf("%w: made at leaf %q, the leaf is %q", ErrInvalidCompaction, c.Leaf, s.Leaf)
	}
	if err := s.compactionOK(c, s.Leaf); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidCompaction, err)
	}
	if c.trim() {
		return nil
	}
	raw := s.items(s.Leaf)
	b := s.boundary(s.Leaf, raw)
	switch i := indexOf(raw, c.FirstKept); {
	case b.gov != nil && i < b.start:
		return fmt.Errorf("%w: keeps from %q, before the boundary in force %q", ErrInvalidCompaction, c.FirstKept, b.gov.c.FirstKept)
	case b.gov != nil && i == b.start:
		return fmt.Errorf("%w: the compaction in force already keeps from %q", ErrNothingToCompact, c.FirstKept)
	}
	return nil
}

// parts are the record's head and payload for c, within the caps.
func (c *Compaction) parts(input string) (journal.CompactionHead, []byte, error) {
	h := journal.CompactionHead{Reason: c.Reason, FirstKept: c.FirstKept, Pinned: c.Pinned, TokensBefore: c.TokensBefore,
		Provider: c.Provider, Model: c.Model, Usage: headUsage(c.Usage), InputID: input}
	p, err := journal.Marshal(Compaction{Summary: c.Summary, FilesRead: c.FilesRead, Stubs: c.Stubs})
	if err != nil {
		return h, nil, err
	}
	if err := journal.CapInlineBytes.Check(int64(len(p))); err != nil {
		return h, nil, fmt.Errorf("%w: %w", ErrInvalidCompaction, err)
	}
	ch, err := journal.CanonicalHead(h)
	if err != nil {
		return h, nil, err
	}
	if err := journal.CapHeadBytes.Check(int64(len(ch))); err != nil {
		return h, nil, fmt.Errorf("%w: %w", ErrInvalidCompaction, err)
	}
	return h, p, nil
}

// refusal reports the errors that attempted nothing: no Failed hook.
func refusal(err error) bool {
	return errors.Is(err, ErrNothingToCompact) || errors.Is(err, ErrCompactCanceled) || errors.Is(err, ErrBusy)
}

// failed runs cfg's Failed hook for err unless it is a refusal; a panic
// in it is contained and reported (Panicked).
func (c *CompactConfig) failed(ctx context.Context, reason string, err error) {
	if c.Failed == nil || refusal(err) {
		return
	}
	_, _ = contained(c, HookFailed, func() (struct{}, error) { c.Failed(ctx, reason, err); return struct{}{}, nil })
}

// contained runs fn, the user hook what of c (a Hook* word), turning a
// panic into an error naming what, reported to c.Panicked.
func contained[T any](c *CompactConfig, what string, fn func() (T, error)) (v T, err error) {
	defer func() {
		if r := recover(); r != nil {
			if c.Panicked != nil {
				c.Panicked(what, r)
			}
			err = fmt.Errorf("%s panicked: %v", what, r)
		}
	}()
	return fn()
}

// CloneMessages deep-copies messages for user code: each message's parts,
// and the two mutable payloads in them, a tool call's Args and a file's
// Data, so a write through the copy never reaches the session's state
// (State.Clone shares message content).
func CloneMessages(ms []core.Message) []core.Message {
	out := make([]core.Message, len(ms))
	copy(out, ms)
	ownContent(out)
	return out
}

// ownContent gives each message of ms a copy of its content, as
// CloneMessages does, in the caller's own slice.
func ownContent(ms []core.Message) {
	for i, m := range ms {
		content := make([]core.Part, len(m.Content))
		for j, p := range m.Content {
			switch p := p.(type) {
			case core.ToolCallPart:
				p.Args = bytes.Clone(p.Args)
				content[j] = p
			case core.FilePart:
				p.Data = bytes.Clone(p.Data)
				content[j] = p
			default:
				content[j] = p
			}
		}
		if m.Content == nil {
			content = nil
		}
		ms[i].Content = content
	}
}

func msgsOf(its []item) []core.Message {
	out := make([]core.Message, len(its))
	for i, it := range its {
		out[i] = it.msg
	}
	return out
}

// sameSlice: a hook left the slice alone (an in-place edit keeps it).
func sameSlice[T any](a, b []T) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}

// cutItems are the walk's positions over raw[from:]: a user or
// assistant message that starts its record may be kept first; an
// assistant message with calls may not end the summarized side.
func (c *CompactConfig) cutItems(raw []item, from int) ([]compaction.Item, error) {
	out := make([]compaction.Item, 0, len(raw)-from)
	for i := from; i < len(raw); i++ {
		m := raw[i].msg
		w, err := c.estimate([]core.Message{m})
		if err != nil {
			return nil, err
		}
		it := compaction.Item{Weight: w,
			Cuttable: raw[i].id != "" && (i == 0 || raw[i-1].id != raw[i].id) && (m.Role == core.RoleUser || m.Role == core.RoleAssistant)}
		if m.Role == core.RoleAssistant {
			it.Calls = slices.ContainsFunc(m.Content, func(p core.Part) bool { _, ok := p.(core.ToolCallPart); return ok })
		}
		out = append(out, it)
	}
	return out, nil
}

// pinnedBefore lists the pinned records with a message in raw[:end], in
// order: a pin is kept through every compaction without holding the cut
// back. A pinned result is listed as its owner (State.owner), the model
// step whose tool message shows it.
func (s *State) pinnedBefore(raw []item, end int) []string {
	var out []string
	for _, it := range raw[:end] {
		if s.Pinned[it.id] && !slices.Contains(out, it.id) {
			out = append(out, it.id)
		}
	}
	return out
}

// plan computes the session's next summary compaction at its leaf: the
// cut over the transcript past the boundary in force, the Preparation,
// the Before hook's verdict, then the summary chain (a Replace verdict
// asks no summarizer).
// It writes nothing.
func (c *CompactConfig) plan(ctx context.Context, s *State, reason, instructions string) (Compaction, error) {
	raw := s.items(s.Leaf)
	b := s.boundary(s.Leaf, raw)
	walk, err := c.cutItems(raw, b.start)
	if err != nil {
		return Compaction{}, err
	}
	cut := compaction.Cut(walk, c.keepRecent())
	if cut < 0 {
		return Compaction{}, fmt.Errorf("%w: the tail past the boundary is all kept raw", ErrNothingToCompact)
	}
	cut += b.start
	prev := ""
	if b.gov != nil {
		prev = b.gov.c.Summary
	}
	view := msgsOf(s.modelContext(s.Leaf))
	ctxMsgs := CloneMessages(view)
	tokens, err := c.estimate(ctxMsgs)
	if err != nil {
		return Compaction{}, err
	}
	rangeMsgs := CloneMessages(msgsOf(raw[b.start:cut]))
	pinned := s.pinnedBefore(raw, cut)
	prep := Preparation{Reason: reason, Context: ctxMsgs, Messages: rangeMsgs, PrevSummary: prev, FirstKept: raw[cut].id,
		TokensBefore: tokens, Instructions: instructions, Pinned: pinned}
	if c.Before != nil {
		v, err := contained(c, HookBefore, func() (CompactVerdict, error) {
			v, err := c.Before(ctx, &prep)
			if err != nil {
				err = fmt.Errorf("%s: %w", HookBefore, err)
			}
			return v, err
		})
		switch {
		case err != nil:
			return Compaction{}, err
		case v.cancel:
			return Compaction{}, fmt.Errorf("%w by %s", ErrCompactCanceled, HookBefore)
		case v.replace != nil:
			// The trigger's plan a hook replaced is the hook's; a manual
			// compaction stays manual (never counted as automatic), an
			// overflow re-run's stays overflow (the restart count reads
			// it: Turn.Asks).
			out := *v.replace
			out.Reason, out.Leaf = reason, s.Leaf
			if reason == journal.CompactThreshold {
				out.Reason = journal.CompactHook
			}
			return out, nil
		}
		if err := s.adopt(&prep, raw, b.start, cut, sameSlice(prep.Messages, rangeMsgs), sameSlice(prep.Pinned, pinned)); err != nil {
			return Compaction{}, err
		}
		prep.Reason, prep.Context, prep.PrevSummary, prep.TokensBefore = reason, ctxMsgs, prev, tokens
	}
	sumView, files := compaction.View(prep.Messages)
	slices.Sort(files)
	files = slices.Compact(files)
	sum, err := c.summarize(ctx, SummaryInput{Messages: sumView, PrevSummary: prep.PrevSummary, Instructions: prep.Instructions,
		MaxTokens: compaction.MaxTokens(c.SummaryMaxTokens, c.reserve()), Reason: reason,
		SystemPrompt: compaction.SystemPrompt(c.Prompt, c.Focus, prep.Instructions)})
	if err != nil {
		return Compaction{}, err
	}
	return Compaction{Leaf: s.Leaf, Reason: reason, Summary: sum.Text, FirstKept: prep.FirstKept, Pinned: prep.Pinned,
		TokensBefore: tokens, FilesRead: files, Provider: sum.Provider, Model: sum.Model, Usage: sum.Usage}, nil
}

// adopt validates a Before hook's edits: a moved FirstKept is a
// valid cut past the boundary (the range and the pins rebuilt for it
// when the hook left them alone); assigned pins carry messages.
func (s *State) adopt(p *Preparation, raw []item, start, cut int, msgsSame, pinsSame bool) error {
	if p.FirstKept != raw[cut].id {
		i := indexOf(raw, p.FirstKept)
		walk, _ := (&CompactConfig{}).cutItems(raw, 0) // the default estimate never fails
		switch {
		case i < 0:
			return fmt.Errorf("%w: record %q: %s moved the first record kept there, no message on the path", ErrNoRecord, p.FirstKept, HookBefore)
		case i < start:
			return fmt.Errorf("%w: %s moved the first record kept to %q, before the boundary in force", ErrInvalidCompaction, HookBefore, p.FirstKept)
		case i == start:
			return fmt.Errorf("%w: %s moved the first record kept to %q, which leaves nothing to summarize", ErrNothingToCompact, HookBefore, p.FirstKept)
		case !compaction.ValidCut(walk, i):
			return fmt.Errorf("%w: %s moved the first record kept to %q, not a valid cut", ErrInvalidCompaction, HookBefore, p.FirstKept)
		}
		if msgsSame {
			p.Messages = CloneMessages(msgsOf(raw[start:i]))
		}
		if pinsSame {
			p.Pinned = s.pinnedBefore(raw, i)
		}
	}
	if !pinsSame {
		var owners []string
		for _, id := range p.Pinned {
			if n, ok := s.nodes[id]; !ok || !n.msg {
				return fmt.Errorf("%w: record %q: %s pinned it, no record that carries a message", ErrNoRecord, id, HookBefore)
			}
			if o := s.owner(id); !slices.Contains(owners, o) {
				owners = append(owners, o)
			}
		}
		p.Pinned = owners
	}
	return nil
}

// summarize runs the summary chain (CompactConfig.Summarizers).
// Exhausted, it returns the last error wrapped; nothing is stored.
func (c *CompactConfig) summarize(ctx context.Context, in SummaryInput) (Summary, error) {
	if len(c.Summarizers) == 0 {
		return Summary{}, fmt.Errorf("%w: no summarizer", ErrCompactConfig)
	}
	var last error
	for _, sm := range c.Summarizers {
		for range 2 {
			sum, err := contained(c, HookSummarizer, func() (Summary, error) { return sm.Summarize(ctx, in) })
			rejected := false
			if err == nil && strings.TrimSpace(sum.Text) == "" {
				err = errors.New("the summarizer returned no text")
			}
			if err == nil && c.Check != nil {
				if _, err = contained(c, HookCheck, func() (struct{}, error) { return struct{}{}, c.Check(sum) }); err != nil {
					rejected = true
				}
			}
			if err == nil {
				return sum, nil
			}
			last = err
			if ctx.Err() != nil {
				return Summary{}, last // canceled, or out of time: ask no other
			}
			if !rejected && !errors.Is(err, ErrSummaryTruncated) {
				break
			}
		}
	}
	return Summary{}, fmt.Errorf("every summarizer failed, the last: %w", last)
}

// trimPlan runs the trimmer over the model context and returns the trim
// to write, or ok false when the summary should run: the trimmer
// failed (its error is returned for Failed only when the trim cannot be
// recorded), stubbed nothing, or did not bring the context under the
// line. An estimate that failed is returned (errEstimate).
func (c *CompactConfig) trimPlan(ctx context.Context, s *State) (out Compaction, ok bool, failed error) {
	view := s.modelContext(s.Leaf)
	if len(view) == 0 {
		return Compaction{}, false, nil
	}
	before := msgsOf(view)
	trimmed, err := contained(c, HookTrimmer, func() ([]core.Message, error) { return c.Trimmer.Trim(ctx, CloneMessages(before)) })
	if err != nil || trimmed == nil {
		return Compaction{}, false, nil
	}
	changes, err := compaction.Diff(before, trimmed, func(i int) bool { return view[i].id != "" })
	var bad *compaction.Unrepresentable
	if errors.As(err, &bad) {
		return Compaction{}, false, fmt.Errorf("%w: %s", ErrInvalidCompaction, bad.Detail)
	}
	after, err := c.estimate(trimmed)
	if err != nil {
		return Compaction{}, false, err
	}
	if len(changes) == 0 || after > c.Window-c.reserve() {
		return Compaction{}, false, nil
	}
	tokens, err := c.estimate(before)
	if err != nil {
		return Compaction{}, false, err
	}
	first := ""
	if b := s.boundary(s.Leaf, s.items(s.Leaf)); b.gov != nil {
		first = b.gov.c.FirstKept
	}
	out = Compaction{Leaf: s.Leaf, Reason: journal.CompactTrim, FirstKept: first, TokensBefore: tokens}
	for _, ch := range changes {
		out.Stubs = append(out.Stubs, TrimStub{Record: view[ch.Msg].id, CallID: ch.CallID, Content: ch.Content, IsError: ch.IsError})
	}
	return out, true, nil
}

// pathCounts counts along the path to the leaf: the automatic
// compactions (every reason but manual) and the turns started since the
// latest of them (a manual compaction counts toward neither).
func (s *State) pathCounts() (automatic, turnsSince int) {
	starts := make(map[string]bool, len(s.Turns))
	for _, t := range s.Turns {
		starts[t.Start] = true
	}
	seen := false
	for id := s.Leaf; id != ""; id = s.node(id).parent {
		if c, ok := s.compacts[id]; ok {
			if c.c.Reason != journal.CompactManual {
				seen = true
				automatic++
			}
			continue
		}
		if !seen && starts[id] {
			turnsSince++
		}
	}
	if !seen {
		turnsSince = int(^uint(0) >> 1)
	}
	return automatic, turnsSince
}

// measured is the trigger's signal at the leaf: the provider-reported
// input of the latest model step on the path, and the messages shown
// since it was asked (its answer, its results, what came after). ok is
// false when there is no honest signal: no step on the path, or a
// compaction after it (the report describes the context before it).
func (s *State) measured() (input int64, since []core.Message, ok bool) {
	turn, step := len(s.Turns), 0
	before := func(seq uint64) *ModelStep { // the last model step at seq or before it; seq falls from call to call
		for {
			for ; step > 0; step-- {
				if m := &s.Turns[turn].Models[step-1]; m.Seq <= seq {
					return m
				}
			}
			if turn == 0 {
				return nil
			}
			turn--
			step = len(s.Turns[turn].Models)
		}
	}
	var m *ModelStep
	for id := s.Leaf; m == nil; id = s.node(id).parent {
		if _, ok := s.compacts[id]; ok || id == "" {
			return 0, nil, false
		}
		n := s.node(id).seq
		if m = before(n); m == nil {
			return 0, nil, false
		}
		if m.Seq != n {
			m = nil
		}
	}
	// No compaction came since: what follows the step is shown as recorded.
	for _, it := range s.tail(s.Leaf, m.Seq) {
		if it.seq >= m.Seq && !silent(it.msg) {
			since = append(since, it.msg)
		}
	}
	return m.Response.Usage.InputTokens, since, true
}

// autoCompact is the trigger, before a model step: with a window known
// and an honest signal (measured), when the reported input plus the
// estimated delta crosses window − Reserve (or Trigger says so) and the
// rate limits allow, the trimmer runs first and a trim that fits is
// written; otherwise a summary compaction (reason threshold). A failed
// compaction leaves the session as it was and the step is asked: the
// error reaches Failed only. An estimate that failed is reported once
// (compactFailed) and turns the trigger off for the rest of the wake. So
// does a compaction that ran out of its time (compactTime): the trimmer
// and the summary share one deadline, which under push leaves the model
// call after them its own time. With no time to give, no hook runs and
// that failure is reported.
// The wake's own errors are returned.
func (x *wake) autoCompact() error {
	c := x.w.Compact
	if c == nil || c.Window <= 0 || x.estimateErr != nil || x.compactLate || x.growRoom() < compactRoom(journal.CompactThreshold) {
		return nil
	}
	input, since, ok := x.st.measured()
	if !ok {
		return nil
	}
	estimated, err := c.estimate(since)
	if err != nil {
		x.compactFailed(journal.CompactThreshold, err)
		return nil
	}
	in := TriggerInput{LastInput: input, Estimated: estimated, Window: c.Window, Reserve: c.reserve()}
	fire := compaction.FiresAt(in)
	if c.Trigger != nil {
		fire, _ = contained(c, HookTrigger, func() (bool, error) { return c.Trigger(in), nil })
	}
	if !fire {
		return nil
	}
	automatic, turns := x.st.pathCounts()
	if (c.MaxPerSession > 0 && automatic >= c.MaxPerSession) || (c.MinTurnsBetween > 0 && turns < c.MinTurnsBetween) {
		return nil
	}
	by, ok := x.compactTime(x.w.ModelTimeout)
	if !ok {
		x.compactFailed(journal.CompactThreshold, errCompactLate)
		return nil
	}
	if c.Trimmer != nil {
		t, ok, failed, err := x.leased(by, func(ctx context.Context) (Compaction, bool, error) { return c.trimPlan(ctx, &x.st) })
		if err == nil && failed == nil && ok {
			failed = x.st.writable(t)
		}
		switch {
		case err != nil:
			return err
		case failed != nil:
			x.compactFailed(journal.CompactTrim, failed)
			if x.estimateErr != nil || x.compactLate {
				return nil // the summary needs the estimate and the time too
			}
		case ok:
			return x.writeCompaction(t, nil)
		}
	}
	return x.compactNow(journal.CompactThreshold, false, by)
}

// errCompactLate is the failure of an automatic compaction that ran out
// of its time.
var errCompactLate = errors.New("no time left for the compaction (ModelTimeout bounds it, WakeBudget less the model call after it too)")

// compactTime is the deadline, on the worker's clock, of an automatic
// compaction that starts now: a model call's time (Worker.ModelTimeout),
// and under push no more than what the invocation has left less keep.
// The zero time: none. ok false: there is no time left to give it.
func (x *wake) compactTime(keep time.Duration) (by time.Time, ok bool) {
	d := x.w.ModelTimeout
	if x.exec.Push != nil {
		d = min(d, x.remaining()-keep) // push needs a ModelTimeout
		if d <= 0 {
			return time.Time{}, false
		}
	}
	if d <= 0 {
		return time.Time{}, true
	}
	return x.lease.clock.Now().Add(d), true
}

// compactFailed reports a compaction's failure through Failed, and rests
// the trigger after one that ran out of time (compactLate). An
// estimate that failed (errEstimate) is reported once per wake: the wake
// keeps it (estimateErr) and asks the Estimator no more, so a later
// compaction in the wake fails with it unreported.
func (x *wake) compactFailed(reason string, err error) {
	if errors.Is(err, errEstimate) {
		if x.estimateErr != nil {
			return
		}
		x.estimateErr = err
	}
	x.compactLate = x.compactLate || errors.Is(err, errCompactLate)
	x.w.Compact.failed(x.ctx, reason, err)
}

// compactNow plans a summary compaction for reason and writes it. A
// plan that fails reaches Failed (compactFailed; after an estimate that
// failed in this wake the plan is not tried: it fails with that
// estimate's error); with strict it is returned as a
// compactFailure (the overflow re-run ends the turn with it), otherwise
// it is dropped. It runs until by at most (compactTime).
func (x *wake) compactNow(reason string, strict bool, by time.Time) error {
	c := x.w.Compact
	if x.growRoom() < compactRoom(reason) {
		return nil // the step after it would not fit
	}
	if x.w.hit(Boundary{Kind: BCompactBefore}) {
		return ErrKilled
	}
	var plan Compaction
	var failed, err error
	if failed = x.estimateErr; failed == nil {
		plan, _, failed, err = x.leased(by, func(ctx context.Context) (Compaction, bool, error) {
			p, err := c.plan(ctx, &x.st, reason, "")
			return p, true, err
		})
	}
	if err == nil && failed == nil {
		failed = x.st.writable(plan)
	}
	switch {
	case err != nil:
		return err
	case failed != nil:
		x.compactFailed(reason, failed)
		if strict {
			return compactFailure{failed}
		}
		return nil
	}
	if x.w.hit(Boundary{Kind: BCompactAfter}) {
		return ErrKilled
	}
	return x.writeCompaction(plan, nil)
}

// stopCompacted looks for a stop, a cancel of the open turn or a message
// that interrupts it (endsOpenTurn), once after a compaction of this wake
// ran, written or not: it may have taken as long as a model call, and the
// inbox was last read before it. True: the inbox is read again before the
// next plan, which ends the turn; the step's intent stays without an
// answer, as after a call a stop cut off (errModelStopped). When no
// compaction ran it reads nothing. A look that fails tells of none, as in
// stopWaits. The compaction itself is not cut off by a stop, and one
// stored after this look is found as in any model call (respond).
func (x *wake) stopCompacted() bool {
	if !x.compactRan {
		return false
	}
	x.compactRan = false
	stop, err := x.endsOpenTurn()
	if err != nil || !stop {
		return false
	}
	x.inboxStale = true
	return true
}

// compactRoom is the room an automatic compaction needs: its record, then
// the model step it is for (journal.StepRecords: the step's intent, its
// result and the turn's close), so the step a compaction is written for
// is always asked and its answer recorded. The trigger's runs with that
// intent recorded; the overflow re-run records another one after it.
func compactRoom(reason string) int64 {
	if reason == journal.CompactOverflow {
		return 1 + journal.StepRecords()
	}
	return journal.StepRecords()
}

// compactFailure is compactNow's strict failure: the compaction's, not
// the wake's.
type compactFailure struct{ err error }

func (e compactFailure) Error() string { return e.err.Error() }
func (e compactFailure) Unwrap() error { return e.err }

// leased runs fn (hooks, the trimmer, the summary call) while the wake
// keeps its lease, as a model call does: a lost lease or an ended
// context cancels fn and waits for it, and so does the deadline by (zero:
// none), past which fn's failure is errCompactLate. failed is fn's error,
// err the wake's.
func (x *wake) leased(by time.Time, fn func(ctx context.Context) (Compaction, bool, error)) (c Compaction, ok bool, failed, err error) {
	if err := x.lease.keep(); err != nil {
		return Compaction{}, false, nil, err
	}
	cctx, cancel := context.WithCancelCause(x.ctx)
	defer cancel(nil)
	if !by.IsZero() {
		if !x.lease.clock.Now().Before(by) { // the trimmer took it all
			return Compaction{}, false, errCompactLate, nil
		}
		t := x.lease.clock.TimerAt(by)
		defer t.Stop()
		go func() {
			select {
			case <-t.C():
				cancel(errCompactLate)
			case <-cctx.Done():
			}
		}()
	}
	x.compactRan = true
	type res struct {
		c   Compaction
		ok  bool
		err error
	}
	ch := make(chan res, 1)
	go func() {
		r := res{err: fmt.Errorf("the compaction: %w", errGoexit)} // unless it returns
		defer func() { ch <- r }()
		r.c, r.ok, r.err = fn(cctx)
	}()
	r, err := await(x.lease, ch)
	if err != nil {
		cancel(nil)
		<-ch
		return Compaction{}, false, nil, err
	}
	if r.err != nil && x.ctx.Err() != nil {
		return Compaction{}, false, nil, context.Cause(x.ctx)
	}
	if r.err != nil && errors.Is(context.Cause(cctx), errCompactLate) {
		r.err = errCompactLate
	}
	return r.c, r.ok, r.err, nil
}

// writeCompaction appends c's record (consuming row, when given, with
// the sender as Actor), then runs After. A plan the record caps
// refuse is a failure (Failed), not the wake's error.
func (x *wake) writeCompaction(c Compaction, row *journal.InboxRow) error {
	in := ""
	if row != nil {
		in = inputID(*row)
	}
	h, p, err := c.parts(in)
	if err != nil {
		if x.w.Compact != nil {
			x.compactFailed(c.Reason, err)
		}
		return nil
	}
	r, err := x.randomRecord(journal.KindCompaction, "", "", 0, true, h, p)
	if err != nil {
		return err
	}
	b := journal.Batch{Records: []journal.Record{r}}
	if row != nil {
		r.Actor = actorOf(row.From, "")
		b = journal.Batch{Records: []journal.Record{r}, Consume: []uint64{row.Seq}}
	}
	if err := x.append(b, ""); err != nil {
		return err
	}
	if a := x.w.Compact; a != nil && a.After != nil {
		c.ID = r.ID
		_, _ = contained(a, HookAfter, func() (struct{}, error) { a.After(x.ctx, c); return struct{}{}, nil })
	}
	return nil
}

// compactRow is a compaction row's head: the leaf its plan was made at.
type compactRow struct {
	Leaf string `json:"leaf,omitempty"`
}

// compactRowOK reports a compaction row that applies: between turns
// (Plan checked), on the leaf it was made for, of any reason but
// overflow (the overflow re-run's alone: Turn.Asks reads it), writable
// and within the caps.
func (s *State) compactRowOK(r journal.InboxRow) bool {
	var h compactRow
	var c Compaction
	if decodeHead(r.Head, &h) != nil || json.Unmarshal(r.Payload, &c) != nil || h.Leaf != s.Leaf || c.Leaf != s.Leaf ||
		c.Reason == journal.CompactOverflow {
		return false
	}
	_, _, err := c.parts(inputID(r))
	return err == nil && s.writable(c) == nil
}

// consumeCompaction consumes a compaction row (Plan judged it) into its
// record.
func (x *wake) consumeCompaction(row journal.InboxRow) error {
	var c Compaction
	if err := json.Unmarshal(row.Payload, &c); err != nil {
		return err
	}
	return x.writeCompaction(c, &row)
}

// PreviewCompaction computes the session's next compaction with cfg at
// its leaf, without writing anything: the cut, the range, the summary
// (the summarizer is called here), the fields a record would hold. A
// session whose tail fits inside KeepRecent is ErrNothingToCompact; a
// Before hook's Cancel, ErrCompactCanceled. Failed is not run: a dry
// run writes nothing. It reads the session (Inbox.Store).
func (in Inbox) PreviewCompaction(ctx context.Context, k journal.SessionKey, cfg CompactConfig, opts ...CompactOption) (Compaction, error) {
	var call compactCall
	for _, o := range opts {
		if o != nil {
			o(&call)
		}
	}
	var s State
	if err := in.held(ctx, k, "", false, func(v *State) { s = v.Clone() }); err != nil {
		return Compaction{}, err
	}
	return cfg.plan(ctx, &s, journal.CompactManual, call.instructions)
}

// Compact plans the session's next compaction with cfg (reason manual)
// and offers it, and returns the plan it offered: the writer appends
// its record if the leaf has not moved since, and the model context is
// the summary, the pinned records, then the records from its first kept
// one. It is a between-turns call: ErrBusy while a turn is open or an
// input waits. A failure past the refusals reaches cfg.Failed.
func (in Inbox) Compact(ctx context.Context, k journal.SessionKey, from Sender, key string, cfg CompactConfig, opts ...CompactOption) (Compaction, journal.InboxRow, error) {
	if _, err := digest(RowCompaction, from, key); err != nil {
		return Compaction{}, journal.InboxRow{}, err
	}
	var call compactCall
	for _, o := range opts {
		if o != nil {
			o(&call)
		}
	}
	var s State
	if err := in.held(ctx, k, "", true, func(v *State) { s = v.Clone() }); err != nil {
		return Compaction{}, journal.InboxRow{}, err
	}
	c, err := cfg.plan(ctx, &s, journal.CompactManual, call.instructions)
	if err == nil {
		err = s.writable(c)
	}
	if err != nil {
		cfg.failed(ctx, journal.CompactManual, err)
		return Compaction{}, journal.InboxRow{}, err
	}
	row, err := in.offerCompaction(ctx, k, from, key, c)
	if err != nil {
		return Compaction{}, journal.InboxRow{}, err
	}
	return c, row, nil
}

// ApplyCompaction offers c, a plan PreviewCompaction (or the host)
// made, as the session's next compaction: the writer appends it if the
// leaf is still c.Leaf when it takes the row; otherwise the row is
// evidence. An empty Reason is manual; reason overflow is the overflow
// re-run's alone (Turn.Asks reads it), so it is ErrInvalidCompaction. A
// plan that does not fit the session now is ErrInvalidCompaction (or
// ErrNothingToCompact); a busy session, ErrBusy.
func (in Inbox) ApplyCompaction(ctx context.Context, k journal.SessionKey, from Sender, key string, c Compaction) (journal.InboxRow, error) {
	if _, err := digest(RowCompaction, from, key); err != nil {
		return journal.InboxRow{}, err
	}
	switch c.Reason {
	case "":
		c.Reason = journal.CompactManual
	case journal.CompactOverflow:
		return journal.InboxRow{}, fmt.Errorf("%w: reason %s is the overflow re-run's alone", ErrInvalidCompaction, journal.CompactOverflow)
	}
	var s State
	if err := in.held(ctx, k, "", true, func(v *State) { s = v.Clone() }); err != nil {
		return journal.InboxRow{}, err
	}
	if err := s.writable(c); err != nil {
		return journal.InboxRow{}, err
	}
	return in.offerCompaction(ctx, k, from, key, c)
}

func (in Inbox) offerCompaction(ctx context.Context, k journal.SessionKey, from Sender, key string, c Compaction) (journal.InboxRow, error) {
	if _, _, err := c.parts(""); err != nil {
		return journal.InboxRow{}, err
	}
	d, err := digest(RowCompaction, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	c.ID = ""
	p, err := journal.Marshal(c)
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowCompaction, d, "", 0, compactRow{Leaf: c.Leaf}, p)
}

// Uncompact offers a branch back to before the latest compaction on the
// leaf's path, a summary or a trim, whichever is latest: a leaf record
// to the compaction's parent, nothing rewritten. The model context is
// what it was before it; the compaction and what followed stay, off
// the path. Branch's rules apply (ErrBusy); with no compaction on the
// path it is ErrNoRecord.
func (in Inbox) Uncompact(ctx context.Context, k journal.SessionKey, from Sender, key string) (journal.InboxRow, error) {
	target, found := "", false
	if err := in.held(ctx, k, "", true, func(s *State) {
		for id := s.Leaf; id != "" && !found; id = s.node(id).parent {
			if _, found = s.compacts[id]; found {
				target = s.parentOf(id)
			}
		}
	}); err != nil {
		return journal.InboxRow{}, err
	}
	if found {
		return in.Branch(ctx, k, from, key, target)
	}
	return journal.InboxRow{}, fmt.Errorf("%w: compaction on the leaf's path", ErrNoRecord)
}
