package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// A run's prompt (ADR 0040). With Worker.Prompt set, the instructions of
// a run are made once, when it starts, from the values set for it, and
// stored in its turn start: every model call of the run, in any wake and
// on any worker, is sent that text. The start's head names the prompt and
// its version; the values, the defaults used and the text are in its
// payload alone, so an erase removes them.

// Sizes of a prompt's stored parts. A run over one ends failed
// (ErrPrompt).
const (
	// MaxPromptBytes caps the text made for a run.
	MaxPromptBytes = 256 << 10
	// MaxValuesBytes caps the values set for a run as JSON, and those of
	// one message, its nulls not counted: clearing always fits.
	MaxValuesBytes = 64 << 10
)

// ErrPrompt is the cause of a run whose instructions could not be made:
// it ends failed before any model call (EndModelError, cause code
// "prompt"). Values a send cannot carry match it too. Its text names
// values, never what they hold.
var ErrPrompt = sentinel.New("the run's instructions could not be made")

// Values are a prompt's values by name, each a JSON string, number, true
// or false. In a message null clears the name; the values set for a run
// (State.setValues, Turn.Values) hold no null. Never changed in place.
type Values map[string]json.RawMessage

// null reports a value that clears its name.
func null(v json.RawMessage) bool { return string(bytes.TrimSpace(v)) == "null" }

// check refuses a value a prompt cannot hold: one with no name, or that
// is an object, a list or no JSON.
func (v Values) check() error {
	for _, name := range slices.Sorted(maps.Keys(v)) {
		if name == "" || !utf8.ValidString(name) {
			return fmt.Errorf("a value has no usable name: %q", name)
		}
		if !scalar(v[name]) {
			return fmt.Errorf("value %q is not text, a number, true, false or null", name)
		}
	}
	return nil
}

// scalar reports the JSON of a text, a number, true, false or null.
func scalar(v json.RawMessage) bool {
	b := bytes.TrimSpace(v)
	return json.Valid(b) && b[0] != '{' && b[0] != '['
}

// over reports values above MaxValuesBytes as JSON.
func (v Values) over() (bool, error) {
	b, err := journal.Marshal(v)
	return len(b) > MaxValuesBytes, err
}

// merge gives v what a later message sent: a null clears its name, always;
// the other values replace, unless v would then be over MaxValuesBytes:
// it takes none of them and reports it.
func (v Values) merge(sent Values) (over bool) {
	for name, b := range sent {
		if null(b) {
			delete(v, name)
		}
	}
	names := sent.set()
	if len(names) == 0 {
		return false
	}
	before := maps.Clone(v)
	for _, name := range names {
		v[name] = sent[name]
	}
	if tooBig, err := v.over(); err != nil || tooBig {
		clear(v)
		maps.Copy(v, before)
		return true
	}
	return false
}

// RunPrompt is the prompt of a worker's sessions (Worker.Prompt): the
// engine asks it for the text of each run that starts. Its functions run
// on the wake's goroutine and have no time limit: they compute, and must
// not block or do I/O. What their values hold is not to be written to.
type RunPrompt struct {
	// Name and Version name the prompt and its version id in heads: valid
	// UTF-8, never empty, and short, as package prompt makes them.
	Name, Version string
	// Declares names the values the prompt declares: what a child whose
	// prompt it is gets from its parent (ChildPrompt, Delegate). Worker.Prompt
	// need not set it.
	Declares []string
	// Takes is nil when the prompt can use v (no null) under name: an error
	// only for a name it declares with another type. The error names the
	// value and the type wanted, never what v holds. nil: always.
	Takes func(name string, v json.RawMessage) error
	// Make makes the text from the values set for the run, less those the
	// prompt does not take: they count as not set. An error, a required
	// value missing, ends the run failed. Its text names values and never
	// holds one. other names those left out, sorted, so that it can tell one
	// set with another type from one missing.
	Make func(set Values, other []string) (PromptText, error)
}

// PromptText is the instructions made for one run.
type PromptText struct {
	System string // the text, sent as it is with every model call of the run
	// Defaults are the declared defaults the text used.
	Defaults Values
	// Unused names the values of the run the prompt does not declare.
	// They stay set.
	Unused []string
}

// Why a value of a session is not used for a run, as Worker.PromptUnused
// is told.
const (
	UnusedUndeclared = "the prompt does not declare it"
	UnusedType       = "it came with an earlier message and the prompt declares another type"
	UnusedShape      = "it came with a steered message and is not text, a number, true or false"
	UnusedSize       = "it came with a message that takes the set values over their size limit"
	UnusedNoPrompt   = "the program has no prompt for the session (thread.Instructions)"
)

// HookPrompt is the word Worker.Panicked is told a panic of
// Worker.Prompt's functions under. The value it is told names the panic's type
// alone: a panic of a prompt may hold a value.
const HookPrompt = "the prompt"

// maxPromptError bounds the text of an error of Worker.Prompt a turn's end
// stores, in bytes.
const maxPromptError = 4 << 10

// set is what a turn start, an adopt or a steer brings to the set values:
// all of them (full, one with a prompt), or those one message sent.
type set struct {
	values Values
	full   bool
	steer  bool
	// bad names what the message sent in a shape this weft does not know,
	// "" when its values are no object. A run it starts under a prompt
	// fails; no other reader minds it.
	bad []string
}

// skipped are the values of earlier messages a run does not use: the
// names by reason (Unused constants).
type skipped map[string][]string

func (k skipped) add(why string, names ...string) {
	if k != nil && len(names) > 0 {
		k[why] = append(k[why], names...)
	}
}

// setValues are the values set for a run that would start after the record
// leaf: those of the newest run start on its line, with what the messages
// steered in after it sent. A run on another branch, a message that
// waits and one dropped before its run started do not count. Never nil,
// the caller's own map. takes reports what the run's prompt takes (nil:
// all), and skip is told what is left out. A start with a prompt holds
// the whole set, so the walk back ends at the first. Over it, in record
// order, what each message sent since: its nulls, then its other values
// unless they take the set over the cap. A value the prompt does not take
// is left out when it would hide one it takes; else it stays set, unused,
// for a version that takes it.
func (s *State) setValues(leaf string, takes func(string, json.RawMessage) bool, skip skipped) Values {
	var sent []set
	for id := leaf; id != ""; id = s.parentOf(id) {
		if v, ok := s.sets[id]; ok {
			if sent = append(sent, v); v.full {
				break
			}
		}
	}
	out := Values{}
	for _, v := range slices.Backward(sent) {
		if v.full {
			out = maps.Clone(v.values)
			if out == nil {
				out = Values{}
			}
			continue
		}
		if v.steer {
			skip.add(UnusedShape, v.bad...)
		}
		use := overlay(out, v, takes, skip)
		if out.merge(use) {
			skip.add(UnusedSize, use.set()...)
		}
	}
	return out
}

// overlay is what v, sent by a message older than the prompt, brings over
// the values out set before it: all of it but a value the prompt does not
// take that would hide one it takes (setValues).
func overlay(out Values, v set, takes func(string, json.RawMessage) bool, skip skipped) Values {
	use := maps.Clone(v.values)
	for _, name := range slices.Sorted(maps.Keys(use)) {
		if takes == nil || null(use[name]) || takes(name, use[name]) {
			continue
		}
		if before, ok := out[name]; ok && takes(name, before) {
			delete(use, name)
			skip.add(UnusedType, name)
		} else if v.steer {
			skip.add(UnusedType, name) // no run of its own said so
		}
	}
	return use
}

// childValues are the values a child whose prompt is p gets from a run of
// its parent, whose set values and used defaults these are: those p
// declares, the default winning, as it did in the run's own text. A name
// the run has no value for is left out, and so is one whose value p takes
// for another type (other): it counts as not set, as in a run of the
// parent's own. out is nil for none.
func childValues(p *RunPrompt, set, defaults Values) (out Values, other []string) {
	for _, name := range p.Declares {
		v, ok := defaults[name]
		if !ok {
			if v, ok = set[name]; !ok {
				continue
			}
		}
		if p.Takes != nil && p.Takes(name, v) != nil {
			other = append(other, name)
			continue
		}
		if out == nil {
			out = Values{}
		}
		out[name] = v
	}
	slices.Sort(other)
	return out, other
}

// lastRun is the newest run started on the current branch, nil when there
// is none.
func (s *State) lastRun() *Turn {
	starts := make(map[string]*Turn, len(s.Turns))
	for i := range s.Turns {
		starts[s.Turns[i].Start] = &s.Turns[i]
	}
	for id := s.Leaf; id != ""; id = s.parentOf(id) {
		if t := starts[id]; t != nil {
			return t
		}
	}
	return nil
}

// valuesFor are the values a delegation by code gets for p, its child's
// prompt, from the newest run on the current branch: the values set at its
// start, which for one that ended without a text are those the next run
// goes on with, and the defaults it used. other names those left out for
// their type (childValues).
func (s *State) valuesFor(p *RunPrompt) (out Values, other []string) {
	t := s.lastRun()
	if t == nil {
		return nil, nil
	}
	return childValues(p, s.setValues(t.Start, nil, nil), t.Defaults)
}

// refuses is why a run under p could not start from v, the values a
// delegation gets, and other, the names left out for their type; it matches
// ErrInboxInput and ErrPrompt. nil: it can.
func (p *RunPrompt) refuses(v Values, other []string) error {
	if _, err := p.Make(v, other); err != nil {
		return fmt.Errorf("%w: %w: prompt %q: %w (a delegation gets its values from the session's newest run)", ErrInboxInput, ErrPrompt, p.Name, err)
	}
	return nil
}

// set names the values of v that are no null, sorted.
func (v Values) set() []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(v)) {
		if !null(v[name]) {
			out = append(out, name)
		}
	}
	return out
}

// sends keeps what record id brings to the set values.
func (s *State) sends(id string, v set) {
	if len(v.values) == 0 && !v.full && len(v.bad) == 0 {
		return
	}
	if s.sets == nil {
		s.sets = map[string]set{}
	}
	s.sets[id] = v
}

// sentOf reads the values member of a message payload. One this weft
// does not know the shape of is no damage: a later weft's front end may
// have sent it, and no reader level guards a message.
func sentOf(payload []byte) set {
	if !bytes.Contains(payload, []byte(`"values"`)) {
		return set{} // most messages: not decoded twice
	}
	var m map[string]json.RawMessage
	var v Values
	if json.Unmarshal(payload, &m) != nil || m["values"] != nil && json.Unmarshal(m["values"], &v) != nil {
		return set{bad: []string{""}}
	}
	var out set
	for _, name := range slices.Sorted(maps.Keys(v)) {
		if name != "" && scalar(v[name]) {
			continue
		}
		out.bad = append(out.bad, name)
		delete(v, name)
	}
	if len(v) > 0 {
		out.values = v
	}
	return out
}

// valuesOf decodes the values or defaults of a record with a prompt.
func valuesOf(b json.RawMessage) (Values, error) {
	var v Values
	if b == nil {
		return nil, nil
	}
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, errors.New("values are not an object") // never what it holds
	}
	for name, b := range v {
		if null(b) {
			return nil, fmt.Errorf("value %q of a run is null", name)
		}
	}
	if len(v) == 0 {
		return nil, nil
	}
	return v, v.check()
}

// promptOf decodes what a turn start or adopt whose head names the prompt
// ref stores of it: all the values set, the defaults used and the text.
func promptOf(ref *journal.PromptRef, payload []byte) (values, defaults Values, system string, err error) {
	if ref.Name == "" || ref.Version == "" {
		return nil, nil, "", errors.New("a prompt with no name or no version")
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, nil, "", err
	}
	var text *string
	if json.Unmarshal(m["system"], &text) != nil || text == nil {
		return nil, nil, "", errors.New("a prompt with no text")
	}
	if values, err = valuesOf(m["values"]); err != nil {
		return nil, nil, "", err
	}
	if defaults, err = valuesOf(m["defaults"]); err != nil {
		return nil, nil, "", err
	}
	return values, defaults, *text, nil
}

// withMembers is the message payload with each of set as a top-level
// member, in place of one it has (nil: removed), the members in name
// order. Every other member keeps its bytes.
func withMembers(payload []byte, set map[string]any) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(payload, &m); err != nil {
		return nil, err
	}
	for name, v := range set {
		delete(m, name)
		if v == nil {
			continue
		}
		b, err := journal.Marshal(v)
		if err != nil {
			return nil, err
		}
		m[name] = b
	}
	var out bytes.Buffer
	for i, name := range slices.Sorted(maps.Keys(m)) {
		sep := byte(',')
		if i == 0 {
			sep = '{'
		}
		out.WriteByte(sep)
		key, err := journal.Marshal(name)
		if err != nil {
			return nil, err
		}
		out.Write(key)
		out.WriteByte(':')
		out.Write(m[name])
	}
	out.WriteByte('}')
	return out.Bytes(), nil
}

// member is v as withMembers takes it: none when empty.
func member(v Values) any {
	if len(v) == 0 {
		return nil
	}
	return v
}

// valuesPayload is a message payload carrying values; the payload as it
// is for none. Values a prompt cannot hold are ErrInboxInput and
// ErrPrompt.
func valuesPayload(payload []byte, values Values) ([]byte, error) {
	if len(values) == 0 {
		return payload, nil
	}
	if err := values.check(); err != nil {
		return nil, fmt.Errorf("%w: %w: %w", ErrInboxInput, ErrPrompt, err)
	}
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if !utf8.Valid(values[name]) {
			return nil, fmt.Errorf("%w: %w: value %q is not valid UTF-8", ErrInboxInput, ErrPrompt, name)
		}
	}
	switch over := (Values{}).merge(values); {
	case over:
		return nil, fmt.Errorf("%w: %w: the values are over %d bytes as JSON", ErrInboxInput, ErrPrompt, MaxValuesBytes)
	}
	return withMembers(payload, map[string]any{"values": values})
}

// SystemID is the id a model result keeps of the instructions of a run
// with a prompt (journal.ReqHashes.Sys): a hash over what made them, the
// prompt's version id, the run's id and the prompt snippets of the tools
// in tool order (Tool.Prompt, those that have one), and never of the
// text, which holds the run's values. Two steps of one session with one id
// were sent the same text; a fork keeps the run's id and its text, or, made
// before the text was, may store another under that id.
func SystemID(version, run string, snippets []string) string {
	b, _ := journal.Marshal(struct {
		Prompt   string   `json:"prompt"`
		Run      string   `json:"run"`
		Snippets []string `json:"snippets,omitempty"`
	}{version, run, snippets}) // plain strings: never fails
	return journal.ChainHash(b)
}

// systemID is SystemID of the turn t under the worker's tools.
func (w *Worker) systemID(t *Turn) string {
	var snippets []string
	for _, tool := range w.Tools {
		if tool.Prompt != "" {
			snippets = append(snippets, tool.Prompt)
		}
	}
	return SystemID(t.Prompt.Version, t.ID, snippets)
}

// stamp is the worker's stamp for a run with ref's prompt, nil for one
// with none (Worker.StampFor), made once in a wake.
func (x *wake) stamp(ref *journal.PromptRef) journal.Stamp {
	var key journal.PromptRef // a prompt has a name: the zero key is none
	if ref != nil {
		key = *ref
	}
	st, ok := x.stamps[key]
	if !ok {
		st = x.w.StampFor(ref)
		if x.stamps == nil {
			x.stamps = map[journal.PromptRef]journal.Stamp{}
		}
		x.stamps[key] = st
	}
	return st
}

// startRecords is the one place a turn start is written: q's, on the
// line that ends at leaf. With Worker.Prompt the start stores the prompt,
// the values set for the run and the text made from them. When the text
// cannot be made or stored, the turn starts with no prompt and its end,
// EndModelError with the cause ErrPrompt and the prompt's name and
// version in its head, follows in the same append (the row or the reserve
// held room for both), so no wake asks the model or makes the text again.
// A turn canceled before it started gets a plain start: the next plan
// ends it canceled.
func (x *wake) startRecords(q Queued, leaf string) ([]journal.Record, error) {
	if x.w.Prompt == nil || x.st.Canceled[q.TurnID] {
		if x.w.Prompt == nil {
			x.tellNoPrompt(sentOf(q.Input), leaf)
		}
		r, err := x.startRecord(q, nil, q.Input)
		return []journal.Record{r}, err
	}
	sent := sentOf(q.Input)
	made, refuse, why := x.makePrompt(q.Input, sent, leaf, false)
	if why == nil {
		r, err := x.startRecord(q, made.ref, made.payload)
		if err != nil {
			return nil, err
		}
		if why = r.Validate(); why == nil {
			x.tellUnused(made)
			return []journal.Record{r}, nil
		}
		why = x.promptError(why)
	}
	if err := x.ctx.Err(); err != nil {
		return nil, err // the wake was cut off, which says nothing of the prompt
	}
	payload := q.Input
	if len(refuse)+len(sent.bad) > 0 {
		kept := maps.Clone(sent.values)
		for _, name := range refuse {
			delete(kept, name)
		}
		var err error
		if payload, err = withMembers(payload, map[string]any{"values": member(kept)}); err != nil {
			return nil, err
		}
	}
	start, err := x.startRecord(q, nil, payload)
	if err != nil {
		return nil, err
	}
	end, err := x.endRecord(journal.TurnEndHead{TurnID: q.TurnID, Reason: EndModelError, Causes: causeCodes(ErrPrompt), Prompt: x.w.Prompt.ref()}, promptPayload(why))
	return []journal.Record{start, end}, err
}

// promptPayload is the payload of the end of a turn whose instructions
// could not be made: why, as ErrPrompt.
func promptPayload(why error) []byte {
	if !errors.Is(why, ErrPrompt) {
		why = fmt.Errorf("%w: %w", ErrPrompt, why)
	}
	text := why.Error()
	if len(text) > maxPromptError {
		text = strings.ToValidUTF8(text[:maxPromptError], "") + "..."
	}
	return errorPayload(errors.New(text))
}

// madePrompt is what a record stores of the prompt of a run.
type madePrompt struct {
	ref     *journal.PromptRef
	payload []byte
	unused  skipped
}

// tellUnused tells the host the values the run does not use, one line for
// each reason.
func (x *wake) tellUnused(made madePrompt) {
	if x.w.PromptUnused == nil {
		return
	}
	for _, why := range []string{UnusedShape, UnusedType, UnusedSize, UnusedUndeclared} {
		if names := made.unused[why]; len(names) > 0 {
			x.w.PromptUnused(made.ref.Name, why, slices.Compact(slices.Sorted(slices.Values(names))))
		}
	}
}

// tellNoPrompt tells the host, for a run that starts after leaf in a
// program with no prompt, the names of the values its message brought
// (sent) and those steered in since the run before. Earlier runs told
// theirs.
func (x *wake) tellNoPrompt(sent set, leaf string) {
	if x.w.PromptUnused == nil || len(sent.values) == 0 && len(x.st.sets) == 0 {
		return
	}
	names := sent.values.set()
	for id := leaf; id != ""; id = x.st.parentOf(id) {
		if v, ok := x.st.sets[id]; ok && v.steer {
			names = append(names, v.values.set()...)
		}
		if slices.ContainsFunc(x.st.Turns, func(t Turn) bool { return t.Start == id }) {
			break
		}
	}
	if slices.Sort(names); len(names) > 0 {
		x.w.PromptUnused("", UnusedNoPrompt, slices.Compact(names))
	}
}

// tellPromptFailed tells the host of each turn in recs, just stored, that
// ended because its text could not be made.
func (x *wake) tellPromptFailed(recs []journal.Record) {
	for _, r := range recs {
		var h journal.TurnEndHead
		if r.Kind != journal.KindTurn || r.Phase != journal.PhaseEnd || decodeHead(r.Head, &h) != nil || h.Prompt == nil || x.w.PromptFailed == nil {
			continue
		}
		var why struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(r.Payload.Inline, &why) // promptPayload's own
		x.w.PromptFailed(h.TurnID, *h.Prompt, why.Error)
	}
}

// makePrompt makes a run's instructions with Worker.Prompt, from the
// values set at the record leaf and those the run's own message sent
// over them, and adds what is stored of them to base, a message or an
// empty object. On a failure (why) refuse names the sent values that do
// not enter the set: those the prompt does not take, and all but the
// nulls when they take the set over its cap. older says that the message
// was sent before the prompt: a value the prompt does not take is no
// failure then (overlay).
func (x *wake) makePrompt(base []byte, sent set, leaf string, older bool) (made madePrompt, refuse []string, why error) {
	made.unused = skipped{}
	p := x.w.Prompt
	defer func() {
		if why != nil {
			why = x.promptError(why)
		}
	}()
	judge := func(string, json.RawMessage) error { return nil }
	if p.Takes != nil {
		judge = func(name string, v json.RawMessage) (no error) {
			if err := x.hook(func() error { no = p.Takes(name, v); return nil }); err != nil {
				if why == nil {
					why = err
				}
				return err
			}
			return no
		}
	}
	takes := func(name string, v json.RawMessage) bool { return judge(name, v) == nil }
	values := x.st.setValues(leaf, takes, made.unused)
	good := maps.Clone(sent.values)
	if older {
		good = overlay(values, sent, takes, made.unused)
	}
	var wrong []string // why, for each name refused
	for _, name := range good.set() {
		if no := judge(name, good[name]); no != nil && !older {
			refuse, wrong = append(refuse, name), append(wrong, no.Error())
			delete(good, name)
		}
	}
	over := values.merge(good)
	if over {
		refuse = sent.values.set()
	}
	switch {
	case why != nil:
		// Nothing was judged: what the prompt said before it failed is no
		// word on the message's values.
		if !over {
			refuse = nil
		}
		return made, refuse, why
	case len(sent.bad) > 0:
		return made, refuse, fmt.Errorf("the message sent values of a shape this weft does not know: %q", sent.bad)
	case over:
		return made, refuse, fmt.Errorf("the values set for the run would be over %d bytes as JSON", MaxValuesBytes)
	case len(refuse) > 0:
		return made, refuse, errors.New(strings.Join(wrong, "; "))
	}
	usable := maps.Clone(values)
	var other []string // set under a version that declared another type
	for _, name := range values.set() {
		if !takes(name, values[name]) {
			other = append(other, name)
			delete(usable, name)
		}
	}
	if why != nil {
		return made, nil, why
	}
	var text PromptText
	if why = x.hook(func() (err error) { text, err = p.Make(usable, other); return err }); why != nil {
		return made, nil, why
	}
	switch {
	case !utf8.ValidString(text.System):
		return made, nil, errors.New("the text is not valid UTF-8")
	case len(text.System) > MaxPromptBytes:
		return made, nil, fmt.Errorf("the text is %d bytes, over the %d-byte cap", len(text.System), MaxPromptBytes)
	}
	made.unused.add(UnusedType, other...)
	made.unused.add(UnusedUndeclared, text.Unused...)
	made.ref = p.ref()
	made.payload, why = withMembers(base, map[string]any{"values": member(values), "defaults": member(text.Defaults), "system": text.System})
	if why == nil {
		// What the fold would refuse is never written.
		_, _, _, why = promptOf(made.ref, made.payload)
	}
	return made, nil, why
}

// promptError is why, with the prompt and the session it is about.
func (x *wake) promptError(why error) error {
	return fmt.Errorf("prompt %q of session %q: %w", x.w.Prompt.Name, x.k, why)
}

// ref is p as heads name it.
func (p *RunPrompt) ref() *journal.PromptRef {
	return &journal.PromptRef{Name: p.Name, Version: p.Version}
}

// hook runs one call into the prompt; a panic is its error.
func (x *wake) hook(call func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			what := fmt.Sprintf("a panic of type %T", p)
			x.w.panicked(HookPrompt, what)
			err = errors.New("making the text ended in " + what)
		}
	}()
	return call()
}
