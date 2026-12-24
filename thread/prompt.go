package thread

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
	"weak"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/prompt"
)

// Instructions returns the DefineOption that makes the instructions of
// each run of the definition's sessions from p, a prompt file
// (prompt.Load), and the values set for the session (Values):
//
//	support, err := prompt.Load(files, "prompts/support.md")
//	def, err := thread.Define("support", agent, thread.Instructions(support))
//
// The text is made once, when a run starts, and stored with it: every
// model call of the run is sent it, over approvals, restarts and deploys.
// A program with a changed file gives the new text to the runs that start
// after it. A run whose text cannot be made, a value being missing, ends
// failed with ErrPrompt before any model call. Result and Entry name the
// prompt and the version a run used, or could not use, and a log line
// names a failed one.
//
// A Subagent whose definition has a prompt gets the values that prompt
// declares, by name, from the run that calls it: those set for the run and
// the defaults its text used, recorded with the call. The model neither
// fills nor sees them. For a name the run has no value for, or one of a
// type the subagent's prompt does not take, the subagent's default counts;
// without one the subagent's run fails with ErrPrompt, and the parent's
// model is told. Delegate copies them from the session's newest run.
//
// Define refuses a nil prompt, an agent that has weft.Instructions too,
// and a subagent whose prompt requires a value that p does not declare, or
// declares any value of p's with another type.
func Instructions(p *prompt.Prompt) DefineOption {
	return defineFunc(func(c *defineConfig) {
		switch {
		case p == nil:
			c.refuse(nil, "Instructions: nil prompt")
		case p.Version() == "":
			c.refuse(nil, "Instructions: the prompt was not made by prompt.Load or prompt.Parse")
		}
		c.run.prompt = p
	})
}

// checkPrompts checks d's prompt against its agent's instructions and its
// subagents' prompts.
func (d *Definition) checkPrompts() *treeRefusal {
	if d.run.prompt != nil && d.agent.Instructions() != "" {
		return &treeRefusal{msg: "Instructions: the agent has weft.Instructions too: keep one"}
	}
	for _, h := range d.subagents {
		if h.def.run.prompt == nil {
			continue
		}
		its := fmt.Sprintf("Subagent %q: its prompt %q", h.name, h.def.run.prompt.Name())
		for _, v := range h.def.run.prompt.Values() {
			var own prompt.Value
			ok := false
			if d.run.prompt != nil {
				own, ok = declared(d.run.prompt, v.Name)
			}
			switch {
			case ok && own.Type != v.Type:
				return &treeRefusal{msg: fmt.Sprintf("%s declares the value %q a %s, and the prompt %q a %s", its, v.Name, v.Type, d.run.prompt.Name(), own.Type)}
			case ok || v.Default != nil:
			case d.run.prompt == nil:
				return &treeRefusal{msg: fmt.Sprintf("%s needs the value %q, and this definition has no prompt", its, v.Name)}
			default:
				return &treeRefusal{msg: fmt.Sprintf("%s needs the value %q, which the prompt %q does not declare", its, v.Name, d.run.prompt.Name())}
			}
		}
	}
	return nil
}

// declared is p's declaration of name.
func declared(p *prompt.Prompt, name string) (prompt.Value, bool) {
	vs := p.Values()
	i := slices.IndexFunc(vs, func(v prompt.Value) bool { return v.Name == name })
	if i < 0 {
		return prompt.Value{}, false
	}
	return vs[i], true
}

// Values returns the SendOption that sets values of the session's prompt
// (Instructions) with a message. They count from the run the message
// starts and stay set for the runs after it, so a later message sends only
// what changes. A nil value clears one: then its default counts. In a
// message steered into an open run (BusySteer) they count from the next
// run on.
//
// A value is a string, a bool, a number (any Go integer or float type, or
// a json.Number) or nil, as prompt.Value.Check takes it. Two Values in one
// Send merge name by name, the later over the earlier. Send copies the
// map. An empty one sets nothing.
//
// Send refuses other kinds and values over 64 KiB as JSON (ErrPrompt and
// ErrBadInput) and stores nothing. Where a Worker of the definition is
// built on the same Storage, it also refuses an undeclared name (but for a
// nil), another type and, before anything ran, a missing required value.
// It never refuses a repeat of an accepted Send (IdempotencyKey). What only
// the start of the run finds ends it failed with ErrPrompt; an undeclared
// name, or a steered value of another type, is left out and logged by name.
//
// Values may be personal data. Session.Erase removes them from the
// session. They reach the model provider and, with content on, the traces.
// No error or log line of weft's own holds one, but a provider's error may
// quote the text, also with content off. Do not put a secret in a value.
func Values(values map[string]any) SendOption { return sendValues(maps.Clone(values)) }

// sendValues is the option Values returns.
type sendValues map[string]any

func (v sendValues) applySend(c *sendConfig) {
	if c.values == nil {
		c.values = map[string]any{}
	}
	maps.Copy(c.values, v)
}

// maxExact is the largest whole number written in digits alone that is
// read back as the number it was: a prompt refuses a longer one.
const maxExact = 1 << 53

// encodeValues is given as the engine stores it. It refuses a value no
// prompt can take, naming it and never what it holds.
func encodeValues(given map[string]any) (engine.Values, error) {
	out := make(engine.Values, len(given))
	for _, name := range slices.Sorted(maps.Keys(given)) {
		if name == "" || !utf8.ValidString(name) {
			return nil, badValues("a value has no usable name: %q", name)
		}
		b, err := encodeValue(name, given[name])
		if err != nil {
			return nil, badValues("%v", err)
		}
		out[name] = b
	}
	return out, nil
}

// badValues is Send's refusal of its values: ErrBadInput and ErrPrompt.
func badValues(format string, args ...any) error {
	return fmt.Errorf("%w: %w", ErrBadInput, recordedError{fmt.Sprintf(format, args...), ErrPrompt})
}

func encodeValue(name string, given any) (json.RawMessage, error) {
	v := prompt.Value{Name: name}
	switch given.(type) {
	case nil:
		return json.RawMessage("null"), nil
	case string:
		v.Type = "string"
	case bool:
		v.Type = "boolean"
	case json.Number:
		v.Type = "number"
	default:
		t := reflect.TypeOf(given)
		if k := t.Kind(); t.PkgPath() != "" || k < reflect.Int || k > reflect.Float64 {
			return nil, fmt.Errorf("value %q is a %T: a value is text, a number, true, false or nil", name, given)
		}
		v.Type = "number"
	}
	if err := v.Check(given); err != nil {
		return nil, err
	}
	switch f := given.(type) {
	case float64:
		if math.Abs(f) > maxExact {
			return strconv.AppendFloat(nil, f, 'e', -1, 64), nil
		}
	case float32:
		if math.Abs(float64(f)) > maxExact {
			return strconv.AppendFloat(nil, float64(f), 'e', -1, 32), nil
		}
	}
	return journal.Marshal(given)
}

// decodeValue is a stored value as a prompt takes it, a number as it was
// written; nil when it cannot be read.
func decodeValue(b json.RawMessage) any {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if d.Decode(&v) != nil {
		return nil
	}
	return v
}

// checkValues is what Send can tell of its values before it offers them,
// from the definitions the Storage's Workers serve (servedBy): a name the
// session's prompt does not declare, a value of another type, and a
// required value missing in a session where nothing ran and nothing
// waits. It reads nothing when there is nothing to check, else it returns
// the Stat it read; the session's header is read only to check. Another
// process may serve another version, so the start of a run judges again
// (runPrompt).
func (s *Session) checkValues(ctx context.Context, values map[string]any, from engine.Sender, key string, keySet bool) (*journal.Stat, error) {
	workers := s.st.serving.live()
	if !slices.ContainsFunc(workers, func(w *Worker) bool { return len(values) > 0 || w.needsValues() }) {
		return nil, nil
	}
	st, err := s.st.views.Stat(ctx, s.key)
	if err != nil {
		return nil, err
	}
	if err := engine.Readable(st); err != nil {
		return nil, err
	}
	fresh := st.MinReader < engine.LoopProto && st.WakeAt.IsZero() && st.Holder == ""
	if st.MinReader >= engine.EvalProto && st.Status != journal.StatusErased && st.WakeAt.IsZero() && st.Holder == "" {
		// Of a test run, at that level from its creation: its records tell.
		if err := s.viewAt(ctx, st, func(v *engine.View) error {
			fresh = len(v.State.Turns) == 0
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if st.Status == journal.StatusErased || len(values) == 0 && !fresh {
		return &st, nil
	}
	hdr, err := journal.ReadHeader(ctx, s.st.views, s.key)
	if err != nil {
		return nil, err
	}
	var refused error
	for _, w := range workers {
		def, err := resolveDefinition(engine.HeaderAgent(hdr), w.roots...)
		if err != nil {
			continue
		}
		bad := def.refuses(values, fresh)
		if bad == nil { // one Worker that takes them is enough
			return &st, nil
		}
		if refused == nil {
			refused = bad
		}
	}
	if refused == nil || !keySet {
		return &st, refused
	}
	// A repeat of an accepted Send is that Send, whatever the prompt says
	// now; one that differs is the offer's to refuse (ErrConflict).
	id, err := engine.SendTurnID(from, key)
	if err != nil {
		return nil, err
	}
	if _, err := s.Turn(id).readOwn(ctx, nil, false); errors.Is(err, ErrNotFound) {
		return nil, refused
	} else if err != nil {
		return nil, err
	}
	return nil, nil
}

// refuses is why d's prompt cannot take values, sent with a message; fresh
// says that no value was set before it.
func (d *Definition) refuses(values map[string]any, fresh bool) error {
	p := d.run.prompt
	var names []string // of the values given: a nil clears, whatever is declared
	for _, name := range slices.Sorted(maps.Keys(values)) {
		if values[name] != nil {
			names = append(names, name)
		}
	}
	if p == nil {
		if len(names) == 0 {
			return nil
		}
		return badValues("definition %q has no prompt (Instructions), so it takes no values: %q", d.name, names)
	}
	var bad []string
	for _, name := range names {
		v, ok := declared(p, name)
		if !ok {
			bad = append(bad, fmt.Sprintf("value %q is not declared", name))
			continue
		}
		if err := v.Check(values[name]); err != nil {
			bad = append(bad, err.Error())
		}
	}
	if fresh {
		for _, v := range p.Values() {
			if v.Default == nil && values[v.Name] == nil {
				bad = append(bad, fmt.Sprintf("value %q is missing", v.Name))
			}
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return badValues("prompt %q: %s", p.Name(), strings.Join(bad, "; "))
}

// needsValues reports a prompt w serves that requires a value.
func (w *Worker) needsValues() bool {
	return slices.ContainsFunc(w.roots, func(root *Definition) bool {
		return slices.ContainsFunc(root.tree(), func(d *Definition) bool {
			return d.run.prompt != nil && slices.ContainsFunc(d.run.prompt.Values(), func(v prompt.Value) bool { return v.Default == nil })
		})
	})
}

// workerList are the Workers built on a Storage. It keeps none of them
// alive: a Worker nobody uses any more is dropped from it.
type workerList struct {
	mu sync.Mutex
	ws []weak.Pointer[Worker]
	// evals is set once the Storage serves test runs (Worker.evals), not
	// once it serves normal work: the first Worker decides, for the
	// Storage's life, so no refusal hangs on when a dropped one is collected.
	evals bool
}

// add adds w. It refuses one of the other kind than the Workers before it:
// a normal one would run the tools of a test run's sessions for real, and
// a test run's would give a real session made-up answers.
func (l *workerList) add(w *Worker) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch evals := w.evals != nil; {
	case len(l.ws) == 0: // the first: add keeps w itself, so never empty again
		l.evals = evals
	case evals && !l.evals:
		return fmt.Errorf("%w: the Storage has a Worker that runs its tools for real: give the test run a Storage of its own", ErrBadInput)
	case !evals && l.evals:
		return fmt.Errorf("%w: the Storage serves a test run, whose tools must not run: give this Worker a Storage of its own", ErrBadInput)
	}
	l.ws = slices.DeleteFunc(l.ws, func(p weak.Pointer[Worker]) bool { return p.Value() == nil })
	l.ws = append(l.ws, weak.Make(w))
	return nil
}

// live are the Workers still in use, in the order they were built.
func (l *workerList) live() []*Worker {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []*Worker
	for _, p := range l.ws {
		if w := p.Value(); w != nil {
			out = append(out, w)
		}
	}
	return out
}

// instruct gives w the prompt of the wake's definition, when it has one,
// and the log lines about prompts.
func (c *wakeCore) instruct(w *engine.Worker) {
	log, key := c.agent.Logger(), c.key()
	w.Prompt, w.PromptUnused = runPrompt(c.cfg.prompt), logUnused(log, key)
	w.PromptFailed = func(turn string, p journal.PromptRef, why string) {
		log.Warn("thread: the run's instructions could not be made; the run ended failed", "session", key.String(), "turn", turn, "prompt", p.Name, "version", p.Version, "reason", why)
	}
}

// logUnused writes the one line that names the values of session key a
// prompt does not use.
func logUnused(log *slog.Logger, key SessionKey) func(prompt, why string, names []string) {
	return func(prompt, why string, names []string) {
		log.Warn("thread: values were not used for the run's instructions", "session", key.String(), "prompt", prompt, "reason", why, "values", names)
	}
}

// names are the names of the values p declares.
func names(p *prompt.Prompt) []string {
	var out []string
	for _, v := range p.Values() {
		out = append(out, v.Name)
	}
	return out
}

// runPrompt is p as the engine asks it for a run's text, nil for none.
func runPrompt(p *prompt.Prompt) *engine.RunPrompt {
	if p == nil {
		return nil
	}
	return &engine.RunPrompt{
		Name: p.Name(), Version: p.Version(), Declares: names(p),
		Takes: func(name string, b json.RawMessage) error {
			v, ok := declared(p, name)
			if !ok {
				return nil
			}
			if err := v.Check(decodeValue(b)); err != nil {
				return errors.New(strings.Replace(err.Error(), "got json.Number", "got a number", 1))
			}
			return nil
		},
		Make: func(set engine.Values, other []string) (engine.PromptText, error) {
			given, out := map[string]any{}, engine.PromptText{Defaults: engine.Values{}}
			for _, v := range p.Values() {
				if b, ok := set[v.Name]; ok {
					given[v.Name] = decodeValue(b)
				} else if v.Default != nil {
					b, err := encodeValue(v.Name, v.Default)
					if err != nil {
						return engine.PromptText{}, err
					}
					out.Defaults[v.Name] = b
				}
			}
			for _, name := range slices.Sorted(maps.Keys(set)) {
				if _, ok := given[name]; !ok {
					out.Unused = append(out.Unused, name)
				}
			}
			text, err := p.Render(given)
			if err != nil { // the engine names the prompt
				why := strings.TrimPrefix(err.Error(), "prompt: "+p.Name()+": ")
				for _, name := range other { // Render was not given them
					v, _ := declared(p, name)
					why = strings.Replace(why, fmt.Sprintf("value %q is missing", name), fmt.Sprintf("value %q is set with another type: it must be a %s", name, v.Type), 1)
				}
				return engine.PromptText{}, errors.New(why)
			}
			out.System = text
			return out, nil
		},
	}
}

// setPrompt gives r the prompt and the values of t's instructions, the
// prompt alone when they could not be made.
func (r *Result) setPrompt(t *engine.Turn) {
	if p := t.PromptFailed; p != nil {
		r.PromptName, r.PromptVersion = p.Name, p.Version
	}
	if t.Prompt == nil {
		return
	}
	r.PromptName, r.PromptVersion = t.Prompt.Name, t.Prompt.Version
	for _, vs := range []engine.Values{t.Values, t.Defaults} { // a default used wins over a set value of another type
		for name, b := range vs {
			var v any
			if json.Unmarshal(b, &v) != nil {
				continue
			}
			if r.Values == nil {
				r.Values = map[string]any{}
			}
			r.Values[name] = v
		}
	}
}
