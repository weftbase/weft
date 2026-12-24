// Package enginetest holds the test doubles of the engine's tests, the
// kill suite (journaltest) and the measurements (measure): the
// outside-world ledger (World) and its tools, a scripted model, the
// scenarios, and a manual clock. Production code never imports it.
package enginetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// World is the outside-world ledger. It is not the
// journal, and it survives worker restarts: tests share one World across
// worker values. Safe for concurrent use.
type World struct {
	mu         sync.Mutex
	modelCalls map[string]int             // per model step id
	asks       map[string]int             // per (turn input, position in turn)
	safe       map[string]int             // invocations per step
	never      map[string]int             // invocations per step
	keyedCalls map[string][]string        // keys seen per step, in order
	effects    map[string]json.RawMessage // key -> args of the one applied effect
	gates      map[string]*Gate           // tool name -> gate
	// fence makes keyed receivers check the fence value: a call whose
	// attempt is below the highest seen for its key is rejected, no effect.
	fence    bool
	highest  map[string]uint32 // key -> highest attempt seen
	rejected map[string]int    // per step: stale-attempt calls rejected
}

// CheckAttempts makes every keyed receiver on w reject a call whose
// Attempt is lower than the highest it has seen for that key (a receiver
// that checks fencing tokens: the fence value).
func (w *World) CheckAttempts() {
	w.mu.Lock()
	w.fence = true
	w.mu.Unlock()
}

// errStaleAttempt is a fence-checking receiver's refusal.
var errStaleAttempt = errors.New("receiver: stale attempt for this key")

// NewWorld returns an empty ledger.
func NewWorld() *World {
	return &World{modelCalls: map[string]int{}, asks: map[string]int{}, safe: map[string]int{}, never: map[string]int{},
		keyedCalls: map[string][]string{}, effects: map[string]json.RawMessage{}, gates: map[string]*Gate{},
		highest: map[string]uint32{}, rejected: map[string]int{}}
}

// Ledger is a copy of the World's counts.
type Ledger struct {
	ModelCalls map[string]int             // per model step id
	Safe       map[string]int             // per tool step
	Never      map[string]int             // per tool step
	KeyedCalls map[string][]string        // per tool step: the key of every invocation
	Effects    map[string]json.RawMessage // per key: the args that took effect (deduped)
	Rejected   map[string]int             // per tool step: stale-attempt calls a fence-checking receiver refused
}

// Snapshot copies the ledger.
func (w *World) Snapshot() Ledger {
	w.mu.Lock()
	defer w.mu.Unlock()
	l := Ledger{ModelCalls: map[string]int{}, Safe: map[string]int{}, Never: map[string]int{},
		KeyedCalls: map[string][]string{}, Effects: map[string]json.RawMessage{}, Rejected: map[string]int{}}
	for k, v := range w.modelCalls {
		l.ModelCalls[k] = v
	}
	for k, v := range w.safe {
		l.Safe[k] = v
	}
	for k, v := range w.never {
		l.Never[k] = v
	}
	for k, v := range w.keyedCalls {
		l.KeyedCalls[k] = append([]string(nil), v...)
	}
	for k, v := range w.effects {
		l.Effects[k] = v
	}
	for k, v := range w.rejected {
		l.Rejected[k] = v
	}
	return l
}

// Gate holds a tool's invocations after their effect, before they return,
// until the test releases it: a kill while it holds is a kill mid-effect.
type Gate struct {
	Entered chan string // receives the step id of each held invocation
	release chan struct{}
	once    sync.Once
}

// Release lets every held and future invocation return.
func (g *Gate) Release() { g.once.Do(func() { close(g.release) }) }

// Block installs a gate on the named tool.
func (w *World) Block(tool string) *Gate {
	g := &Gate{Entered: make(chan string, 64), release: make(chan struct{})}
	w.mu.Lock()
	w.gates[tool] = g
	w.mu.Unlock()
	return g
}

func (w *World) hold(ctx context.Context, tool, step string) error {
	w.mu.Lock()
	g := w.gates[tool]
	w.mu.Unlock()
	if g == nil {
		return nil
	}
	g.Entered <- step
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SafeTool counts invocations and has no effect.
func (w *World) SafeTool(name string) engine.Tool {
	return engine.Tool{Name: name, Class: journal.ClassSafe, Schema: []byte(`{"type":"object","tool":"` + name + `"}`),
		Run: func(ctx context.Context, c engine.ToolCall) (json.RawMessage, error) {
			w.mu.Lock()
			w.safe[c.Step]++
			w.mu.Unlock()
			if err := w.hold(ctx, name, c.Step); err != nil {
				return nil, err
			}
			return json.RawMessage(`{"found":true}`), nil
		}}
}

// KeyedTool records (key, args) and dedupes on the key, like a payment
// provider: a second call with a known key returns the first answer. After
// CheckAttempts it also rejects a stale attempt for a key (no effect).
func (w *World) KeyedTool(name string) engine.Tool {
	return engine.Tool{Name: name, Class: journal.ClassKeyed, Schema: []byte(`{"type":"object","tool":"` + name + `"}`),
		Run: func(ctx context.Context, c engine.ToolCall) (json.RawMessage, error) {
			w.mu.Lock()
			if w.fence {
				if c.Attempt < w.highest[c.Key] {
					w.rejected[c.Step]++
					w.mu.Unlock()
					return nil, fmt.Errorf("%w: attempt %d, seen %d", errStaleAttempt, c.Attempt, w.highest[c.Key])
				}
				w.highest[c.Key] = c.Attempt
			}
			w.keyedCalls[c.Step] = append(w.keyedCalls[c.Step], c.Key)
			if _, ok := w.effects[c.Key]; !ok {
				w.effects[c.Key] = c.Args
			}
			w.mu.Unlock()
			if err := w.hold(ctx, name, c.Step); err != nil {
				return nil, err
			}
			return json.RawMessage(`{"charged":true,"key":"` + c.Key + `"}`), nil
		}}
}

// NeverTool counts every invocation per step.
func (w *World) NeverTool(name string) engine.Tool {
	return engine.Tool{Name: name, Class: journal.ClassNever, Schema: []byte(`{"type":"object","tool":"` + name + `"}`),
		Run: func(ctx context.Context, c engine.ToolCall) (json.RawMessage, error) {
			w.mu.Lock()
			w.never[c.Step]++
			w.mu.Unlock()
			if err := w.hold(ctx, name, c.Step); err != nil {
				return nil, err
			}
			return json.RawMessage(`{"sent":true}`), nil
		}}
}

// Say is a model answer of text alone.
func Say(text string) engine.Response {
	return engine.Response{Message: core.Assistant(text), StopReason: core.StopEndTurn}
}

// CallTools is a model answer of tool calls alone, in order.
func CallTools(calls ...engine.Call) engine.Response {
	m := core.Message{Role: core.RoleAssistant}
	for _, c := range calls {
		m.Content = append(m.Content, core.ToolCallPart{ID: c.ID, Name: c.Name, Args: c.Args})
	}
	return engine.Response{Message: m, StopReason: core.StopToolCalls}
}

// Input is a turn input payload: core.User(text) on core's message wire,
// as Inbox.Send stores it.
func Input(text string) string {
	b, err := journal.Marshal(core.User(text))
	if err != nil {
		panic(err)
	}
	return string(b)
}

// ScriptedModel answers from Script by position in the turn. Unless
// Deterministic, a re-ask for the same position (same turn input, same
// number of answers so far) gets ask > 1, and a script may answer
// differently: a crash between answer and append is then visible.
type ScriptedModel struct {
	World         *World
	Script        func(pos, ask int) engine.Response
	Deterministic bool
}

// scriptedStamp is the provider stamp a ScriptedModel answers under.
var scriptedStamp = engine.ProviderStamp{Provider: "fake", API: "scripted", Model: "scenario"}

// Respond implements engine.Model.
func (m ScriptedModel) Respond(_ context.Context, req engine.Request) (engine.Response, error) {
	step := req.Step
	input, pos := "", 0
	for _, msg := range req.Transcript {
		switch msg.Role {
		case core.RoleUser:
			input, pos = msg.Text(), 0
		case core.RoleAssistant:
			pos++
		}
	}
	m.World.mu.Lock()
	m.World.modelCalls[step]++
	key := fmt.Sprintf("%s#%d", input, pos)
	m.World.asks[key]++
	ask := m.World.asks[key]
	m.World.mu.Unlock()
	if m.Deterministic {
		ask = 1
	}
	r := m.Script(pos, ask)
	r.Provider = scriptedStamp
	return r, nil
}

// Scenario A tool names.
const (
	ToolLookup = "lookup" // safe
	ToolCharge = "charge" // keyed
	ToolEmail  = "email"  // never
)

// ScenarioA is scenario A's script: step 1 asks for three parallel calls
// (safe, keyed, never); step 2 answers with text. A re-ask changes the call
// ids and the arguments.
func ScenarioA(pos, ask int) engine.Response {
	if pos > 0 {
		return Say("done")
	}
	sfx, extra := "", ""
	if ask > 1 {
		sfx, extra = fmt.Sprintf("-r%d", ask), fmt.Sprintf(`,"ask":%d`, ask)
	}
	return CallTools(
		engine.Call{ID: "c1" + sfx, Name: ToolLookup, Args: json.RawMessage(`{"q":"order 7"` + extra + `}`)},
		engine.Call{ID: "c2" + sfx, Name: ToolCharge, Args: json.RawMessage(`{"amount":100` + extra + `}`)},
		engine.Call{ID: "c3" + sfx, Name: ToolEmail, Args: json.RawMessage(`{"to":"a@example.com"` + extra + `}`)},
	)
}

// ScenarioATools returns the three tools of scenario A on w.
func ScenarioATools(w *World) []engine.Tool {
	return []engine.Tool{w.SafeTool(ToolLookup), w.KeyedTool(ToolCharge), w.NeverTool(ToolEmail)}
}

// ScenarioB is scenario B's script: the same two-step turn as scenario A
// (three parallel calls, then text), non-deterministic on re-ask. With
// ScenarioBTools the never call waits for approval, so a test can approve
// or deny it, cancel the turn, or deliver a late answer.
func ScenarioB(pos, ask int) engine.Response {
	if pos > 0 {
		return Say("done (b)")
	}
	return ScenarioA(pos, ask)
}

// ScenarioBTools returns scenario A's tools with the never tool (email)
// requiring approval.
func ScenarioBTools(w *World) []engine.Tool {
	tools := ScenarioATools(w)
	tools[2].Approval = true
	return tools
}

// ManualClock is an engine.Clock that moves only when Add is called: tests use no
// wall clock. Its Now also serves as a store clock, so one Add moves the
// store's time and the worker's elapsed time together. Safe for
// concurrent use.
type ManualClock struct {
	mu     sync.Mutex
	t      time.Time
	timers []*manualTimer
}

// NewManualClock returns a ManualClock reading t.
func NewManualClock(t time.Time) *ManualClock { return &ManualClock{t: t} }

// Now implements engine.Clock.
func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// Add moves the clock by d and fires every timer due by then.
func (c *ManualClock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	keep := c.timers[:0]
	for _, t := range c.timers {
		if t.at.After(c.t) {
			keep = append(keep, t)
			continue
		}
		t.ch <- c.t
	}
	clear(c.timers[len(keep):])
	c.timers = keep
}

// TimerAt implements engine.Clock. A timer at or before the clock's time has
// fired already.
func (c *ManualClock) TimerAt(at time.Time) engine.Timer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &manualTimer{c: c, at: at, ch: make(chan time.Time, 1)}
	if !at.After(c.t) {
		t.ch <- c.t
		return t
	}
	c.timers = append(c.timers, t)
	return t
}

type manualTimer struct {
	c  *ManualClock
	at time.Time
	ch chan time.Time
}

func (t *manualTimer) C() <-chan time.Time { return t.ch }

func (t *manualTimer) Stop() bool {
	t.c.mu.Lock()
	defer t.c.mu.Unlock()
	for i, o := range t.c.timers {
		if o == t {
			t.c.timers = append(t.c.timers[:i], t.c.timers[i+1:]...)
			return true
		}
	}
	return false
}
