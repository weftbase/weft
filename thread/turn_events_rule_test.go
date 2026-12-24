package thread_test

import (
	"context"
	"fmt"
	"iter"
	"math/rand/v2"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// ruleModel answers a turn's one model step. With lost set, its first
// call streams lost and is then cut off with its wake (it reports on
// streaming and waits for its context); the call that answers streams
// parts, pausing before parts[at] (at == len(parts): before it finishes)
// until resume is closed, and reports on paused.
type ruleModel struct {
	calls     atomic.Int32
	lost      []string
	parts     []string
	at        int
	streaming chan struct{}
	paused    chan struct{}
	resume    chan struct{}
}

func (m *ruleModel) Stream(ctx context.Context, _ core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	call := m.calls.Add(1)
	return func(yield func(core.ModelEvent, error) bool) {
		if call == 1 && m.lost != nil {
			for _, p := range m.lost {
				if !yield(core.ModelTextDelta{Text: p}, nil) {
					return
				}
			}
			m.streaming <- struct{}{}
			<-ctx.Done()
			yield(nil, ctx.Err())
			return
		}
		for i := 0; i <= len(m.parts); i++ {
			if i == m.at {
				m.paused <- struct{}{}
				select {
				case <-m.resume:
				case <-ctx.Done():
					yield(nil, ctx.Err())
					return
				}
			}
			if i == len(m.parts) {
				break
			}
			if !yield(core.ModelTextDelta{Text: m.parts[i]}, nil) {
				return
			}
		}
		yield(core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 1, OutputTokens: 1}}, nil)
	}
}

// rulePlan is how one client reads a turn: after breakAt events (0:
// never) it drops its connection and resumes with After the last Seq
// above 0 it saw, keeping what it shows; with park set it stops reading
// at the first live text delta it is given until park is closed.
type rulePlan struct {
	breakAt int
	park    <-chan struct{}
}

// readByRule follows turn as a client that keeps the one rule of
// Turn.Events, and returns the text it shows once the turn ended.
func readByRule(ctx context.Context, turn *thread.Turn, plan rulePlan) (string, error) {
	var r reducer
	var last uint64
	n := 0
	parked := plan.park == nil
	for {
		broke := false
		for ev, err := range turn.Events(ctx, thread.After(last)) {
			if err != nil {
				return r.text(), err
			}
			if d, ok := ev.Event.(core.TextDelta); ok && ev.Seq == 0 && !parked && d.Text != "" {
				parked = true
				<-plan.park
			}
			r.apply(ev)
			if ev.Seq > 0 {
				last = ev.Seq
			}
			if n++; n == plan.breakAt {
				broke = true
				break
			}
		}
		if !broke {
			return r.text(), nil
		}
	}
}

// The one client rule of Turn.Events makes the recorded text of a step
// whatever the reader does, checked over random runs: deltas of random
// count (past the hub's buffer in some), readers that join before the
// model is asked, mid-call or after the turn ended, readers that drop
// and resume with After, a reader parked while the call streams past
// the buffer, and a step asked again after its wake was cut off. Every
// reader's text is the recorded one. A failure names its seed.
func TestEventsClientRuleRandomized(t *testing.T) {
	for seed := range uint64(200) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			if err := clientRuleRun(t, seed); err != nil {
				t.Fatalf("seed %d: %v", seed, err)
			}
		})
	}
}

// clientRuleRun is one random run of TestEventsClientRuleRandomized.
func clientRuleRun(t *testing.T, seed uint64) error {
	rng := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
	ctx, cancel := context.WithTimeout(context.Background(), guard)
	defer cancel()
	m := &ruleModel{streaming: make(chan struct{}, 1), paused: make(chan struct{}, 1), resume: make(chan struct{})}
	if rng.IntN(3) == 0 {
		for i := range 1 + rng.IntN(20) {
			m.lost = append(m.lost, fmt.Sprintf("x%d.", i))
		}
	}
	overflow := rng.IntN(5) == 0
	n := 1 + rng.IntN(40)
	if overflow {
		n = 1100 + rng.IntN(400) // past the hub's buffer of 1,024 live events
	}
	for i := range n {
		m.parts = append(m.parts, fmt.Sprintf("p%d.", i))
	}
	m.at = rng.IntN(n + 1)
	plan := func() rulePlan {
		if rng.IntN(2) == 0 {
			return rulePlan{}
		}
		return rulePlan{breakAt: 1 + rng.IntN(n+8)}
	}

	clk := newFakeClock()
	st := thread.Memory(thread.WithClock(clk), thread.LeaseTTL(recTTL))
	defer func() { _ = st.Close() }()
	def := mustDefine(t, core.New(m, core.Name("test-agent")))
	cut, answers := mustWorker(t, st, def), mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{ID: thread.NewSessionID()})
	if _, err := s.Start(ctx, def); err != nil {
		return err
	}
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		return err
	}

	type read struct {
		who  string
		text string
		err  error
	}
	reads := make(chan read, 16)
	readers := 0
	reader := func(who string, p rulePlan) {
		readers++
		go func() {
			text, err := readByRule(ctx, turn, p)
			reads <- read{who, text, err}
		}()
	}
	ready := listening(s)
	for i := range rng.IntN(3) {
		reader(fmt.Sprintf("before#%d", i), plan())
		<-ready
	}
	release := make(chan struct{})
	if overflow {
		reader("parked", rulePlan{park: release})
		<-ready
	}

	if m.lost != nil {
		stop, abort := context.WithCancel(ctx)
		woke := make(chan error, 1)
		go func() { _, err := cut.Wake(stop, s.Key()); woke <- err }()
		<-m.streaming
		abort()
		if err := <-woke; err == nil {
			return fmt.Errorf("the wake cut off mid-step returned no error")
		}
		clk.Advance(recTTL + time.Second)
	}
	woke := make(chan error, 1)
	go func() { _, err := answers.Wake(ctx, s.Key()); woke <- err }()
	<-m.paused
	for i := range rng.IntN(3) {
		reader(fmt.Sprintf("mid#%d", i), plan())
	}
	close(m.resume)
	if err := <-woke; err != nil {
		return fmt.Errorf("the wake: %w", err)
	}
	close(release)
	for i := range rng.IntN(2) {
		reader(fmt.Sprintf("after#%d", i), plan())
	}

	res, err := turn.Wait(ctx)
	if err != nil {
		return fmt.Errorf("the turn: %w", err)
	}
	want := recordedText(t, st.Session(s.Key()), turn.ID()) // another reference: s's waiting hook is the readers'

	if want != res.Run.Text() {
		return fmt.Errorf("the recorded text %q is not the answer %q", want, res.Run.Text())
	}
	for range readers {
		r := <-reads
		if r.err != nil {
			return fmt.Errorf("reader %s: %w", r.who, r.err)
		}
		if r.text != want {
			return fmt.Errorf("reader %s (lost %d deltas, %d parts, pause at %d) shows %q, want the recorded %q", r.who, len(m.lost), n, m.at, short(r.text), short(want))
		}
	}
	if k := thread.HubReaders(st); k != 0 {
		return fmt.Errorf("%d readers left in the hub", k)
	}
	return nil
}

// short is s, cut to its ends when long.
func short(s string) string {
	if len(s) <= 80 {
		return s
	}
	return s[:40] + "…" + s[len(s)-40:]
}
