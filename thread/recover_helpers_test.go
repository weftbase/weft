package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// The helpers of the recovery, restart and host tests. A session has no
// recovery call of its own: a crashed process's turn is recovered by the
// next wake that claims the session, from the records alone (J9: the
// class frozen in each intent decides).

// errCrashed is what every storage call of a crashed process returns.
var errCrashed = errors.New("test: the process crashed")

// killAt is where a proc's kill function crashes the process around an
// append.
type killAt int

const (
	live        killAt = iota // the append goes through
	crashBefore               // the append never lands, then the process is gone
	crashAfter                // the append lands, then the process is gone
)

// proc is one process's handle on a shared store. Until it crashes it
// is the store; after, every call fails with errCrashed: nothing of the
// process reaches the store again, and its lease is left to lapse on the
// store's clock. kill, when set, is asked before every append. st is the
// process's own Storage over it.
type proc struct {
	journal.Store
	kill func(b journal.Batch) killAt
	st   *thread.Storage

	mu   sync.Mutex
	dead bool
}

// crash ends the process now.
func (p *proc) crash() {
	p.mu.Lock()
	p.dead = true
	p.mu.Unlock()
}

// crashed reports whether the process is gone.
func (p *proc) crashed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.dead
}

func (p *proc) gone() error {
	if p.crashed() {
		return errCrashed
	}
	return nil
}

func (p *proc) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if err := p.gone(); err != nil {
		return journal.Header{}, err
	}
	return p.Store.Create(ctx, h)
}

func (p *proc) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	if err := p.gone(); err != nil {
		return journal.Header{}, err
	}
	return p.Store.Import(ctx, x)
}

func (p *proc) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if err := p.gone(); err != nil {
		return journal.Stat{}, err
	}
	return p.Store.Stat(ctx, k)
}

func (p *proc) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if err := p.gone(); err != nil {
		return nil, err
	}
	return p.Store.Read(ctx, k, after, limit)
}

func (p *proc) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	if err := p.gone(); err != nil {
		return journal.Lease{}, err
	}
	return p.Store.Claim(ctx, k, holder, ttl, r)
}

func (p *proc) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	if err := p.gone(); err != nil {
		return time.Time{}, time.Time{}, err
	}
	return p.Store.Renew(ctx, k, token, ttl)
}

func (p *proc) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if err := p.gone(); err != nil {
		return nil, time.Time{}, err
	}
	at := live
	if p.kill != nil {
		at = p.kill(b)
	}
	if at == crashBefore {
		p.crash()
		return nil, time.Time{}, errCrashed
	}
	seqs, now, err := p.Store.Append(ctx, k, c, b)
	if at == crashAfter {
		p.crash()
		return nil, time.Time{}, errCrashed
	}
	return seqs, now, err
}

func (p *proc) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	if err := p.gone(); err != nil {
		return err
	}
	return p.Store.Release(ctx, k, token, wake)
}

func (p *proc) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if err := p.gone(); err != nil {
		return journal.InboxRow{}, err
	}
	return p.Store.Offer(ctx, k, m)
}

func (p *proc) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	if err := p.gone(); err != nil {
		return nil, err
	}
	return p.Store.Inbox(ctx, k, limit)
}

func (p *proc) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	if err := p.gone(); err != nil {
		return 0, time.Time{}, err
	}
	return p.Store.Erase(ctx, k, r)
}

func (p *proc) Delete(ctx context.Context, k journal.SessionKey) error {
	if err := p.gone(); err != nil {
		return err
	}
	return p.Store.Delete(ctx, k)
}

func (p *proc) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	if err := p.gone(); err != nil {
		return nil, err
	}
	return p.Store.List(ctx, q)
}

// hasRecord reports whether b holds a record of kind and phase.
func hasRecord(b journal.Batch, kind, phase string) bool {
	for _, r := range b.Records {
		if r.Kind == kind && r.Phase == phase {
			return true
		}
	}
	return false
}

// recTTL is the lease of every process in the recovery tests: a crashed
// process's lease lapses once the test moves the clock past it.
const recTTL = time.Minute

// world is a shared store on a test clock: the processes of one
// recovery test, each opening the session through its own proc; st is
// the test's own Storage over it.
type world struct {
	t     *testing.T
	clock *threadtest.Clock
	st    *thread.Storage
	id    string
}

// newWorld returns a world over the storage open makes with the test
// clock as its clock and the test lease (w.settings).
func newWorld(t *testing.T, open func(t *testing.T, opts ...thread.StorageOption) *thread.Storage) *world {
	t.Helper()
	w := &world{t: t, clock: newFakeClock()}
	w.st = open(t, w.settings()...)
	return w
}

// settings are the Storage options of every process: the test clock and
// the test lease.
func (w *world) settings() []thread.StorageOption {
	return []thread.StorageOption{thread.WithClock(w.clock), thread.LeaseTTL(recTTL)}
}

// eachWorld runs test once per format-8 store: memory and SQLite, each on
// the test clock.
func eachWorld(t *testing.T, test func(t *testing.T, w *world)) {
	t.Helper()
	for _, b := range []struct {
		name string
		open func(t *testing.T, opts ...thread.StorageOption) *thread.Storage
	}{
		{"memory", func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) }},
		{"sqlite", func(t *testing.T, opts ...thread.StorageOption) *thread.Storage {
			return sqliteAt(t, filepath.Join(t.TempDir(), "s.db"), opts...)
		}},
	} {
		t.Run(b.name, func(t *testing.T) { test(t, newWorld(t, b.open)) })
	}
}

// sqliteAt opens a SQLite storage at path with opts, closed at the
// test's end.
func sqliteAt(t *testing.T, path string, opts ...thread.StorageOption) *thread.Storage {
	t.Helper()
	st, err := thread.SQLite(path, append([]thread.StorageOption{thread.InsecureDerivedKeys()}, opts...)...)
	if err != nil {
		t.Fatalf("SQLite: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// proc returns a new live process on the world's storage.
func (w *world) proc() *proc {
	p := &proc{Store: thread.JournalOf(w.st)}
	p.st = over(w.t, p, w.settings()...)
	return p
}

// create creates the world's session in process p for agent.
func (w *world) create(p *proc, agent *core.Agent, opts ...any) *thread.Session {
	w.t.Helper()
	s := mustCreateManual(w.t, context.Background(), p.st, agent, opts...)
	w.id = s.Key().ID
	return s
}

// open opens the world's session in a new live process for agent.
func (w *world) open(agent *core.Agent, opts ...any) *thread.Session {
	w.t.Helper()
	return mustOpenManual(w.t, context.Background(), w.st, w.id, agent, opts...)
}

// openIn opens the world's session in process p for agent.
func (w *world) openIn(p *proc, agent *core.Agent, opts ...any) *thread.Session {
	w.t.Helper()
	return mustOpenManual(w.t, context.Background(), p.st, w.id, agent, opts...)
}

// lapse moves the clock past every lease a crashed process left.
func (w *world) lapse() { w.clock.Advance(recTTL + time.Second) }

// results returns the session's tool results by call id, every attempt in
// record order: the status of each and its payload.
type toolResult struct {
	Status  string
	Attempt uint32
	Late    bool
	Payload string
}

func results(t *testing.T, s *thread.Session) map[string][]toolResult {
	t.Helper()
	calls := callIDs(t, s)
	out := map[string][]toolResult{}
	for _, e := range records(t, s) {
		if e.Kind == journal.KindTool && e.Phase == journal.PhaseResult {
			id := calls[e.Step]
			var h journal.ToolResultHead
			if err := json.Unmarshal(e.Head, &h); err != nil {
				t.Fatal(err)
			}
			out[id] = append(out[id], toolResult{Status: h.Status, Attempt: e.Attempt, Late: h.Late, Payload: string(e.Payload.Inline)})
		}
	}
	return out
}

// applied keeps the results that are not a late attempt's: a late
// result is stored and never applied (J9).
func applied(rs []toolResult) []toolResult {
	var out []toolResult
	for _, r := range rs {
		if !r.Late {
			out = append(out, r)
		}
	}
	return out
}

// callIDs maps each step of the session that names a tool call to the
// provider's call id: a tool step id is the model step's id, a dot, and
// the call id.
func callIDs(t *testing.T, s *thread.Session) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, e := range mustEntries(t, s) {
		if i := strings.LastIndexByte(e.Step, '.'); i >= 0 {
			out[e.Step] = e.Step[i+1:]
		}
	}
	return out
}

// isUnknown reports a result the engine settled of unknown outcome: the
// model reads the one unknown sentence (engine.UnknownText).
func isUnknown(r core.ToolResultPart) bool {
	return r.IsError && strings.Contains(r.Content, engine.UnknownText)
}

// turnEnds counts the session's turn ends.
func turnEnds(s *thread.Session) int {
	n := 0
	for _, e := range entriesOf(s) {
		if e.Kind == journal.KindTurn && e.Phase == journal.PhaseEnd {
			n++
		}
	}
	return n
}

// runs logs each run of a tool: the call it served (its key and
// attempt), safely for concurrent handlers.
type runs struct {
	mu    sync.Mutex
	calls []core.Call
}

func (r *runs) add(ctx context.Context) {
	c, _ := core.CallFromContext(ctx)
	r.mu.Lock()
	r.calls = append(r.calls, c)
	r.mu.Unlock()
}

// n is the number of runs so far.
func (r *runs) n() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// keys lists the idempotency key of each run, in order.
func (r *runs) keys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.calls))
	for i, c := range r.calls {
		out[i] = c.IdempotencyKey
	}
	return out
}

// attempts lists the attempt of each run, in order.
func (r *runs) attempts() []uint32 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]uint32, len(r.calls))
	for i, c := range r.calls {
		out[i] = c.Attempt
	}
	return out
}

// effect is a tool whose every run is logged in ran; in a process that
// crashes (p not nil) the run crashes it once its effect is done, so its
// answer never reaches the storage.
func effect(name string, ran *runs, p *proc, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, "has an effect", func(ctx context.Context, in struct{}) (string, error) {
		ran.add(ctx)
		if p != nil {
			p.crash()
		}
		return name + " done", nil
	}, core.NoApproval()).With(opts...)
}

// reactModel answers by what it is shown: a lookup call after a user
// message, "done" after anything else, so any process can carry a turn on
// from wherever a crash left it.
type reactModel struct{ asked atomic.Int32 }

func (m *reactModel) Info() core.ModelInfo { return core.InfoOf(wefttest.Script()) }

func (m *reactModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.asked.Add(1)
	turn := wefttest.Say("done")
	if n := len(req.Messages); n > 0 && req.Messages[n-1].Role == core.RoleUser {
		turn = wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"})
	}
	return wefttest.Script(turn).Stream(ctx, req)
}
