package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// errLost is what a lostReply process's write returns: the write
// landed, its reply did not.
var errLost = errors.New("test: the write landed, the process died before its reply")

// lostReply is a writer process whose first write of op ("offer" or
// "import") lands in the store and whose reply is lost: the call fails
// and the process is gone, as after a crash between the offer and the
// wake that applies it.
type lostReply struct {
	journal.Store
	op string

	mu   sync.Mutex
	dead bool
}

func (l *lostReply) die() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dead = true
	return errLost
}

func (l *lostReply) gone() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dead
}

func (l *lostReply) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if l.gone() {
		return journal.InboxRow{}, errLost
	}
	row, err := l.Store.Offer(ctx, k, m)
	if err == nil && l.op == "offer" {
		return journal.InboxRow{}, l.die()
	}
	return row, err
}

func (l *lostReply) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	if l.gone() {
		return journal.Header{}, errLost
	}
	h, err := l.Store.Import(ctx, x)
	if err == nil && l.op == "import" {
		return journal.Header{}, l.die()
	}
	return h, err
}

// echoSummary is a Summarizer whose text is the call's instructions: a
// compaction computed twice with the same instructions is the same plan.
type echoSummary struct{}

func (echoSummary) Summarize(_ context.Context, in thread.SummaryInput) (thread.Summary, error) {
	return thread.Summary{Text: "summary" + in.Instructions}, nil
}

// idemRig is one session over one store and the processes that write
// it: back holds the Worker (woken by hand), front writes only
// (ExternalWorkers), as a web front end beside a worker fleet.
type idemRig struct {
	t         *testing.T
	ctx       context.Context
	js        journal.Store
	back      *thread.Storage
	front     *thread.Storage
	def, kid  *thread.Definition
	worker    *thread.Worker
	key       thread.SessionKey
	workers   map[*thread.Storage]*thread.Worker
	turn      string // a queued turn
	turn2     string // another queued turn
	grant     string // a grant offered
	grant2    string // another grant offered
	rec, rec2 string // two records that carry a message
}

func newIdemRig(t *testing.T, open openJournal) *idemRig {
	t.Helper()
	r := newIdemStore(t, open)
	if _, err := r.back.Session(r.key).Start(r.ctx, r.def); err != nil {
		t.Fatal(err)
	}
	return r
}

// newIdemStore is a rig over a fresh store that holds no session yet.
func newIdemStore(t *testing.T, open openJournal) *idemRig {
	t.Helper()
	clock := newFakeClock()
	js := open(t, clock.Now)
	r := &idemRig{t: t, ctx: context.Background(), js: js, key: thread.SessionKey{ID: "s1"}, workers: map[*thread.Storage]*thread.Worker{}}
	r.back = over(t, js, thread.WithClock(clock))
	r.front = over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
	r.def = mustDefine(t, core.New(wefttest.Script(says(9)...), core.Name("idem"), quorumRunTool(&cmdLog{}, 1)),
		thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: echoSummary{}}))
	r.kid = mustDefine(t, core.New(wefttest.Script(says(3)...), core.Name("kid")))
	r.worker = mustWorker(t, r.back, r.def, r.kid)
	r.workers[r.back] = r.worker
	return r
}

// lost is a process over the rig's store whose first write of op lands
// and whose reply is lost.
func (r *idemRig) lost(op string) *thread.Storage {
	return over(r.t, &lostReply{Store: r.js, op: op}, thread.ExternalWorkers())
}

// workerOn is a Worker built on st (Compact is a Worker's verb).
func (r *idemRig) workerOn(st *thread.Storage) *thread.Worker {
	if w := r.workers[st]; w != nil {
		return w
	}
	w := mustWorker(r.t, st, r.def, r.kid)
	r.workers[st] = w
	return w
}

// settle wakes every session due (the session, its children) until
// none is.
func (r *idemRig) settle() {
	r.t.Helper()
	for range 50 {
		due, err := r.worker.Due(r.ctx)
		if err != nil {
			r.t.Fatal(err)
		}
		if len(due) == 0 {
			return
		}
		for _, k := range due {
			if _, err := r.worker.Wake(r.ctx, k); err != nil {
				r.t.Fatalf("Wake %s: %v", k, err)
			}
		}
	}
	r.t.Fatal("the sessions did not settle")
}

// talk runs two turns, so the session holds records to label, pin,
// branch to, fork at and compact.
func (r *idemRig) talk() {
	r.t.Helper()
	for _, m := range []string{"q1", "q2"} {
		if _, err := r.back.Session(r.key).Send(r.ctx, core.User(m)); err != nil {
			r.t.Fatal(err)
		}
		r.settle()
	}
	s := r.back.Session(r.key)
	r.rec, r.rec2 = recordID(r.t, s, thread.KindTurn, thread.PhaseStart, 1), recordID(r.t, s, thread.KindModel, thread.PhaseResult, 1)
}

// queue offers two messages no wake has taken yet.
func (r *idemRig) queue() {
	r.t.Helper()
	for i, m := range []string{"first", "second"} {
		turn, err := r.back.Session(r.key).Send(r.ctx, core.User(m))
		if err != nil {
			r.t.Fatal(err)
		}
		if i == 0 {
			r.turn = turn.ID()
		} else {
			r.turn2 = turn.ID()
		}
	}
}

// grants offers two grants no wake has taken yet.
func (r *idemRig) grants() {
	r.t.Helper()
	var err error
	if r.grant, err = r.back.Session(r.key).Grant(r.ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g-a")); err != nil {
		r.t.Fatal(err)
	}
	if r.grant2, err = r.back.Session(r.key).Grant(r.ctx, thread.Grant{Tool: "run", MaxUses: 2}, thread.IdempotencyKey("g-b")); err != nil {
		r.t.Fatal(err)
	}
}

// compacted runs two turns and applies a compaction.
func (r *idemRig) compacted() {
	r.t.Helper()
	r.talk()
	s := r.back.Session(r.key)
	if err := s.ApplyCompaction(r.ctx, thread.CompactionPlan{Leaf: mustLeaf(r.t, s), Summary: "done", FirstKept: r.rec2, Reason: thread.ReasonManual}); err != nil {
		r.t.Fatal(err)
	}
	r.settle()
}

// count is how many of s's entries are of kind (and phase, when set),
// how many sessions the store lists, and how many children s has.
func (r *idemRig) count(kind, phase string) int {
	r.t.Helper()
	switch kind {
	case "sessions":
		got, err := listSessions(r.ctx, r.back, thread.SessionQuery{})
		if err != nil {
			r.t.Fatal(err)
		}
		return len(got)
	case "children":
		return len(childrenOf(r.t, r.ctx, r.back.Session(r.key)))
	}
	n := 0
	for _, e := range mustEntries(r.t, r.back.Session(r.key)) {
		if e.Kind == kind && (phase == "" || e.Phase == phase) {
			n++
		}
	}
	return n
}

// offered is how many rows the session's inbox was ever offered.
func (r *idemRig) offered() uint64 {
	r.t.Helper()
	st, err := r.js.Stat(r.ctx, r.key)
	if err != nil {
		r.t.Fatal(err)
	}
	return st.InboxSeq
}

// idemCase is one write verb under an IdempotencyKey.
type idemCase struct {
	verb  string // as its errors name it
	setup func(r *idemRig)
	// call makes the write through st under key; other: with other
	// content than the first call's.
	call func(r *idemRig, st *thread.Storage, key string, other bool) (string, error)
	// kind, phase: the record the write applies as, counted; "sessions"
	// and "children" count those.
	kind, phase string
	rows        uint64 // rows the session's inbox is offered
	lost        string // the write whose reply is lost: "offer" or "import"
	// later is what a retry after the wake that applied the write
	// returns: nil, the first call's result; else the refusal of a
	// command that checks the session before it offers (J6).
	later error
	// noContent: the verb names nothing a retry could change.
	noContent bool
	// endedNoop: after the wake the other content names a turn that
	// has ended, which the verb leaves as it is (nil), offering nothing.
	endedNoop bool
}

func pick[T any](other bool, a, b T) T {
	if other {
		return b
	}
	return a
}

// idemCases are every write verb of a session, a turn and a Worker that
// offers a command: each retried under the same key is applied once.
var idemCases = []idemCase{
	{verb: "send", setup: func(r *idemRig) {}, kind: thread.KindTurn, phase: thread.PhaseStart, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			turn, err := st.Session(r.key).Send(r.ctx, core.User(pick(other, "hi", "bye")), thread.IdempotencyKey(key))
			if err != nil {
				return "", err
			}
			return turn.ID(), nil
		}},
	{verb: "steer", setup: (*idemRig).queue, kind: thread.KindSteer, rows: 1, lost: "offer", later: thread.ErrTurnEnded,
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Turn(r.turn).Steer(r.ctx, core.User(pick(other, "use the canary", "use blue")), thread.IdempotencyKey(key))
		}},
	{verb: "cancel", setup: (*idemRig).queue, kind: thread.KindCancel, rows: 1, lost: "offer", endedNoop: true,
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Turn(pick(other, r.turn, r.turn2)).Cancel(r.ctx, thread.IdempotencyKey(key))
		}},
	{verb: "grant", setup: func(r *idemRig) {}, kind: thread.KindGrant, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return st.Session(r.key).Grant(r.ctx, thread.Grant{Tool: "run", MaxUses: pick(other, 1, 2)}, thread.IdempotencyKey(key))
		}},
	{verb: "revoke", setup: (*idemRig).grants, kind: thread.KindGrantRevoked, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Revoke(r.ctx, pick(other, r.grant, r.grant2), thread.IdempotencyKey(key))
		}},
	{verb: "label", setup: (*idemRig).talk, kind: thread.KindLabel, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Label(r.ctx, pick(other, r.rec, r.rec2), "start", thread.IdempotencyKey(key))
		}},
	{verb: "pin", setup: (*idemRig).talk, kind: thread.KindPin, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Pin(r.ctx, pick(other, r.rec, r.rec2), thread.IdempotencyKey(key))
		}},
	{verb: "set info", setup: func(r *idemRig) {}, kind: thread.KindInfo, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).SetInfo(r.ctx, thread.Title(pick(other, "Refund", "Return")), thread.IdempotencyKey(key))
		}},
	{verb: "add record", setup: func(r *idemRig) {}, kind: thread.KindCustom, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).AddRecord(r.ctx, "app/state", json.RawMessage(pick(other, `{"n":1}`, `{"n":2}`)), thread.IdempotencyKey(key))
		}},
	{verb: "add message", setup: func(r *idemRig) {}, kind: thread.KindCustomMessage, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).AddMessage(r.ctx, "app/note", core.User(pick(other, "note", "other note")), thread.IdempotencyKey(key))
		}},
	{verb: "branch", setup: (*idemRig).talk, kind: thread.KindLeaf, rows: 1, lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Branch(r.ctx, pick(other, r.rec, r.rec2), thread.IdempotencyKey(key))
		}},
	{verb: "apply compaction", setup: (*idemRig).talk, kind: thread.KindCompaction, rows: 1, lost: "offer", later: thread.ErrNothingToCompact,
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			s := st.Session(r.key)
			return "", s.ApplyCompaction(r.ctx, thread.CompactionPlan{Leaf: mustLeaf(r.t, s), Summary: pick(other, "done", "finished"),
				FirstKept: r.rec2, Reason: thread.ReasonManual}, thread.IdempotencyKey(key))
		}},
	{verb: "uncompact", setup: (*idemRig).compacted, kind: thread.KindLeaf, rows: 1, lost: "offer", later: thread.ErrNoEntry, noContent: true,
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			return "", st.Session(r.key).Uncompact(r.ctx, thread.IdempotencyKey(key))
		}},
	{verb: "compact", setup: (*idemRig).talk, kind: thread.KindCompaction, rows: 1, lost: "offer", later: thread.ErrNothingToCompact,
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			plan, err := r.workerOn(st).Compact(r.ctx, r.key, thread.SummaryInstructions(pick(other, "", " briefly")), thread.IdempotencyKey(key))
			return plan.Summary + "@" + plan.Leaf, err
		}},
	{verb: "delegate", setup: func(r *idemRig) {}, kind: "children", lost: "offer",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			turn, err := st.Session(r.key).Delegate(r.ctx, r.kid, pick(other, "survey", "audit"), thread.IdempotencyKey(key))
			if err != nil {
				return "", err
			}
			return turn.ID(), nil
		}},
	{verb: "fork", setup: (*idemRig).talk, kind: "sessions", lost: "import",
		call: func(r *idemRig, st *thread.Storage, key string, other bool) (string, error) {
			f, err := st.Session(r.key).Fork(r.ctx, pick(other, r.rec, r.rec2), thread.IdempotencyKey(key))
			if err != nil {
				return "", err
			}
			return f.Key().String(), nil
		}},
}

// Every command retried under the same IdempotencyKey is applied once,
// on memory and SQLite: a write whose reply a crash lost, then the
// retry from a process with no Worker, then from the Worker's process,
// all return one result and offer one row; the same key with other
// content (another turn, grant, record or text) is ErrConflict, named by
// the verb, before and after the wake, and offers nothing; a
// retry after the wake that applied it returns the first result, or,
// for a command that checks the session before it offers, that check's
// refusal (J6): never a second effect.
func TestEveryCommandRetriedUnderItsKeyIsAppliedOnce(t *testing.T) {
	for _, c := range idemCases {
		t.Run(strings.ReplaceAll(c.verb, " ", "_"), func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				r := newIdemRig(t, open)
				c.setup(r)
				before, rows := r.count(c.kind, c.phase), r.offered()
				if _, err := c.call(r, r.lost(c.lost), "k-1", false); !errors.Is(err, errLost) {
					t.Fatalf("the write whose reply is lost: %v, want the loss", err)
				}
				first, err := c.call(r, r.front, "k-1", false)
				if err != nil {
					t.Fatalf("retry from a writer process: %v", err)
				}
				if again, err := c.call(r, r.back, "k-1", false); err != nil || again != first {
					t.Fatalf("retry from the Worker's process = %q, %v; want %q", again, err, first)
				}
				if !c.noContent {
					_, err := c.call(r, r.front, "k-1", true)
					if !errors.Is(err, thread.ErrConflict) {
						t.Fatalf("the key with other content = %v, want ErrConflict", err)
					}
					want := fmt.Sprintf("the IdempotencyKey was used before for a %s with other content", c.verb)
					if msg := err.Error(); !strings.HasPrefix(msg, "thread: "+c.verb+" of ") || !strings.HasSuffix(msg, want) {
						t.Fatalf("conflict reads %q, want the verb's prefix and %q", msg, want)
					}
				}
				if got := r.offered() - rows; got != c.rows {
					t.Fatalf("the session was offered %d rows, want %d", got, c.rows)
				}
				r.settle()
				later, err := c.call(r, r.front, "k-1", false)
				switch {
				case c.later == nil && (err != nil || later != first):
					t.Fatalf("retry after the wake = %q, %v; want %q", later, err, first)
				case c.later != nil && !errors.Is(err, c.later):
					t.Fatalf("retry after the wake = %q, %v; want the refusal %v", later, err, c.later)
				}
				if !c.noContent {
					// After the wake too: the key with another target or
					// content is refused (or meets the session check
					// first), never applied.
					_, err := c.call(r, r.front, "k-1", true)
					if !errors.Is(err, thread.ErrConflict) && (c.later == nil || !errors.Is(err, c.later)) && (!c.endedNoop || err != nil) {
						t.Fatalf("the key with other content after the wake = %v, want ErrConflict", err)
					}
				}
				r.settle()
				if got := r.count(c.kind, c.phase) - before; got != 1 {
					t.Fatalf("%d %s records written, want 1", got, c.kind)
				}
				if c.kind == "children" {
					// The child's answer reaches the parent as a row of its
					// own; the child was offered its task once.
					kid := thread.SessionKey{ID: childrenOf(t, r.ctx, r.back.Session(r.key))[0]}
					if st, err := r.js.Stat(r.ctx, kid); err != nil || st.InboxSeq != 1 {
						t.Fatalf("the child was offered %d rows, %v; want its one task", st.InboxSeq, err)
					}
				} else if got := r.offered() - rows; got != c.rows {
					t.Fatalf("the session was offered %d rows in all, want %d", got, c.rows)
				}
			})
		})
	}
}

// Cancel and Revoke need no key: their rows derive from the turn and
// the grant they end, so a repeat, from any process, is one row and one
// effect.
func TestCancelAndRevokeWithoutAKeyAreOneRow(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		r.queue()
		r.grants()
		rows := r.offered()
		for _, st := range []*thread.Storage{r.front, r.back, r.front} {
			if err := st.Session(r.key).Turn(r.turn).Cancel(r.ctx); err != nil {
				t.Fatal(err)
			}
			if err := st.Session(r.key).Revoke(r.ctx, r.grant); err != nil {
				t.Fatal(err)
			}
		}
		if got := r.offered() - rows; got != 2 {
			t.Fatalf("%d rows offered, want one cancel and one revocation", got)
		}
		r.settle()
		if n := r.count(thread.KindCancel, ""); n != 1 {
			t.Fatalf("%d cancel records, want 1", n)
		}
		if n := r.count(thread.KindGrantRevoked, ""); n != 1 {
			t.Fatalf("%d revocations, want 1", n)
		}
	})
}

// Without a key every other command offers a row of its own: a repeat
// is a second write.
func TestWithoutAKeyEachCallIsItsOwnWrite(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		s := r.front.Session(r.key)
		for range 2 {
			if err := s.AddRecord(r.ctx, "app/state", json.RawMessage(`{"n":1}`)); err != nil {
				t.Fatal(err)
			}
		}
		r.settle()
		if n := r.count(thread.KindCustom, ""); n != 2 {
			t.Fatalf("%d records, want 2", n)
		}
	})
}

// A key names one write of one verb in one session: the same key on
// another verb, or in another session, is another write.
func TestAKeyIsPerVerbAndSession(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		r.talk()
		s := r.front.Session(r.key)
		if err := s.Label(r.ctx, r.rec, "start", thread.IdempotencyKey("k")); err != nil {
			t.Fatal(err)
		}
		if err := s.Pin(r.ctx, r.rec, thread.IdempotencyKey("k")); err != nil {
			t.Fatalf("the key on another verb: %v", err)
		}
		other := thread.SessionKey{ID: "s2"}
		if _, err := r.back.Session(other).Start(r.ctx, r.def); err != nil {
			t.Fatal(err)
		}
		if err := r.front.Session(other).AddRecord(r.ctx, "app/state", json.RawMessage(`{}`), thread.IdempotencyKey("k")); err != nil {
			t.Fatalf("the key in another session: %v", err)
		}
		r.settle()
		if r.count(thread.KindLabel, "") != 1 || r.count(thread.KindPin, "") != 1 {
			t.Fatal("want one label and one pin")
		}
	})
}

// A key outside its grammar is ErrBadInput before any write, on every
// verb that takes one.
func TestABadKeyIsRefusedBeforeAnyWrite(t *testing.T) {
	for _, c := range idemCases {
		t.Run(strings.ReplaceAll(c.verb, " ", "_"), func(t *testing.T) {
			r := newIdemRig(t, func(_ *testing.T, now func() time.Time) journal.Store { return memstore.New(now) })
			c.setup(r)
			rows := r.offered()
			if _, err := c.call(r, r.front, "no spaces", false); !errors.Is(err, thread.ErrBadInput) {
				t.Fatalf("a bad key = %v, want ErrBadInput", err)
			}
			if r.offered() != rows {
				t.Fatal("a bad key offered a row")
			}
		})
	}
}

// A Compact computes its plan on every call: a retry whose summary comes
// out other than the first's is ErrConflict and offers nothing, so the
// compaction is applied once (J6: a command that computes from the
// session may report a refusal on a retry).
func TestCompactRetryWithAnotherSummaryIsAConflict(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		r.def = mustDefine(t, core.New(wefttest.Script(says(9)...), core.Name("idem")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
		r.worker = mustWorker(t, r.back, r.def, r.kid)
		r.workers = map[*thread.Storage]*thread.Worker{r.back: r.worker}
		r.talk()
		rows := r.offered()
		if _, err := r.worker.Compact(r.ctx, r.key, thread.IdempotencyKey("c1")); err != nil {
			t.Fatal(err)
		}
		_, err := r.worker.Compact(r.ctx, r.key, thread.IdempotencyKey("c1"))
		if !errors.Is(err, thread.ErrConflict) || !strings.HasSuffix(err.Error(), "the IdempotencyKey was used before for a compact with other content") {
			t.Fatalf("a retry with another summary = %v, want ErrConflict", err)
		}
		if got := r.offered() - rows; got != 1 {
			t.Fatalf("%d rows offered, want 1", got)
		}
		r.settle()
		if n := r.count(thread.KindCompaction, ""); n != 1 {
			t.Fatalf("%d compactions, want 1", n)
		}
	})
}

// An Uncompact retried after it applied never undoes a second
// compaction: with an earlier one left on the path the retry would name
// another record, and it is ErrConflict.
func TestUncompactRetryNeverUndoesASecond(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		r.compacted()
		s := r.front.Session(r.key)
		if _, err := s.Send(r.ctx, core.User("q3")); err != nil {
			t.Fatal(err)
		}
		r.settle()
		if _, err := r.worker.Compact(r.ctx, r.key); err != nil {
			t.Fatal(err)
		}
		r.settle()
		if err := s.Uncompact(r.ctx, thread.IdempotencyKey("u1")); err != nil {
			t.Fatal(err)
		}
		r.settle()
		leaves := r.count(thread.KindLeaf, "")
		err := s.Uncompact(r.ctx, thread.IdempotencyKey("u1"))
		if !errors.Is(err, thread.ErrConflict) {
			t.Fatalf("the retry with an earlier compaction on the path = %v, want ErrConflict", err)
		}
		r.settle()
		if got := r.count(thread.KindLeaf, ""); got != leaves {
			t.Fatalf("the retry wrote %d leaf records, want none", got-leaves)
		}
	})
}

// A key is remembered by the store's inbox, which an export does not
// carry. After the session is moved by Export and Import, a retry of a
// write a wake applied:
//   - returns the first result and writes nothing for Send, Grant and
//     Branch, and for Label, Pin, SetInfo, AddRecord and AddMessage (their
//     turn, grant and record ids derive from the key and the records hold
//     them), and for Cancel and Revoke (the turn has ended, the grant is
//     revoked);
//   - meets the session check for Steer (ErrTurnEnded), ApplyCompaction
//     and Worker.Compact (ErrNothingToCompact) and Uncompact (ErrNoEntry);
//   - returns the same child or fork id for Delegate and Fork, and
//     creates that child or fork in the new store, which holds neither.
func TestAKeyIsNotCarriedByAnExport(t *testing.T) {
	want := map[string]struct {
		err   error
		added int
	}{
		"send": {}, "grant": {}, "cancel": {}, "revoke": {},
		"label": {}, "pin": {}, "set info": {}, "add record": {}, "add message": {}, "branch": {},
		"steer": {err: thread.ErrTurnEnded}, "apply compaction": {err: thread.ErrNothingToCompact},
		"compact": {err: thread.ErrNothingToCompact}, "uncompact": {err: thread.ErrNoEntry},
		"delegate": {added: 1}, "fork": {added: 1},
	}
	for _, c := range idemCases {
		t.Run(strings.ReplaceAll(c.verb, " ", "_"), func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				r := newIdemRig(t, open)
				c.setup(r)
				first, err := c.call(r, r.front, "k-1", false)
				if err != nil {
					t.Fatal(err)
				}
				r.settle()
				var buf bytes.Buffer
				if err := r.back.Session(r.key).Export(r.ctx, &buf); err != nil {
					t.Fatal(err)
				}
				moved := newIdemStore(t, open)
				if _, err := moved.back.Import(r.ctx, &buf); err != nil {
					t.Fatal(err)
				}
				moved.turn, moved.turn2, moved.grant, moved.grant2, moved.rec, moved.rec2 = r.turn, r.turn2, r.grant, r.grant2, r.rec, r.rec2
				before := moved.count(c.kind, c.phase)
				again, err := c.call(moved, moved.front, "k-1", false)
				moved.settle()
				w, ok := want[c.verb]
				if !ok {
					t.Fatalf("no expectation for %s", c.verb)
				}
				added := moved.count(c.kind, c.phase) - before
				switch {
				case w.err != nil && !errors.Is(err, w.err):
					t.Fatalf("retry after the import = %v, want %v", err, w.err)
				case w.err == nil && (err != nil || again != first):
					t.Fatalf("retry after the import = %q, %v; want %q", again, err, first)
				case added != w.added:
					t.Fatalf("retry after the import wrote %d %s, want %d", added, c.kind, w.added)
				}
			})
		})
	}
}

// A keyed Branch that summarizes the branch it leaves is recognised as
// a retry before the summarizer runs: the same target returns nil, the
// first summary stands and the summarizer is not asked again (before
// or after the wake applied the first); another target is ErrConflict.
func TestABranchRetryKeepsItsFirstSummary(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		r.talk()
		calls := 0
		sum := thread.SummarizeAbandoned(func(_ context.Context, left []core.Message) (string, error) {
			calls++
			return fmt.Sprintf("summary %d of %d messages", calls, len(left)), nil
		})
		s := r.front.Session(r.key)
		if err := s.Branch(r.ctx, r.rec, sum, thread.IdempotencyKey("b-1")); err != nil {
			t.Fatal(err)
		}
		if err := s.Branch(r.ctx, r.rec, sum, thread.IdempotencyKey("b-1")); err != nil || calls != 1 {
			t.Fatalf("retry before the wake = %v, summarizer called %d times; want nil, once", err, calls)
		}
		r.settle()
		for _, st := range []*thread.Storage{r.front, r.back} {
			if err := st.Session(r.key).Branch(r.ctx, r.rec, sum, thread.IdempotencyKey("b-1")); err != nil || calls != 1 {
				t.Fatalf("retry after the wake = %v, summarizer called %d times; want nil, once", err, calls)
			}
		}
		if err := s.Branch(r.ctx, r.rec2, sum, thread.IdempotencyKey("b-1")); !errors.Is(err, thread.ErrConflict) || calls != 1 {
			t.Fatalf("the key at another record = %v, summarizer called %d times; want ErrConflict, once", err, calls)
		}
		r.settle()
		if got := r.count(thread.KindLeaf, ""); got != 1 {
			t.Fatalf("%d leaf records, want 1", got)
		}
		if got := r.count(thread.KindBranchSummary, ""); got != 1 {
			t.Fatalf("%d branch summaries, want 1", got)
		}
	})
}
