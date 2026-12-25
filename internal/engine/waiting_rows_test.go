package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// newRowStore is a store whose Stat always tells of a row nobody has seen:
// a wake on it reads the whole inbox again each time, as 0.29.0 did.
type newRowStore struct{ wakeStore }

func (s newRowStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.wakeStore.Stat(ctx, k)
	st.InboxSeq += 1 << 40
	return st, err
}

// lagStore is a store whose Inbox leaves a new row, and those after it, out
// of the next two reads, though Stat counts it.
type lagStore struct {
	wakeStore
	left map[uint64]int
}

func (s lagStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	in, err := s.wakeStore.Inbox(ctx, k, limit)
	shown := len(in)
	for i := len(in) - 1; i >= 0; i-- {
		if s.left[in[i].Seq]++; s.left[in[i].Seq] <= 2 {
			shown = i
		}
	}
	return in[:shown], err
}

// seededBytes are the bytes of a wake's ids, the same in each run.
type seededBytes struct{ r *rand.Rand }

func (s seededBytes) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(s.r.Uint32())
	}
	return len(p), nil
}

// The hash of the records 0.29.0 wrote for the sessions of the two tests
// below. A change of what a record holds changes them; one of the order in
// which waiting rows are taken must not. noStopRecords are those of
// sessions nobody stops, waitingRecords those of sessions with stops that
// find no call held back. heldRecords are not 0.29.0's: in these sessions
// (heldSeeds) a stop is stored before a held back call starts, which
// 0.29.0 started all the same; the first record that differs is the
// `started` it wrote there.
const (
	noStopRecords  = "h1:17ce00b5350c65dc8a62829551393ead186214431a87de431c7a65c5447d8fe2"
	waitingRecords = "h1:f314005627797f0388fce783c4a52a8a891d09ee0666d3594ef593638b75f690"
	heldRecords    = "h1:a227ffe7c7c47fca8b7d611412e9ba3d04e52152348e785f6027fa5e414edcda"
	brokenRecords  = "h1:f2b9a7e381f6b3f8bc550464467630ec5de87f99626ae4d570637b161f2c83fb"
)

var heldSeeds = []uint64{4, 5, 6, 17, 19}

var rowKinds = []string{RowMessage, RowSteer, RowCancel, RowDecision, RowToolResult, RowResolve, RowGrant, RowRevoke,
	RowBranch, RowLabel, RowInfo, RowCustom, RowCustomMessage, RowPin, RowCompaction, "strange"}

// waiting drives one session whose rows wait in numbers.
type waiting struct {
	*randomSession
	noStop bool // offer no cancel and no message that interrupts
}

func newWaiting(t *testing.T, seed uint64, readAll, lags bool) *waiting {
	e := newEnvOn(t, "memory")
	if lags {
		e.raw = lagStore{e.raw, map[uint64]int{}}
		e.store = views(t, e.raw)
	}
	if readAll {
		e.raw = newRowStore{e.raw}
		e.store = views(t, e.raw)
	}
	d := newRandomSession(t, e, rand.New(rand.NewPCG(seed, 291)), int(seed))
	d.outcomes = []string{OutcomeApprove, OutcomeDeny, OutcomeEdit}
	return &waiting{randomSession: d}
}

// broken offers a row of kind whose payload does not decode.
func (d *waiting) broken(kind, target string) {
	d.t.Helper()
	if _, err := d.e.raw.Offer(ctx, d.e.k, journal.InboxMsg{Kind: kind, From: "user:user", Target: target, DedupeKey: d.key("broken"), Attempt: 1,
		Head: json.RawMessage(`{}`), Payload: []byte(`{"role":`)}); err != nil {
		d.t.Fatal(err)
	}
}

// offer offers one row, a good one or a broken one of any kind.
func (d *waiting) offer() {
	e, r, in, open := d.e, d.r, d.in, d.openTurn()
	target := "t:none"
	if open != nil {
		target = open.ID
	}
	switch op := r.IntN(20); {
	case op < 6:
		busy := []Busy{BusyQueue, BusyQueue, BusyQueue, BusySteer, BusyReject, BusyInterrupt, BusyRollback}[r.IntN(7)]
		if d.noStop && (busy == BusyInterrupt || busy == BusyRollback) {
			busy = BusyQueue
		}
		id, _, _ := in.SendAs(ctx, e.k, user, d.key("m"), core.User("more"), busy)
		if r.IntN(2) == 0 { // a steer of a turn whose message still waits
			_, _ = in.Steer(ctx, e.k, user, d.key("s"), id, core.User("of the waiting one"))
		}
	case op < 13:
		_, _ = in.Steer(ctx, e.k, user, d.key("s"), target, core.User("also"))
	case op == 13:
		if !d.noStop {
			_, _ = in.Cancel(ctx, e.k, user, d.key("c"), target)
		}
	case op == 14:
		_, _ = in.Grant(ctx, e.k, user, d.key("g"), Grant{Tool: ToolLookup})
	case op < 17:
		s := e.fold()
		for _, id := range s.Pending() {
			if ts := s.Steps[id]; ts.Open() && ts.Wait != nil {
				dec := DecisionFor(ts.Wait, d.outcomes[r.IntN(len(d.outcomes))])
				if dec.Outcome == OutcomeEdit {
					dec.Args = json.RawMessage(editArgs)
				}
				_, _ = in.Decide(ctx, e.k, user, d.key("d"), dec, SigningKey{ID: "dk1", Key: decKey})
			}
		}
	default:
		kind := rowKinds[r.IntN(len(rowKinds))]
		if d.noStop && kind == RowCancel {
			kind = RowSteer
		}
		d.broken(kind, target)
	}
}

// wakeAll wakes the session until its inbox is empty; offered says after
// which appends of the wake a row comes in, and one wake in three is then
// killed on its way.
func (d *waiting) wakeAll(offered bool) {
	d.t.Helper()
	w := d.worker(false)
	w.Rand = seededBytes{rand.New(rand.NewPCG(uint64(d.seed), uint64(d.n)))}
	for i := range w.Tools {
		w.Tools[i].Sequential = true // two calls end in the same order in each run
	}
	left, kill := 6, 0
	if offered && d.r.IntN(3) == 0 {
		kill = 5 + d.r.IntN(60)
	}
	w.Hook = func(b Boundary) bool {
		if offered && b.Kind == BAppendAfter && left > 0 && d.r.IntN(4) == 0 {
			left--
			d.offer()
		}
		kill--
		return kill == 0
	}
	err := w.Wake(ctx, d.e.k)
	if errors.Is(err, ErrKilled) { // the next wake finds the rows this one left
		d.e.clk.Add(ttl + 1)
		return
	}
	if err != nil {
		d.t.Fatalf("seed %d: %v", d.seed, err)
	}
	if n := len(d.e.inbox()); n != 0 {
		d.t.Fatalf("seed %d: %d rows are left", d.seed, n)
	}
}

var prevHash = regexp.MustCompile(`"prev":"h1:[0-9a-f]+",`)

// records are the session's records as stored, without the hash of the one
// before: it starts at the session's nonce, which each session has its own of.
func (d *waiting) records() []string {
	var out []string
	for _, r := range d.e.read() {
		out = append(out, fmt.Sprintf("%s %s", prevHash.ReplaceAll(r.Envelope, nil), r.Payload.Inline))
	}
	return out
}

func sameRecords(t *testing.T, what string, got, want []string) {
	t.Helper()
	for i := range max(len(got), len(want)) {
		if i >= len(got) || i >= len(want) || got[i] != want[i] {
			g, w := "nothing", "nothing"
			if i < len(got) {
				g = got[i]
			}
			if i < len(want) {
				w = want[i]
			}
			t.Fatalf("%s: record %d is\n%s\nwith every row read again it is\n%s", what, i+1, g, w)
		}
	}
}

// TestWaitingRowsSameRecords: a wake that keeps the rows it read, and what
// they decode to, writes the records of one that reads and decodes them all
// before each row it takes: the same bytes in the same order, with rows of
// every kind, broken ones among them, and rows that come in during the wake.
func TestWaitingRowsSameRecords(t *testing.T) {
	t.Parallel()
	total, all := 0, map[string][]byte{}
	for n := range uint64(60) {
		seed, noStop := n%30, n >= 30
		run := func(readAll bool) []string {
			d := newWaiting(t, seed, readAll, false)
			d.noStop = noStop
			d.e.offer("first", "go")
			for range 4 {
				d.wakeAll(true)
				for range 5 + d.r.IntN(25) {
					d.offer()
				}
			}
			d.wakeAll(false)
			return d.records()
		}
		got := run(false)
		sameRecords(t, fmt.Sprint("seed ", seed), got, run(true))
		total += len(got)
		want := waitingRecords
		if noStop {
			want = noStopRecords
		} else if slices.Contains(heldSeeds, seed) {
			want = heldRecords
		}
		all[want] = fmt.Append(all[want], got)
	}
	for want, records := range all {
		if got := journal.ChainHash(records); got != want {
			t.Errorf("the records of %d bytes are %s, want %s", len(records), got, want)
		}
	}
	if total < 3000 {
		t.Fatalf("only %d records", total)
	}
}

// TestWaitingRowsOfAStoreThatLags: on a store whose reads of the inbox lag
// behind its Stat, a cancel offered while steers wait is taken when a wake
// that reads every row again takes it, not when the release finds it.
func TestWaitingRowsOfAStoreThatLags(t *testing.T) {
	t.Parallel()
	run := func(readAll bool) []string {
		d := newWaiting(t, 1, readAll, true)
		d.e.offer("first", "go")
		d.wakeAll(false)
		turn := d.openTurn().ID
		for range 12 {
			if _, err := d.in.Steer(ctx, d.e.k, user, d.key("s"), turn, core.User("also")); err != nil {
				t.Fatal(err)
			}
		}
		for range 2 { // the store shows the steers by now
			if _, err := d.e.raw.Inbox(ctx, d.e.k, 0); err != nil {
				t.Fatal(err)
			}
		}
		w, appends := d.worker(false), 0
		w.Rand = seededBytes{rand.New(rand.NewPCG(1, 1))}
		w.Hook = func(b Boundary) bool {
			if b.Kind == BAppendAfter {
				if appends++; appends == 2 {
					if _, err := d.in.Cancel(ctx, d.e.k, user, d.key("c"), turn); err != nil {
						t.Error(err)
					}
				}
			}
			return false
		}
		if err := w.Wake(ctx, d.e.k); err != nil {
			t.Fatal(err)
		}
		if s := d.e.fold(); len(d.e.inbox()) != 0 || !s.Canceled[turn] {
			t.Fatalf("%d rows are left, canceled %t", len(d.e.inbox()), s.Canceled[turn])
		}
		return d.records()
	}
	got := run(false)
	sameRecords(t, "lags", got, run(true))
	steers := 0
	for _, r := range got {
		if strings.Contains(r, `"kind":"steer"`) {
			steers++
		}
	}
	if steers == 0 || steers > 6 {
		t.Errorf("%d of the 12 steers were taken before the cancel, want the few the store's lag costs", steers)
	}
}

// TestBrokenRowIsEvidenceAtOnce: a row whose payload does not decode
// becomes evidence before the steers and messages ahead of it are taken,
// wherever it stands.
func TestBrokenRowIsEvidenceAtOnce(t *testing.T) {
	t.Parallel()
	var all []byte
	for _, kind := range rowKinds {
		for _, at := range []int{0, 5, 10} {
			run := func(readAll bool) []string {
				d := newWaiting(t, 1, readAll, false)
				d.e.offer("first", "go")
				d.wakeAll(false)
				turn := "t:none"
				if tt := d.openTurn(); tt != nil {
					turn = tt.ID
				}
				for i := range 11 {
					switch {
					case i == at:
						d.broken(kind, turn)
					case i%3 == 0:
						d.e.offer(d.key("m"), "more")
					default:
						if _, err := d.in.Steer(ctx, d.e.k, user, d.key("s"), turn, core.User("also")); err != nil {
							t.Fatal(err)
						}
					}
				}
				d.wakeAll(false)
				return d.records()
			}
			got, name := run(false), fmt.Sprintf("%s at %d", kind, at)
			sameRecords(t, name, got, run(true))
			all = fmt.Append(all, got)
		}
	}
	if got := journal.ChainHash(all); got != brokenRecords {
		t.Errorf("the records are %s, want those of 0.29.0, %s", got, brokenRecords)
	}
}
