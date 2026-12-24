package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// snapshot is every read of a session that returns data derived from
// its records, taken at once.
type snapshot struct {
	Messages []core.Message
	Entries  []thread.Entry
	Path     []thread.Entry
	Pending  []thread.ToolApproval
	Customs  []thread.CustomRecord
	Info     thread.SessionInfo
	Labels   map[string]string
	Grants   map[string]thread.GrantState
	Audit    []thread.AuditEntry
	Usage    thread.Usage
	Leaf     string
	Queue    []thread.QueuedTurn
	PathErr  string
	AuditErr string
}

// queued is s's queue; nil when the read fails.
func queued(s *thread.Session) []thread.QueuedTurn {
	q, _ := s.Queue(context.Background())
	return q
}

func snap(t testing.TB, s *thread.Session) snapshot {
	t.Helper()
	out := snapshot{Messages: mustMessages(t, s), Entries: mustEntries(t, s), Pending: mustPending(t, s), Customs: mustCustoms(t, s),
		Info: mustInfo(t, s), Labels: mustLabels(t, s), Grants: mustGrants(t, s), Usage: mustUsage(t, s), Leaf: mustLeaf(t, s),
		Queue: queued(s)}
	var err error
	if out.Path, err = s.Path(context.Background(), out.Leaf); err != nil {
		out.PathErr = err.Error()
	}
	if out.Audit, err = auditOf(context.Background(), s); err != nil {
		out.AuditErr = err.Error()
	}
	return out
}

// scribble overwrites every byte of b in place.
func scribble(b []byte) {
	for i := range b {
		b[i] = 'X'
	}
}

// scribbleMsgs overwrites, in place, every part of every message and
// every byte slice a part holds.
func scribbleMsgs(ms []core.Message) {
	for i := range ms {
		for j, p := range ms[i].Content {
			switch p := p.(type) {
			case core.ToolCallPart:
				scribble(p.Args)
			case core.FilePart:
				scribble(p.Data)
			}
			ms[i].Content[j] = core.TextPart{Text: "MUTATED"}
		}
		ms[i].Role = "mutated"
	}
}

func scribbleEntries(es []thread.Entry) {
	for i := range es {
		es[i].ID, es[i].Kind, es[i].Turn = "mutated", "mutated", "mutated"
	}
}

func scribbleRequests(rs []thread.ToolApproval) {
	for i := range rs {
		scribble(rs[i].Call.Args)
		rs[i].Call.Name = "mutated"
		rs[i].Approved = append(rs[i].Approved[:0:0], "mutated")
	}
}

func scribbleMap(m map[string]string) {
	if m == nil {
		return
	}
	for k := range m {
		m[k] = "mutated"
	}
	m["mutated"] = "mutated"
}

func scribbleResult(res *core.RunResult) {
	if res == nil {
		return
	}
	scribbleMsgs(res.Messages)
	for i := range res.ToolApprovals {
		scribble(res.ToolApprovals[i].Call.Args)
	}
	for i := range res.Steps {
		for j := range res.Steps[i].ToolCalls {
			scribble(res.Steps[i].ToolCalls[j].Args)
		}
	}
}

// richSession is a session whose records hold every kind of data a read
// returns: a user message with a file, an answer, a title, metadata, a
// label, a custom record, a grant with an argument predicate, and a
// turn parked on an approval request with arguments. It returns the
// parked turn's handle.
func richSession(t *testing.T, ctx context.Context, st *thread.Storage) (*thread.Session, *thread.Turn) {
	t.Helper()
	agent, _ := runAgent(wefttest.Say("a1"),
		wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"ls -la"}`}))
	s := mustCreate(t, ctx, st, agent, thread.Metadata(map[string]string{"owner": "ops"}))
	first, err := s.Send(ctx, core.UserParts(core.TextPart{Text: "look"}, core.FilePart{MediaType: "image/png", Data: []byte("PNGDATA")}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	for _, f := range []func() error{
		func() error {
			return s.SetInfo(ctx, thread.Title("the title"), thread.Metadata(map[string]string{"k": "v"}))
		},
		func() error { return s.AddRecord(ctx, "app/state", json.RawMessage(`{"a":[1,2]}`)) },
		func() error { return s.Label(ctx, mustLeaf(t, s), "mark") },
		func() error {
			return grantKeyed(ctx, s, thread.Grant{Tool: "other", Args: []thread.Arg{thread.ArgEquals("/x", "y")}})
		},
	} {
		if err := f(); err != nil {
			t.Fatal(err)
		}
	}
	idle(t, ctx, s)
	turn, _ := parkSend(t, ctx, s, "run it")
	return s, turn
}

// Nothing a read returns, nor a turn's result, nor a watch's entry,
// shares memory with what the Session reads from: a caller that writes
// into every byte slice, message part and map it was given changes
// nothing a later read of the session shows. Each read is compared,
// after its result was overwritten, with what a Session opened afresh
// on the same storage reads.
func TestReadsDoNotAliasTheSession(t *testing.T) {
	type session struct {
		s      *thread.Session
		parked *thread.Turn
		st     *thread.Storage
		want   snapshot
	}
	for _, read := range []struct {
		name   string
		mutate func(t *testing.T, x session)
	}{
		{"Messages", func(t *testing.T, x session) { scribbleMsgs(mustMessages(t, x.s)) }},
		{"Entries", func(t *testing.T, x session) { scribbleEntries(mustEntries(t, x.s)) }},
		{"Path", func(t *testing.T, x session) {
			es, err := x.s.Path(context.Background(), mustLeaf(t, x.s))
			if err != nil {
				t.Fatal(err)
			}
			scribbleEntries(es)
		}},
		{"Pending", func(t *testing.T, x session) { scribbleRequests(mustPending(t, x.s)) }},
		{"ToolApproval.Info", func(t *testing.T, x session) {
			r, err := thread.StorageOf(x.s).ToolApproval(x.want.Pending[0].ID).Info(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			scribbleRequests([]thread.ToolApproval{r})
		}},
		{"Customs", func(t *testing.T, x session) {
			cs := mustCustoms(t, x.s)
			for i := range cs {
				scribble(cs[i].Data)
				cs[i].Kind = "mutated"
			}
		}},
		{"Info", func(t *testing.T, x session) { scribbleMap(mustInfo(t, x.s).Metadata) }},
		{"Labels", func(t *testing.T, x session) { scribbleMap(mustLabels(t, x.s)) }},
		{"Grants", func(t *testing.T, x session) {
			gs := mustGrants(t, x.s)
			for id, g := range gs {
				for i := range g.Grant.Args {
					scribble(g.Grant.Args[i].Equals)
					g.Grant.Args[i].Pointer = "mutated"
				}
				g.Grant.Tool = "mutated"
				gs[id] = g
			}
			gs["mutated"] = thread.GrantState{}
		}},
		{"Audit", func(t *testing.T, x session) {
			as, err := auditOf(context.Background(), x.s)
			if err != nil {
				t.Fatal(err)
			}
			for i := range as {
				as[i].Tool, as[i].ApprovalID = "mutated", "mutated"
			}
		}},
		{"Usage", func(t *testing.T, x session) {
			u := mustUsage(t, x.s)
			u.Turns.InputTokens = -1
		}},
		{"Queue", func(t *testing.T, x session) {
			q := queueOf(t, x.s)
			for i := range q {
				scribbleMsgs([]core.Message{q[i].Message})
			}
		}},
		{"Turn.Wait", func(t *testing.T, x session) {
			res, _ := wait(t, x.parked)
			scribbleResult(res)
		}},
		{"Watch", func(t *testing.T, x session) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			n := 0
			for e, err := range x.s.Watch(ctx) {
				if err != nil {
					t.Fatal(err)
				}
				scribbleEntries([]thread.Entry{e})
				if n++; n == len(x.want.Entries) {
					break
				}
			}
		}},
	} {
		t.Run(read.name, func(t *testing.T) {
			ctx := context.Background()
			st := thread.Memory()
			s, parked := richSession(t, ctx, st)
			fresh := func() snapshot {
				t.Helper()
				o := reopenManual(t, ctx, st, s)
				defer func() { _ = closeSession(ctx, o) }()
				return snap(t, o)
			}
			x := session{s: s, parked: parked, st: st, want: fresh()}
			if len(x.want.Pending) == 0 || len(x.want.Customs) == 0 || len(x.want.Grants) == 0 || len(x.want.Labels) == 0 {
				t.Fatalf("the session is missing data the reads return: %+v", x.want)
			}
			read.mutate(t, x)
			if d := differs(snap(t, s), x.want); d != nil {
				t.Errorf("after writing into what %s returned, the session's %v differ from what it read before", read.name, d)
			}
			if d := differs(fresh(), x.want); d != nil {
				t.Errorf("after writing into what %s returned, a fresh Session's %v differ from what it read before", read.name, d)
			}
		})
	}
}

// differs names the reads of got that differ from want's.
func differs(got, want snapshot) []string {
	var out []string
	g, w := reflect.ValueOf(got), reflect.ValueOf(want)
	for i := range g.NumField() {
		if !reflect.DeepEqual(g.Field(i).Interface(), w.Field(i).Interface()) {
			out = append(out, g.Type().Field(i).Name)
		}
	}
	return out
}

// exportOf is the export of session k.
func exportOf(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey) journal.Exported {
	t.Helper()
	var b bytes.Buffer
	if err := journal.Export(ctx, thread.JournalOf(st), k, &b); err != nil {
		t.Fatal(err)
	}
	x, err := journal.ReadExport(&b)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

// replaceWith deletes session k and imports x under its key.
func replaceWith(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey, x journal.Exported) {
	t.Helper()
	if err := thread.JournalOf(st).Delete(ctx, k); err != nil {
		t.Fatal(err)
	}
	if _, err := thread.JournalOf(st).Import(ctx, x); err != nil {
		t.Fatal(err)
	}
}

// An open Session reads a session deleted and imported again under its
// key, with the same Gen and as many records but other content, as the
// storage now holds it: the same Gen and head seq never stand for the
// same records.
func TestReadAfterDeleteAndImportUnderTheSameGen(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent := core.New(wefttest.Script(wefttest.Say("ALPHA"), wefttest.Say("BETA")), core.Name("test-agent"))
		s := mustCreateManual(t, ctx, st, agent)
		k := s.Key()
		empty := exportOf(t, ctx, st, k)
		run := func(msg string) {
			t.Helper()
			turn, err := s.Send(ctx, core.User(msg))
			if err != nil {
				t.Fatal(err)
			}
			wakeOK(t, s)
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
		}
		run("first")
		alpha := exportOf(t, ctx, st, k)
		replaceWith(t, ctx, st, k, empty)
		run("second")
		beta := exportOf(t, ctx, st, k)
		if len(beta.Records) < len(alpha.Records) {
			t.Fatalf("the second journal holds %d records, the first %d", len(beta.Records), len(alpha.Records))
		}
		replaceWith(t, ctx, st, k, alpha)
		o := reopenManual(t, ctx, st, s)
		if got := contextTexts(o); !equalStrings(got, []string{"first", "ALPHA"}) {
			t.Fatalf("before the replace the session shows %q", got)
		}
		replaceWith(t, ctx, st, k, beta)
		if got := contextTexts(o); !equalStrings(got, []string{"second", "BETA"}) {
			t.Fatalf("after a delete and an import of other records under the same Gen the session shows %q, want the imported ones", got)
		}
	})
}

// counting is a storage that counts the Stats and Reads of one session,
// and the seq each Read starts after.
type counting struct {
	journal.Store
	mu    sync.Mutex
	id    string
	stats int
	reads []uint64
}

func (c *counting) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.mu.Lock()
	if k.ID == c.id {
		c.stats++
	}
	c.mu.Unlock()
	return c.Store.Stat(ctx, k)
}

func (c *counting) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.mu.Lock()
	if k.ID == c.id {
		c.reads = append(c.reads, after)
	}
	c.mu.Unlock()
	return c.Store.Read(ctx, k, after, limit)
}

func (c *counting) reset(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.id, c.stats, c.reads = id, 0, nil
}

func (c *counting) counts() (int, []uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats, append([]uint64(nil), c.reads...)
}

// Reads of an unchanged session cost one Stat each and no record read
// after the first; after one more turn a read reads only the records
// after the last one read.
func TestReadsCostOneStat(t *testing.T) {
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	ctx := context.Background()
	st := &counting{Store: thread.JournalOf(thread.Memory())}
	agent := core.New(wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2")), core.Name("test-agent"))
	s := mustCreateManual(t, ctx, over(t, st), agent)
	run := func(msg string) {
		t.Helper()
		turn, err := s.Send(ctx, core.User(msg))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
	}
	run("one")
	_ = mustEntries(t, s)
	st.reset(s.Key().ID)
	const n = 5
	for range n {
		_ = mustEntries(t, s)
		_ = mustMessages(t, s)
	}
	if stats, reads := st.counts(); stats != 2*n || len(reads) != 0 {
		t.Errorf("%d reads of an unchanged session: %d Stats and Reads after %v, want %d Stats and none", 2*n, stats, reads, 2*n)
	}
	head := mustEntries(t, s)[len(mustEntries(t, s))-1].Seq
	st.reset(s.Key().ID)
	run("two")
	_ = mustEntries(t, s)
	if _, reads := st.counts(); len(reads) == 0 {
		t.Log("the turn's records were read back as they were appended")
	} else {
		for _, after := range reads {
			if after < head {
				t.Errorf("after one more turn a Read starts after seq %d, before the last one read (%d): reads %v", after, head, reads)
			}
		}
	}
	if es := mustEntries(t, s); len(es) == 0 || es[len(es)-1].Seq <= head {
		t.Errorf("the read after the turn shows no new record")
	}
}
