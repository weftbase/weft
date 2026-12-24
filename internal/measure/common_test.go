// Package measure holds the journal's measurements: commits and store
// calls per turn, resume time, commit latency. Test files only.
//
// The slow measurements run only with JOURNAL_MEASURE=1, on a real-disk
// directory (JOURNAL_MEASURE_DIR, default ~/.cache/weft-journal-measure):
// /tmp is often tmpfs, where fsync is free and latencies mean nothing.
package measure

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

var (
	ctx  = context.Background()
	salt = []byte("measure-salt")
	t0   = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
)

// live reports whether the slow, real-disk measurements are on.
func live() bool { return os.Getenv("JOURNAL_MEASURE") == "1" }

// requireLive skips t unless JOURNAL_MEASURE=1.
func requireLive(t *testing.T) {
	t.Helper()
	if !live() {
		t.Skip("set JOURNAL_MEASURE=1 to run (slow, real disk)")
	}
}

// dir returns a fresh directory, removed after the test: on the real disk
// when JOURNAL_MEASURE=1, else t.TempDir().
func dir(t *testing.T) string {
	t.Helper()
	if !live() {
		return t.TempDir()
	}
	base := os.Getenv("JOURNAL_MEASURE_DIR")
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			t.Fatal(err)
		}
		base = filepath.Join(home, ".cache", "weft-journal-measure")
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	d, err := os.MkdirTemp(base, "m-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(d) })
	t.Logf("dir %s", d)
	return d
}

// clock is an injected store clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

// fileSize sums path and its -wal and -shm siblings.
func fileSize(path string) (db, wal int64) {
	if fi, err := os.Stat(path); err == nil {
		db = fi.Size()
	}
	if fi, err := os.Stat(path + "-wal"); err == nil {
		wal = fi.Size()
	}
	return db, wal
}

// pct returns the p-th percentile (nearest rank) of ds.
func pct(ds []time.Duration, p float64) time.Duration {
	s := append([]time.Duration(nil), ds...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	i := int(float64(len(s))*p/100+0.999999) - 1
	if i < 0 {
		i = 0
	}
	if i >= len(s) {
		i = len(s) - 1
	}
	return s[i]
}

func stats(ds []time.Duration) string {
	return fmt.Sprintf("n=%d p50=%v p99=%v min=%v max=%v", len(ds), pct(ds, 50), pct(ds, 99), pct(ds, 0), pct(ds, 100))
}

// countingStore wraps a journal.Store and counts calls per method and
// successful Append and Offer commits.
type countingStore struct {
	journal.Store
	mu       sync.Mutex
	calls    map[string]int
	appendOK int
	offerOK  int
	records  int
	batches  []string // per successful Append: its records' kind/phase
}

func newCounting(s journal.Store) *countingStore {
	return &countingStore{Store: s, calls: map[string]int{}}
}

func (c *countingStore) hit(m string) {
	c.mu.Lock()
	c.calls[m]++
	c.mu.Unlock()
}

func (c *countingStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	c.hit("Create")
	return c.Store.Create(ctx, h)
}

func (c *countingStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.hit("Stat")
	return c.Store.Stat(ctx, k)
}

func (c *countingStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.hit("Read")
	return c.Store.Read(ctx, k, after, limit)
}

func (c *countingStore) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	c.hit("Claim")
	return c.Store.Claim(ctx, k, holder, ttl, r)
}

func (c *countingStore) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	c.hit("Renew")
	return c.Store.Renew(ctx, k, token, ttl)
}

func (c *countingStore) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	c.hit("Release")
	return c.Store.Release(ctx, k, token, wake)
}

func (c *countingStore) Append(ctx context.Context, k journal.SessionKey, ac journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	c.hit("Append")
	seqs, at, err := c.Store.Append(ctx, k, ac, b)
	if err == nil {
		var kp []string
		for _, r := range b.Records {
			kp = append(kp, r.Kind+"/"+r.Phase)
		}
		c.mu.Lock()
		c.appendOK++
		c.records += len(b.Records)
		c.batches = append(c.batches, strings.Join(kp, "+"))
		c.mu.Unlock()
	}
	return seqs, at, err
}

func (c *countingStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	c.hit("Offer")
	row, err := c.Store.Offer(ctx, k, m)
	if err == nil {
		c.mu.Lock()
		c.offerOK++
		c.mu.Unlock()
	}
	return row, err
}

func (c *countingStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.hit("Inbox")
	return c.Store.Inbox(ctx, k, limit)
}

func (c *countingStore) Delete(ctx context.Context, k journal.SessionKey) error {
	c.hit("Delete")
	return c.Store.Delete(ctx, k)
}

// writeTx is the number of calls that run a write transaction in
// sqlitestore (each one is a commit, and an fsync under synchronous=FULL).
func (c *countingStore) writeTx() int {
	n := 0
	for _, m := range []string{"Create", "Claim", "Renew", "Release", "Append", "Offer", "Delete"} {
		n += c.calls[m]
	}
	return n
}

func (c *countingStore) report(t *testing.T, label string) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var ms []string
	total := 0
	for m, n := range c.calls {
		ms = append(ms, fmt.Sprintf("%s=%d", m, n))
		total += n
	}
	sort.Strings(ms)
	t.Logf("%s: Append commits=%d, Offer commits=%d, records written=%d, store calls=%d [%s], write transactions=%d",
		label, c.appendOK, c.offerOK, c.records, total, strings.Join(ms, " "), c.writeTx())
	for i, b := range c.batches {
		t.Logf("%s: append %d: %s", label, i+1, b)
	}
}

// --- realistic records -------------------------------------------------

// filler returns n bytes of deterministic, JSON-safe text.
func filler(seed string, n int) string {
	var b strings.Builder
	for i := 0; b.Len() < n; i++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", seed, i)))
		b.WriteString(hex.EncodeToString(sum[:]))
		b.WriteByte(' ')
	}
	return b.String()[:n]
}

func tagged(tag, seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return tag + ":" + hex.EncodeToString(sum[:])
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// rec builds a record as the engine's writer does (canonical head, m1
// commit over the payload bytes, inline JSON payload).
func rec(id, kind, phase, step string, attempt uint32, critical bool, head any, payload []byte) journal.Record {
	h, err := journal.CanonicalHead(head)
	if err != nil {
		panic(err)
	}
	cm, err := journal.Commit(salt, payload)
	if err != nil {
		panic(err)
	}
	r := journal.Record{ID: id, Kind: kind, V: 1, Step: step, Phase: phase, Attempt: attempt, Commit: cm, Head: h,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}}
	if critical {
		r.Flags = journal.FlagCritical
	}
	return r
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// recsPerTurn is the number of records turnRecords returns: what the
// engine writes for one two-step turn with two risky calls.
const recsPerTurn = 11

// seeded is a deterministic id source: the sha256 stream of seed.
type seeded struct {
	seed string
	n    int
	buf  []byte
}

func (r *seeded) Read(p []byte) (int, error) {
	for i := range p {
		if len(r.buf) == 0 {
			sum := sha256.Sum256([]byte(fmt.Sprintf("%s/%d", r.seed, r.n)))
			r.n++
			r.buf = sum[:]
		}
		p[i], r.buf = r.buf[0], r.buf[1:]
	}
	return len(p), nil
}

// turnRecords returns the records of one two-step turn with two risky
// calls (keyed, never), in the order and shape the engine writes them
// (TestTurnRecordsMatchEngine holds it to that): turn start, model intent,
// model result (two calls), two tool intents and their started mark (one
// append: the batch starts at once), two tool results, model
// intent, model result (text), turn end. Payloads are ~1-2 KiB (the model
// intents' and turn end's are "{}"); build logs the actual means.
func turnRecords(i int) []journal.Record {
	const pay = 1000
	sfx := fmt.Sprint(i)
	ids := &seeded{seed: "ids/" + sfx}
	m1 := must(journal.NewModelStepID(ids))
	m2 := must(journal.NewModelStepID(ids))
	s1 := must(journal.ToolStepID(m1, "call_a", 1))
	s2 := must(journal.ToolStepID(m1, "call_b", 1))
	sum := sha256.Sum256([]byte("turn/" + sfx))
	turnID := "t:" + hex.EncodeToString(sum[:16])
	type intentPayload struct {
		Model string          `json:"model"`
		Call  string          `json:"call"`
		Name  string          `json:"name"`
		Args  json.RawMessage `json:"args,omitempty"`
	}
	// The model asks with the args the intents freeze: ~1 KiB each, so the
	// model result is ~2 KiB and each intent ~1.1 KiB.
	argsA := mustJSON(map[string]string{"memo": filler("a"+sfx, 990)})
	argsB := mustJSON(map[string]string{"body": filler("b"+sfx, 990)})
	usage := core.Usage{InputTokens: 12_345, OutputTokens: 678, CachedInputTokens: 11_000}
	modelHead := journal.ModelResultHead{Provider: "anthropic", API: "messages", Model: "model-x",
		Usage: &journal.Usage{InputTokens: usage.InputTokens, OutputTokens: usage.OutputTokens, CacheReadTokens: usage.CachedInputTokens},
		Req:   &journal.ReqHashes{Sys: tagged("h1", "sys"), Tools: tagged("h1", "tools"), Cfg: tagged("h1", "cfg")}}
	intentHead := func(step, class string) journal.ToolIntentHead {
		return journal.ToolIntentHead{Class: class, Schema: tagged("h1", "schema"+class), Holder: "a" + filler("h"+step, 32),
			TTLMs: 300_000, Key: must(journal.MintKey(salt, step, 0)), KeyScheme: journal.KeySchemeK1}
	}
	asked := engine.Response{Message: core.Message{Role: core.RoleAssistant, Content: []core.Part{
		core.ToolCallPart{ID: "call_a", Name: "charge", Args: argsA},
		core.ToolCallPart{ID: "call_b", Name: "email", Args: argsB},
	}}, Usage: usage, StopReason: core.StopToolCalls}
	answered := engine.Response{Message: core.Assistant(filler("t"+sfx, pay)), Usage: usage, StopReason: core.StopEndTurn}
	return []journal.Record{
		rec(must(journal.NewRecordID(ids)), journal.KindTurn, journal.PhaseStart, "", 0, true,
			journal.TurnStartHead{TurnID: turnID, InputID: sfx, Stamp: journal.Stamp{LoopProto: engine.LoopProto, AgentRev: tagged("h1", "agent"), Build: "weft/measure"}},
			must(journal.Marshal(core.User(filler("u"+sfx, pay))))),
		rec(must(journal.StepRecordID(m1, journal.PhaseIntent, 0, 1)), journal.KindModel, journal.PhaseIntent, m1, 1, false, struct{}{}, []byte(`{}`)),
		rec(must(journal.StepRecordID(m1, journal.PhaseResult, 0, 1)), journal.KindModel, journal.PhaseResult, m1, 1, true, modelHead,
			must(journal.Marshal(asked))),
		rec(must(journal.StepRecordID(s1, journal.PhaseIntent, 0, 1)), journal.KindTool, journal.PhaseIntent, s1, 1, true,
			intentHead(s1, journal.ClassKeyed), mustJSON(intentPayload{Model: m1, Call: "call_a", Name: "charge", Args: argsA})),
		rec(must(journal.StepRecordID(s2, journal.PhaseIntent, 0, 1)), journal.KindTool, journal.PhaseIntent, s2, 1, true,
			intentHead(s2, journal.ClassNever), mustJSON(intentPayload{Model: m1, Call: "call_b", Name: "email", Args: argsB})),
		rec(must(journal.NewRecordID(ids)), journal.KindStarted, "", "", 0, false,
			journal.StartedHead{Calls: []journal.StepAttempt{{Step: s1, Attempt: 1}, {Step: s2, Attempt: 1}}}, []byte(`{}`)),
		rec(must(journal.StepRecordID(s1, journal.PhaseResult, 0, 1)), journal.KindTool, journal.PhaseResult, s1, 1, true,
			journal.ToolResultHead{Status: journal.ToolOK}, mustJSON(map[string]string{"receipt": filler("ra"+sfx, pay-16)})),
		rec(must(journal.StepRecordID(s2, journal.PhaseResult, 0, 1)), journal.KindTool, journal.PhaseResult, s2, 1, true,
			journal.ToolResultHead{Status: journal.ToolOK}, mustJSON(map[string]string{"sent": filler("rb"+sfx, pay-13)})),
		rec(must(journal.StepRecordID(m2, journal.PhaseIntent, 0, 1)), journal.KindModel, journal.PhaseIntent, m2, 1, false, struct{}{}, []byte(`{}`)),
		rec(must(journal.StepRecordID(m2, journal.PhaseResult, 0, 1)), journal.KindModel, journal.PhaseResult, m2, 1, true, modelHead,
			must(journal.Marshal(answered))),
		rec(must(journal.NewRecordID(ids)), journal.KindTurn, journal.PhaseEnd, "", 0, true, journal.TurnEndHead{TurnID: turnID}, []byte(`{}`)),
	}
}
