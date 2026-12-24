package thread_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// sums are the plain hashes of s in every form weft or a store writes one.
func sums(s []byte) []string {
	h := sha256.Sum256(s)
	return []string{hex.EncodeToString(h[:]), string(h[:]), base64.StdEncoding.EncodeToString(h[:]), base64.RawURLEncoding.EncodeToString(h[:])}
}

// Who can read a value of a session, or guess one and check the guess:
// the session's payloads hold values and texts until Erase, the prompt
// record of a content-on destination holds the text, and nothing else
// holds either, or a plain hash of one, at any time. The session has an
// approval, a tool that adds to the text, a subagent that gets a value copied
// and fails for a missing one, a delegation, a weft.Subagent, a steer, a compaction, a value nobody
// declares, and a run that ends without instructions.
func TestPromptValuesCannotBeGuessed(t *testing.T) {
	const secret, stray, kidSecret = "Zebulon-Quux", "Xanthippe-Plover", "Wolfram-Kestrel"
	const text = "v1 helps " + secret + ", friendly, 10.5."
	const snippet = "Ask before a refund."
	const sent = text + "\n\n" + snippet // with what the tool adds
	const kidText = "v1 helps " + kidSecret + ", friendly, 10.5."
	secrets := []string{secret, stray, kidSecret}

	// guesses are what a reader would hash to check a guess: the values and
	// the texts, plain and as the JSON they are stored as.
	var guesses []string
	guess := func(parts ...string) {
		for _, s := range parts {
			quoted, _ := json.Marshal(s)
			for _, form := range []string{s, string(quoted), `{"instructions":` + string(quoted) + `}`, `{"customer":` + string(quoted) + `}`} {
				guesses = append(guesses, sums([]byte(form))...)
			}
		}
	}
	guess(secret, stray, kidSecret, text, sent, kidText)

	check := func(where string, b []byte, allowed bool) {
		t.Helper()
		for _, g := range guesses {
			if bytes.Contains(b, []byte(g)) {
				t.Errorf("%s holds a plain hash of a value or a text", where)
			}
		}
		for _, s := range secrets {
			if !allowed && bytes.Contains(b, []byte(s)) {
				t.Errorf("%s holds the value %q", where, s)
			}
		}
	}

	ctx := context.Background()
	rp := newRecPipe(t)
	var logs bytes.Buffer
	logger := core.Logger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	path := filepath.Join(t.TempDir(), "s.db")
	files := func(when string, allowed bool) {
		t.Helper()
		for _, f := range []string{path, path + "-wal"} {
			b, err := os.ReadFile(f)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
			check(when+": "+filepath.Base(f), b, allowed)
		}
	}
	var seen [][]byte // what the public reads, hooks and errors give
	see := func(v any) {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, b, fmt.Appendf(nil, "%+v", v))
	}
	asked := 0
	st, err := thread.SQLite(path, thread.Keys(fixedSecret("a secret of 32 bytes for a test.")),
		thread.OnApproval(func(_ context.Context, a thread.ToolApproval) { asked++; see(a) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	model := wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "ask", ID: "c1", Args: `{"prompt":"look"}`}),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c2", Args: `{"order":1}`}),
		wefttest.ToolCalls(wefttest.Call{Name: "check", ID: "c3", Args: `{"prompt":"check it"}`}),
		wefttest.Say("refunded"),
		wefttest.Fail(errors.New("the provider is down")),
	)
	refund := core.Tool("refund", "Refund an order.", func(context.Context, struct {
		Order int `json:"order"`
	}) (string, error) {
		return "refunded", nil
	}, core.RequireApproval(), core.PromptSnippet(snippet))
	kidModel := wefttest.Script(wefttest.Say("seen"), wefttest.Say("done"))
	kid := mustDefineAs(t, "kid", rp.agent(kidModel, logger), thread.Instructions(mustPrompt(t, "kid", supportV1)))
	def := mustDefineAs(t, "support", rp.agent(model, refund, core.Subagent("check", "Checks.", rp.agent(wefttest.Script(wefttest.Say("fine")), logger), core.NoApproval()), logger), thread.Instructions(mustPrompt(t, "support", supportV1)), thread.Subagent("ask", "Asks.", kid, thread.ToolPolicy(core.NoApproval())),
		thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	front, err := thread.SQLite(path, thread.Keys(fixedSecret("a secret of 32 bytes for a test.")), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = front.Close() }()
	s := startAt(t, front, "s1", def)
	w := mustWorker(t, st, def, kid)
	// The program whose subagent needs a value that the parent's run did not
	// have.
	needsRegion := strings.Replace(supportV1, "values:\n", "values:\n  region: string\n", 1)
	later := mustWorker(t, st, mustDefineAs(t, "support", core.New(wefttest.Script()), thread.Instructions(mustPrompt(t, "support", needsRegion)),
		thread.Subagent("ask", "Asks.", mustDefineAs(t, "kid", rp.agent(wefttest.Script(), logger), thread.Instructions(mustPrompt(t, "kid", needsRegion))), thread.ToolPolicy(core.NoApproval()))))

	var turns []string
	ended := func(s *thread.Session, turn *thread.Turn, want thread.TurnState) thread.Result {
		t.Helper()
		res, err := restOf(t, turn)
		if res.State != want {
			t.Fatalf("the turn is %v, %v; want %v", res.State, err, want)
		}
		if err != nil {
			see(err.Error())
		}
		if s.Key().ID == "s1" {
			turns = append(turns, turn.ID())
		}
		all := res
		b, err := json.Marshal(res) // the JSON leaves the values out
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, b)
		res.Values = nil // the one public read that gives them
		see(res)
		return all
	}

	// A run with a subagent and an approval.
	turn := mustSend(t, s, "refund me", thread.Values(vals{"customer": secret, "nobody": stray}))
	queued, err := s.Queue(ctx)
	if err != nil {
		t.Fatal(err)
	}
	see(queued)
	wakeBy(t, w, s)
	var child *thread.Session
	for c, err := range s.Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		child = st.Session(c.Key)
		wakeBy(t, later, child)
		ended(child, child.Turn(c.Turn), thread.TurnFailed)
	}
	if child == nil {
		t.Fatal("no subagent ran")
	}
	mustSend(t, child, "again", thread.Values(vals{"customer": kidSecret}))
	wakeBy(t, w, child)
	wakeBy(t, w, s)
	res := ended(s, turn, thread.TurnAwaitingApproval)
	if res.Values["customer"] != secret || res.Values["nobody"] != stray {
		t.Fatalf("Result.Values = %v", res.Values)
	}
	mustSend(t, s, "hurry", thread.BusySteer, thread.Values(vals{"nobody": stray}))
	if err := st.ToolApproval(res.ToolApprovals[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	wakeBy(t, w, s)
	ended(s, turn, thread.TurnAnswered)
	// A run whose provider fails, and one with no customer.
	turn = mustSend(t, s, "again")
	wakeBy(t, w, s)
	ended(s, turn, thread.TurnFailed)
	turn = mustSend(t, s, "again", thread.Values(vals{"customer": nil, "tone": "cold"}))
	wakeBy(t, w, s)
	ended(s, turn, thread.TurnFailed)
	for _, sys := range systems(model) {
		if sys != sent {
			t.Fatalf("the model was sent %q, want %q", sys, sent)
		}
	}
	if n := len(systems(model)); n != 5 || asked == 0 {
		t.Fatalf("%d model calls and %d calls of OnApproval, want 5 and some", n, asked)
	}
	// A delegation, and one refused for a value the session has not.
	job, err := s.Delegate(ctx, kid, "look", thread.IdempotencyKey("d0"))
	if job != nil || !errors.Is(err, thread.ErrPrompt) {
		t.Fatalf("Delegate = %v, %v; want ErrPrompt: the last run cleared the customer", job, err)
	}
	see(err.Error())
	mustSend(t, s, "again", thread.Values(vals{"customer": secret, "tone": nil}))
	wakeBy(t, w, s)
	if job, err = s.Delegate(ctx, kid, "look", thread.IdempotencyKey("d1")); err != nil {
		t.Fatal(err)
	}
	var task *thread.Session
	for c, err := range s.Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		seen = append(seen, fmt.Appendf(nil, "%+v", c))
		if c.Turn == job.ID() {
			task = st.Session(c.Key)
		}
	}
	wakeBy(t, w, task)
	ended(task, job, thread.TurnAnswered)
	if got := systems(kidModel); len(got) != 2 || got[0] != kidText || got[1] != text {
		t.Fatalf("the children's model was sent %q", got)
	}
	plan, err := w.Compact(ctx, s.Key())
	if err != nil {
		t.Fatal(err)
	}
	see(plan)

	// The public reads.
	for _, x := range []*thread.Session{s, child, task} {
		last := ""
		for e, err := range x.Entries(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			see(e)
			last = e.ID
		}
		way, err := x.Path(ctx, last)
		if err != nil || len(way) == 0 {
			t.Fatalf("Path: %d entries, %v", len(way), err)
		}
		see(way)
		msgs, err := x.Messages(ctx)
		if err != nil {
			t.Fatal(err)
		}
		see(msgs)
		info, err := x.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		see(info)
		for a, err := range x.ApprovalAudit(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			see(a)
		}
	}
	for _, id := range turns {
		for ev, err := range s.Turn(id).Events(ctx) {
			if err != nil {
				see(err.Error())
				break
			}
			see(ev)
		}
	}
	watching, stop := context.WithCancel(ctx)
	head := headSeq(t, s)
	for e, err := range s.Watch(watching) {
		if err != nil {
			t.Fatal(err)
		}
		see(e)
		if e.Seq == head {
			break
		}
	}
	stop()

	// The stored records: a payload may hold the values, an envelope (the
	// head, and the payload's keyed commit) never.
	js, ids, payloads := thread.JournalOf(st), map[string]bool{}, 0
	for _, x := range []*thread.Session{s, child, task} {
		rows, err := js.Read(ctx, x.Key(), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			for _, v := range secrets {
				if bytes.Contains(r.Payload.Inline, []byte(v)) { // a guess of the whole payload too
					payloads++
					guesses = append(guesses, sums(r.Payload.Inline)...)
					break
				}
			}
			if r.Kind == journal.KindModel && r.Phase == journal.PhaseResult {
				var h journal.ModelResultHead
				if err := json.Unmarshal(r.Head, &h); err != nil {
					t.Fatal(err)
				}
				if h.Req != nil {
					ids[h.Req.Sys] = true
				}
			}
		}
		for _, r := range rows {
			check(fmt.Sprintf("%s record %d (%s/%s)", x.Key().ID, r.Seq, r.Kind, r.Phase), r.Envelope, false)
		}
	}
	if payloads == 0 {
		t.Fatal("no payload holds a value: the test looks in the wrong place")
	}
	if delete(ids, ""); len(ids) != 3 {
		t.Errorf("%d ids of a text in the model results, want one for each of the 3 runs with a model answer: %v", len(ids), ids)
	}
	files("before Erase", true)
	var export bytes.Buffer
	if err := s.Export(ctx, &export); err != nil {
		t.Fatal(err)
	}
	check("the export", export.Bytes(), true)

	// Telemetry, and what the program is given.
	if err := rp.p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	for i, b := range seen {
		check(fmt.Sprintf("read %d (%.200s)", i, b), b, false)
	}
	check("the log", logs.Bytes(), false)
	version := mustPrompt(t, "support", supportV1).Version()
	for dest, c := range map[string]*recCapture{"content on": rp.on, "content off": rp.off} {
		named, texts := 0, 0
		hashes := map[string]map[string]bool{} // of the text, by turn
		count := func(attrs []attribute.KeyValue) {
			at := map[string]string{}
			for _, kv := range attrs {
				at[string(kv.Key)] = kv.Value.String()
			}
			if at["weft.prompt.name"] != "" {
				named++
				if at["weft.prompt.version_id"] != version {
					t.Errorf("%s: weft.prompt.version_id is %q, want %q", dest, at["weft.prompt.version_id"], version)
				}
			}
			if h, id := at["weft.instructions.hash"], at["weft.turn"]+at["weft.session.id"]; h != "" && at["weft.prompt.name"] != "" { // not the subagent's own run
				if hashes[id] == nil {
					hashes[id] = map[string]bool{}
				}
				hashes[id][h] = true
			}
		}
		for _, sp := range c.spans {
			check(dest+", span "+sp.Name(), fmt.Appendf(nil, "%+v %+v %+v", sp.Attributes(), sp.Events(), sp.Status()), false)
			count(sp.Attributes())
		}
		for _, r := range c.logs {
			var attrs []attribute.KeyValue
			kind := ""
			r.WalkAttributes(func(kv attribute.KeyValue) bool {
				attrs = append(attrs, kv)
				if kv.Key == "weft.record" {
					kind = kv.Value.String()
				}
				return true
			})
			count(attrs)
			body := r.Body().String()
			check(dest+", record "+kind, fmt.Appendf(nil, "%s %v", body, attrs), kind == "prompt" && dest == "content on")
			if strings.Contains(body, secret) {
				texts++
			}
		}
		if named == 0 {
			t.Errorf("%s: nothing names the prompt", dest)
		}
		if (texts > 0) != (dest == "content on") {
			t.Errorf("%s: %d prompt records hold the text", dest, texts)
		}
		if len(hashes) == 0 {
			t.Errorf("%s: no run carries weft.instructions.hash", dest)
		}
		for id, hs := range hashes {
			if len(hs) != 1 {
				t.Errorf("%s: the steps of run %s carry %d instructions hashes, want one", dest, id, len(hs))
			}
		}
	}

	// After Erase nothing on disk holds a value, a text or a hash of one.
	for _, x := range []*thread.Session{child, task, s} {
		if err := x.Erase(ctx, "op1"); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Fatal(err)
		}
	}
	files("after Erase", false)
	export.Reset()
	if err := s.Export(ctx, &export); err != nil {
		t.Fatal(err)
	}
	check("the export after Erase", export.Bytes(), false)
}

// headSeq is the seq of s's last record.
func headSeq(t testing.TB, s *thread.Session) uint64 {
	t.Helper()
	stat, err := thread.JournalOf(thread.StorageOf(s)).Stat(context.Background(), s.Key())
	if err != nil {
		t.Fatal(err)
	}
	return stat.HeadSeq
}
