package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// handleRead is what every verb of one handle answered, in a form two
// handles compare by.
type handleRead struct {
	state     thread.TurnState
	stateErr  string
	res       thread.Result
	waitErr   string
	steerErr  string
	cancelErr string
}

// readHandle calls every verb of turn: State, Wait, Steer, then Cancel.
func readHandle(t *testing.T, ctx context.Context, turn *thread.Turn) handleRead {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, guard)
	defer cancel()
	var r handleRead
	var err error
	r.state, err = turn.State(ctx)
	r.stateErr = errText(err)
	r.res, err = turn.Wait(ctx)
	r.waitErr = errText(err)
	r.steerErr = errText(turn.Steer(ctx, core.User("late")))
	r.cancelErr = errText(turn.Cancel(ctx))
	return r
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// sameHandles fails unless got answers every verb as want does.
func sameHandles(t *testing.T, what string, want, got handleRead) {
	t.Helper()
	if !reflect.DeepEqual(want, got) {
		t.Errorf("%s: the handle from the id answers %+v, want %+v", what, got, want)
	}
}

// steeredSession runs, over js, a turn whose tool blocks, steers a
// message into it under BusySteer and waits for both: the session and
// the Send handle of the steered message.
func steeredSession(t *testing.T, ctx context.Context, js journal.Store) (*thread.Session, *thread.Turn) {
	t.Helper()
	tool, r := blockingTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")), tool, core.Name("test-agent"))
	a := mustCreate(t, ctx, over(t, js), agent)
	first, err := a.Send(ctx, core.User("first"))
	if err != nil {
		t.Fatal(err)
	}
	recv(t, r.entered, "the first turn's tool")
	sent, err := a.Send(ctx, core.User("also this"), thread.BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	return a, sent
}

// A message BusySteer delivered into the open turn reads the same from
// the handle Send returned and from Session.Turn of its id in another
// process: TurnSteered, every verb answering alike; and so after the
// sending process is gone.
func TestSteeredMessageReadsTheSameByID(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a, sent := steeredSession(t, ctx, js)
	want := readHandle(t, ctx, sent)
	if want.state != thread.TurnSteered || want.res.State != thread.TurnSteered || want.waitErr != "" {
		t.Fatalf("the Send handle reads %+v, want steered", want)
	}
	b := reopenManual(t, ctx, over(t, js), a)
	sameHandles(t, "another process", want, readHandle(t, ctx, b.Turn(sent.ID())))
	if err := thread.StorageOf(a).Close(); err != nil {
		t.Fatal(err)
	}
	c := reopenManual(t, ctx, over(t, js), b)
	sameHandles(t, "after the sender is gone", want, readHandle(t, ctx, c.Turn(sent.ID())))
}

// offerHook is a journal store that runs hook once, before the first
// message row lands.
type offerHook struct {
	journal.Store
	mu   sync.Mutex
	hook func()
}

func (s *offerHook) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	s.mu.Lock()
	h := s.hook
	if m.Kind != journal.OfferMessage {
		h = nil
	}
	if h != nil {
		s.hook = nil
	}
	s.mu.Unlock()
	if h != nil {
		h()
	}
	return s.Store.Offer(ctx, k, m)
}

// A message the BusyReject policy refused at the writer (its Send raced
// another one on an idle session) reads TurnFailed with ErrBusy from the
// Send handle and from Session.Turn of its id in another process, and
// after the sending process is gone; a message row that does not decode
// reads TurnFailed with ErrBadInput from every process.
func TestRefusedMessageReadsTheSameByID(t *testing.T) {
	ctx := context.Background()
	hs := &offerHook{Store: memstore.New(time.Now)}
	a := mustCreateManual(t, ctx, over(t, hs), core.New(wefttest.Script(wefttest.Say("winner")), core.Name("test-agent")))
	other := reopenManual(t, ctx, over(t, hs), a)
	var winner *thread.Turn
	hs.mu.Lock()
	hs.hook = func() { // the refused Send passed its idle check; another lands first
		var err error
		if winner, err = other.Send(ctx, core.User("winner")); err != nil {
			t.Error(err)
		}
	}
	hs.mu.Unlock()
	refused, err := a.Send(ctx, core.User("loser"), thread.BusyReject)
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, a)
	if res, err := wait(t, winner); err != nil || res.Text() != "winner" {
		t.Fatalf("the winner = %v, %v", res, err)
	}
	want := readHandle(t, ctx, refused)
	if want.state != thread.TurnFailed || want.res.State != thread.TurnFailed {
		t.Fatalf("the Send handle reads %+v, want failed", want)
	}
	if _, err := refused.Wait(ctx); !errors.Is(err, thread.ErrBusy) {
		t.Fatalf("Wait of the refused send = %v, want ErrBusy", err)
	}
	b := reopenManual(t, ctx, over(t, hs), a)
	sameHandles(t, "another process", want, readHandle(t, ctx, b.Turn(refused.ID())))
	if err := thread.StorageOf(a).Close(); err != nil {
		t.Fatal(err)
	}
	c := reopenManual(t, ctx, over(t, hs), b)
	sameHandles(t, "after the sender is gone", want, readHandle(t, ctx, c.Turn(refused.ID())))

	// A message row that does not decode, offered past Send: the note
	// that refuses it names its turn.
	head, err := journal.CanonicalHead(map[string]string{"turn_id": "t:bad"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := thread.JournalOf(thread.StorageOf(c)).Offer(ctx, thread.SessionKey{ID: c.Key().ID}, journal.InboxMsg{
		Kind: journal.OfferMessage, DedupeKey: "message:bad", From: "alice", Head: head, Payload: []byte("not a message"),
	}); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, c)
	bad := readHandle(t, ctx, c.Turn("t:bad"))
	if bad.state != thread.TurnFailed || bad.res.State != thread.TurnFailed {
		t.Fatalf("the bad message reads %+v, want failed", bad)
	}
	if _, err := c.Turn("t:bad").Wait(ctx); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("Wait of the bad message = %v, want ErrBadInput", err)
	}
	d := reopenManual(t, ctx, over(t, hs), c)
	sameHandles(t, "the bad message in another process", bad, readHandle(t, ctx, d.Turn("t:bad")))
}

// A Turn is the session and the turn id: it holds nothing else, so the
// handle Send returns and Session.Turn's are interchangeable.
func TestTurnHoldsTheSessionAndTheIDOnly(t *testing.T) {
	ty := reflect.TypeFor[thread.Turn]()
	var names []string
	for i := range ty.NumField() {
		names = append(names, ty.Field(i).Name)
	}
	if !reflect.DeepEqual(names, []string{"s", "id"}) {
		t.Fatalf("thread.Turn's fields = %v, want [s id]", names)
	}
}

// stripMessageTurns rewrites export x as a build before message_turn_id
// wrote it: the key dropped from every head, the chain recomputed.
func stripMessageTurns(t *testing.T, x journal.Exported) (journal.Exported, int) {
	t.Helper()
	stripped := 0
	prev := journal.ChainHash(x.Header)
	for i, r := range x.Records {
		dec := json.NewDecoder(bytes.NewReader(r.Envelope))
		dec.UseNumber()
		var env map[string]any
		if err := dec.Decode(&env); err != nil {
			t.Fatal(err)
		}
		if h, ok := env["head"].(map[string]any); ok {
			if _, ok := h["message_turn_id"]; ok {
				delete(h, "message_turn_id")
				stripped++
			}
		}
		env["prev"] = prev
		b, err := json.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		if x.Records[i].Envelope, err = journal.Canonicalize(b); err != nil {
			t.Fatal(err)
		}
		prev = journal.ChainHash(x.Records[i].Envelope)
	}
	return x, stripped
}

// A journal written before steer and note records named the message's
// turn: a handle from the id alone reads ErrNotFound for a steered
// message, as it did then, from every verb; nothing is guessed.
func TestSteeredMessageWithoutTheKeyIsNotFound(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a, sent := steeredSession(t, ctx, js)
	var buf bytes.Buffer
	if err := thread.StorageOf(a).Session(thread.SessionKey{ID: a.Key().ID}).Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	x, err := journal.ReadExport(&buf)
	if err != nil {
		t.Fatal(err)
	}
	x, n := stripMessageTurns(t, x)
	if n != 1 {
		t.Fatalf("stripped %d keys, want the steer's one", n)
	}
	old := memstore.New(time.Now)
	if _, err := old.Import(ctx, x); err != nil {
		t.Fatal(err)
	}
	b := reopenManual(t, ctx, over(t, old), a)
	got := readHandle(t, ctx, b.Turn(sent.ID()))
	for verb, err := range map[string]string{"State": got.stateErr, "Wait": got.waitErr, "Steer": got.steerErr, "Cancel": got.cancelErr} {
		if err == "" || !bytes.Contains([]byte(err), []byte("no such turn")) {
			t.Errorf("%s of a steered message without the key = %q, want ErrNotFound", verb, err)
		}
	}
	if _, err := b.Turn(sent.ID()).State(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("State = %v, want ErrNotFound", err)
	}
}

// Export then Import keeps the key: the imported session reads the
// steered message TurnSteered by its id. A fork holds the origin's
// records up to its fork point and no inbox row: forked after the steer,
// it reads TurnSteered too; forked before the message was sent, the
// fork never held the message, so its id is ErrNotFound there.
func TestSteeredMessageAcrossExportAndFork(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	tool, r := blockingTool()
	agent := core.New(wefttest.Script(wefttest.Say("hello"), wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")), tool, core.Name("test-agent"))
	a := mustCreate(t, ctx, over(t, js), agent)
	settled(t, ctx, a, "hi")
	before := mustLeaf(t, a)
	first, err := a.Send(ctx, core.User("first"))
	if err != nil {
		t.Fatal(err)
	}
	recv(t, r.entered, "the tool")
	sent, err := a.Send(ctx, core.User("also this"), thread.BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	r.open()
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, a)

	var buf bytes.Buffer
	if err := thread.StorageOf(a).Session(thread.SessionKey{ID: a.Key().ID}).Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(buf.Bytes(), []byte(`"message_turn_id":"`+sent.ID()+`"`)) {
		t.Fatalf("the export carries no message_turn_id %s", sent.ID())
	}
	other := over(t, memstore.New(time.Now))
	if _, err := other.Import(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	imp := reopenManual(t, ctx, other, a)
	if st := stateOf(t, ctx, imp.Turn(sent.ID())); st != thread.TurnSteered {
		t.Fatalf("imported: %v, want steered", st)
	}

	after := mustFork(t, ctx, a, mustLeaf(t, a))
	if st := stateOf(t, ctx, after.Turn(sent.ID())); st != thread.TurnSteered {
		t.Fatalf("fork after the steer: %v, want steered", st)
	}
	early := mustFork(t, ctx, a, before)
	if _, err := early.Turn(sent.ID()).State(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("fork before the message: %v, want ErrNotFound", err)
	}
	if st := stateOf(t, ctx, a.Turn(sent.ID())); st != thread.TurnSteered {
		t.Fatalf("the origin after the forks: %v, want steered", st)
	}
}
