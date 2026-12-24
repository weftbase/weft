package engine_test

import (
	"encoding/json"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// A message BusySteer delivered into the open turn is a steer record
// naming the open turn and the message's own minted turn; a steer row
// (Turn.Steer's) mints no turn, so its record names none. Both fold
// the same whole and split.
func TestSteerNamesTheMessageTurn(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	open, release, done := busyRun(t, e, in, &steerModel{})
	msgTurn, _, err := in.SendAs(ctx, e.k, alice, "m2", core.User("only the blue one"), BusySteer)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := in.Steer(ctx, e.k, alice, "s1", open, core.User("and quickly")); err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	var named, plain int
	for _, r := range recsOf(e.read(), journal.KindSteer) {
		var h journal.SteerHead
		if err := DecodeHead(r.Head, &h); err != nil || h.TurnID != open {
			t.Fatalf("steer %s: %v", r.Head, err)
		}
		switch h.MessageTurnID {
		case msgTurn:
			named++
		case "":
			plain++
		default:
			t.Fatalf("steer %s names another turn", r.Head)
		}
	}
	if named != 1 || plain != 1 {
		t.Fatalf("steers naming the message %d, naming none %d; want 1 and 1 (journal %v)", named, plain, shape(e.read()))
	}
	checkStored(t, "steered", e.store, e.k)
	e.wellFormed()
}

// A message refused at the writer is an inbox note whose reason says why
// and which names the message's minted turn: a BusyReject row that raced
// the idle check (busy), a row that does not decode (input). A note
// with no reason names no turn.
func TestNoteNamesTheRefusedMessageTurn(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	_, release, done := busyRun(t, e, in, &steerModel{})
	offer := func(key, turnID string, head map[string]string, payload []byte) {
		t.Helper()
		head["turn_id"] = turnID
		h, err := journal.CanonicalHead(head)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: RowMessage, DedupeKey: key, From: "alice", Head: h, Payload: payload}); err != nil {
			t.Fatal(err)
		}
	}
	p, err := json.Marshal(core.User("raced"))
	if err != nil {
		t.Fatal(err)
	}
	offer("message:raced", "t:raced", map[string]string{"busy": "reject"}, p)
	offer("message:bad", "t:bad", map[string]string{}, []byte("not a message"))
	if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: RowCancel, DedupeKey: "cancel:none", From: "alice"}); err != nil { // applies to nothing
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, r := range recsOf(e.read(), journal.KindInbox) {
		var h journal.NoteHead
		if err := DecodeHead(r.Head, &h); err != nil {
			t.Fatal(err)
		}
		got[h.Reason] = h.MessageTurnID
	}
	want := map[string]string{journal.NoteBusy: "t:raced", journal.NoteInput: "t:bad", "": ""}
	if len(got) != len(want) {
		t.Fatalf("notes %v, want %v", got, want)
	}
	for reason, turn := range want {
		if g, ok := got[reason]; !ok || g != turn {
			t.Fatalf("notes %v, want %v", got, want)
		}
	}
	checkStored(t, "refused", e.store, e.k)
	e.wellFormed()
}
