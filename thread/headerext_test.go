package thread_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// hmacHex is "m1:" + hex(HMAC-SHA256(key, parts joined)).
func hmacHex(key []byte, parts ...string) string {
	m := hmac.New(sha256.New, key)
	for _, p := range parts {
		m.Write([]byte(p))
	}
	return "m1:" + hex.EncodeToString(m.Sum(nil))
}

// wantExt checks that h records agent under ext.agent and, under
// ext.key_check, "m1:" + hex(HMAC-SHA256(salt, "weft.key_check.v1" 0x00
// key_ref)) of its own key_ref.
func wantExt(t *testing.T, h journal.Header, agent string, salt []byte) {
	t.Helper()
	var name, check string
	if err := json.Unmarshal(h.Ext["agent"], &name); err != nil || name != agent {
		t.Errorf("header %q ext.agent %s, want %q", h.ID, h.Ext["agent"], agent)
	}
	want := hmacHex(salt, "weft.key_check.v1", "\x00", h.KeyRef)
	if err := json.Unmarshal(h.Ext["key_check"], &check); err != nil || check != want {
		t.Errorf("header %q ext.key_check %s, want %q", h.ID, h.Ext["key_check"], want)
	}
}

// Start refuses an agent with no name with journal.ErrBadID, and
// writes nothing. (A name outside the label grammar never reaches it:
// core.Name panics on one.)
func TestStartRequiresAValidAgentName(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	for name, opts := range map[string][]core.Option{
		"no name": nil,
	} {
		s, err := startNew(ctx, st, core.New(wefttest.Script(), opts...))
		if !errors.Is(err, journal.ErrBadID) || s != nil {
			t.Errorf("%s: Create = %v, %v; want journal.ErrBadID", name, s, err)
		}
	}
	if got, err := listSessions(ctx, st, thread.SessionQuery{}); err != nil || len(got) != 0 {
		t.Fatalf("refused Creates left %d sessions (%v)", len(got), err)
	}
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(), core.Name(strings.Repeat("a", 64))))
	if s == nil {
		t.Fatal("Start refused a 64-byte name")
	}
}

// Every header weft writes records its agent and the key check of its own
// key_ref under its own salt: Start's (the agent's name, the Keys
// salt), a fork's (its origin's agent, its own salt) and a child's (the
// child's agent, the salt derived from its parent's).
func TestHeadersRecordAgentAndKeyCheck(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory(thread.Keys(secrets(func(_ context.Context, ref string) ([]byte, error) { return []byte("salt:" + ref), nil })))
	leaf := thread.Subagent("leaf", "Ask the leaf.", mustDefineAs(t, "leaf-agent", core.New(wefttest.Script(wefttest.Say("leaf answer")))), thread.ToolPolicy(core.NoApproval()))
	top := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "call-leaf", Args: `{"prompt":"q"}`}),
		wefttest.Say("done"),
		wefttest.Say("in the fork"),
	), core.Name("top-agent"))
	s := mustCreate(t, ctx, st, top, leaf)
	wantExt(t, headerOf(t, s), "top-agent", []byte("salt:"+headerOf(t, s).KeyRef))

	settled(t, ctx, s, "go")
	idle(t, ctx, s)
	kids := childrenOf(t, ctx, s)
	if len(kids) != 1 {
		t.Fatalf("Children = %v", kids)
	}
	ch, err := journal.ReadHeader(ctx, thread.JournalOf(st), journal.SessionKey{ID: kids[0]})
	if err != nil {
		t.Fatal(err)
	}
	parentSalt := []byte("salt:" + headerOf(t, s).KeyRef)
	childSalt := hmac.New(sha256.New, parentSalt)
	childSalt.Write([]byte("child-salt\x00" + ch.ID + "\x00"))
	wantExt(t, ch, "leaf-agent", childSalt.Sum(nil))

	f := mustFork(t, ctx, s, mustLeaf(t, s))
	wantExt(t, headerOf(t, f), "top-agent", []byte("salt:"+headerOf(t, f).KeyRef))
}

// Every header weft writes records its agent, so one that records none
// is damaged: Start, Worker.Wake and so Fork refuse it with ErrDamaged, and
// nothing runs.
func TestAHeaderWithNoAgentIsDamaged(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent := core.New(wefttest.Script(wefttest.Say("one")), core.Name("now-agent"))
	s := mustCreate(t, ctx, st, agent)
	settled(t, ctx, s, "hello")
	idle(t, ctx, s)
	recs, err := thread.JournalOf(st).Read(ctx, journal.SessionKey{ID: s.Key().ID}, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	old := headerOf(t, s)
	old.ID, old.Gen, old.Ext = "s_old", "", nil
	rs := make([]journal.Record, len(recs))
	for i, r := range recs {
		rs[i] = r.Record
	}
	x, err := journal.Copy(old, 0, rs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := thread.JournalOf(st).Import(ctx, x); err != nil {
		t.Fatal(err)
	}
	if o, err := attach(ctx, st, "s_old", agent); !errors.Is(err, thread.ErrDamaged) || o != nil {
		t.Fatalf("Start of a header with no agent: opened %v, err %v; want ErrDamaged", o != nil, err)
	}
	if err := workerWake(ctx, st, thread.SessionKey{ID: "s_old"}, mustDefine(t, agent)); !errors.Is(err, thread.ErrDamaged) || !errors.Is(err, thread.ErrNotServable) {
		t.Fatalf("Worker.Wake of a header with no agent = %v, want ErrDamaged", err)
	}
}
