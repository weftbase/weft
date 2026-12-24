package engine_test

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// The agent names the test fixtures record: every child tool's
// (RunsAgent), and every env session's (newEnvOn), so every fork's.
const (
	testChildAgent = "research-agent"
	testAgent      = "test-agent"
)

// keyCheckOf recomputes a header's key check apart from KeyCheck:
// "m1:" + hex(HMAC-SHA256(salt, "weft.key_check.v1" 0x00 key_ref)).
func keyCheckOf(salt []byte, keyRef string) string {
	m := hmac.New(sha256.New, salt)
	m.Write([]byte("weft.key_check.v1"))
	m.Write([]byte{0})
	m.Write([]byte(keyRef))
	return "m1:" + hex.EncodeToString(m.Sum(nil))
}

// childSaltOf recomputes the salt of child session child of a parent
// whose salt is parent.
func childSaltOf(parent []byte, child string) []byte {
	m := hmac.New(sha256.New, parent)
	m.Write([]byte("child-salt\x00" + child + "\x00"))
	return m.Sum(nil)
}

// wantHeaderExt checks that h records agent (ExtAgent) and the key check
// of its own key_ref under salt (ExtKeyCheck).
func wantHeaderExt(t *testing.T, h journal.Header, agent string, salt []byte) {
	t.Helper()
	if got := HeaderAgent(h); got != agent {
		t.Errorf("header %q agent %q, want %q (ext %s)", h.ID, got, agent, h.Ext)
	}
	want, _ := journal.Marshal(keyCheckOf(salt, h.KeyRef))
	if got := string(h.Ext[ExtKeyCheck]); got != string(want) {
		t.Errorf("header %q key_check %s, want %s", h.ID, got, want)
	}
}

func TestKeyCheck(t *testing.T) {
	got, err := KeyCheck([]byte("s"), "thread/x")
	if err != nil || got != keyCheckOf([]byte("s"), "thread/x") {
		t.Fatalf("KeyCheck = %q, %v; want %q", got, err, keyCheckOf([]byte("s"), "thread/x"))
	}
	if _, err := KeyCheck(nil, "thread/x"); !errors.Is(err, journal.ErrNoSalt) {
		t.Fatalf("KeyCheck with no salt = %v, want ErrNoSalt", err)
	}
}

// HeaderExt refuses every name outside the label grammar, and no salt.
func TestHeaderExtRefuses(t *testing.T) {
	for name, bad := range map[string]string{
		"no name":        "",
		"bad first byte": ".bot",
		"bad byte":       "my bot",
		"65 bytes":       strings.Repeat("a", 65),
	} {
		if ext, err := HeaderExt(bad, []byte("s"), "r", et0, ""); !errors.Is(err, journal.ErrBadID) || ext != nil {
			t.Errorf("%s: HeaderExt(%q) = %s, %v; want ErrBadID", name, bad, ext, err)
		}
	}
	if _, err := HeaderExt("bot", nil, "r", et0, ""); !errors.Is(err, journal.ErrNoSalt) {
		t.Errorf("HeaderExt with no salt = %v, want ErrNoSalt", err)
	}
	if _, err := HeaderExt("bot", []byte("s"), "r", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC), ""); !errors.Is(err, journal.ErrNotCanonical) {
		t.Errorf("HeaderExt created in year 10000 = %v, want ErrNotCanonical", err)
	}
}

// wantCreatedAt checks that h records at, cut to the millisecond, as
// its creation time (ExtCreatedAt).
func wantCreatedAt(t *testing.T, h journal.Header, at time.Time) {
	t.Helper()
	if got, want := HeaderCreatedAt(h), at.Truncate(time.Millisecond); !got.Equal(want) || got.Location() != time.UTC {
		t.Errorf("header %q created_at %v (ext %s), want %v", h.ID, got, h.Ext[ExtCreatedAt], want)
	}
}

// HeaderExt records the creation time in journal.Time's one form: an
// instant gives the same bytes whatever its zone or its digits below a
// millisecond, so the header's canonical bytes and hash are those of the
// instant alone; the zero time is not set and writes no key.
// HeaderCreatedAt reads it back in UTC, and reads the
// zero time for a header with no such key or a value in any other form:
// a malformed value is not damage.
func TestHeaderExtCreatedAt(t *testing.T) {
	at := time.Date(2026, 10, 1, 12, 0, 0, 1_000_000, time.UTC)
	var first []byte
	for name, created := range map[string]time.Time{
		"utc":                 at,
		"below a millisecond": at.Add(999_999),
		"another zone":        at.In(time.FixedZone("x", 5*3600+1800)),
		"west of UTC":         at.In(time.FixedZone("y", -7*3600)),
	} {
		ext, err := HeaderExt("bot", []byte("s"), "r", created, "")
		if err != nil {
			t.Fatal(err)
		}
		if got := string(ext[ExtCreatedAt]); got != `"2026-10-01T12:00:00.001Z"` {
			t.Errorf("%s: created_at %s, want \"2026-10-01T12:00:00.001Z\"", name, got)
		}
		h := journal.Header{Format: journal.Format, ID: "s1", Gen: "g1", KeyRef: "r", IDScheme: journal.IDSchemeI1, Ext: ext}
		b, err := journal.CanonicalHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first = b
		} else if !bytes.Equal(b, first) {
			t.Errorf("%s: header bytes %s, want %s", name, b, first)
		}
		wantCreatedAt(t, h, at)
	}
	for name, created := range map[string]time.Time{
		"zero":                     {},
		"zero below a millisecond": time.Time{}.Add(999_999),
	} {
		ext, err := HeaderExt("bot", []byte("s"), "r", created, "")
		if err != nil {
			t.Fatal(err)
		}
		if raw, ok := ext[ExtCreatedAt]; ok || len(ext) != 2 {
			t.Errorf("%s: ext %v holds created_at %s, want agent and key_check alone", name, ext, raw)
		}
	}
	h := journal.Header{ID: "s1", Ext: map[string]json.RawMessage{}}
	if got := HeaderCreatedAt(h); !got.IsZero() {
		t.Errorf("no created_at: %v, want the zero time", got)
	}
	for _, raw := range []string{
		`"2026-10-01T12:00:00Z"`, `"2026-10-01T12:00:00.001+00:00"`, `"2026-10-01 12:00:00.001Z"`,
		`"2026-10-01T12:00:00.0010Z"`, `"2026-10-01T12:00:00.001z"`, `1790000000000`, `null`, `"x"`, `{}`,
	} {
		h.Ext[ExtCreatedAt] = json.RawMessage(raw)
		if got := HeaderCreatedAt(h); !got.IsZero() {
			t.Errorf("created_at %s: %v, want the zero time", raw, got)
		}
	}
}

// A header carrying created_at is a format-8 header every reader of the
// format decodes: the key is one more ext member, canonical and inside
// the hash, and the reads of the other keys (HeaderAgent, KeysMatch)
// give what they give for the same header without it. A reader that
// does not know the key ignores it, as it ignores any ext member.
func TestHeaderWithCreatedAtReadsAsBefore(t *testing.T) {
	ext, err := HeaderExt(testAgent, salt, "key1", et0, "")
	if err != nil {
		t.Fatal(err)
	}
	with := journal.Header{Format: journal.Format, ID: "s1", Gen: "g1", KeyRef: "key1", IDScheme: journal.IDSchemeI1, Ext: ext}
	without := with
	without.Ext = map[string]json.RawMessage{ExtAgent: ext[ExtAgent], ExtKeyCheck: ext[ExtKeyCheck]}
	ring := map[string][]byte{"key1": salt}
	var hashes []string
	for name, h := range map[string]journal.Header{"with": with, "without": without} {
		if err := h.Validate(); err != nil {
			t.Fatalf("%s: Validate: %v", name, err)
		}
		b, err := journal.CanonicalHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		got, err := journal.DecodeStoredHeader(b)
		if err != nil {
			t.Fatalf("%s: DecodeStoredHeader(%s): %v", name, b, err)
		}
		if again, _ := journal.CanonicalHeader(got); !bytes.Equal(again, b) {
			t.Fatalf("%s: decoded header re-encodes as %s, want %s", name, again, b)
		}
		if a := HeaderAgent(got); a != testAgent {
			t.Errorf("%s: HeaderAgent = %q", name, a)
		}
		if ok, err := KeysMatch(ring, got); !ok || err != nil {
			t.Errorf("%s: KeysMatch = %v, %v", name, ok, err)
		}
		hashes = append(hashes, journal.ChainHash(b))
	}
	if hashes[0] == hashes[1] {
		t.Fatal("created_at is not inside the header hash")
	}
}

// A delegated child's header records its agent and the key check of its
// own key_ref under its own salt (derived from the parent's); a
// delegation with a bad agent name creates nothing.
func TestDelegateHeaderExt(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := newDelegEnv(t, b)
			child, _, err := p.dlg.Delegate(ctx, p.k, "job-1", "find order 7", []string{"summarizer"}, false, "", nil)
			if err != nil {
				t.Fatal(err)
			}
			h := p.headerOf(p.childKey(child))
			wantHeaderExt(t, h, "summarizer", childSaltOf(salt, child))
			wantCreatedAt(t, h, p.clk.Now()) // the Delegator's clock
			for _, bad := range []string{"", "my bot"} {
				if _, _, err := p.dlg.Delegate(ctx, p.k, "job-"+bad, "x", []string{bad}, false, "", nil); !errors.Is(err, journal.ErrBadID) {
					t.Fatalf("Delegate with agent %q = %v, want ErrBadID", bad, err)
				}
			}
			ids, err := p.children(p.k)
			if err != nil || len(ids) != 1 {
				t.Fatalf("Children = %v, %v; want only job-1's", ids, err)
			}
		})
	}
}

// A child's salt follows the documented rule alone (journal-format.md
// §6): HMAC-SHA256 of the top-level salt, its key_ref's with the "/"+id
// suffix cut off, over "child-salt" 0x00 id 0x00. A keyring entry under
// the child's own key_ref changes nothing: a child's salt always derives.
func TestChildSaltIsDerivedOnly(t *testing.T) {
	p := newDelegEnv(t, "memory")
	child, err := DelegatedChild(salt, p.k.ID, "job-1")
	if err != nil {
		t.Fatal(err)
	}
	p.dlg.Keyring[ChildKeyRef("key1", child)] = []byte("a salt of the child's own")
	got, _, err := p.dlg.Delegate(ctx, p.k, "job-1", "find order 7", []string{"summarizer"}, false, "", nil)
	if err != nil || got != child {
		t.Fatalf("Delegate = %q, %v; want child %q", got, err, child)
	}
	h := p.headerOf(journal.SessionKey{Namespace: p.k.Namespace, ID: child})
	top, ok := strings.CutSuffix(h.KeyRef, "/"+h.ID)
	if !ok || top != "key1" {
		t.Fatalf("child key_ref %q, want the parent's %q plus /%s", h.KeyRef, "key1", h.ID)
	}
	wantHeaderExt(t, h, "summarizer", childSaltOf(salt, h.ID)) // salt: the keyring entry under top
}

// A child tool's child header records the tool's agent and its key check.
func TestChildToolHeaderExt(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.offer("m1", "delegate it")
	c.drive()
	var ids []string
	for d, err := range Delegations[struct{}](ctx, Delegator{Store: c.store}, c.k, nil) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, d.Child)
	}
	if len(ids) == 0 {
		t.Fatal("no children")
	}
	for _, id := range ids {
		h := c.headerOf(journal.SessionKey{Namespace: c.k.Namespace, ID: id})
		wantHeaderExt(t, h, testChildAgent, childSaltOf(salt, id))
		wantCreatedAt(t, h, c.clk.Now()) // the waking worker's clock
	}
}

// A fork records its origin's agent and the key check of its own key_ref
// under its own salt, a fork of a fork too. An origin whose header
// records no agent is damaged: Fork refuses it with ErrBadFork and
// ErrDamaged; one whose name is outside the grammar, with ErrBadFork and
// journal.ErrBadID. A refused Fork creates nothing.
func TestForkHeaderExt(t *testing.T) {
	e := newEnvOn(t, "memory")
	killAtFirstDispatch(t, e)
	at := uint64(len(e.read()))
	wantCreatedAt(t, e.headerOf(e.k), et0)
	e.clk.Add(time.Hour)
	f1 := e.fork(at, "f1")
	wantHeaderExt(t, e.headerOf(f1), testAgent, forkSalt)
	wantCreatedAt(t, e.headerOf(f1), e.clk.Now()) // the fork's own time, not its origin's
	wantCreatedAt(t, e.headerOf(e.k), et0)
	h, err := Fork(ctx, e.store, f1, at, ForkSpec{ID: "f2", KeyRef: "key3", Salt: []byte("f2-salt"), Keyring: map[string][]byte{"key2": forkSalt}})
	if err != nil {
		t.Fatal(err)
	}
	wantHeaderExt(t, h, testAgent, []byte("f2-salt"))

	for name, c := range map[string]struct {
		ext  map[string]json.RawMessage
		want error
	}{
		"no ext":         {nil, ErrDamaged},
		"no agent":       {map[string]json.RawMessage{ExtKeyCheck: e.headerOf(e.k).Ext[ExtKeyCheck]}, ErrDamaged},
		"not a string":   {map[string]json.RawMessage{ExtAgent: json.RawMessage(`7`)}, ErrDamaged},
		"bad first byte": {map[string]json.RawMessage{ExtAgent: json.RawMessage(`"_x"`)}, journal.ErrBadID},
		"bad byte":       {map[string]json.RawMessage{ExtAgent: json.RawMessage(`"a b"`)}, journal.ErrBadID},
	} {
		k := journal.SessionKey{Namespace: e.k.Namespace, ID: "o-" + strings.ReplaceAll(name, " ", "-")}
		recs := e.read()[:at]
		rs := make([]journal.Record, len(recs))
		for i, r := range recs {
			rs[i] = r.Record
		}
		x, err := journal.Copy(journal.Header{Format: journal.Format, ID: k.ID, Namespace: k.Namespace, KeyRef: "key1", IDScheme: journal.IDSchemeI1, Ext: c.ext}, 0, rs)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.store.Import(ctx, x); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		_, err = Fork(ctx, e.store, k, at, ForkSpec{ID: "f3", KeyRef: "key3", Salt: []byte("x"), Keyring: originRing})
		if !errors.Is(err, c.want) || !errors.Is(err, ErrBadFork) {
			t.Errorf("%s: Fork = %v, want %v and ErrBadFork", name, err, c.want)
		}
		if _, err := e.store.Stat(ctx, journal.SessionKey{Namespace: e.k.Namespace, ID: "f3"}); !errors.Is(err, journal.ErrNotFound) {
			t.Fatalf("%s: a refused Fork created its session: %v", name, err)
		}
	}
}

// The ext HeaderExt writes is the one journal's canonical vector
// header_created_at pins: the header built from it encodes to that
// file's bytes.
func TestHeaderExtMatchesCanonicalVector(t *testing.T) {
	want, err := os.ReadFile(filepath.Join("..", "..", "journal", "testdata", "canonical", "header_created_at.json"))
	if err != nil {
		t.Fatal(err)
	}
	ext, err := HeaderExt("support-bot", []byte("salt-5"), "salt/5", time.Date(2026, 11, 11, 9, 0, 0, 123_456_789, time.UTC), "")
	if err != nil {
		t.Fatal(err)
	}
	b, err := journal.CanonicalHeader(journal.Header{Format: journal.Format, ID: "s_05", Gen: "g_05", KeyRef: "salt/5", IDScheme: journal.IDSchemeI1, Ext: ext})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(b, want) {
		t.Fatalf("header from HeaderExt %s, want the vector %s", b, want)
	}
	want, err = os.ReadFile(filepath.Join("..", "..", "journal", "testdata", "canonical", "header_created_by.json"))
	if err != nil {
		t.Fatal(err)
	}
	if ext, err = HeaderExt("support-bot", []byte("salt-5"), "salt/5", time.Date(2026, 11, 11, 9, 0, 0, 123_456_789, time.UTC), "user:alice"); err != nil {
		t.Fatal(err)
	}
	h := journal.Header{Format: journal.Format, ID: "s_05", Gen: "g_05", KeyRef: "salt/5", IDScheme: journal.IDSchemeI1, Ext: ext}
	if b, err = journal.CanonicalHeader(h); err != nil || !bytes.Equal(b, want) {
		t.Fatalf("header from HeaderExt by user:alice %s %v, want the vector %s", b, err, want)
	}
	if got := HeaderCreatedBy(h); got != "user:alice" {
		t.Fatalf("HeaderCreatedBy = %q", got)
	}
}

// TestHeaderCreatedBy: an empty actor writes no key, the one stored
// form of "not set"; a by that is not valid UTF-8 is refused; a header
// without the key, or with a value that is not a string, reads "".
func TestHeaderCreatedBy(t *testing.T) {
	ext, err := HeaderExt("bot", []byte("s"), "r", et0, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := ext[ExtCreatedBy]; ok {
		t.Fatalf("ext %s holds created_by for no actor", ext)
	}
	if _, err := HeaderExt("bot", []byte("s"), "r", et0, "a\xff"); !errors.Is(err, journal.ErrNotCanonical) {
		t.Fatalf("HeaderExt of invalid UTF-8 = %v, want ErrNotCanonical", err)
	}
	for _, raw := range []string{"", `7`, `null`} {
		h := journal.Header{Ext: map[string]json.RawMessage{}}
		if raw != "" {
			h.Ext[ExtCreatedBy] = json.RawMessage(raw)
		}
		if got := HeaderCreatedBy(h); got != "" {
			t.Errorf("HeaderCreatedBy(%q) = %q, want \"\"", raw, got)
		}
	}
}
