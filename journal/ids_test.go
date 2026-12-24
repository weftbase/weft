package journal

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"regexp"
	"strings"
	"testing"
	"time"
)

// idFixedRand returns a reader with n bytes of the given seed byte pattern,
// so random ids are reproducible in tests.
func idFixedRand(seed byte, n int) *bytes.Reader {
	b := make([]byte, n)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return bytes.NewReader(b)
}

func idMustModelStep(t *testing.T, seed byte) string {
	t.Helper()
	id, err := NewModelStepID(idFixedRand(seed, 16))
	if err != nil {
		t.Fatalf("NewModelStepID: %v", err)
	}
	return id
}

// Test-side copies of the mint formulas, written independently so the
// tests pin them.
func idtSHA32(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:16])
}

func idtHMACHex(salt []byte, msg string) string {
	m := hmac.New(sha256.New, salt)
	m.Write([]byte(msg))
	return hex.EncodeToString(m.Sum(nil))
}

func idtHMAC32(salt []byte, msg string) string { return idtHMACHex(salt, msg)[:32] }

var idModelStepRE = regexp.MustCompile(`^m[a-z2-7]{26}$`)

func TestModelStepIDRandom(t *testing.T) {
	a := idMustModelStep(t, 1)
	b := idMustModelStep(t, 2)
	if !idModelStepRE.MatchString(a) || !idModelStepRE.MatchString(b) {
		t.Fatalf("model step ids %q %q do not match %s", a, b, idModelStepRE)
	}
	if a == b {
		t.Fatalf("different random input gave the same model step id %q", a)
	}
	if again := idMustModelStep(t, 1); again != a {
		t.Fatalf("same random input gave %q then %q", a, again)
	}
	if _, err := NewModelStepID(bytes.NewReader([]byte{1, 2, 3})); !errors.Is(err, ErrBadID) {
		t.Fatalf("short random source: got %v, want ErrBadID", err)
	}
	if IDSchemeI1 != "i1" {
		t.Fatalf("IDSchemeI1 = %q, want i1", IDSchemeI1)
	}
}

func TestStepIDEscaping(t *testing.T) {
	m := idMustModelStep(t, 7)
	long := strings.Repeat("x", 65)
	cases := []struct {
		call string
		want string // escaped call id
	}{
		{"call_0", "call_0"},
		{"toolu_01A-Bz", "toolu_01A-Bz"},
		{"a.b", "a%2Eb"},
		{"a/b", "a%2Fb"},
		{"50%", "50%25"},
		{"sp ace", "sp%20ace"},
		{"\x00\xff", "%00%FF"},
		{"é", "%C3%A9"},
		{"~", "%7E"},
		{strings.Repeat("y", 64), strings.Repeat("y", 64)},
		{long, "~h" + idtSHA32(long)},
		// escaping makes it longer than 64, so it is hashed
		{strings.Repeat(".", 22), "~h" + idtSHA32(strings.Repeat(".", 22))},
	}
	stepChars := regexp.MustCompile(`^[A-Za-z0-9_%~-]+$`)
	seen := map[string]string{}
	for _, c := range cases {
		got := escapeCallID(c.call)
		if got != c.want {
			t.Errorf("escapeCallID(%q) = %q, want %q", c.call, got, c.want)
		}
		if len(got) > 64 {
			t.Errorf("escapeCallID(%q) is %d bytes, max 64", c.call, len(got))
		}
		if !stepChars.MatchString(got) {
			t.Errorf("escapeCallID(%q) = %q holds a byte outside [A-Za-z0-9_%%~-]", c.call, got)
		}
		if prev, ok := seen[got]; ok {
			t.Errorf("call ids %q and %q escape to the same %q", prev, c.call, got)
		}
		seen[got] = c.call
		step, err := ToolStepID(m, c.call, 1)
		if err != nil {
			t.Fatalf("ToolStepID(%q, 1): %v", c.call, err)
		}
		if step != m+"."+c.want {
			t.Errorf("ToolStepID(%q, 1) = %q, want %q", c.call, step, m+"."+c.want)
		}
		if strings.Count(step, ".") != 1 || strings.Contains(step, "/") {
			t.Errorf("tool step id %q must hold exactly one '.' and no '/'", step)
		}
	}

	// A raw call id that looks like a hashed one cannot collide with it:
	// '~' is always escaped in raw ids.
	h := escapeCallID(long)
	if escapeCallID(h) == h {
		t.Fatalf("raw call id %q escaped to itself, colliding with a hashed id", h)
	}
	// Nor can one that looks like an escape sequence.
	if escapeCallID("a%2Eb") == escapeCallID("a.b") {
		t.Fatal("a%2Eb and a.b collide")
	}

	if _, err := ToolStepID(m, "", 1); !errors.Is(err, ErrBadID) {
		t.Errorf("empty call id: got %v, want ErrBadID", err)
	}
	for _, bad := range []string{"", m + ".x", "a/b", "a%b"} {
		if _, err := ToolStepID(bad, "call_0", 1); !errors.Is(err, ErrBadID) {
			t.Errorf("model step %q: got %v, want ErrBadID", bad, err)
		}
	}
}

func TestRepeatedCallIDDistinctSteps(t *testing.T) {
	salt := []byte("session-salt-0123456789abcdef")
	m1 := idMustModelStep(t, 10)
	m2 := idMustModelStep(t, 40)
	s1, err := ToolStepID(m1, "call_0", 1)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := ToolStepID(m2, "call_0", 1)
	if err != nil {
		t.Fatal(err)
	}
	if s1 == s2 {
		t.Fatalf("two model steps with call_0 gave one tool step id %q", s1)
	}
	k1, err := MintKey(salt, s1, 0)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := MintKey(salt, s2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if k1 == k2 {
		t.Fatalf("two tool steps with call_0 gave one key %q", k1)
	}

	// The same call id twice inside one model response.
	r2, err := ToolStepID(m1, "call_0", 2)
	if err != nil {
		t.Fatal(err)
	}
	if r2 != s1+"~2" {
		t.Fatalf("second call_0 in one response = %q, want %q", r2, s1+"~2")
	}
	kr2, err := MintKey(salt, r2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if kr2 == k1 {
		t.Fatalf("two calls with call_0 in one response gave one key %q", k1)
	}
	if _, err := ToolStepID(m1, "call_0", 0); !errors.Is(err, ErrBadID) {
		t.Errorf("ordinal 0: got %v, want ErrBadID", err)
	}
}

var idKeyRE = regexp.MustCompile(`^k1:[0-9a-f]{32}$`)

func TestMintKey(t *testing.T) {
	salt := []byte("salt-a")
	step := idMustModelStep(t, 3) + ".call_0"
	k, err := MintKey(salt, step, 0)
	if err != nil {
		t.Fatal(err)
	}
	if KeySchemeK1 != "k1" || !strings.HasPrefix(k, KeySchemeK1+":") || !idKeyRE.MatchString(k) {
		t.Fatalf("MintKey = %q, want a %s key matching %s", k, KeySchemeK1, idKeyRE)
	}
	if again, _ := MintKey(salt, step, 0); again != k {
		t.Fatalf("MintKey not deterministic: %q then %q", k, again)
	}
	other := map[string]string{}
	other["rev 1"], _ = MintKey(salt, step, 1)
	other["other salt"], _ = MintKey([]byte("salt-b"), step, 0)
	other["other step"], _ = MintKey(salt, step+"x", 0)
	for name, o := range other {
		if o == k {
			t.Errorf("%s gave the same key %q", name, k)
		}
	}
	// The formula, pinned: HMAC-SHA256(salt, "key" 0x00 step 0x00 decimal rev).
	if want := "k1:" + idtHMAC32(salt, "key\x00"+step+"\x000"); k != want {
		t.Fatalf("key = %q, want %q", k, want)
	}
	if _, err := MintKey(nil, step, 0); !errors.Is(err, ErrNoSalt) {
		t.Errorf("empty salt: got %v, want ErrNoSalt", err)
	}
	if _, err := MintKey(salt, "", 0); !errors.Is(err, ErrBadID) {
		t.Errorf("empty step: got %v, want ErrBadID", err)
	}
}

func TestRecordIDDeterministic(t *testing.T) {
	m := idMustModelStep(t, 9)
	tool, _ := ToolStepID(m, "a/b.c", 1)
	id, err := StepRecordID(tool, "intent", 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if want := tool + "/intent/2/1"; id != want {
		t.Fatalf("StepRecordID = %q, want %q", id, want)
	}
	if again, _ := StepRecordID(tool, "intent", 2, 1); again != id {
		t.Fatalf("not deterministic: %q then %q", id, again)
	}
	// Different tuples never give the same id.
	tuples := []struct {
		step, phase string
		rev, att    uint32
	}{
		{m, "intent", 0, 0},
		{m, "result", 0, 0},
		{m, "intent", 1, 0},
		{m, "intent", 0, 1},
		{m, "intent", 10, 1},
		{m, "intent", 1, 1},
		{m, "", 0, 0},
		{tool, "intent", 0, 0},
		{m + ".a", "intent", 0, 0},
	}
	seen := map[string]int{}
	for i, tu := range tuples {
		got, err := StepRecordID(tu.step, tu.phase, tu.rev, tu.att)
		if err != nil {
			t.Fatalf("tuple %d: %v", i, err)
		}
		if j, ok := seen[got]; ok {
			t.Fatalf("tuples %d and %d give the same record id %q", j, i, got)
		}
		seen[got] = i
		if strings.Count(got, "/") != 3 {
			t.Fatalf("record id %q must hold exactly three '/'", got)
		}
	}
	// '/' cannot appear inside a step or a phase.
	if _, err := StepRecordID("a/b", "intent", 0, 0); !errors.Is(err, ErrBadID) {
		t.Errorf("step with '/': got %v, want ErrBadID", err)
	}
	if _, err := StepRecordID("", "intent", 0, 0); !errors.Is(err, ErrBadID) {
		t.Errorf("empty step: got %v, want ErrBadID", err)
	}
	if _, err := StepRecordID(m, "in/tent", 0, 0); !errors.Is(err, ErrBadID) {
		t.Errorf("phase with '/': got %v, want ErrBadID", err)
	}

	// Records with no step: random, minted once, never shaped like a step id.
	r1, err := NewRecordID(idFixedRand(1, 16))
	if err != nil {
		t.Fatal(err)
	}
	r2, _ := NewRecordID(idFixedRand(2, 16))
	if r1 == r2 || strings.Contains(r1, "/") || !strings.HasPrefix(r1, "r") || len(r1) != 27 {
		t.Fatalf("NewRecordID gave %q, %q", r1, r2)
	}
	if _, err := NewRecordID(bytes.NewReader(nil)); !errors.Is(err, ErrBadID) {
		t.Errorf("empty random source: got %v, want ErrBadID", err)
	}
}

func TestExpired(t *testing.T) {
	at := time.Date(2026, 11, 11, 9, 0, 0, 0, time.UTC)
	if Expired(at, 0, at.Add(365*24*time.Hour)) {
		t.Error("ms 0 must never expire")
	}
	if Expired(at, 1000, at.Add(999*time.Millisecond)) || !Expired(at, 1000, at.Add(time.Second)) {
		t.Error("1000 ms window should close exactly at at+1s")
	}
}

func TestSessionID(t *testing.T) {
	for _, ok := range []string{"support-123", "tenant:a.b_c"} {
		if err := ValidSessionID(ok); err != nil {
			t.Errorf("ValidSessionID(%q): %v", ok, err)
		}
	}
	for _, bad := range []string{"", "a/b", "a b"} {
		if err := ValidSessionID(bad); !errors.Is(err, ErrBadID) {
			t.Errorf("ValidSessionID(%q) = %v, want ErrBadID", bad, err)
		}
	}
}

// TestLabelFirstByte: a session id or namespace starts with [A-Za-z0-9],
// so ".", ".." and other punctuation-only labels are refused.
func TestLabelFirstByte(t *testing.T) {
	for _, bad := range []string{".", "..", ":", "-x", "_x", ".hidden", ":a"} {
		if err := ValidSessionID(bad); !errors.Is(err, ErrBadID) {
			t.Errorf("ValidSessionID(%q) = %v, want ErrBadID", bad, err)
		}
		if err := validNamespace(bad); !errors.Is(err, ErrBadID) {
			t.Errorf("validNamespace(%q) = %v, want ErrBadID", bad, err)
		}
	}
	for _, ok := range []string{"a", "Z", "0", "a.", "x..y", "9:-_."} {
		if err := ValidSessionID(ok); err != nil {
			t.Errorf("ValidSessionID(%q) = %v", ok, err)
		}
		if err := validNamespace(ok); err != nil {
			t.Errorf("validNamespace(%q) = %v", ok, err)
		}
	}
}

// TestToolStepIDCap: a tool step id over MaxStepIDBytes is refused with a
// *CapError, not returned.
func TestToolStepIDCap(t *testing.T) {
	id, err := ToolStepID(strings.Repeat("m", 127), "c", 1)
	if err == nil {
		t.Fatalf("ToolStepID returned %d bytes, want a cap error", len(id))
	}
	wantCap(t, err, CapStepIDBytes)
	if _, err := ToolStepID(strings.Repeat("m", 126), "c", 1); err != nil {
		t.Errorf("ToolStepID at the cap: %v", err)
	}
}

// TestStepRecordIDCap: a step record id over MaxRecordIDBytes is refused
// with a *CapError, not returned for validRecordID to refuse later.
func TestStepRecordIDCap(t *testing.T) {
	id, err := StepRecordID("m", strings.Repeat("p", 500), 0, 0)
	if err == nil {
		t.Fatalf("StepRecordID returned %d bytes, want a cap error", len(id))
	}
	wantCap(t, err, CapRecordIDBytes)
}

// TestExpiredLongWindow: a window too long for time.Duration never
// overflows into "already expired"; a store clock before At is not expired.
func TestExpiredLongWindow(t *testing.T) {
	at := time.Date(2026, 11, 11, 9, 0, 0, 0, time.UTC)
	for _, ms := range []int64{math.MaxInt64, math.MaxInt64 / 1000, 1 << 53} {
		if Expired(at, ms, at.Add(time.Hour)) {
			t.Errorf("Expired(ms %d) after an hour = true, want false", ms)
		}
	}
	if Expired(at, 1, at.Add(-time.Hour)) {
		t.Error("store clock before At reported expired")
	}
	if !Expired(at, 1000, at.Add(1000*time.Hour)) {
		t.Error("a long-closed window reported open")
	}
}

// TestMintKeyStepGrammar: MintKey takes a stored step id, so a step that
// ValidStepID refuses is refused with its error.
func TestMintKeyStepGrammar(t *testing.T) {
	salt := []byte("salt-a")
	for _, bad := range []string{"a/b", "a\x00b", "a b"} {
		if _, err := MintKey(salt, bad, 0); !errors.Is(err, ErrBadID) {
			t.Errorf("MintKey(step %q) = %v, want ErrBadID", bad, err)
		}
	}
	_, err := MintKey(salt, strings.Repeat("m", MaxStepIDBytes+1), 0)
	wantCap(t, err, CapStepIDBytes)
}

// idFailingRand fails every read with err.
type idFailingRand struct{ err error }

func (r idFailingRand) Read([]byte) (int, error) { return 0, r.err }

// TestRandomSourceErrors: every random mint refuses a nil source and keeps
// a failed read matchable, both as ErrBadID and as the read's own error.
func TestRandomSourceErrors(t *testing.T) {
	boom := errors.New("entropy gone")
	for name, mint := range map[string]func(io.Reader) (string, error){
		"model step": NewModelStepID, "record": NewRecordID, "wait": NewWaitID,
	} {
		if _, err := mint(nil); !errors.Is(err, ErrBadID) {
			t.Errorf("%s: nil source = %v, want ErrBadID", name, err)
		}
		_, err := mint(idFailingRand{boom})
		if !errors.Is(err, ErrBadID) || !errors.Is(err, boom) {
			t.Errorf("%s: failed read = %v, want ErrBadID wrapping the read error", name, err)
		}
		if strings.Count(err.Error(), "journal:") != 1 {
			t.Errorf("%s: %q holds more than one journal: prefix", name, err)
		}
		_, err = mint(bytes.NewReader([]byte{1}))
		if !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("%s: short read = %v, want io.ErrUnexpectedEOF", name, err)
		}
	}
	w, err := NewWaitID(idFixedRand(5, 16))
	if err != nil || !regexp.MustCompile(`^w[a-z2-7]{26}$`).MatchString(w) {
		t.Errorf("NewWaitID = %q, %v", w, err)
	}
}

// TestValidStepAndRecordID: the stored-id grammars, refused with ErrBadID.
func TestValidStepAndRecordID(t *testing.T) {
	for _, ok := range []string{"m1", "m1.call_0", "m1.a%2Fb~2", "m1.~h0f"} {
		if err := ValidStepID(ok); err != nil {
			t.Errorf("ValidStepID(%q) = %v", ok, err)
		}
		if err := validRecordID(ok + "/intent/0/1"); err != nil {
			t.Errorf("validRecordID(%q) = %v", ok+"/intent/0/1", err)
		}
	}
	for _, bad := range []string{"", "a/b", "a b", "a\x00", "é", "a:b"} {
		if err := ValidStepID(bad); !errors.Is(err, ErrBadID) {
			t.Errorf("ValidStepID(%q) = %v, want ErrBadID", bad, err)
		}
	}
	for _, bad := range []string{"", "a b", "a\x00", "é", "a:b"} {
		if err := validRecordID(bad); !errors.Is(err, ErrBadID) {
			t.Errorf("validRecordID(%q) = %v, want ErrBadID", bad, err)
		}
	}
	m := idMustModelStep(t, 4)
	for _, bad := range []string{"Intent", "in tent", "in.tent"} {
		if _, err := StepRecordID(m, bad, 0, 0); !errors.Is(err, ErrBadID) {
			t.Errorf("StepRecordID(phase %q) = %v, want ErrBadID", bad, err)
		}
	}
}

// TestValidAgentName: an agent name follows the label grammar (the
// session id's charset, first byte alphanumeric) under a 64-byte cap;
// every refusal matches ErrBadID, one over the cap included.
func TestValidAgentName(t *testing.T) {
	for _, ok := range []string{"a", "support-bot", "team:a.b_c-9", strings.Repeat("x", MaxAgentNameBytes)} {
		if err := ValidAgentName(ok); err != nil {
			t.Errorf("ValidAgentName(%q) = %v", ok, err)
		}
	}
	for name, bad := range map[string]string{
		"empty":          "",
		"bad first byte": "-bot",
		"bad byte":       "my bot",
		"slash":          "a/b",
		"65 bytes":       strings.Repeat("x", MaxAgentNameBytes+1),
	} {
		if err := ValidAgentName(bad); !errors.Is(err, ErrBadID) {
			t.Errorf("%s: ValidAgentName(%q) = %v, want ErrBadID", name, bad, err)
		}
	}
	if MaxAgentNameBytes != 64 {
		t.Errorf("MaxAgentNameBytes = %d, want 64", MaxAgentNameBytes)
	}
}
