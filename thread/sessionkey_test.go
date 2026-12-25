package thread_test

import (
	"encoding/json"
	"errors"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A session key's text form is its id, or its namespace, a tilde and
// its id; ParseSessionKey reverses it and refuses, wrapping ErrBadInput,
// every text String cannot have produced.
func TestSessionKeyText(t *testing.T) {
	for _, c := range []struct {
		key  thread.SessionKey
		text string
	}{
		{thread.SessionKey{ID: "s1"}, "s1"},
		{thread.SessionKey{Namespace: "tenant-a", ID: "s1"}, "tenant-a~s1"},
		{thread.SessionKey{Namespace: "a.b:c_d-e", ID: "X.9:z_-"}, "a.b:c_d-e~X.9:z_-"},
		{thread.SessionKey{Namespace: "0", ID: "0"}, "0~0"},
	} {
		if got := c.key.String(); got != c.text {
			t.Errorf("%#v.String() = %q, want %q", c.key, got, c.text)
		}
		k, err := thread.ParseSessionKey(c.text)
		if err != nil || k != c.key {
			t.Errorf("ParseSessionKey(%q) = %#v, %v; want %#v", c.text, k, err, c.key)
		}
	}
	for _, s := range []string{
		"",                                // empty
		"~",                               // separator alone
		"ns~",                             // namespace only
		"~s1",                             // empty namespace written out
		"a~b~c",                           // two separators
		"ns~~s1",                          // two separators in a row
		" s1",                             // whitespace
		"s1 ",                             //
		"ns~s 1",                          //
		"ns\t~s1",                         //
		"s/1",                             // a byte outside the grammar
		"s%201",                           // an escape
		"_s1",                             // a first byte that is not alphanumeric
		"ns~.s1",                          //
		".ns~s1",                          //
		"é",                               // not ASCII
		strings.Repeat("a", 4096),         // over the id cap
		strings.Repeat("a", 4096) + "~s1", // over the namespace cap
	} {
		k, err := thread.ParseSessionKey(s)
		if !errors.Is(err, thread.ErrBadInput) {
			t.Errorf("ParseSessionKey(%q) = %#v, %v; want an error wrapping ErrBadInput", s, k, err)
		}
		if k != (thread.SessionKey{}) {
			t.Errorf("ParseSessionKey(%q) returned key %#v with its error", s, k)
		}
	}
}

// legalLabel is a random label of the session id grammar: 1 to max
// bytes of [A-Za-z0-9._:-] with an alphanumeric first byte.
func legalLabel(r *rand.Rand, max int) string {
	const alnum = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	const rest = alnum + "._:-"
	b := make([]byte, 1+r.IntN(max))
	b[0] = alnum[r.IntN(len(alnum))]
	for i := 1; i < len(b); i++ {
		b[i] = rest[r.IntN(len(rest))]
	}
	return string(b)
}

// Every legal key survives String then ParseSessionKey, and its text is
// one URL-safe token: no byte a URL path or query escapes.
func TestSessionKeyTextRoundTripProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 5000; i++ {
		k := thread.SessionKey{ID: legalLabel(r, 64)}
		if i%3 != 0 {
			k.Namespace = legalLabel(r, 64)
		}
		s := k.String()
		got, err := thread.ParseSessionKey(s)
		if err != nil || got != k {
			t.Fatalf("ParseSessionKey(%q) = %#v, %v; want %#v", s, got, err, k)
		}
		for j := 0; j < len(s); j++ {
			if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-~", rune(s[j])) {
				t.Fatalf("text %q holds %q, not URL-safe", s, s[j])
			}
		}
	}
}

// Whatever ParseSessionKey accepts is a key whose text is the input.
func FuzzParseSessionKey(f *testing.F) {
	for _, s := range []string{"s1", "ns~s1", "", "~", "a~b~c", "ns~", " s1", "s/1"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		k, err := thread.ParseSessionKey(s)
		if err != nil {
			if !errors.Is(err, thread.ErrBadInput) {
				t.Fatalf("ParseSessionKey(%q): %v, want an error wrapping ErrBadInput", s, err)
			}
			return
		}
		if k.String() != s {
			t.Fatalf("ParseSessionKey(%q) = %#v, whose String is %q", s, k, k.String())
		}
	})
}

// A SessionKey is a JSON string, as a value and as a map key, and reads
// back the same; a text that is not a key fails the decode.
func TestSessionKeyJSON(t *testing.T) {
	a := thread.SessionKey{ID: "s1"}
	b := thread.SessionKey{Namespace: "tenant-a", ID: "s2"}
	type doc struct {
		Key  thread.SessionKey            `json:"key"`
		Seen map[thread.SessionKey]string `json:"seen"`
	}
	in := doc{Key: b, Seen: map[thread.SessionKey]string{a: "x", b: "y"}}
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"key":"tenant-a~s2","seen":{"s1":"x","tenant-a~s2":"y"}}`; string(raw) != want {
		t.Fatalf("Marshal = %s, want %s", raw, want)
	}
	var out doc
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if out.Key != b || len(out.Seen) != 2 || out.Seen[a] != "x" || out.Seen[b] != "y" {
		t.Fatalf("Unmarshal = %+v, want %+v", out, in)
	}
	for _, bad := range []string{`{"key":"a~b~c"}`, `{"key":""}`, `{"seen":{"ns~":"x"}}`} {
		var d doc
		if err := json.Unmarshal([]byte(bad), &d); !errors.Is(err, journal.ErrBadID) {
			t.Errorf("Unmarshal(%s): %v, want an error wrapping journal.ErrBadID", bad, err)
		}
	}
	// A key String cannot write has no text: Marshal refuses it rather
	// than write one that does not read back.
	for _, k := range []thread.SessionKey{{}, {Namespace: "ns"}, {ID: "a~b"}, {ID: "s 1"}} {
		if _, err := json.Marshal(k); !errors.Is(err, journal.ErrBadID) {
			t.Errorf("Marshal(%#v): %v, want an error wrapping journal.ErrBadID", k, err)
		}
	}
}

// The separator is outside the id grammar, so no session can be created
// under an id or namespace that holds it: every stored key has a text.
func TestSessionKeySeparatorRefusedAtStart(t *testing.T) {
	for _, h := range []journal.Header{
		{Format: journal.Format, ID: "a~b", KeyRef: "k", IDScheme: journal.IDSchemeI1},
		{Format: journal.Format, ID: "s1", Namespace: "a~b", KeyRef: "k", IDScheme: journal.IDSchemeI1},
	} {
		if err := h.Validate(); !errors.Is(err, journal.ErrBadID) {
			t.Errorf("Validate(%+v): %v, want journal.ErrBadID", h, err)
		}
	}
}

// A key that is not valid has a text, for messages, that no parse
// accepts: never the text of another key.
func TestInvalidSessionKeyStringDoesNotParse(t *testing.T) {
	for _, k := range []thread.SessionKey{{ID: "a~b"}, {Namespace: "a~b", ID: "c"}, {}, {Namespace: "ns"}, {ID: "s 1"}, {Namespace: "_x", ID: "s1"}} {
		s := k.String()
		if got, err := thread.ParseSessionKey(s); err == nil {
			t.Errorf("%#v.String() = %q, which parses as %#v", k, s, got)
		}
	}
}

// A refusal reads as one chain: one "thread:" prefix.
func TestParseSessionKeyErrorText(t *testing.T) {
	_, err := thread.ParseSessionKey("ns~")
	if want := `thread: bad input: session key "ns~": journal: bad id: empty session id`; err == nil || err.Error() != want {
		t.Errorf("ParseSessionKey(\"ns~\") = %v, want %s", err, want)
	}
}

// What a read returns beside its error is a zero value, and a service that
// logs it as JSON gets JSON: a key that names nothing is left out, and one
// that names a session is written as before.
func TestZeroReadsAreJSON(t *testing.T) {
	st := thread.Memory(thread.ExternalWorkers())
	defer func() { _ = st.Close() }()
	info, err := st.Session(thread.SessionKey{ID: "nobody"}).Info(t.Context())
	if !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("Info = %v, want ErrNotFound", err)
	}
	for name, v := range map[string]any{"SessionInfo": info, "ChildInfo": thread.ChildInfo{},
		"ToolApproval": thread.ToolApproval{}, "UnknownCall": thread.UnknownCall{}} {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		back := reflect.New(reflect.TypeOf(v))
		if err := json.Unmarshal(raw, back.Interface()); err != nil {
			t.Errorf("%s: %s does not read back: %v", name, raw, err)
		}
	}
	raw, err := json.Marshal(thread.SessionInfo{Key: thread.SessionKey{Namespace: "a", ID: "s"}, Definition: "bot"})
	if want := `{"key":"a~s","definition":"bot"}`; err != nil || string(raw) != want {
		t.Errorf("Marshal = %s (%v), want %s", raw, err, want)
	}
}
