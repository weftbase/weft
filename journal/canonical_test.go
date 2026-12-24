package journal

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core/wefttest"
)

var (
	fixPrev   = "h1:" + strings.Repeat("ab", 32)
	fixCommit = "m1:" + strings.Repeat("cd", 32)
	fixAt     = time.Date(2026, 11, 11, 10, 0, 0, 123456789, time.FixedZone("CET", 3600))
	fixT0     = time.Date(2026, 11, 11, 9, 0, 0, 0, time.UTC)
)

func mustHead(t testing.TB, v any) json.RawMessage {
	t.Helper()
	h, err := CanonicalHead(v)
	if err != nil {
		t.Fatalf("CanonicalHead: %v", err)
	}
	return h
}

func goldenHeaders() map[string]Header {
	return map[string]Header{
		"header_min": {Format: 8, ID: "s_01", Gen: "g_01", KeyRef: "salt/1", IDScheme: "i1"},
		// Embedded use: no namespace, a caller-chosen id (decision 1a).
		"header_caller_id": {Format: 8, ID: "support:ticket-42", Gen: "g_03", KeyRef: "salt/3", IDScheme: "i1"},
		"header_full": {
			Format: 8, ID: "s_02", Gen: "g_02", Namespace: "tenant-a", KeyRef: "salt/2", IDScheme: "i1",
			Lineage: &Lineage{ParentSession: "s_00", ParentStep: "m1.c1", RootSession: "s_00"},
			ForkOf:  &ForkRef{Session: "s_00", Seq: 7, ID: "r7", Hash: fixPrev},
			Flags:   map[string]string{"require_signed": "true", "a": "b"},
		},
		// Additive fields: canonical like a record's ext.
		"header_ext": {
			Format: 8, ID: "s_04", Gen: "g_04", KeyRef: "salt/4", IDScheme: "i1",
			Ext: map[string]json.RawMessage{"later": json.RawMessage(`{"q":2}`), "a": json.RawMessage(`[1,"x"]`)},
		},
		// The ext every header weft writes carries: the agent, the key check
		// (salt "salt-5" over key_ref "salt/5") and the creation time.
		"header_created_at": {
			Format: 8, ID: "s_05", Gen: "g_05", KeyRef: "salt/5", IDScheme: "i1",
			Ext: map[string]json.RawMessage{
				"agent":      json.RawMessage(`"support-bot"`),
				"key_check":  json.RawMessage(`"m1:81715cc6e5e9bb61744f2658f21f65e6a0aae7e40f36b3d5e1be6c31479208c8"`),
				"created_at": json.RawMessage(`"2026-11-11T09:00:00.123Z"`),
			},
		},
		// The same with who created it (weft 0.27): an actor id, kept as a
		// JSON string like a record's actor.id.
		"header_created_by": {
			Format: 8, ID: "s_05", Gen: "g_05", KeyRef: "salt/5", IDScheme: "i1",
			Ext: map[string]json.RawMessage{
				"agent":      json.RawMessage(`"support-bot"`),
				"key_check":  json.RawMessage(`"m1:81715cc6e5e9bb61744f2658f21f65e6a0aae7e40f36b3d5e1be6c31479208c8"`),
				"created_at": json.RawMessage(`"2026-11-11T09:00:00.123Z"`),
				"created_by": json.RawMessage(`"user:alice"`),
			},
		},
	}
}

func goldenRecords(t testing.TB) map[string]Record {
	return map[string]Record{
		// Only what the store sets plus a kind: every other field omitted.
		// r1, r2, r5 and r6 each end an append (End); r3, r4 and r5 are
		// one append.
		"record_min": {Seq: 1, Epoch: 1, ID: "r1", At: fixAt, Kind: KindTurn, End: true},
		"record_turn_start": {
			Seq: 2, Epoch: 1, ID: "r2", At: fixT0, Kind: KindTurn, Phase: PhaseStart, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, TurnStartHead{TurnID: "t1", InputID: "in1", Stamp: Stamp{LoopProto: 3, AgentRev: fixPrev, Build: "v0.26.0"}, OnChange: OnChangeHold}),
		},
		// A turn start a person's message became carries its sender
		// (weft 0.27).
		"record_turn_start_actor": {
			Seq: 2, Epoch: 1, ID: "r2", At: fixT0, Actor: &Actor{Kind: "user", ID: "user:alice"},
			Kind: KindTurn, Phase: PhaseStart, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, TurnStartHead{TurnID: "t1", InputID: "in1", Stamp: Stamp{LoopProto: 3, AgentRev: fixPrev, Build: "v0.27.0"}, OnChange: OnChangeHold}),
		},
		"record_tool_intent": {
			Seq: 3, Epoch: 2, ID: "r3", At: fixT0, Actor: &Actor{Kind: "worker", ID: "w-9"},
			Kind: KindTool, V: 1, Flags: FlagCritical, Step: "m1.c%3A1", Phase: PhaseIntent, Rev: 2, Attempt: 1,
			Prev: fixPrev, Commit: fixCommit,
			Head: mustHead(t, ToolIntentHead{
				Key: "k1:abc", KeyScheme: "k1",
				Class: ClassKeyed, Schema: fixPrev, Holder: "as_1",
				TTLMs: 60 * 1000,
				Authz: []Ref{{Journal: "s_01", Seq: 2}, {Journal: "ns/tenant-a", Seq: 40}}, N: 1,
			}),
			// Payload is outside the canonical envelope (A1).
			Payload: PayloadRef{State: PayloadPresent, Codec: CodecJSON, Size: 9, Inline: []byte(`{"q":"x"}`)},
			Ext:     map[string]json.RawMessage{"zz": json.RawMessage(`{"b": 2, "a": [1, -3]}`), "aa": json.RawMessage(`"<&>"`)},
		},
		"record_model_result": {
			Seq: 4, Epoch: 2, ID: "r4", At: fixT0, Kind: KindModel, Step: "m1", Phase: PhaseResult,
			Prev: fixPrev, Commit: fixCommit,
			Head: mustHead(t, ModelResultHead{
				Provider: "anthropic", API: "messages", Model: "claude-x",
				Usage: &Usage{InputTokens: 1200, OutputTokens: 80, CacheReadTokens: 1000},
				Req:   &ReqHashes{Sys: fixPrev, Tools: fixPrev, Cfg: fixPrev},
			}),
			Ext: map[string]json.RawMessage{"note": json.RawMessage(`"tab\there \u00e9 \u2028 \u001f"`)},
		},
		// A call whose child runs spent something.
		"record_tool_result_usage": {
			Seq: 5, Epoch: 2, ID: "r5", At: fixT0, Kind: KindTool, V: 1, Flags: FlagCritical, Step: "m1.c1", Phase: PhaseResult, Attempt: 1,
			Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, ToolResultHead{Status: ToolOK,
				Usage: &Usage{InputTokens: 1200, OutputTokens: 80, CacheReadTokens: 1000, CacheWriteTokens: 7, ReasoningTokens: 30}}),
		},
		// An unknown kind with a hand-written head: keys unsorted, escapes, a large integer.
		"record_unknown_kind": {
			Seq: 5, Epoch: 2, ID: "r5", At: fixT0, Kind: "x.future", V: 9, Phase: "x", Prev: fixPrev, End: true,
			Head: json.RawMessage(" {\"z\" : 18446744073709551615, \"a\":{\"y\":null,\"x\":[true,false]}, \"\\u0041\":\"\\/\"} "),
		},
		"record_decision": {
			Seq: 6, Epoch: 3, ID: "r6", At: fixT0, Kind: KindDecision, Step: "m1.c1", Rev: 1, Prev: fixPrev, Commit: fixCommit, End: true,
			Actor: &Actor{Kind: "host"},
			Head: mustHead(t, DecisionHead{WaitID: "w1", Outcome: "approve", Via: "u_7", NotAfter: Time{fixT0.Add(time.Hour)},
				Sig: &Sig{Alg: "ed25519", KeyID: "kid1", Value: "c2ln"}, InputID: "in2"}),
		},
		// A steer row's steer names no message turn; a message steered
		// into the open turn names its own.
		"record_steer": {
			Seq: 7, Epoch: 3, ID: "r7", At: fixT0, Kind: KindSteer, Flags: FlagCritical, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, SteerHead{TurnID: "t1", InputID: "3"}),
		},
		"record_steer_message": {
			Seq: 8, Epoch: 3, ID: "r8", At: fixT0, Kind: KindSteer, Flags: FlagCritical, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, SteerHead{TurnID: "t1", InputID: "4", MessageTurnID: "t2"}),
		},
		// A note with no reason names no message turn; a refused message's
		// note names its own.
		"record_note": {
			Seq: 9, Epoch: 3, ID: "r9", At: fixT0, Kind: KindInbox, Phase: PhaseNote, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, NoteHead{InputID: "5"}),
		},
		"record_note_message": {
			Seq: 10, Epoch: 3, ID: "r10", At: fixT0, Kind: KindInbox, Phase: PhaseNote, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, NoteHead{InputID: "6", Reason: NoteBusy, MessageTurnID: "t3"}),
		},
		// The note of a command that applied to nothing (a grant, a
		// label, …) carries its sender (weft 0.27).
		"record_note_actor": {
			Seq: 11, Epoch: 3, ID: "r11", At: fixT0, Actor: &Actor{Kind: "user", ID: "user:alice"},
			Kind: KindInbox, Phase: PhaseNote, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, NoteHead{InputID: "7"}),
		},
		// An Async child call whose answer is delivered to the parent's
		// model (weft 0.27; its append raises min_reader to 2).
		"record_child_intent_deliver": {
			Seq: 12, Epoch: 3, ID: "r12", At: fixT0, Kind: KindChild, Step: "m2.c1", Phase: PhaseIntent, Rev: 1, Attempt: 1,
			Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, ChildIntentHead{ChildSession: "c0123", Key: "k1:abc", DeadlineMs: 60 * 1000, Async: true, Deliver: true}),
		},
		// A delivered answer's notice as a steer of the open turn: its
		// input the child's answer row, its actor the child (weft 0.27).
		"record_steer_delivery": {
			Seq: 14, Epoch: 3, ID: "r14", At: fixT0, Actor: &Actor{Kind: "user", ID: "weft:c0123"},
			Kind: KindSteer, Flags: FlagCritical, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, SteerHead{TurnID: "t1", InputID: "9"}),
		},
		// A delivered answer's notice as a turn start at rest: its id derived
		// from the child (engine.DeliveryTurnID("c0123")), its actor the
		// child (weft 0.27).
		"record_turn_start_delivery": {
			Seq: 15, Epoch: 3, ID: "r15", At: fixT0, Actor: &Actor{Kind: "user", ID: "weft:c0123"},
			Kind: KindTurn, Phase: PhaseStart, Flags: FlagCritical, Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, TurnStartHead{TurnID: deliveryTurnC0123, InputID: "10", Stamp: Stamp{LoopProto: 1, AgentRev: fixPrev, Build: "v0.27.0"}}),
		},
		// The note a delivered answer is kept as when the notice did not
		// fit (weft 0.27).
		"record_note_child_undelivered": {
			Seq: 13, Epoch: 3, ID: "r13", At: fixT0, Kind: KindInbox, Phase: PhaseNote, Step: "m2.c1", Prev: fixPrev, Commit: fixCommit, End: true,
			Head: mustHead(t, NoteHead{InputID: "8", Reason: "child_undelivered"}),
		},
	}
}

// deliveryTurnC0123 is the turn id a delivery of child c0123's answer
// starts: "t:" hex32(SHA-256("weft.inbox.v1" 0 "message" 0 "weft:c0123"
// 0 "deliver" 0)), as journal-format §4 says (the engine's test of
// DeliveryTurnID pins the same value).
const deliveryTurnC0123 = "t:33e40ce12803deb0cd0bd38abfffff88"

var goldenCommitSalt = []byte("golden-salt-0123")

func goldenCommits() map[string][]byte {
	return map[string][]byte{
		"commit_json": []byte(`{"b": [1, 2], "a": "x"}`),
		"commit_raw":  {0, 1, 2, 3, 0xff},
	}
}

func readGolden(t *testing.T, name string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "canonical", name))
	if err != nil {
		t.Fatalf("read golden %s: %v (run with -update to create)", name, err)
	}
	return b
}

func TestCanonicalGolden(t *testing.T) {
	dir := filepath.Join("testdata", "canonical")
	got := map[string][]byte{} // name.json -> canonical bytes
	hashes := map[string]string{}
	for name, h := range goldenHeaders() {
		b, err := CanonicalHeader(h)
		if err != nil {
			t.Fatalf("%s: CanonicalHeader: %v", name, err)
		}
		got[name+".json"], hashes[name] = b, ChainHash(b)
	}
	for name, r := range goldenRecords(t) {
		b, err := CanonicalEnvelope(r)
		if err != nil {
			t.Fatalf("%s: CanonicalEnvelope: %v", name, err)
		}
		got[name+".json"], hashes[name] = b, ChainHash(b)
	}
	for name, v := range goldenCommits() {
		c, err := Commit(goldenCommitSalt, v)
		if err != nil {
			t.Fatalf("%s: Commit: %v", name, err)
		}
		hashes[name] = c
	}
	names := make([]string, 0, len(hashes))
	for n := range hashes {
		names = append(names, n)
	}
	sort.Strings(names)
	var lines bytes.Buffer
	for _, n := range names {
		fmt.Fprintf(&lines, "%s %s\n", n, hashes[n])
	}

	// -update (core/wefttest's switch) rewrites the files.
	for f, b := range got {
		wefttest.Golden(t, filepath.Join(dir, f), b)
	}
	wefttest.Golden(t, filepath.Join(dir, "hashes.txt"), lines.Bytes())

	for f := range got {
		want := readGolden(t, f)
		// A golden file is its own canonical form.
		again, err := Canonicalize(want)
		if err != nil || !bytes.Equal(again, want) {
			t.Errorf("%s: Canonicalize(golden) = %s, %v", f, again, err)
		}
		// The h1 hash is SHA-256 of exactly the stored bytes.
		sum := sha256.Sum256(want)
		name := strings.TrimSuffix(f, ".json")
		if hashes[name] != "h1:"+hex.EncodeToString(sum[:]) {
			t.Errorf("%s: hash %s is not h1 of the golden bytes", name, hashes[name])
		}
	}
}

func TestCanonicalStableUnderReencode(t *testing.T) {
	for name, r := range goldenRecords(t) {
		canon, err := CanonicalEnvelope(r)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}

		// Through a generic map with UseNumber and encoding/json (which
		// escapes <, >, & and orders keys its own way).
		dec := json.NewDecoder(bytes.NewReader(canon))
		dec.UseNumber()
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			t.Fatalf("%s: decode map: %v", name, err)
		}
		viaMap, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		again, err := Canonicalize(viaMap)
		if err != nil || !bytes.Equal(again, canon) {
			t.Errorf("%s: via map:\n got %s (%v)\nwant %s", name, again, err, canon)
		}

		// Through the struct.
		var back Record
		if err := json.Unmarshal(canon, &back); err != nil {
			t.Fatalf("%s: decode struct: %v", name, err)
		}
		again, err = CanonicalEnvelope(back)
		if err != nil || !bytes.Equal(again, canon) {
			t.Errorf("%s: via struct:\n got %s (%v)\nwant %s", name, again, err, canon)
		}
	}

	for name, h := range goldenHeaders() {
		canon, err := CanonicalHeader(h)
		if err != nil {
			t.Fatal(err)
		}
		var back Header
		if err := json.Unmarshal(canon, &back); err != nil {
			t.Fatal(err)
		}
		again, err := CanonicalHeader(back)
		if err != nil || !bytes.Equal(again, canon) {
			t.Errorf("%s: via struct:\n got %s (%v)\nwant %s", name, again, err, canon)
		}
	}

	// A head decodes into its struct and re-encodes to the same bytes.
	head := goldenRecords(t)["record_tool_intent"].Head
	var ti ToolIntentHead
	if err := json.Unmarshal(head, &ti); err != nil {
		t.Fatal(err)
	}
	if again := mustHead(t, ti); !bytes.Equal(again, head) {
		t.Errorf("tool intent head:\n got %s\nwant %s", again, head)
	}

	// Shuffled keys, whitespace and needless escapes give the canonical form.
	for _, c := range []struct{ in, want string }{
		{" { \"z\" : [ 1 , 2 , {\"b\":true , \"a\":null} ] ,\n\t\"a\" : \"\\u00e9\\n\\/\\u003c\" , \"m\" : -0 } ",
			`{"a":"é\n/<","m":0,"z":[1,2,{"a":null,"b":true}]}`},
		{`{"b":"\u0000\u001f\u007f","a":"\ud83d\ude00"}`, `{"a":"😀","b":"\u0000\u001f` + "\x7f" + `"}`},
		{`{"é":1,"z":2,"Z":3,"aa":4,"a":5}`, `{"Z":3,"a":5,"aa":4,"z":2,"é":1}`},
		{`[]`, `[]`},
		{`{}`, `{}`},
		{`-9223372036854775808`, `-9223372036854775808`},
		{`18446744073709551615`, `18446744073709551615`},
		{`"\ufffd\uFFFD` + "\uFFFD" + `\\ufffd"`, `"` + "\uFFFD\uFFFD\uFFFD" + `\\ufffd"`},
		{`"<&>\u2028\u2029\u007f"`, "\"<&>\u2028\u2029\x7f\""},
		{`[true,false,null,[],{"a":[{}]}]`, `[true,false,null,[],{"a":[{}]}]`},
	} {
		got, err := Canonicalize([]byte(c.in))
		if err != nil || string(got) != c.want {
			t.Errorf("Canonicalize(%q) = %s, %v; want %s", c.in, got, err, c.want)
		}
	}

	// At: UTC, truncated to the millisecond, exactly three digits.
	b, err := CanonicalEnvelope(Record{Seq: 1, At: fixAt})
	if err != nil || !bytes.Contains(b, []byte(`"at":"2026-11-11T09:00:00.123Z"`)) {
		t.Errorf("at: %s, %v", b, err)
	}
	b, err = CanonicalEnvelope(Record{Seq: 1, At: fixT0})
	if err != nil || !bytes.Contains(b, []byte(`"at":"2026-11-11T09:00:00.000Z"`)) {
		t.Errorf("at: %s, %v", b, err)
	}
}

func TestCanonicalRejects(t *testing.T) {
	for _, in := range []string{
		`{"a":1.5}`, `{"a":1e3}`, `{"a":1.0}`, `{"a":01}`, `{"a":+1}`,
		`{"a":18446744073709551616}`, `{"a":-9223372036854775809}`,
		`{"a":1,"a":2}`,                                         // duplicate key
		"{\"a\":\"\xff\"}", `{"a":"\ud800"}`, `{"a":"\udc00x"}`, // bad UTF-8, lone surrogates
		`{"a":1} x`, `{"a":1`, ``, `nul`, `{"a":"x` + "\n" + `"}`, `{'a':1}`,
		strings.Repeat("[", 200) + strings.Repeat("]", 200), // too deep
		`"\ud800\u0041"`, `"\ud800\ufffd"`, `"\\ufffd\ud800"`, `{"\udc00":1}`, // lone surrogates beside look-alikes
		`[1,]`, `{"a":1,}`, `{"a" 1}`, `[1 2]`, `{"a":1}{"b":2}`, `]`, `{]`, `"\x"`,
	} {
		if got, err := Canonicalize([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("Canonicalize(%q) = %s, %v; want ErrNotCanonical", in, got, err)
		}
	}
	// A head must be an object.
	if _, err := CanonicalEnvelope(Record{Seq: 1, Head: json.RawMessage(`[1]`)}); !errors.Is(err, ErrNotCanonical) {
		t.Errorf("array head: %v", err)
	}
	// A timestamp in a head decodes only in the canonical form.
	var h DecisionHead
	if err := json.Unmarshal([]byte(`{"not_after":"2026-11-11T09:00:00Z"}`), &h); !errors.Is(err, ErrNotCanonical) {
		t.Errorf("non-canonical head time: %v", err)
	}
	if err := json.Unmarshal([]byte(`{"not_after":"2026-11-11T09:00:00.000Z"}`), &h); err != nil || !h.NotAfter.Equal(fixT0) {
		t.Errorf("canonical head time: %v %v", h.NotAfter, err)
	}
	// An invalid UTF-8 envelope string is refused, not replaced.
	if _, err := CanonicalEnvelope(Record{Seq: 1, ID: "r\xff"}); !errors.Is(err, ErrNotCanonical) {
		t.Errorf("bad utf-8 id: %v", err)
	}
}

func TestCommitNeedsSalt(t *testing.T) {
	payload := []byte(`{"a":1}`)
	for _, salt := range [][]byte{nil, {}} {
		if c, err := Commit(salt, payload); !errors.Is(err, ErrNoSalt) || c != "" {
			t.Errorf("Commit(%v) = %q, %v; want ErrNoSalt", salt, c, err)
		}
	}

	salt := []byte("s1")
	c1, err := Commit(salt, payload)
	if err != nil {
		t.Fatal(err)
	}
	if tag, d, err := parseHash(c1); err != nil || tag != "m1" || len(d) != 32 {
		t.Fatalf("Commit = %q: tag %q, %d bytes, %v", c1, tag, len(d), err)
	}
	if again, _ := Commit(salt, payload); again != c1 {
		t.Errorf("Commit not deterministic: %q vs %q", again, c1)
	}
	if other, _ := Commit([]byte("s2"), payload); other == c1 {
		t.Errorf("another salt gave the same commit")
	}
	bare := sha256.Sum256(payload)
	if strings.HasSuffix(c1, hex.EncodeToString(bare[:])) {
		t.Errorf("commit is a bare hash of the payload")
	}

	// Bytes as written: decimals and deep nesting commit; the same
	// bytes give the same commit, reformatted bytes another one.
	deep := strings.Repeat(`{"a":`, 100) + `{"temperature":0.7,"amount":12.50}` + strings.Repeat("}", 100)
	a, err := Commit(salt, []byte(deep))
	if err != nil {
		t.Fatalf("decimal, deeply nested payload: %v", err)
	}
	if b, _ := Commit(salt, []byte(deep)); a != b {
		t.Errorf("same bytes, different commit")
	}
	if b, _ := Commit(salt, []byte(strings.Replace(deep, ":0.7", ": 0.7", 1))); a == b {
		t.Errorf("reformatted bytes gave the same commit")
	}
}

func TestUntaggedHashRejected(t *testing.T) {
	hex64 := strings.Repeat("0f", 32)
	for _, s := range []string{"", hex64, ":" + hex64} {
		if _, _, err := parseHash(s); !errors.Is(err, ErrUntaggedHash) {
			t.Errorf("parseHash(%q) = %v; want ErrUntaggedHash", s, err)
		}
	}
	for _, s := range []string{"sha256:" + hex64, "H1:" + hex64, "h2:" + hex64} {
		if _, _, err := parseHash(s); !errors.Is(err, ErrUnknownHashTag) {
			t.Errorf("parseHash(%q) = %v; want ErrUnknownHashTag", s, err)
		}
	}
	for _, s := range []string{"h1:" + strings.ToUpper(hex64), "h1:" + hex64[:62], "h1:" + hex64 + "00", "m1:", "h1:" + hex64[:63] + "g"} {
		if _, _, err := parseHash(s); !errors.Is(err, ErrBadHash) {
			t.Errorf("parseHash(%q) = %v; want ErrBadHash", s, err)
		}
	}
	for _, s := range []string{"h1:" + hex64, "m1:" + hex64} {
		if _, d, err := parseHash(s); err != nil || len(d) != 32 {
			t.Errorf("parseHash(%q) = %d bytes, %v", s, len(d), err)
		}
	}

	// The envelope refuses an untagged prev or commit, and a hash in the wrong slot.
	for _, r := range []Record{
		{Seq: 1, Prev: hex64},
		{Seq: 1, Commit: hex64},
		{Seq: 1, Prev: "m1:" + hex64},
		{Seq: 1, Commit: "h1:" + hex64},
	} {
		if _, err := CanonicalEnvelope(r); err == nil {
			t.Errorf("CanonicalEnvelope(prev %q, commit %q) accepted", r.Prev, r.Commit)
		}
	}
	if _, err := CanonicalHeader(Header{Format: 8, ForkOf: &ForkRef{Hash: hex64}}); !errors.Is(err, ErrUntaggedHash) {
		t.Errorf("header fork_of hash untagged: %v", err)
	}
}

func TestEnvelopeHashIgnoresPayloadRef(t *testing.T) {
	base := goldenRecords(t)["record_tool_intent"]
	want, err := envelopeHash(base)
	if err != nil {
		t.Fatal(err)
	}
	wantBytes, _ := CanonicalEnvelope(base)
	for i, p := range []PayloadRef{
		{},
		{State: PayloadErased, Codec: CodecJSON, Size: 9},             // erased
		{State: PayloadPresent, Codec: "aesgcm+json", KeyRef: "dk/2"}, // re-encrypted
		{State: PayloadPresent, Codec: CodecJSON, Size: 9, Blob: "b"}, // moved to a blob
		{State: PayloadPresent, Codec: CodecJSON, Inline: []byte("other bytes entirely")},
	} {
		r := base
		r.Payload = p
		got, err := envelopeHash(r)
		if err != nil || got != want {
			t.Errorf("payload %d: hash %s, %v; want %s", i, got, err, want)
		}
		if b, _ := CanonicalEnvelope(r); !bytes.Equal(b, wantBytes) {
			t.Errorf("payload %d: canonical bytes changed", i)
		}
	}
	if bytes.Contains(wantBytes, []byte("payload")) || bytes.Contains(wantBytes, []byte(`"q"`)) {
		t.Errorf("canonical envelope mentions the payload: %s", wantBytes)
	}

	// Commit and head are covered.
	r := base
	r.Commit = "m1:" + strings.Repeat("ee", 32)
	if got, _ := envelopeHash(r); got == want {
		t.Errorf("hash ignores Commit")
	}
	r = base
	r.Head = mustHead(t, ToolIntentHead{Key: "other"})
	if got, _ := envelopeHash(r); got == want {
		t.Errorf("hash ignores Head")
	}
	r = base
	r.Ext = nil
	if got, _ := envelopeHash(r); got == want {
		t.Errorf("hash ignores Ext")
	}
	// A zero actor, empty head, empty ext and empty map are the same as absent.
	min := Record{Seq: 1, Kind: KindTurn}
	h0, _ := envelopeHash(min)
	empty := min
	empty.Actor, empty.Head, empty.Ext = &Actor{}, json.RawMessage(` {} `), map[string]json.RawMessage{}
	if h1, err := envelopeHash(empty); err != nil || h1 != h0 {
		t.Errorf("zero fields change the hash: %s vs %s (%v)", h1, h0, err)
	}
}

// envelopeHash is the chain hash of r's canonical envelope bytes.
func envelopeHash(r Record) (string, error) {
	b, err := CanonicalEnvelope(r)
	if err != nil {
		return "", err
	}
	return ChainHash(b), nil
}

// goldenFiles returns the golden envelope and header files by name.
func goldenFiles(t testing.TB, prefix string) map[string][]byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "canonical", prefix+"*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no %s golden files: %v", prefix, err)
	}
	out := map[string][]byte{}
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		out[filepath.Base(p)] = b
	}
	return out
}

// TestDecodeRoundTrip: every golden decodes and re-encodes to its own
// bytes, and decodes to the record or header it was made from.
func TestDecodeRoundTrip(t *testing.T) {
	records := goldenRecords(t)
	for f, b := range goldenFiles(t, "record_") {
		r, err := DecodeEnvelope(b)
		if err != nil {
			t.Fatalf("%s: DecodeEnvelope: %v", f, err)
		}
		again, err := CanonicalEnvelope(r)
		if err != nil || !bytes.Equal(again, b) {
			t.Errorf("%s: re-encode:\n got %s (%v)\nwant %s", f, again, err, b)
		}
		want := records[strings.TrimSuffix(f, ".json")]
		if r.Seq != want.Seq || r.ID != want.ID || r.Kind != want.Kind || r.Step != want.Step ||
			!r.At.Equal(CanonicalTime(want.At)) || r.Prev != want.Prev || r.Commit != want.Commit {
			t.Errorf("%s: decoded %+v, want %+v", f, r, want)
		}
		if !reflect.DeepEqual(r.Payload, PayloadRef{}) {
			t.Errorf("%s: payload decoded from the envelope: %+v", f, r.Payload)
		}
	}
	headers := goldenHeaders()
	for f, b := range goldenFiles(t, "header_") {
		h, err := DecodeHeader(b)
		if err != nil {
			t.Fatalf("%s: DecodeHeader: %v", f, err)
		}
		if want := headers[strings.TrimSuffix(f, ".json")]; !reflect.DeepEqual(h, want) {
			t.Errorf("%s: decoded %+v, want %+v", f, h, want)
		}
		again, err := CanonicalHeader(h)
		if err != nil || !bytes.Equal(again, b) {
			t.Errorf("%s: re-encode:\n got %s (%v)\nwant %s", f, again, err, b)
		}
	}
}

// TestDecodeRefusesNonCanonical: stored bytes decode only in the exact
// canonical form; anything a store re-encoded, or a field this build does
// not know, is refused.
func TestDecodeRefusesNonCanonical(t *testing.T) {
	const min = `{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1}`
	if _, err := DecodeEnvelope([]byte(min)); err != nil {
		t.Fatalf("canonical envelope refused: %v", err)
	}
	for _, in := range []string{
		` ` + min,
		`{"at":"2026-11-11T09:00:00.123Z", "epoch":1,"id":"r1","kind":"turn","seq":1}`,          // whitespace
		`{"epoch":1,"at":"2026-11-11T09:00:00.123Z","id":"r1","kind":"turn","seq":1}`,           // unsorted
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","id":"r1","kind":"turn","seq":1}`, // duplicate key
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1,"v":0}`,     // zero field written
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"head":{},"id":"r1","kind":"turn","seq":1}`, // empty head
		`{"actor":{},"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1}`,
		`{"actor":null,"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"ext":{},"id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1,"zzz":1}`, // unknown field
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","payload":{"size":1},"seq":1}`,
		`{"AT":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1}`,      // case-folded key
		`{"at":"2026-11-11T09:00:00.12Z","epoch":1,"id":"r1","kind":"turn","seq":1}`,       // two fraction digits
		`{"at":"2026-11-11T10:00:00.123+01:00","epoch":1,"id":"r1","kind":"turn","seq":1}`, // not UTC
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r\u0031","kind":"turn","seq":1}`, // needless escape
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"\ud800","kind":"turn","seq":1}`,  // lone surrogate
		"{\"at\":\"2026-11-11T09:00:00.123Z\",\"epoch\":1,\"id\":\"r\xff\",\"kind\":\"turn\",\"seq\":1}",
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1.0,"id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"head":{"a":1.5},"id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"head":[1],"id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"head":{"b":1,"a":2},"id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":"1","id":"r1","kind":"turn","seq":1}`,
		`{"at":"2026-11-11T09:00:00.123Z","epoch":1,"id":"r1","kind":"turn","seq":1}x`,
		`[]`, `null`, ``,
	} {
		if r, err := DecodeEnvelope([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("DecodeEnvelope(%s) = %+v, %v; want ErrNotCanonical", in, r, err)
		}
	}
	hex64 := strings.Repeat("ab", 32)
	for in, want := range map[string]error{
		`{"epoch":1,"prev":"` + hex64 + `","seq":1}`:           ErrUntaggedHash,
		`{"epoch":1,"prev":"x9:` + hex64 + `","seq":1}`:        ErrUnknownHashTag,
		`{"epoch":1,"prev":"m1:` + hex64 + `","seq":1}`:        ErrBadHash,
		`{"commit":"m1:` + hex64[:10] + `","epoch":1,"seq":1}`: ErrBadHash,
	} {
		if _, err := DecodeEnvelope([]byte(in)); !errors.Is(err, want) {
			t.Errorf("DecodeEnvelope(%s) = %v; want %v", in, err, want)
		}
	}

	const hmin = `{"format":8,"gen":"g_01","id":"s_01","id_scheme":"i1","key_ref":"salt/1"}`
	if _, err := DecodeHeader([]byte(hmin)); err != nil {
		t.Fatalf("canonical header refused: %v", err)
	}
	for _, in := range []string{
		hmin + "\n",
		`{"gen":"g_01","format":8,"id":"s_01","id_scheme":"i1","key_ref":"salt/1"}`,
		`{"format":8,"gen":"g_01","id":"s_01","id_scheme":"i1","key_ref":"salt/1","lineage":{}}`,
		`{"fork_of":{},"format":8,"gen":"g_01","id":"s_01"}`,
		`{"flags":{},"format":8,"gen":"g_01","id":"s_01"}`,
		`{"format":8,"gen":"g_01","id":"s_01","namespace":""}`,
		`{"format":8,"gen":"g_01","id":"s_01","owner":"x"}`,
		`{"ext":{},"format":8,"gen":"g_01","id":"s_01"}`,
		`{"ext":{"b":1,"a":2},"format":8,"gen":"g_01","id":"s_01"}`,
		`{"ext":{"a":1.5},"format":8,"gen":"g_01","id":"s_01"}`,
		`{"ext":{"a":{"y":1,"x":2}},"format":8,"gen":"g_01","id":"s_01"}`,
		`{"ext":{"a":1},"format":8,"gen":"g_01","id":"s_01","zzz":{"a":1}}`,
		`{"ext":[1],"format":8,"gen":"g_01","id":"s_01"}`,
		`{"format":-1,"id":"s_01"}`,
		`{"format":8.0,"id":"s_01"}`,
		`{"format":8,"id":"s_\u0030"}`,
		`{"flags":{"a":"b","a":"c"},"format":8}`,
		`{"format":8,"id":`,
	} {
		if h, err := DecodeHeader([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("DecodeHeader(%s) = %+v, %v; want ErrNotCanonical", in, h, err)
		}
	}
	if _, err := DecodeHeader([]byte(`{"fork_of":{"hash":"m1:` + hex64 + `","seq":1,"session":"s"},"format":8}`)); !errors.Is(err, ErrBadHash) {
		t.Errorf("header fork_of with an m1 hash: %v; want ErrBadHash", err)
	}
}

// TestEncodeRefuses: values with no canonical form are refused, never
// replaced or clamped.
func TestEncodeRefuses(t *testing.T) {
	for name, r := range map[string]Record{
		"year 10000":     {Seq: 1, At: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)},
		"year -1":        {Seq: 1, At: time.Date(-1, 1, 1, 0, 0, 0, 0, time.UTC)},
		"kind utf-8":     {Seq: 1, Kind: "k\xff"},
		"step utf-8":     {Seq: 1, Step: "s\xff"},
		"phase utf-8":    {Seq: 1, Phase: "p\xff"},
		"actor utf-8":    {Seq: 1, Actor: &Actor{ID: "a\xff"}},
		"ext key utf-8":  {Seq: 1, Ext: map[string]json.RawMessage{"k\xff": json.RawMessage(`1`)}},
		"ext not json":   {Seq: 1, Ext: map[string]json.RawMessage{"k": json.RawMessage(`{`)}},
		"ext float":      {Seq: 1, Ext: map[string]json.RawMessage{"k": json.RawMessage(`1.5`)}},
		"ext dup key":    {Seq: 1, Ext: map[string]json.RawMessage{"k": json.RawMessage(`{"a":1,"a":1}`)}},
		"head not json":  {Seq: 1, Head: json.RawMessage(`{"a"`)},
		"head string":    {Seq: 1, Head: json.RawMessage(`"x"`)},
		"head surrogate": {Seq: 1, Head: json.RawMessage(`{"a":"\udfff"}`)},
	} {
		if b, err := CanonicalEnvelope(r); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("%s: CanonicalEnvelope = %s, %v; want ErrNotCanonical", name, b, err)
		}
	}
	for name, h := range map[string]Header{
		"negative format": {Format: -1},
		"id utf-8":        {Format: 8, ID: "s\xff"},
		"flag key utf-8":  {Format: 8, Flags: map[string]string{"k\xff": "v"}},
		"flag value":      {Format: 8, Flags: map[string]string{"k": "v\xff"}},
		"lineage utf-8":   {Format: 8, Lineage: &Lineage{ParentStep: "m\xff"}},
		"fork_of utf-8":   {Format: 8, ForkOf: &ForkRef{Session: "s\xff", Seq: 1}},
	} {
		if b, err := CanonicalHeader(h); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("%s: CanonicalHeader = %s, %v; want ErrNotCanonical", name, b, err)
		}
	}
	if _, err := CanonicalHeader(Header{Format: 8, ForkOf: &ForkRef{Seq: 1, Hash: "m1:" + strings.Repeat("ab", 32)}}); !errors.Is(err, ErrBadHash) {
		t.Errorf("fork_of m1 hash: %v; want ErrBadHash", err)
	}
	for name, v := range map[string]any{
		"not marshalable": func() {},
		"not an object":   []int{1},
		"invalid utf-8":   TurnEndHead{TurnID: "t\xff"},
		"bad head time":   DecisionHead{NotAfter: Time{time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}},
	} {
		if b, err := CanonicalHead(v); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("%s: CanonicalHead = %s, %v; want ErrNotCanonical", name, b, err)
		}
	}
	// A real U+FFFD and a literal backslash-u text are data, not invalid UTF-8.
	b, err := CanonicalHead(TurnEndHead{TurnID: "\uFFFD", Reason: `\ufffd`})
	if want := `{"reason":"\\ufffd","turn_id":"` + "\uFFFD" + `"}`; err != nil || string(b) != want {
		t.Errorf("CanonicalHead(U+FFFD) = %s, %v; want %s", b, err, want)
	}
	// The zero time and a nil or zero struct are omitted.
	b, err = CanonicalHeader(Header{Format: 8, Lineage: &Lineage{}, ForkOf: &ForkRef{}, Flags: map[string]string{}})
	if err != nil || string(b) != `{"format":8}` {
		t.Errorf("zero header parts: %s, %v", b, err)
	}
}

// TestDecodeStoredHeader: the read-path decoder reads the format first, so
// a header of another format is a *FormatError whatever else it holds (a
// newer build's field, a 0.25 shape), and only a format-8 header is then
// decoded strictly (decision 5).
func TestDecodeStoredHeader(t *testing.T) {
	const hmin = `{"format":8,"gen":"g_01","id":"s_01","id_scheme":"i1","key_ref":"salt/1"}`
	h, err := DecodeStoredHeader([]byte(hmin))
	if err != nil || h.ID != "s_01" || h.Format != Format {
		t.Fatalf("canonical header: %+v, %v", h, err)
	}
	for in, got := range map[string]int{
		`{"a_new":"x","format":9,"gen":"g_01","id":"s1","id_scheme":"i1","key_ref":"k"}`: 9,
		`{"format":7,"id":"s1","created":"2025-06-01T10:00:00Z"}`:                        7,
		`{"id":"s1", "format":9}`:   9,
		`{"id":"s1"}`:               0,
		`{"format":-1,"id":"s_01"}`: -1,
	} {
		_, err := DecodeStoredHeader([]byte(in))
		var fe *FormatError
		if !errors.As(err, &fe) || fe.Got != got || !errors.Is(err, ErrFormat) {
			t.Errorf("DecodeStoredHeader(%s) = %v; want *FormatError{Got: %d}", in, err, got)
		}
		if n, err := headerFormat([]byte(in)); err != nil || n != got {
			t.Errorf("headerFormat(%s) = %d, %v; want %d", in, n, err, got)
		}
	}
	for _, in := range []string{
		`{"a_new":"x","format":8,"id":"s1"}`,
		`{"id":"s1","format":8}`,
		`{"format":8.0,"id":"s_01"}`,
		`{"format":"8"}`,
		`{"format":8,"id":`,
		`[8]`,
	} {
		if _, err := DecodeStoredHeader([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("DecodeStoredHeader(%s) = %v; want ErrNotCanonical", in, err)
		}
	}
	for _, in := range []string{`{"format":8.0}`, `{"format":"8"}`, `{"format":`, `null`} {
		if _, err := headerFormat([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("headerFormat(%s) = %v; want ErrNotCanonical", in, err)
		}
	}
}

// TestHeaderExt: the header's ext follows the record's ext rules.
// An empty ext is omitted, so a header without additive fields keeps its
// bytes; values are canonicalised and hashed with the header; a value or
// key with no canonical form is refused.
func TestHeaderExt(t *testing.T) {
	h := goldenHeaders()["header_min"]
	want := readGolden(t, "header_min.json")
	h.Ext = map[string]json.RawMessage{}
	if b, err := CanonicalHeader(h); err != nil || !bytes.Equal(b, want) {
		t.Fatalf("empty ext: %s (%v), want %s", b, err, want)
	}
	h.Ext = map[string]json.RawMessage{"later": json.RawMessage(`{"b": 1, "a": 2}`)}
	b, err := CanonicalHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(b, []byte(`{"ext":{"later":{"a":2,"b":1}},"format":8,`)) || ChainHash(b) == ChainHash(want) {
		t.Fatalf("ext not canonical or not hashed: %s", b)
	}
	if err := h.Validate(); err != nil {
		t.Fatalf("Validate with ext: %v", err)
	}
	for name, ext := range map[string]map[string]json.RawMessage{
		"bad value": {"a": json.RawMessage(`{`)},
		"float":     {"a": json.RawMessage(`1.5`)},
		"bad key":   {"a\xff": json.RawMessage(`1`)},
		"nil value": {"a": nil},
	} {
		h.Ext = ext
		if _, err := CanonicalHeader(h); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("%s: %v, want ErrNotCanonical", name, err)
		}
	}
	h.Ext = map[string]json.RawMessage{"pad": json.RawMessage(`"` + strings.Repeat("x", MaxHeadBytes) + `"`)}
	if err := h.Validate(); !errors.Is(err, ErrCap) {
		t.Errorf("an ext over the header cap: %v, want ErrCap", err)
	}
}

// Marshal writes '<', '>' and '&' literally, in a Go string and inside a
// json.RawMessage alike, with no trailing newline.
func TestMarshalDoesNotEscapeHTML(t *testing.T) {
	got, err := Marshal(struct {
		S    string          `json:"s"`
		Args json.RawMessage `json:"args"`
	}{"<a&b>", json.RawMessage(`{"to": "<b&b>"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"s":"<a&b>","args":{"to":"<b&b>"}}`; string(got) != want {
		t.Fatalf("Marshal = %s, want %s", got, want)
	}
	if _, err := Marshal(func() {}); err == nil {
		t.Fatal("Marshal(func) = nil error")
	}
}
