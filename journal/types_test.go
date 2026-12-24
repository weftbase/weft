package journal

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func validHeader() Header {
	return Header{Format: Format, ID: "support:ticket-42", Gen: "g1", Namespace: "tenant-a", KeyRef: "salt/1", IDScheme: IDSchemeI1}
}

func TestHeaderValidate(t *testing.T) {
	h := validHeader()
	if err := h.Validate(); err != nil {
		t.Fatalf("valid header: %v", err)
	}
	embedded := h
	embedded.Namespace = "" // embedded use: empty namespace is legal (J4).
	if err := embedded.Validate(); err != nil {
		t.Fatalf("empty namespace: %v", err)
	}

	bad := map[string]func(*Header){
		"no id":            func(h *Header) { h.ID = "" },
		"id charset":       func(h *Header) { h.ID = "a b" },
		"namespace":        func(h *Header) { h.Namespace = "a/b" },
		"lineage parent":   func(h *Header) { h.Lineage = &Lineage{ParentSession: "x y", RootSession: "r"} },
		"lineage root":     func(h *Header) { h.Lineage = &Lineage{ParentSession: "p", RootSession: "r\n"} },
		"fork_of session":  func(h *Header) { h.ForkOf = &ForkRef{Session: "", Seq: 3} },
		"fork_of no seq":   func(h *Header) { h.ForkOf = &ForkRef{Session: "s1"} },
		"lineage no root":  func(h *Header) { h.Lineage = &Lineage{ParentSession: "p"} },
		"lineage no paren": func(h *Header) { h.Lineage = &Lineage{RootSession: "r"} },
	}
	for name, mut := range bad {
		x := validHeader()
		mut(&x)
		if err := x.Validate(); !errors.Is(err, ErrBadID) {
			t.Errorf("%s: Validate() = %v, want ErrBadID", name, err)
		}
	}
	x := validHeader()
	x.Lineage = &Lineage{ParentSession: "p", ParentStep: "m1.c1", RootSession: "r"}
	x.ForkOf = &ForkRef{Session: "s0", Seq: 7}
	if err := x.Validate(); err != nil {
		t.Errorf("header with lineage and fork_of: %v", err)
	}
}

// TestHeaderValidateRefusals: each header field with a grammar is checked
// (§5.1, J4, J16), one refusal per field.
func TestHeaderValidateRefusals(t *testing.T) {
	goodHash := "h1:" + strings.Repeat("ab", 32)
	cases := []struct {
		name string
		mut  func(*Header)
		want error
	}{
		{"lineage parent_step", func(h *Header) { h.Lineage = &Lineage{ParentSession: "p", ParentStep: "m 1", RootSession: "r"} }, ErrBadID},
		{"fork_of id", func(h *Header) { h.ForkOf = &ForkRef{Session: "s0", Seq: 7, ID: "r 1"} }, ErrBadID},
		{"fork_of hash untagged", func(h *Header) { h.ForkOf = &ForkRef{Session: "s0", Seq: 7, Hash: strings.Repeat("ab", 32)} }, ErrUntaggedHash},
		{"fork_of hash short", func(h *Header) { h.ForkOf = &ForkRef{Session: "s0", Seq: 7, Hash: "h1:abcd"} }, ErrBadHash},
		{"fork_of hash not h1", func(h *Header) { h.ForkOf = &ForkRef{Session: "s0", Seq: 7, Hash: "m1:" + strings.Repeat("ab", 32)} }, ErrBadHash},
		{"id_scheme empty", func(h *Header) { h.IDScheme = "" }, ErrBadID},
		{"id_scheme other", func(h *Header) { h.IDScheme = "i2" }, ErrBadID},
		{"key_ref empty", func(h *Header) { h.KeyRef = "" }, ErrNoSalt},
		{"head bytes", func(h *Header) { h.Flags = map[string]string{"big": strings.Repeat("x", MaxHeadBytes)} }, ErrCap},
	}
	for _, c := range cases {
		h := validHeader()
		c.mut(&h)
		if err := h.Validate(); !errors.Is(err, c.want) {
			t.Errorf("%s: Validate() = %v, want %v", c.name, err, c.want)
		}
	}
	h := validHeader()
	h.Flags = map[string]string{"big": strings.Repeat("x", MaxHeadBytes)}
	wantCap(t, h.Validate(), CapHeadBytes)

	h = validHeader()
	h.ForkOf = &ForkRef{Session: "s0", Seq: 7, ID: "m1.c1/intent/0/1", Hash: goodHash}
	if err := h.Validate(); err != nil {
		t.Errorf("fork_of with id and hash: %v", err)
	}
}

// TestHeaderFormat: a reader refuses any format but 8 with a typed error,
// and names format 7 (no migration, decision 5).
func TestHeaderFormat(t *testing.T) {
	for _, f := range []int{0, 1, 7, 9, -1} {
		h := validHeader()
		h.Format = f
		err := h.Validate()
		if !errors.Is(err, ErrFormat) {
			t.Fatalf("format %d: %v, want ErrFormat", f, err)
		}
		var fe *FormatError
		if !errors.As(err, &fe) || fe.Got != f {
			t.Fatalf("format %d: %#v, want *FormatError{Got: %d}", f, err, f)
		}
		if f == 7 && !strings.Contains(err.Error(), "0.25") {
			t.Errorf("format 7 error %q does not say where to finish the work", err)
		}
	}
}

// TestHeaderFieldsAreTheHashedSet: the header is exactly the contract's
// field list (§5.1) plus ext. Restore counters stay outside it (decision 17):
// record 1's prev hashes the header, so a restore must not change it.
func TestHeaderFieldsAreTheHashedSet(t *testing.T) {
	want := []string{"Format", "ID", "Gen", "Namespace", "KeyRef", "IDScheme", "Lineage", "ForkOf", "Flags", "Ext"}
	var got []string
	ht := reflect.TypeFor[Header]()
	for i := range ht.NumField() {
		got = append(got, ht.Field(i).Name)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Header fields %v, want %v", got, want)
	}
	// Every field reaches the canonical bytes, so the hash covers it.
	full := validHeader()
	full.Lineage = &Lineage{ParentSession: "p", ParentStep: "m1.c1", RootSession: "r"}
	full.ForkOf = &ForkRef{Session: "s0", Seq: 7}
	full.Flags = map[string]string{"require_signed": "true"}
	full.Ext = map[string]json.RawMessage{"later": json.RawMessage(`1`)}
	b, err := CanonicalHeader(full)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	for i := range ht.NumField() {
		tag := strings.Split(ht.Field(i).Tag.Get("json"), ",")[0]
		if _, ok := m[tag]; !ok {
			t.Errorf("field %s (%q) missing from the canonical header %s", ht.Field(i).Name, tag, b)
		}
	}
	if len(m) != ht.NumField() {
		t.Errorf("canonical header has %d keys, Header has %d fields: %s", len(m), ht.NumField(), b)
	}
}

func TestRecordValidate(t *testing.T) {
	ok := []Record{
		{ID: "r1", Kind: KindTurn},
		{ID: "m1.c%3A1~2/intent/2/1", Kind: KindTool, Step: "m1.c%3A1~2", Phase: PhaseIntent, Rev: 2, Attempt: 1, Head: []byte(`{"ttl_ms":1}`)},
		{ID: "rabc", Kind: "x.future", Phase: "x_1-b"},
	}
	for _, r := range ok {
		if err := r.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v", r, err)
		}
	}
	bad := map[string]Record{
		"no id":        {Kind: KindTurn},
		"id charset":   {ID: "r 1", Kind: KindTurn},
		"step charset": {ID: "r1", Kind: KindTool, Step: "m1/c1"},
	}
	for name, r := range bad {
		if err := r.Validate(); !errors.Is(err, ErrBadID) {
			t.Errorf("%s: Validate() = %v, want ErrBadID", name, err)
		}
	}
	if err := (Record{ID: "r1"}).Validate(); !errors.Is(err, ErrBadRecord) {
		t.Errorf("no kind: %v, want ErrBadRecord", err)
	}
	if err := (Record{ID: "r1", Kind: KindTool, Phase: "Intent"}).Validate(); !errors.Is(err, ErrBadRecord) || errors.Is(err, ErrBadID) || !strings.Contains(err.Error(), `"Intent"`) {
		t.Errorf("phase grammar: %v, want ErrBadRecord naming the phase", err)
	}
	if err := (Record{ID: "r1", Kind: KindTurn, Head: json.RawMessage(`[1]`)}).Validate(); !errors.Is(err, ErrBadRecord) {
		t.Errorf("head not an object: %v, want ErrBadRecord", err)
	}
	// A null head is not an object either: Validate and CanonicalEnvelope
	// agree on it.
	for _, h := range []string{`null`, ` null `} {
		r := Record{ID: "r1", Kind: KindTurn, Head: json.RawMessage(h)}
		if err := r.Validate(); !errors.Is(err, ErrBadRecord) {
			t.Errorf("head %q: Validate() = %v, want ErrBadRecord", h, err)
		}
		if _, err := CanonicalEnvelope(r); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("head %q: CanonicalEnvelope() = %v, want ErrNotCanonical", h, err)
		}
	}
}

func TestIDValidators(t *testing.T) {
	for _, s := range []string{"", "tenant-a", "a.b:c_d"} {
		if err := validNamespace(s); err != nil {
			t.Errorf("validNamespace(%q) = %v", s, err)
		}
	}
	for _, s := range []string{"a/b", "a b", "é"} {
		if err := validNamespace(s); !errors.Is(err, ErrBadID) {
			t.Errorf("validNamespace(%q) = %v, want ErrBadID", s, err)
		}
	}
	for _, s := range []string{"m1", "m1.c%3A1~2", "m1.~h0123"} {
		if err := ValidStepID(s); err != nil {
			t.Errorf("ValidStepID(%q) = %v", s, err)
		}
	}
	for _, s := range []string{"", "m1/c", "m 1"} {
		if err := ValidStepID(s); !errors.Is(err, ErrBadID) {
			t.Errorf("ValidStepID(%q) = %v, want ErrBadID", s, err)
		}
	}
	for _, s := range []string{"r1", "m1.c1/intent/0/1", "m1.c1//0/0"} {
		if err := validRecordID(s); err != nil {
			t.Errorf("validRecordID(%q) = %v", s, err)
		}
	}
	for _, s := range []string{"", "r 1", "r\x00"} {
		if err := validRecordID(s); !errors.Is(err, ErrBadID) {
			t.Errorf("validRecordID(%q) = %v, want ErrBadID", s, err)
		}
	}
}

// TestWaitDeadline: every wait has a deadline under the open-turn cap.
func TestWaitDeadline(t *testing.T) {
	for _, ms := range []int64{0, -1} {
		if err := (WaitHead{WaitID: "w1", DeadlineMs: ms}).Validate(); !errors.Is(err, ErrNoDeadline) {
			t.Errorf("deadline %d: %v, want ErrNoDeadline", ms, err)
		}
	}
	if err := (WaitHead{WaitID: "w1", DeadlineMs: MaxOpenTurnAge.Milliseconds()}).Validate(); err != nil {
		t.Errorf("deadline at the cap: %v", err)
	}
	if err := (WaitHead{DeadlineMs: 1}).Validate(); !errors.Is(err, ErrBadID) {
		t.Errorf("no wait id: %v, want ErrBadID", err)
	}
}

// TestHeadTimesAreDurations: head times count from the record's stored At
// (decision 1c, J6). The only absolute time is a signed not_after.
func TestHeadTimesAreDurations(t *testing.T) {
	heads := []any{
		TurnStartHead{}, TurnEndHead{}, TurnAdoptHead{}, ModelResultHead{}, ToolIntentHead{},
		ToolResultHead{}, ChildIntentHead{}, WaitHead{}, DecisionHead{}, InputHead{}, NoteHead{},
	}
	timeT, headT := reflect.TypeFor[time.Time](), reflect.TypeFor[Time]()
	var walk func(path string, t reflect.Type, out *[]string)
	walk = func(path string, ty reflect.Type, out *[]string) {
		for ty.Kind() == reflect.Pointer || ty.Kind() == reflect.Slice {
			ty = ty.Elem()
		}
		if ty == timeT || ty == headT {
			*out = append(*out, path)
			return
		}
		if ty.Kind() != reflect.Struct {
			return
		}
		for i := range ty.NumField() {
			f := ty.Field(i)
			walk(path+"."+f.Name, f.Type, out)
		}
	}
	var got []string
	for _, h := range heads {
		ty := reflect.TypeOf(h)
		walk(ty.Name(), ty, &got)
	}
	if want := []string{"DecisionHead.NotAfter"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("absolute times in heads: %v, want only %v", got, want)
	}
}

// TestOneVersionScale: loop_proto and min_reader are one integer scale.
func TestOneVersionScale(t *testing.T) {
	protoT := reflect.TypeFor[Proto]()
	fields := map[string]reflect.Type{
		"Stamp.LoopProto": fieldType[Stamp]("LoopProto"),
		"ReaderRange.Lo":  fieldType[ReaderRange]("Lo"),
		"ReaderRange.Hi":  fieldType[ReaderRange]("Hi"),
		"Batch.MinReader": fieldType[Batch]("MinReader"),
		"Stat.MinReader":  fieldType[Stat]("MinReader"),
	}
	for name, ft := range fields {
		if ft != protoT {
			t.Errorf("%s is %v, want Proto", name, ft)
		}
	}
	// The turn start carries its stamp flat: loop_proto, agent_rev, build.
	b, err := CanonicalHead(TurnStartHead{TurnID: "t1", Stamp: Stamp{LoopProto: 3, AgentRev: "h1:x", Build: "v1"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"agent_rev":"h1:x","build":"v1","loop_proto":3,"turn_id":"t1"}`; string(b) != want {
		t.Fatalf("turn start head %s, want %s", b, want)
	}
}

func fieldType[T any](name string) reflect.Type {
	f, ok := reflect.TypeFor[T]().FieldByName(name)
	if !ok {
		return nil
	}
	return f.Type
}

// TestModelShownHashes: a model step records tagged hashes of what it was
// shown under req {sys, tools, cfg}.
func TestModelShownHashes(t *testing.T) {
	b, err := CanonicalHead(ModelResultHead{Req: &ReqHashes{Sys: "h1:a", Tools: "h1:b", Cfg: "h1:c"}})
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"req":{"cfg":"h1:c","sys":"h1:a","tools":"h1:b"}}`; string(b) != want {
		t.Fatalf("model head %s, want %s", b, want)
	}
}

// TestRecordValidateWaitTarget: a wait head's target step and rev must be
// the envelope's (ErrBadRecord otherwise).
func TestRecordValidateWaitTarget(t *testing.T) {
	wait := func(step string, rev uint32, h WaitHead) Record {
		b, err := CanonicalHead(h)
		if err != nil {
			t.Fatal(err)
		}
		return Record{ID: "r1", Kind: KindWait, Step: step, Rev: rev, Head: b}
	}
	h := WaitHead{WaitID: "w1", DeadlineMs: 1000, Step: "m1.c1~1", Rev: 2, Commitment: "m1:x"}
	if err := wait("m1.c1~1", 2, h).Validate(); err != nil {
		t.Fatalf("matching wait: %v", err)
	}
	for name, r := range map[string]Record{
		"step differs": wait("m1.c2~1", 2, h),
		"rev differs":  wait("m1.c1~1", 3, h),
		"head omits":   wait("m1.c1~1", 2, WaitHead{WaitID: "w1", DeadlineMs: 1000}),
	} {
		if err := r.Validate(); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: Validate() = %v, want ErrBadRecord", name, err)
		}
	}
}

// TestRecordValidateIntentTTL: every tool intent has a deadline, ttl_ms
// above 0 (ErrBadRecord otherwise); a child intent's is deadline_ms.
func TestRecordValidateIntentTTL(t *testing.T) {
	intent := func(h ToolIntentHead) Record {
		b, err := CanonicalHead(h)
		if err != nil {
			t.Fatal(err)
		}
		return Record{ID: "m1.c1~1/intent/0/1", Kind: KindTool, Phase: PhaseIntent, Step: "m1.c1~1", Head: b}
	}
	if err := intent(ToolIntentHead{Key: "k", TTLMs: 1}).Validate(); err != nil {
		t.Fatalf("intent with ttl_ms 1: %v", err)
	}
	for name, r := range map[string]Record{
		"ttl_ms 0":        intent(ToolIntentHead{Key: "k"}),
		"ttl_ms negative": intent(ToolIntentHead{Key: "k", TTLMs: -5}),
		"no head":         {ID: "r1", Kind: KindTool, Phase: PhaseIntent, Step: "m1.c1~1"},
		"bad head":        {ID: "r1", Kind: KindTool, Phase: PhaseIntent, Step: "m1.c1~1", Head: []byte(`{"ttl_ms":"x"}`)},
	} {
		if err := r.Validate(); !errors.Is(err, ErrBadRecord) {
			t.Errorf("%s: Validate() = %v, want ErrBadRecord", name, err)
		}
	}
}

// TestWaitHeadClassSchema: a wait head carries the parked call's tool
// class and schema hash under class and schema, omitted when empty, so a
// wait that names neither encodes as before; both survive a decode.
func TestWaitHeadClassSchema(t *testing.T) {
	base := WaitHead{WaitID: "w1", DeadlineMs: 1000, Step: "m1.c1~1", Rev: 2, Commitment: "m1:x"}
	b, err := CanonicalHead(base)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"commitment":"m1:x","deadline_ms":1000,"rev":2,"step":"m1.c1~1","wait_id":"w1"}`; string(b) != want {
		t.Fatalf("wait head without class and schema %s, want %s", b, want)
	}
	h := base
	h.Class, h.Schema = ClassNever, "h1:abc"
	b, err = CanonicalHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"class":"never","commitment":"m1:x","deadline_ms":1000,"rev":2,"schema":"h1:abc","step":"m1.c1~1","wait_id":"w1"}`; string(b) != want {
		t.Fatalf("wait head %s, want %s", b, want)
	}
	if err := (Record{ID: "r1", Kind: KindWait, Step: h.Step, Rev: h.Rev, Head: b}).Validate(); err != nil {
		t.Fatalf("wait with class and schema: %v", err)
	}
	var got WaitHead
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got != h {
		t.Fatalf("decoded %+v, want %+v", got, h)
	}
}

// TestCancelSteerApproved: the cancel and steer kinds, the approved
// decision phase and their heads live here beside the others; their
// stored names and canonical heads are the bytes the engine has written
// since phase B (steer text in the payload, input_id in the head).
func TestCancelSteerApproved(t *testing.T) {
	if KindCancel != "cancel" || KindSteer != "steer" || PhaseApproved != "approved" {
		t.Fatalf("names %q %q %q", KindCancel, KindSteer, PhaseApproved)
	}
	for _, c := range []struct {
		head any
		want string
	}{
		{CancelHead{TurnID: "t:a", InputID: "3"}, `{"input_id":"3","turn_id":"t:a"}`},
		{SteerHead{TurnID: "t:a", InputID: "4"}, `{"input_id":"4","turn_id":"t:a"}`},
		{CancelHead{}, `{}`},
		{SteerHead{}, `{}`},
	} {
		b, err := CanonicalHead(c.head)
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != c.want {
			t.Errorf("%T head %s, want %s", c.head, b, c.want)
		}
	}
}

// TestWaitHeadQuorumSource: a wait head carries its quorum (missing
// means 1) and its park source (Pending.Source, decision 14), both
// omitted when zero, so a plain wait encodes as before.
func TestWaitHeadQuorumSource(t *testing.T) {
	h := WaitHead{WaitID: "w1", DeadlineMs: 1000, Step: "m1.c1~1", Commitment: "m1:x", Quorum: 2, Source: ParkApproval, Always: true}
	b, err := CanonicalHead(h)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"always":true,"commitment":"m1:x","deadline_ms":1000,"quorum":2,"source":"approval","step":"m1.c1~1","wait_id":"w1"}`; string(b) != want {
		t.Fatalf("wait head %s, want %s", b, want)
	}
	var got WaitHead
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got != h || got.Approvals() != 2 || (WaitHead{}).Approvals() != 1 {
		t.Fatalf("decoded %+v (approvals %d), want %+v", got, got.Approvals(), h)
	}
}
