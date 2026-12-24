package journal

import (
	"bytes"
	"encoding/json"
	"time"
	"unicode/utf8"
)

// Format is the journal format this package writes and the only one it
// reads. Header.Validate refuses any other value with a
// *FormatError.
const Format = 8

// Proto is a level on the one integer version scale: a turn's
// loop_proto and a session's min_reader are both Protos. 0 means unknown
// (a fresh session's min_reader).
type Proto uint32

// SessionKey names a session: (namespace, id) from its Header (J4). The id may be chosen by the caller; it is unique only
// within its namespace.
type SessionKey struct {
	Namespace string
	ID        string
}

// Header is stored by Create, before any record. It is
// immutable. Record seq 1's Prev is ChainHash of its stored bytes, so the chain is
// anchored on these exact fields. Restore counters are kept by the store
// beside the session, never here: a restore must not
// change the header or record 1's prev breaks. Every field is optional on
// the wire; a zero value is omitted from the canonical form.
type Header struct {
	// Format is 8.
	Format int `json:"format,omitempty"`
	// ID is the session id, chosen by the caller and
	// capped by MaxSessionIDBytes. It is stored and logged in the clear,
	// so it holds no personal data.
	ID string `json:"id,omitempty"`
	// Gen names the session's generation: Create mints a random one when
	// it is empty and keeps a given one, so an import keeps the exported
	// header bytes. Fencing does not rely on it: a lease token carries a
	// nonce the store mints at every Create.
	Gen string `json:"gen,omitempty"`
	// Namespace is a label weft never interprets (J4). Empty is legal
	// (embedded use).
	Namespace string `json:"namespace,omitempty"`
	// KeyRef names the session's key material: the salt now, a data key
	// later (J4). An in-process keyring resolves it; key material is never
	// in the journal. Erasure destroys it.
	KeyRef string `json:"key_ref,omitempty"`
	// IDScheme names the id grammar (J2): IDSchemeI1.
	IDScheme string `json:"id_scheme,omitempty"`
	// Lineage places a child session under its parent (J12): set on a
	// session the engine creates for a child call (depth 1). A
	// weft.Subagent call stays one effect at its parent and sets none.
	Lineage *Lineage `json:"lineage,omitempty"`
	// ForkOf names the record a fork was cut at (J12).
	ForkOf *ForkRef `json:"fork_of,omitempty"`
	// Flags holds rules that may only tighten, such as require_signed.
	Flags map[string]string `json:"flags,omitempty"`
	// Ext holds additive fields, as Record.Ext does: inside the
	// canonical form and the hash, each value canonical JSON, omitted
	// when empty. A key outside Ext that this build does not know is
	// still refused.
	Ext map[string]json.RawMessage `json:"ext,omitempty"`
}

// Validate checks a header before Create or Import stores it; read paths never run
// it on a stored header (Store). It refuses a format other than 8
// (*FormatError), a session id or namespace outside its charset or cap
// (ErrBadID, *CapError), an empty key_ref (ErrNoSalt, J4), an id_scheme
// other than IDSchemeI1 (ErrBadID), a lineage or fork_of that names no
// session or holds a malformed step id, record id or h1 hash, and
// canonical bytes over MaxHeadBytes (*CapError, J16).
func (h Header) Validate() error {
	if h.Format != Format {
		return &FormatError{Got: h.Format}
	}
	if err := ValidSessionID(h.ID); err != nil {
		return Errorf(err, "header id")
	}
	if err := validNamespace(h.Namespace); err != nil {
		return Errorf(err, "header namespace")
	}
	if h.KeyRef == "" {
		return Errorf(ErrNoSalt, "header has no key_ref")
	}
	if h.IDScheme != IDSchemeI1 {
		return Errorf(ErrBadID, "header id_scheme %q, want %q", h.IDScheme, IDSchemeI1)
	}
	if l := h.Lineage; l != nil {
		if err := ValidSessionID(l.ParentSession); err != nil {
			return Errorf(err, "header lineage parent_session")
		}
		if l.ParentStep != "" {
			if err := ValidStepID(l.ParentStep); err != nil {
				return Errorf(err, "header lineage parent_step")
			}
		}
		if err := ValidSessionID(l.RootSession); err != nil {
			return Errorf(err, "header lineage root_session")
		}
	}
	if f := h.ForkOf; f != nil {
		if err := ValidSessionID(f.Session); err != nil {
			return Errorf(err, "header fork_of session")
		}
		if f.Seq == 0 {
			return Errorf(ErrBadID, "header fork_of names no seq")
		}
		if f.ID != "" {
			if err := validRecordID(f.ID); err != nil {
				return Errorf(err, "header fork_of id")
			}
		}
		if f.Hash != "" {
			tag, _, err := parseHash(f.Hash)
			if err != nil {
				return Errorf(err, "header fork_of hash")
			}
			if tag != TagH1 {
				return Errorf(ErrBadHash, "header fork_of hash tag %q, want %q", tag, TagH1)
			}
		}
	}
	b, err := CanonicalHeader(h)
	if err != nil {
		return err // already says "header: ".
	}
	if err := CapHeadBytes.Check(int64(len(b))); err != nil {
		return Errorf(err, "header")
	}
	return nil
}

// ParentSession is the parent session h's lineage names; "": none. A
// store keeps it beside the session for List's Parent filter.
func (h Header) ParentSession() string {
	if h.Lineage == nil {
		return ""
	}
	return h.Lineage.ParentSession
}

// Lineage places a child session under its parent (J12).
type Lineage struct {
	ParentSession string `json:"parent_session,omitempty"`
	ParentStep    string `json:"parent_step,omitempty"`
	RootSession   string `json:"root_session,omitempty"`
}

// ForkRef names the record a fork was cut at (J12): the parent session,
// the seq, and optionally the record id and the ChainHash of the stored
// envelope at Seq.
type ForkRef struct {
	Session string `json:"session,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
	ID      string `json:"id,omitempty"`
	Hash    string `json:"hash,omitempty"`
}

// Actor is the envelope's authorship slot (J14): a slot now, values later.
// A nil or zero Actor means unknown and is omitted from the canonical
// form.
type Actor struct {
	Kind string `json:"kind,omitempty"` // open set: "worker", "operator", "host", ...
	ID   string `json:"id,omitempty"`
}

// Record is one journal row. The store reads its plain
// fields and nothing else. The canonical envelope (CanonicalEnvelope)
// covers every field except Payload.
type Record struct {
	// Seq is set by the store inside the append transaction: dense from 1,
	// never restarts (J6).
	Seq uint64 `json:"seq,omitempty"`
	// Epoch is set by the store from the append condition (J6).
	Epoch uint64 `json:"epoch,omitempty"`
	// ID is unique per session: "{step}/{phase}/{rev}/{attempt}" for
	// intents and the first result (StepRecordID), random for later
	// results, notes and turn records (NewRecordID).
	ID string `json:"id,omitempty"`
	// At is the store's clock at commit, at millisecond precision. Head
	// durations (ttl_ms, deadline_ms) count from it.
	At time.Time `json:"at,omitzero"`
	// Actor is who caused the record (J14). Nil means unknown.
	Actor *Actor `json:"actor,omitempty"`

	// Kind is an open set (Kind* constants); a reader meets others (J8).
	Kind string `json:"kind,omitempty"`
	// V is the version of this kind (J8).
	V uint16 `json:"v,omitempty"`
	// Flags holds FlagCritical (J8).
	Flags uint32 `json:"flags,omitempty"`

	// Step is the stored step id, or "" (J1, J2).
	Step string `json:"step,omitempty"`
	// Phase is an open set (Phase* constants) with grammar [a-z0-9_-]*.
	Phase string `json:"phase,omitempty"`
	// Rev counts edited arguments; it is part of the key (J2).
	Rev uint32 `json:"rev,omitempty"`
	// Attempt counts retries of the same request; it fences late results
	// and is not part of the key (J2, J9).
	Attempt uint32 `json:"attempt,omitempty"`

	// Prev is the h1 hash of the previous record's stored envelope bytes,
	// or of the header for seq 1; set by the store (J7). A corruption and
	// ordering check, not tamper evidence.
	Prev string `json:"prev,omitempty"`
	// Commit is the m1 HMAC of the payload bytes as written; set by the
	// writer (J7).
	Commit string `json:"commit,omitempty"`
	// End is the append boundary: the store sets it on the last record
	// of every append (Append's batch, Erase's record) and on no other;
	// Import keeps it as exported. A fork point is a record carrying it
	// (J6, J12). Canonical, omitted when false.
	End bool `json:"end,omitempty"`

	// Head holds plain, kind-specific facts with no content: a JSON
	// object. It survives erasure (J5).
	Head json.RawMessage `json:"head,omitempty"`
	// Payload describes the opaque content. It is outside the chain (J5).
	Payload PayloadRef `json:"payload,omitzero"`
	// Ext holds additive fields, inside the canonical form.
	Ext map[string]json.RawMessage `json:"ext,omitempty"`
}

// Validate checks the writer-set plain fields against their grammar and
// caps: the record id (ErrBadID, *CapError), the step id, a kind and the
// phase grammar (ErrBadRecord), a head that is a JSON object within
// MaxHeadBytes, a wait head whose step and rev are the envelope's
// (ErrBadRecord), a tool intent head with no deadline (ttl_ms not above
// 0: ErrBadRecord), an inline payload within MaxInlineBytes, and payload
// State, Codec, KeyRef and Blob each within MaxOfferFieldBytes
// (*CapError, so every record a store accepts fits one export line) and
// in valid UTF-8 (ErrBadRecord: a store returns them as given, and the
// jsonl export form (J16) cannot hold other bytes as text). The envelope cap needs the canonical bytes; the store checks it when it encodes them.
func (r Record) Validate() error {
	if err := validRecordID(r.ID); err != nil {
		return Errorf(err, "record id")
	}
	if r.Kind == "" {
		return Errorf(ErrBadRecord, "record %q has no kind", r.ID)
	}
	if r.Step != "" {
		if err := ValidStepID(r.Step); err != nil {
			return Errorf(err, "record %q step", r.ID)
		}
	}
	if i := badPhaseByte(r.Phase); i >= 0 {
		return Errorf(ErrBadRecord, "record %q phase %q holds %q", r.ID, r.Phase, r.Phase[i])
	}
	if err := CapHeadBytes.Check(int64(len(r.Head))); err != nil {
		return Errorf(err, "record %q head", r.ID)
	}
	if h := bytes.TrimSpace(r.Head); len(h) > 0 && h[0] != '{' {
		return Errorf(ErrBadRecord, "record %q head is not a JSON object", r.ID)
	}
	if r.Kind == KindWait {
		var w WaitHead
		if err := json.Unmarshal(orEmptyObject(r.Head), &w); err != nil {
			return Errorf(ErrBadRecord, "record %q wait head: %v", r.ID, err)
		}
		if w.Step != r.Step || w.Rev != r.Rev {
			return Errorf(ErrBadRecord, "record %q wait head targets step %q rev %d, envelope step %q rev %d", r.ID, w.Step, w.Rev, r.Step, r.Rev)
		}
	}
	if r.Kind == KindTool && r.Phase == PhaseIntent {
		var h ToolIntentHead
		if err := json.Unmarshal(orEmptyObject(r.Head), &h); err != nil {
			return Errorf(ErrBadRecord, "record %q tool intent head: %v", r.ID, err)
		}
		if h.TTLMs <= 0 {
			return Errorf(ErrBadRecord, "record %q tool intent ttl_ms %d: every tool intent has a deadline", r.ID, h.TTLMs)
		}
	}
	if err := CapInlineBytes.Check(int64(len(r.Payload.Inline))); err != nil {
		return Errorf(err, "record %q inline payload", r.ID)
	}
	p := r.Payload
	for _, f := range [...]struct{ name, v string }{{"state", p.State}, {"codec", p.Codec}, {"key_ref", p.KeyRef}, {"blob", p.Blob}} {
		if err := CapOfferFieldBytes.Check(int64(len(f.v))); err != nil {
			return Errorf(err, "record %q payload %s", r.ID, f.name)
		}
	}
	for _, f := range []string{p.State, p.Codec, p.KeyRef, p.Blob} {
		if !utf8.ValidString(f) {
			return Errorf(ErrBadRecord, "record %q payload string field is not valid UTF-8", r.ID)
		}
	}
	return nil
}

// orEmptyObject is a head to decode: h, or {} for an empty one (every
// head field is optional).
func orEmptyObject(h json.RawMessage) []byte {
	if b := bytes.TrimSpace(h); len(b) > 0 {
		return b
	}
	return []byte(`{}`)
}

// PayloadRef describes the opaque payload (J5). It is outside the chain:
// erasing, re-encoding or moving it to a blob changes no hash.
type PayloadRef struct {
	State  string `json:"state,omitempty"`   // PayloadPresent or PayloadErased.
	Codec  string `json:"codec,omitempty"`   // CodecJSON now; compression and encryption later.
	KeyRef string `json:"key_ref,omitempty"` // slot now, used later.
	Size   int64  `json:"size,omitempty"`
	Inline []byte `json:"inline,omitempty"`
	Blob   string `json:"blob,omitempty"` // address is (session, commit).
}

// FlagCritical is Record.Flags bit 0: a reader that does not know the
// kind or version must fail rather than skip (J8).
const FlagCritical uint32 = 1 << 0

// Payload states and codecs (J5).
const (
	PayloadPresent = "present"
	PayloadErased  = "erased"
	CodecJSON      = "json"
)

// Record kinds. An open set: a reader meets others.
const (
	KindTurn     = "turn"
	KindModel    = "model"
	KindTool     = "tool"
	KindChild    = "child"
	KindWait     = "wait"
	KindDecision = "decision"
	// KindInbox, phase note, is an inbox row with no matching wait
	// (J10). Non-critical.
	KindInbox = "inbox"
	// KindCancel records a consumed cancel row, head
	// CancelHead. Critical: a cancel noted before its turn starts
	// has nothing beside it, and a reader that skipped it would run a
	// canceled turn.
	KindCancel = "cancel"
	// KindSteer records a consumed steer row, head SteerHead,
	// the steer text in the payload. Critical: a reader that skipped it
	// would show the model another transcript.
	KindSteer = "steer"
	// KindErasure records an operator's erasure of the session (J14): no step, no head fields, no payload, critical. Only
	// Store.Erase writes one, in the same write that erases every earlier
	// payload and the session's inbox rows, so it is the session's last
	// record: an erased session is closed for writes (ErrErased). The
	// operator is its Actor. Key material is the host's: it destroys the
	// salt its keyring holds under the header's KeyRef.
	KindErasure = "erasure"
	// KindGrant records a session-scoped grant, head GrantHead,
	// the argument predicates and the reason in the payload; its record
	// id is the grant id and its Actor the grantor. Critical: a reader
	// that skipped it would park, or run, calls the grant decides.
	KindGrant = "grant"
	// KindGrantRevoked ends a grant, head GrantRevokedHead, no
	// payload. Critical: a reader that skipped it would keep using the
	// grant.
	KindGrantRevoked = "grant_revoked"
	// KindLeaf moves the session's current leaf, head LeafHead, no
	// payload: later records attach to its target, and the transcript is
	// built along the path to it. Critical: a reader that skipped it
	// would show the model another branch.
	KindLeaf = "leaf"
	// KindBranchSummary carries the summary of a branch left by a leaf in
	// the same append, head BranchSummaryHead, the text in the
	// payload. Critical: the model is shown it.
	KindBranchSummary = "branch_summary"
	// KindLabel names a record, head LabelHead, the name in the
	// payload. Non-critical: never in the model's context.
	KindLabel = "label"
	// KindInfo sets the session's title and metadata, no head
	// fields beside the input id, the payload {title, meta}.
	// Non-critical.
	KindInfo = "info"
	// KindCustom holds the host's data, head CustomHead.
	// Non-critical: never in the model's context.
	KindCustom = "custom"
	// KindCustomMessage puts one host message in the model's context,
	// head CustomHead. Critical.
	KindCustomMessage = "custom_message"
	// KindPin keeps a record that carries a message through compaction,
	// head PinHead, no payload. Critical.
	KindPin = "pin"
	// KindCompaction records a compaction, head CompactionHead,
	// the summary, the files read and a trim's stubs in the payload. The
	// model is shown the summary and the records from FirstKept on, the
	// pinned ones first; no record is rewritten. Critical: a reader that
	// skipped it would show the model another context.
	KindCompaction = "compaction"
	// KindStarted marks the tool calls a writer starts together (J9),
	// head StartedHead, payload {}: one record per dispatch group,
	// durable before any of their handlers runs, so a tool intent (not a
	// fork's copy) that none names never ran. Non-critical: a reader that
	// does not know the kind treats every intent as maybe started, the
	// safe side; a reader that applies the never-ran rule reads every
	// one.
	KindStarted = "started"
	// KindReserve carries no head fields, payload {}: a wake that found
	// the store's Stat.Reserve or Stat.OpenTurn not matching its own
	// fold writes one, alone, before anything else, so the append
	// carries the fold's values (Batch.Reserve, Batch.OpenTurn) and the
	// store judges every later offer by them. Non-critical: it changes
	// no state.
	KindReserve = "reserve"
)

// Record phases. An open set with grammar [a-z0-9_-]*.
const (
	PhaseIntent = "intent"
	PhaseResult = "result"
	PhaseNote   = "note"
	PhaseStart  = "start"  // turn start
	PhaseQueued = "queued" // turn queued: a message consumed while a turn was open (J10)
	PhaseEnd    = "end"    // turn end
	PhaseAdopt  = "adopt"  // turn adopt
	// PhaseApproved is the phase of a decision that approved a wait whose
	// intent is not written yet: under push, the call did not fit the
	// time left (J3 exception). Critical: a reader that skipped it
	// would miss the approval. A later invocation writes the intent,
	// naming it in authz. Head DecisionHead.
	PhaseApproved = "approved"
)

// Session statuses (Stat). Status is an open set: quarantine
// adds others.
const (
	// StatusOpen is the status of a session that is neither erased nor
	// quarantined.
	StatusOpen = "open"
	// StatusErased is the status of a session Store.Erase erased: closed
	// for writes (ErrErased), readable with its payloads erased.
	StatusErased = "erased"
)
