package journal

import (
	"bytes"
	"encoding/json"
	"strconv"
	"unicode/utf8"

	"github.com/weftbase/weft/internal/jsonstr"
)

// Marshal is json.Marshal without HTML escaping: '<', '>' and '&' are
// written literally, as the canonical form writes them, never as <.
// It is the encoding of every payload, inbox body and ext value weft
// writes. Payload bytes are kept as written and shown as written (an
// edit's arguments, a tool's JSON result), so an escaped form would
// reach the model.
func Marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

// marshalCanonical encodes v with encoding/json and rewrites the result in
// canonical form. encoding/json replaces invalid UTF-8 in a Go string with
// U+FFFD, so such a string is refused first, never replaced.
func marshalCanonical(v any) ([]byte, error) {
	raw, err := json.Marshal(v) // first: it refuses a cyclic value
	if err != nil {
		return nil, Errorf(ErrNotCanonical, "%v", err)
	}
	if !jsonstr.Valid(v) {
		return nil, Errorf(ErrNotCanonical, "string is not valid UTF-8")
	}
	return Canonicalize(raw)
}

// CanonicalHead marshals a head struct (or any value that encodes to a
// JSON object) and returns its canonical bytes, ready for Record.Head.
func CanonicalHead(v any) (json.RawMessage, error) {
	b, err := marshalCanonical(v)
	if err != nil {
		return nil, Errorf(err, "head")
	}
	if b[0] != '{' {
		return nil, Errorf(ErrNotCanonical, "head is not an object")
	}
	return b, nil
}

// CanonicalEnvelope returns the canonical bytes of r's envelope: every
// field except Payload. A zero field is omitted: "", 0, false (End), a
// zero time, a nil or zero Actor, an empty Ext, and a Head that is absent
// or {}; a Head
// that is not an object, null included, is ErrNotCanonical. Prev
// must be an h1 hash and Commit an m1 hash when set. These are the bytes a
// store keeps and ChainHash hashes.
//
// The envelope's fields are fixed, so it is written directly in sorted key
// order; head and ext values go through Canonicalize at their depth in
// the envelope, so the envelope as a whole stays within maxDepth.
func CanonicalEnvelope(r Record) ([]byte, error) {
	var at string
	if !r.At.IsZero() {
		s, err := formatTime(r.At)
		if err != nil {
			return nil, Errorf(err, "envelope at")
		}
		at = s
	}
	if err := checkHash("prev", r.Prev, TagH1); err != nil {
		return nil, err
	}
	if err := checkHash("commit", r.Commit, TagM1); err != nil {
		return nil, err
	}
	var head []byte
	if t := bytes.TrimSpace(r.Head); len(t) > 0 {
		h, err := canonicalView(t, 1) // a member of the envelope
		if err != nil {
			return nil, Errorf(err, "envelope head")
		}
		if h[0] != '{' {
			return nil, Errorf(ErrNotCanonical, "head is not an object")
		}
		if len(h) > 2 {
			head = h
		}
	}
	var ext []member
	if len(r.Ext) > 0 {
		ext = make([]member, 0, len(r.Ext))
		for k, v := range r.Ext {
			c, err := canonicalView(v, 2) // a member of the envelope's ext
			if err != nil {
				return nil, Errorf(err, "envelope ext %q", k)
			}
			ext = append(ext, member{k, c})
		}
	}
	var actor *Actor
	if r.Actor != nil && *r.Actor != (Actor{}) {
		actor = r.Actor
	}
	if !envelopeStringsValid(r, actor, ext) {
		return nil, Errorf(Errorf(ErrNotCanonical, "string is not valid UTF-8"), "envelope")
	}

	w := objWriter{out: make([]byte, 0, envelopeSize(r, head))}
	if actor != nil {
		w.key("actor")
		a := objWriter{out: w.out}
		a.str("id", actor.ID)
		a.str("kind", actor.Kind)
		w.out = a.close()
	}
	w.str("at", at)
	w.uint("attempt", uint64(r.Attempt))
	w.str("commit", r.Commit)
	if r.End {
		w.key("end")
		w.out = append(w.out, "true"...)
	}
	w.uint("epoch", r.Epoch)
	if len(ext) > 0 {
		w.key("ext")
		w.out = appendObject(w.out, ext)
	}
	w.uint("flags", uint64(r.Flags))
	if head != nil {
		w.key("head")
		w.out = append(w.out, head...)
	}
	w.str("id", r.ID)
	w.str("kind", r.Kind)
	w.str("phase", r.Phase)
	w.str("prev", r.Prev)
	w.uint("rev", uint64(r.Rev))
	w.uint("seq", r.Seq)
	w.str("step", r.Step)
	w.uint("v", uint64(r.V))
	return w.close(), nil
}

// envelopeSize estimates the length of r's canonical envelope, so it is
// written into one allocation.
func envelopeSize(r Record, head []byte) int {
	n := 200 + len(head) + len(r.ID) + len(r.Kind) + len(r.Step) + len(r.Phase) + len(r.Prev) + len(r.Commit)
	if r.Actor != nil {
		n += len(r.Actor.ID) + len(r.Actor.Kind)
	}
	for k, v := range r.Ext {
		n += len(k) + len(v) + 4
	}
	return n
}

// envelopeStringsValid reports whether every string CanonicalEnvelope
// writes is valid UTF-8 (head and ext values are checked by Canonicalize).
func envelopeStringsValid(r Record, actor *Actor, ext []member) bool {
	for _, s := range [...]string{r.ID, r.Kind, r.Step, r.Phase, r.Prev, r.Commit} {
		if !utf8.ValidString(s) {
			return false
		}
	}
	if actor != nil && (!utf8.ValidString(actor.ID) || !utf8.ValidString(actor.Kind)) {
		return false
	}
	for _, m := range ext {
		if !utf8.ValidString(m.key) {
			return false
		}
	}
	return true
}

// objWriter writes a canonical JSON object whose members the caller adds
// in sorted key order, omitting zero values.
type objWriter struct {
	out []byte
	n   int
}

func (w *objWriter) key(k string) {
	if w.n == 0 {
		w.out = append(w.out, '{')
	} else {
		w.out = append(w.out, ',')
	}
	w.n++
	w.out = append(appendString(w.out, k), ':')
}

func (w *objWriter) str(k, v string) {
	if v != "" {
		w.key(k)
		w.out = appendString(w.out, v)
	}
}

func (w *objWriter) uint(k string, v uint64) {
	if v != 0 {
		w.key(k)
		w.out = strconv.AppendUint(w.out, v, 10)
	}
}

func (w *objWriter) close() []byte {
	if w.n == 0 {
		return append(w.out, '{', '}')
	}
	return append(w.out, '}')
}

// CanonicalHeader returns the canonical bytes of h, omitting zero fields
// (a nil or zero Lineage or ForkOf, empty Flags, empty Ext). Each Ext
// value goes through the check CanonicalEnvelope runs on a record's, so
// a value with no JSON (a Go nil) is refused, never written as null. ForkOf.Hash must be an
// h1 hash when set. These are the bytes a store keeps and ChainHash hashes.
func CanonicalHeader(h Header) ([]byte, error) {
	if h.Format < 0 {
		return nil, Errorf(ErrNotCanonical, "header format %d is negative", h.Format)
	}
	if h.Lineage != nil && *h.Lineage == (Lineage{}) {
		h.Lineage = nil
	}
	if h.ForkOf != nil {
		if *h.ForkOf == (ForkRef{}) {
			h.ForkOf = nil
		} else if err := checkHash("fork_of hash", h.ForkOf.Hash, TagH1); err != nil {
			return nil, err
		}
	}
	if len(h.Ext) > 0 {
		ext := make(map[string]json.RawMessage, len(h.Ext))
		for k, v := range h.Ext {
			c, err := canonicalize(v, 2) // a member of the header's ext
			if err != nil {
				return nil, Errorf(err, "header ext %q", k)
			}
			ext[k] = c
		}
		h.Ext = ext
	}
	b, err := marshalCanonical(h)
	if err != nil {
		return nil, Errorf(err, "header")
	}
	return b, nil
}

// checkHash refuses a set hash v that is malformed or not of tag.
func checkHash(field, v, tag string) error {
	if v == "" {
		return nil
	}
	got, err := hashTag(v)
	if err != nil {
		return Errorf(err, "%s", field)
	}
	if got != tag {
		return Errorf(ErrBadHash, "%s must be a %s hash, got %s", field, tag, got)
	}
	return nil
}

// DecodeEnvelope decodes stored envelope bytes. It accepts only the exact
// bytes CanonicalEnvelope writes for the decoded record, so bytes a store
// re-encoded and fields this build does not know are refused
// (ErrNotCanonical); a malformed prev or commit fails as parseHash does.
// Payload is left zero: it is stored beside the envelope.
func DecodeEnvelope(b []byte) (Record, error) {
	if r, ok := scanEnvelope(b); ok {
		return r, nil
	}
	return decodeEnvelope(b)
}

// decodeEnvelope is DecodeEnvelope for any bytes.
func decodeEnvelope(b []byte) (Record, error) {
	var r Record
	if err := json.Unmarshal(b, &r); err != nil {
		return Record{}, Errorf(ErrNotCanonical, "decode envelope: %v", err)
	}
	again, err := CanonicalEnvelope(r)
	if err != nil {
		return Record{}, Errorf(err, "decode envelope")
	}
	if !bytes.Equal(again, b) {
		return Record{}, Errorf(ErrNotCanonical, "stored envelope is not in canonical form")
	}
	return r, nil
}

// DecodeHeader decodes stored header bytes. Like DecodeEnvelope it accepts
// only the exact canonical bytes of the decoded header. It does not check
// the format or ids: a read path uses DecodeStoredHeader.
func DecodeHeader(b []byte) (Header, error) {
	if h, ok := scanHeader(b); ok {
		return h, nil
	}
	return decodeHeader(b)
}

// decodeHeader is DecodeHeader for any bytes.
func decodeHeader(b []byte) (Header, error) {
	var h Header
	if err := json.Unmarshal(b, &h); err != nil {
		return Header{}, Errorf(ErrNotCanonical, "decode header: %v", err)
	}
	again, err := CanonicalHeader(h)
	if err != nil {
		return Header{}, Errorf(err, "decode header")
	}
	if !bytes.Equal(again, b) {
		return Header{}, Errorf(ErrNotCanonical, "stored header is not in canonical form")
	}
	return h, nil
}

// headerFormat reads only the format of stored header bytes: 0 when the
// object names none, as a weft 0.25 thread header does (an older format,
// see FormatError). Bytes that are not a JSON object, or a format that
// is not an integer, fail with ErrNotCanonical.
func headerFormat(b []byte) (int, error) {
	if len(b) == 0 || b[0] != '{' {
		return 0, Errorf(ErrNotCanonical, "stored header is not an object")
	}
	var probe struct {
		Format int `json:"format"`
	}
	if err := json.Unmarshal(b, &probe); err != nil {
		return 0, Errorf(ErrNotCanonical, "header format: %v", err)
	}
	return probe.Format, nil
}

// DecodeStoredHeader decodes stored header bytes for a read path. It reads
// the format first, so a header of any other format is a *FormatError
// whatever else it holds (a newer build's field, a format-7 shape, a
// thread header with no format key, reported as Got 0); only
// a format-8 header is then decoded strictly, as DecodeHeader does.
func DecodeStoredHeader(b []byte) (Header, error) {
	if h, ok := scanHeader(b); ok && h.Format == Format {
		return h, nil
	}
	f, err := headerFormat(b)
	if err != nil {
		return Header{}, err
	}
	if f != Format {
		return Header{}, &FormatError{Got: f}
	}
	return decodeHeader(b)
}
