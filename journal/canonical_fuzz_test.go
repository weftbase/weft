package journal

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"
	"unicode/utf8"
)

// The decoders of stored or offered bytes, fuzzed (make fuzz-journal).
// Seeds: the golden files plus the refusals of canonical_test.go; a
// crasher lands in testdata/fuzz/<Target>/ and is committed as a seed.

func addGoldens(f *testing.F, prefix string) {
	for _, b := range goldenFiles(f, prefix) {
		f.Add(b)
	}
}

// encodingErr reports whether err is one of the encoding sentinels a
// decoder may return.
func encodingErr(err error) bool {
	for _, s := range []error{ErrNotCanonical, ErrUntaggedHash, ErrUnknownHashTag, ErrBadHash} {
		if errors.Is(err, s) {
			return true
		}
	}
	return false
}

// FuzzCanonicalize: Canonicalize never panics, accepts only valid JSON,
// returns a fixpoint that means what its input meant, and refuses with
// ErrNotCanonical.
func FuzzCanonicalize(f *testing.F) {
	addGoldens(f, "")
	for _, s := range []string{
		`{"z":1,"a":[1,-0,{"b":null}]}`, `"\ud83d\ude00"`, `"\ud800"`, `"\\ufffd\ud800"`,
		`{"a":1,"a":2}`, `1.5`, `18446744073709551616`, `[1,]`, "\"\xff\"", `"<&>\u2028"`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		out, err := Canonicalize(in)
		if err != nil {
			if !errors.Is(err, ErrNotCanonical) {
				t.Fatalf("Canonicalize(%q): %v, not ErrNotCanonical", in, err)
			}
			return
		}
		if !json.Valid(in) || !utf8.Valid(out) {
			t.Fatalf("Canonicalize(%q) accepted: %q", in, out)
		}
		again, err := Canonicalize(out)
		if err != nil || !bytes.Equal(again, out) {
			t.Fatalf("not a fixpoint: %q -> %q -> %q, %v", in, out, again, err)
		}
		var a, b any
		if json.Unmarshal(in, &a) != nil || json.Unmarshal(out, &b) != nil || !reflect.DeepEqual(a, b) {
			t.Fatalf("meaning changed: %q -> %q", in, out)
		}
	})
}

// FuzzDecodeEnvelope: DecodeEnvelope never panics, and what it accepts
// re-encodes to exactly the stored bytes.
func FuzzDecodeEnvelope(f *testing.F) {
	addGoldens(f, "record_")
	f.Add([]byte(`{"epoch":1,"seq":1,"v":0}`))
	f.Add([]byte(`{"actor":{},"head":{},"seq":1}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		r, err := DecodeEnvelope(in)
		if err != nil {
			if !encodingErr(err) {
				t.Fatalf("DecodeEnvelope(%q): unexpected error %v", in, err)
			}
			return
		}
		again, err := CanonicalEnvelope(r)
		if err != nil || !bytes.Equal(again, in) {
			t.Fatalf("accepted %q, re-encodes to %q, %v", in, again, err)
		}
	})
}

// FuzzDecodeHeader: DecodeHeader never panics, and what it accepts
// re-encodes to exactly the stored bytes.
func FuzzDecodeHeader(f *testing.F) {
	addGoldens(f, "header_")
	f.Add([]byte(`{"format":8,"lineage":{}}`))
	f.Add([]byte(`{"flags":{"a":""},"format":7}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		h, err := DecodeHeader(in)
		if err != nil {
			if !encodingErr(err) {
				t.Fatalf("DecodeHeader(%q): unexpected error %v", in, err)
			}
			return
		}
		again, err := CanonicalHeader(h)
		if err != nil || !bytes.Equal(again, in) {
			t.Fatalf("accepted %q, re-encodes to %q, %v", in, again, err)
		}
	})
}

// FuzzDecodeStoredHeader: DecodeStoredHeader never panics, refuses
// another format with *FormatError, and what it accepts is format 8 and
// re-encodes to exactly the stored bytes.
func FuzzDecodeStoredHeader(f *testing.F) {
	addGoldens(f, "header_")
	f.Add([]byte(`{"a_new":"x","format":9,"id":"s1"}`))
	f.Add([]byte(`{"format":7,"id":"s1","created":"2025-06-01T10:00:00Z"}`))
	f.Add([]byte(`{"format":8,"format":9}`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, in []byte) {
		h, err := DecodeStoredHeader(in)
		if err != nil {
			var fe *FormatError
			if errors.As(err, &fe) && fe.Got == Format {
				t.Fatalf("DecodeStoredHeader(%q): format 8 refused as another format", in)
			}
			if fe == nil && !encodingErr(err) {
				t.Fatalf("DecodeStoredHeader(%q): unexpected error %v", in, err)
			}
			return
		}
		again, err := CanonicalHeader(h)
		if h.Format != Format || err != nil || !bytes.Equal(again, in) {
			t.Fatalf("accepted %q (format %d), re-encodes to %q, %v", in, h.Format, again, err)
		}
	})
}

// FuzzTimeUnmarshal: a head timestamp decodes only in the canonical form,
// so what decodes marshals back to the same bytes.
func FuzzTimeUnmarshal(f *testing.F) {
	for _, s := range []string{
		`"2026-11-11T09:00:00.000Z"`, `"0000-01-01T00:00:00.000Z"`, `"9999-12-31T23:59:59.999Z"`,
		`"2026-11-11T09:00:00Z"`, `"2026-11-11T10:00:00.000+01:00"`, `2026`, `"`, `null`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		var tm Time
		if err := tm.UnmarshalJSON(in); err != nil {
			if !errors.Is(err, ErrNotCanonical) {
				t.Fatalf("UnmarshalJSON(%q): %v, not ErrNotCanonical", in, err)
			}
			return
		}
		out, err := tm.MarshalJSON()
		if err != nil || !bytes.Equal(out, in) {
			t.Fatalf("accepted %q, marshals to %q, %v", in, out, err)
		}
	})
}

// refEnvelope is the envelope as encoding/json writes it, the reference
// for CanonicalEnvelope's direct writer.
type refEnvelope struct {
	Seq     uint64                     `json:"seq,omitempty"`
	Epoch   uint64                     `json:"epoch,omitempty"`
	ID      string                     `json:"id,omitempty"`
	At      string                     `json:"at,omitempty"`
	Actor   *Actor                     `json:"actor,omitempty"`
	Kind    string                     `json:"kind,omitempty"`
	V       uint16                     `json:"v,omitempty"`
	Flags   uint32                     `json:"flags,omitempty"`
	Step    string                     `json:"step,omitempty"`
	Phase   string                     `json:"phase,omitempty"`
	Rev     uint32                     `json:"rev,omitempty"`
	Attempt uint32                     `json:"attempt,omitempty"`
	Prev    string                     `json:"prev,omitempty"`
	Commit  string                     `json:"commit,omitempty"`
	Head    json.RawMessage            `json:"head,omitempty"`
	Ext     map[string]json.RawMessage `json:"ext,omitempty"`
}

// FuzzCanonicalEnvelopeWriter: CanonicalEnvelope writes exactly what
// encoding/json plus Canonicalize write for the same envelope, and refuses
// exactly what they refuse.
func FuzzCanonicalEnvelopeWriter(f *testing.F) {
	f.Add(uint64(1), uint32(2), "r1", "worker", "", "tool", "s/1", "intent", "ext", []byte(`{"b":1,"a":"<&>"}`), []byte(`[1]`))
	f.Add(uint64(0), uint32(0), "", "", "w1", "", "", "", "", []byte(`{}`), []byte(`null`))
	f.Add(uint64(1<<63), uint32(1<<31), "\xff", " ", "\x00", "k", "\t", "p", "\xff", []byte(`{"z":[{"y":1,"x":2}]}`), []byte(`"\ud800"`))
	f.Fuzz(func(t *testing.T, n uint64, m uint32, id, akind, aid, kind, step, phase, extKey string, head, ext []byte) {
		r := Record{Seq: n, Epoch: n / 3, ID: id, At: time.UnixMilli(int64(m) * 1000), Kind: kind, V: uint16(m),
			Flags: m / 7, Step: step, Phase: phase, Rev: m / 5, Attempt: m / 11, Head: head}
		if akind != "" || aid != "" || m%2 == 0 {
			r.Actor = &Actor{Kind: akind, ID: aid}
		}
		if extKey != "" {
			r.Ext = map[string]json.RawMessage{extKey: ext, "a": json.RawMessage(`1`)}
		}
		got, gerr := CanonicalEnvelope(r)

		e := refEnvelope{Seq: r.Seq, Epoch: r.Epoch, ID: r.ID, At: r.At.UTC().Format(timeLayout), Kind: r.Kind, V: r.V,
			Flags: r.Flags, Step: r.Step, Phase: r.Phase, Rev: r.Rev, Attempt: r.Attempt}
		if r.Actor != nil && *r.Actor != (Actor{}) {
			e.Actor = r.Actor
		}
		var werr error
		if t := bytes.TrimSpace(r.Head); len(t) > 0 {
			h, err := Canonicalize(t)
			switch {
			case err != nil:
				werr = err
			case h[0] != '{':
				werr = ErrNotCanonical
			case len(h) > 2:
				e.Head = h
			}
		}
		if werr == nil && len(r.Ext) > 0 {
			e.Ext = map[string]json.RawMessage{}
			for k, v := range r.Ext {
				c, err := Canonicalize(v)
				if err != nil {
					werr = err
					break
				}
				e.Ext[k] = c
			}
		}
		var want []byte
		if werr == nil {
			want, werr = marshalCanonical(e)
		}
		if (gerr == nil) != (werr == nil) || !bytes.Equal(got, want) {
			t.Fatalf("CanonicalEnvelope(%+v) = %q, %v; reference %q, %v", r, got, gerr, want, werr)
		}
		if gerr != nil && !errors.Is(gerr, ErrNotCanonical) {
			t.Fatalf("CanonicalEnvelope(%+v): %v, not ErrNotCanonical", r, gerr)
		}
	})
}
