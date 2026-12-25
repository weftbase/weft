package journal

import (
	"bytes"
	"errors"
	"testing"
)

// FuzzDecodeExportLine: the export line decoder never panics, refuses
// with ErrCorrupt, and accepts only the exact bytes createLine or
// recordLine write for what it decoded. Seeds: a create line for every
// golden header, a record line for every golden record, plus refusals.
func FuzzDecodeExportLine(f *testing.F) {
	for _, hb := range goldenFiles(f, "header_") {
		f.Add(createLine(hb, 0, "", 0))
		f.Add(createLine(hb, 3, "", 0))
		f.Add(createLine(hb, 3, "", 4))
		f.Add(createLine(hb, 3, "t:\u00e9\"x", 4))
	}
	for _, env := range goldenFiles(f, "record_") {
		l, err := appendRecordLine(nil, env, PayloadRef{State: PayloadPresent, Codec: CodecJSON, Size: 3, Inline: []byte{0, 1, 255}, Blob: "b1"})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(l)
	}
	for _, s := range []string{
		``, `{}`, `null`, `{"op":"create"}`, `{"header":{},"op":"create"}`, `{"header":{},"min_reader":0,"op":"create"}`, `{"header":{},"op":"create","reserve":0}`, `{"header":{},"op":"create","open_turn":""}`,
		`{"envelope":{},"op":"record"}`, `{"envelope":{},"op":"record","payload":{}}`, `{"envelope":[],"op":"record","payload":{}}`,
		`{"envelope":{"seq":1},"op":"record","payload":{"inline":"AA"}}`, `{"header":{},"op":"create","op":"create"}`,
		`{"header":{"b":1,"a":2},"op":"create"}`, `{"envelope":{},"op":"append","payload":{}}`, "{\"op\":\"\xff\"}",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, in []byte) {
		l, err := decodeExportLine(in)
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("decodeExportLine(%q): %v, not ErrCorrupt", in, err)
			}
			return
		}
		var again []byte
		switch l.Op {
		case exportOpCreate:
			again = createLine(l.Header, l.MinReader, l.OpenTurn, l.Reserve)
		case exportOpRecord:
			if again, err = appendRecordLine(nil, l.Envelope, l.Payload); err != nil {
				t.Fatalf("decodeExportLine(%q) accepted a payload recordLine refuses: %v", in, err)
			}
		default:
			t.Fatalf("decodeExportLine(%q) accepted op %q", in, l.Op)
		}
		if !bytes.Equal(again, in) {
			t.Fatalf("decodeExportLine(%q) accepted bytes that encode as %q", in, again)
		}
	})
}
