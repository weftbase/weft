package journal

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"unicode/utf8"
)

// The canonical export form (J16, V-23) is jsonl: a create
// line holding the stored header bytes, the session's min_reader (J8,
// omitted when 0), its open turn (Stat.OpenTurn, omitted when "") and
// its reserve (Stat.Reserve, omitted when 0), then
// one record line per record in seq order holding
// its stored envelope bytes and, beside them, outside the hashed
// envelope, its payload. Each line is canonical JSON ending in a newline:
//
//	{"header":{…},"min_reader":3,"op":"create","open_turn":"t:1","reserve":4}
//	{"envelope":{…},"op":"record","payload":{…}}
//
// Header and envelope bytes are carried exactly as stored, never
// re-encoded. The form carries no lease, wake or inbox. Every store
// round-trips it: ReadExport, then Store.Import, stores the same bytes,
// and Export of the copy writes the same export.

// The ops of an export line.
const (
	exportOpCreate = "create"
	exportOpRecord = "record"
)

// Exported is a session in the canonical export form, decoded.
type Exported struct {
	// Header is the stored header bytes.
	Header []byte
	// MinReader is the session's min_reader when it was exported (J8).
	MinReader Proto
	// Reserve is the session's reserve when it was exported
	// (Stat.Reserve): the records its writer holds beyond the head.
	// Import trusts it and OpenTurn as given: both must come from Export.
	Reserve int64
	// OpenTurn is the session's open turn when it was exported
	// (Stat.OpenTurn): the turn a cancel may close in the room kept for
	// it.
	OpenTurn string
	// Records are the stored records in seq order.
	Records []ExportedRecord
}

// ExportedRecord is one stored record of an export: its envelope bytes as
// stored and its payload, which lies outside the envelope (J5).
type ExportedRecord struct {
	Envelope []byte
	Payload  PayloadRef
}

// exportLine is one export line as encoding/json reads it: the fields of
// both ops.
type exportLine struct {
	Op        string          `json:"op"`
	Header    json.RawMessage `json:"header"`
	MinReader Proto           `json:"min_reader"`
	Reserve   int64           `json:"reserve"`
	OpenTurn  string          `json:"open_turn"`
	Envelope  json.RawMessage `json:"envelope"`
	Payload   PayloadRef      `json:"payload"`
}

// Export writes session k of s in the canonical export form: the records
// up to the head seq its Stat read, with that Stat's min_reader and
// reserve. A record
// appended since may have raised min_reader above the create line's (J8),
// so the export stops at that head. A session that misses a record up to
// it is ErrCorrupt; what was written to w before is no whole export. So is
// one that holds records after the head its store names (a restore put an
// older session row back), and nothing is written to w then.
func Export(ctx context.Context, s Store, k SessionKey, w io.Writer) error {
	hb, err := storedHeader(ctx, s, k)
	if err != nil {
		return err
	}
	st, err := s.Stat(ctx, k)
	if err != nil {
		return err
	}
	if err := headBehind(ctx, s, k, st); err != nil {
		return err
	}
	bw := bufio.NewWriter(w)
	if err := writeExportLine(bw, createLine(hb, st.MinReader, st.OpenTurn, st.Reserve)); err != nil {
		return err
	}
	var line []byte // one buffer for every line
	// One Read is one snapshot: an Erase between two pages gives an export
	// that holds the payloads of the first page only. So a smaller page
	// would split more sessions.
	const page = 1000
	for after := uint64(0); after < st.HeadSeq; {
		rs, err := s.Read(ctx, k, after, int(min(page, st.HeadSeq-after)))
		if err != nil {
			return err
		}
		if len(rs) == 0 {
			return missingRecord(ctx, s, k, st, after+1)
		}
		for _, r := range rs {
			if r.Seq != after+1 {
				return missingRecord(ctx, s, k, st, after+1)
			}
			if line, err = appendRecordLine(line[:0], r.Envelope, r.Payload); err != nil {
				return err
			}
			if err := writeExportLine(bw, line); err != nil {
				return err
			}
			after = r.Seq
		}
	}
	if err := bw.Flush(); err != nil {
		return fmt.Errorf("journal: export: %w", err)
	}
	return nil
}

// headBehind is ErrCorrupt when k holds a record after the head that its
// store names. One appended since the Stat st is no such record: the head
// read after it has reached it.
func headBehind(ctx context.Context, s Store, k SessionKey, st Stat) error {
	rs, err := s.Read(ctx, k, st.HeadSeq, 1)
	if err != nil || len(rs) == 0 {
		return err
	}
	now, err := s.Stat(ctx, k)
	switch {
	case err != nil:
		return err
	case now.Gen != st.Gen:
		return deletedMeanwhile(k)
	case now.HeadSeq < rs[0].Seq:
		return Errorf(ErrCorrupt, "%q/%q: the store's head is seq %d, and a record follows it at seq %d: the session's row is older than its records", k.Namespace, k.ID, now.HeadSeq, rs[0].Seq)
	}
	return nil
}

func deletedMeanwhile(k SessionKey) error {
	return Errorf(ErrNotFound, "%q/%q: deleted while it was exported", k.Namespace, k.ID)
}

// missingRecord is why the record at seq, at or below the head st names,
// is not there: the session was deleted since that Stat, or its store
// lost the record (ErrCorrupt).
func missingRecord(ctx context.Context, s Store, k SessionKey, st Stat, seq uint64) error {
	now, err := s.Stat(ctx, k)
	switch {
	case err != nil:
		return err
	case now.Gen != st.Gen:
		return deletedMeanwhile(k)
	}
	return Errorf(ErrCorrupt, "%q/%q: no record at seq %d, the head is %d", k.Namespace, k.ID, seq, st.HeadSeq)
}

func writeExportLine(w *bufio.Writer, l []byte) error {
	_, err := w.Write(l)
	if err == nil {
		err = w.WriteByte('\n')
	}
	if err != nil {
		return fmt.Errorf("journal: export: %w", err)
	}
	return nil
}

// storedHeader returns k's stored header bytes (ReadHeader). A decoded
// header re-encodes to its stored bytes (DecodeHeader).
func storedHeader(ctx context.Context, s Store, k SessionKey) ([]byte, error) {
	h, err := ReadHeader(ctx, s, k)
	if err != nil {
		return nil, err
	}
	return CanonicalHeader(h)
}

// ReadHeader returns k's stored header, found through List: the page of
// one entry after the greatest string below k.ID that a stored id can
// never equal (k.ID with its last byte lowered and 0xff appended: no
// stored id holds 0xff). The Store interface has no other unfenced
// header read. A missing session is ErrNotFound, one this build cannot
// read Stat's error or a *FormatError.
func ReadHeader(ctx context.Context, s Store, k SessionKey) (Header, error) {
	if k.ID == "" {
		return Header{}, Errorf(ErrNotFound, "%q/%q", k.Namespace, k.ID)
	}
	n := len(k.ID) - 1
	before := k.ID[:n] + string([]byte{k.ID[n] - 1, 0xff})
	es, err := s.List(ctx, ListQuery{Namespace: k.Namespace, After: before, Limit: 1})
	if err != nil {
		return Header{}, err
	}
	if len(es) == 0 || es[0].Key != k {
		return Header{}, Errorf(ErrNotFound, "%q/%q", k.Namespace, k.ID)
	}
	if es[0].Header == nil {
		if _, err := s.Stat(ctx, k); err != nil {
			return Header{}, err
		}
		return Header{}, &FormatError{Got: es[0].Format}
	}
	return *es[0].Header, nil
}

// createLine is the export's first line, without the newline.
func createLine(hb []byte, minReader Proto, openTurn string, reserve int64) []byte {
	out := make([]byte, 0, len(hb)+64)
	out = append(out, `{"header":`...)
	out = append(out, hb...)
	if minReader > 0 {
		out = append(out, `,"min_reader":`...)
		out = strconv.AppendUint(out, uint64(minReader), 10)
	}
	out = append(out, `,"op":"create"`...)
	if openTurn != "" {
		out = append(out, `,"open_turn":`...)
		s, _ := Marshal(openTurn) // a string: never fails
		out = append(out, s...)
	}
	if reserve != 0 {
		out = append(out, `,"reserve":`...)
		out = strconv.AppendInt(out, reserve, 10)
	}
	return append(out, '}')
}

// appendRecordLine appends the export line of one record, without the newline. The
// envelope is spliced in as stored, never re-walked inside the line, so
// the line's own nesting does not count against the envelope's depth
// budget: what any store accepts, a line holds (J16).
func appendRecordLine(out, env []byte, p PayloadRef) ([]byte, error) {
	for _, f := range [...]string{p.State, p.Codec, p.KeyRef, p.Blob} {
		if !utf8.ValidString(f) {
			return nil, Errorf(Errorf(ErrNotCanonical, "string is not valid UTF-8"), "export payload")
		}
	}
	out = slices.Grow(out, len(env)+base64.StdEncoding.EncodedLen(len(p.Inline))+len(p.State)+len(p.Codec)+len(p.KeyRef)+len(p.Blob)+160)
	out = append(out, `{"envelope":`...)
	out = append(out, env...)
	out = append(out, `,"op":"record","payload":`...)
	w := objWriter{out: out} // PayloadRef's members in key order
	w.str("blob", p.Blob)
	w.str("codec", p.Codec)
	if len(p.Inline) > 0 {
		w.key("inline")
		w.out = append(base64.StdEncoding.AppendEncode(append(w.out, '"'), p.Inline), '"')
	}
	w.str("key_ref", p.KeyRef)
	if p.Size != 0 {
		w.key("size")
		w.out = strconv.AppendInt(w.out, p.Size, 10)
	}
	w.str("state", p.State)
	return append(w.close(), '}'), nil
}

// canonicalObject reports whether b is a JSON object in canonical form.
func canonicalObject(b []byte) bool {
	c, err := canonicalView(b, 0)
	return err == nil && c[0] == '{' && bytes.Equal(c, b)
}

// decodeExportLine decodes one export line, without its newline. It
// accepts only the exact bytes createLine or appendRecordLine write for what it
// decoded, with a header or envelope that is a canonical object; anything
// else is ErrCorrupt. It checks structure only: ReadExport and the store
// that imports the export check the bytes it carries.
func decodeExportLine(b []byte) (exportLine, error) {
	return new(exportReader).decode(b)
}

// exportReader keeps the two buffers a read of many lines reuses. No line
// it decodes shares memory with them.
type exportReader struct{ line, again []byte }

// decode is decodeExportLine.
func (x *exportReader) decode(b []byte) (exportLine, error) {
	var l exportLine
	if err := json.Unmarshal(b, &l); err != nil {
		return exportLine{}, Errorf(ErrCorrupt, "export line: %v", err)
	}
	var again []byte
	switch l.Op {
	case exportOpCreate:
		if !canonicalObject(l.Header) {
			return exportLine{}, Errorf(ErrCorrupt, "create line holds no canonical header object")
		}
		again = createLine(l.Header, l.MinReader, l.OpenTurn, l.Reserve)
	case exportOpRecord:
		if !canonicalObject(l.Envelope) {
			return exportLine{}, Errorf(ErrCorrupt, "record line holds no canonical envelope object")
		}
		var err error
		if again, err = appendRecordLine(x.again[:0], l.Envelope, l.Payload); err != nil {
			return exportLine{}, Errorf(ErrCorrupt, "record line: %v", err)
		}
		x.again = again
	default:
		return exportLine{}, Errorf(ErrCorrupt, "export line op %q", l.Op)
	}
	if !bytes.Equal(again, b) {
		return exportLine{}, Errorf(ErrCorrupt, "%s line is not canonical or holds a field its op does not", l.Op)
	}
	return l, nil
}

// maxExportLineBytes is the longest export line, newline included, a
// record any store accepts can make (Record.Validate): its envelope at
// MaxEnvelopeBytes, its inline payload at MaxInlineBytes as base64, the
// payload's four string fields (state, codec, key_ref, blob) each at
// MaxOfferFieldBytes with every byte one that escapes to six (\u00XX),
// and the line's fixed framing with the widest size. A create line is
// shorter: its header is within MaxHeadBytes.
func maxExportLineBytes() int {
	const (
		framing = `{"envelope":,"op":"record","payload":` +
			`{"blob":"","codec":"","inline":"","key_ref":"","size":-9223372036854775808,"state":""}}` + "\n"
		maxEscape = len(`\u0001`)
	)
	return MaxEnvelopeBytes + base64.StdEncoding.EncodedLen(MaxInlineBytes) + 4*maxEscape*MaxOfferFieldBytes + len(framing)
}

// next reads one line of at most limit bytes, newline
// included, holding no more than that: a longer line is ErrCorrupt. At
// the end of r it returns what it read with io.EOF. The line lives until
// the next call.
func (x *exportReader) next(br *bufio.Reader, n, limit int) ([]byte, error) {
	line := x.line[:0]
	defer func() { x.line = line }()
	for {
		frag, err := br.ReadSlice('\n')
		if len(line)+len(frag) > limit {
			return nil, Errorf(ErrCorrupt, "export line %d is over %d bytes, longer than any record makes", n, limit)
		}
		line = append(line, frag...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, err
		}
	}
}

// ReadExport reads a session in the canonical export form: one create
// line, then record lines to the end. It refuses with ErrCorrupt an
// empty export, one cut short (a last line with no newline), a line
// longer than any record makes (maxExportLineBytes), a line that does
// not decode strictly (decodeExportLine), and lines out of that order;
// more than MaxSegmentRecords record lines is a *CapError. It holds no
// more than that: it stops at the first line over either bound. It
// checks the form only; the importing store checks the header, the seqs
// and the chain.
func ReadExport(r io.Reader) (Exported, error) {
	br := bufio.NewReader(r)
	limit := maxExportLineBytes()
	var x Exported
	var lines exportReader
	for n := 1; ; n++ {
		b, err := lines.next(br, n, limit)
		if errors.Is(err, ErrCorrupt) {
			return Exported{}, err
		}
		if errors.Is(err, io.EOF) {
			if len(b) > 0 {
				return Exported{}, Errorf(ErrCorrupt, "export line %d ends without a newline", n)
			}
			if n == 1 {
				return Exported{}, Errorf(ErrCorrupt, "empty export")
			}
			return x, nil
		}
		if err != nil {
			return Exported{}, fmt.Errorf("journal: read export: %w", err)
		}
		l, err := lines.decode(b[:len(b)-1])
		if err != nil {
			return Exported{}, Errorf(err, "export line %d", n)
		}
		switch {
		case n == 1 && l.Op != exportOpCreate:
			return Exported{}, Errorf(ErrCorrupt, "export starts with a %s line, want create", l.Op)
		case n == 1:
			x.Header, x.MinReader, x.OpenTurn, x.Reserve = l.Header, l.MinReader, l.OpenTurn, l.Reserve
		case l.Op != exportOpRecord:
			return Exported{}, Errorf(ErrCorrupt, "export line %d is a %s line, want record", n, l.Op)
		default:
			if err := CapSegmentRecords.Check(int64(len(x.Records)) + 1); err != nil {
				return Exported{}, Errorf(err, "export line %d", n)
			}
			x.Records = append(x.Records, ExportedRecord{Envelope: l.Envelope, Payload: l.Payload})
		}
	}
}
