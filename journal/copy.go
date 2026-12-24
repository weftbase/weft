package journal

// Copy builds the export of a new session whose header is h and whose
// records are rs, in order: the form records copied from another session
// take before Store.Import creates the copy (a fork, J12). Each record is
// a new record of the new session's journal: it keeps every field it
// holds, its id, epoch, at and append boundary (End) included, except Seq and Prev, which Copy
// sets as Append would: seq dense from 1, prev the ChainHash of the
// previous record's envelope, the first record's that of h's canonical
// bytes. So the copy has a chain of its own, anchored on its own header,
// and no envelope is the origin's. A fork copies every record up to its
// fork point, so each copy keeps its origin seq. h gets a Gen minted when it has none.
// minReader is the new session's min_reader (J8). Copy checks only what
// it needs to encode; Import checks the result (CheckImport).
func Copy(h Header, minReader Proto, rs []Record) (Exported, error) {
	if h.Gen == "" {
		gen, err := NewNonce()
		if err != nil {
			return Exported{}, err
		}
		h.Gen = gen
	}
	hb, err := CanonicalHeader(h)
	if err != nil {
		return Exported{}, err
	}
	x := Exported{Header: hb, MinReader: minReader, Records: make([]ExportedRecord, len(rs))}
	prev := ChainHash(hb)
	for i, r := range rs {
		r.Seq, r.Prev = uint64(i)+1, prev
		env, err := CanonicalEnvelope(r)
		if err != nil {
			return Exported{}, Errorf(err, "copy record %q", r.ID)
		}
		x.Records[i] = ExportedRecord{Envelope: env, Payload: r.Payload}
		prev = ChainHash(env)
	}
	return x, nil
}
