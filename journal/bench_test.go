package journal

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

// benchRecord is a record of a usual shape, as SealBatch leaves it.
func benchRecord(i int) Record {
	h := fmt.Sprintf(`{"model":"model-large","step":"s/%d","stop_reason":"tool_use","usage":{"input_tokens":%d,"output_tokens":420,"total_tokens":9001},"tools":["lookup_order","send_mail"]}`, i, 1000+i)
	head, err := Canonicalize([]byte(h))
	if err != nil {
		panic(err)
	}
	return Record{Seq: uint64(i) + 1, Epoch: 3, ID: fmt.Sprintf("s%d/result/0/1", i), At: time.UnixMilli(1_800_000_000_000).UTC(),
		Actor: &Actor{Kind: "worker", ID: "w1"}, Kind: KindModel, V: 1, Step: fmt.Sprintf("s%d", i), Phase: PhaseResult, Attempt: 1,
		Prev: ChainHash([]byte("p")), Commit: "m1:" + ChainHash([]byte("c"))[3:], Head: head}
}

func benchHeader() Header {
	return Header{Format: Format, ID: "session-0001", Gen: "0123456789abcdef0123456789abcdef", Namespace: "ns", KeyRef: "salt1", IDScheme: IDSchemeI1,
		Flags: map[string]string{"require_signed": "1"},
		Ext:   map[string]json.RawMessage{"agent": json.RawMessage(`"support-bot"`), "created_at": json.RawMessage(`"2026-11-11T09:00:00.000Z"`)}}
}

func BenchmarkCanonicalEnvelope(b *testing.B) {
	r := benchRecord(7)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := CanonicalEnvelope(r); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeEnvelope(b *testing.B) {
	env, err := CanonicalEnvelope(benchRecord(7))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := DecodeEnvelope(env); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeStoredHeader(b *testing.B) {
	hb, err := CanonicalHeader(benchHeader())
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := DecodeStoredHeader(hb); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCanonicalHead(b *testing.B) {
	h := TurnStartHead{TurnID: "t:0001", InputID: "in-1", Stamp: Stamp{LoopProto: 3, AgentRev: "h1:abc", Build: "b1"}}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := CanonicalHead(h); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCommit(b *testing.B) {
	p := make([]byte, 1000)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Commit([]byte("salt"), p); err != nil {
			b.Fatal(err)
		}
	}
}
