package otel

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/attribute"
)

// TestUnchangedDeltaIsItsOwn: a delta that passes a batch chain as it is
// goes to the queue without this package's clone, and what happens to the
// record afterwards (another processor may write to it) does not reach the
// destination; nor does the chain write to the record.
func TestUnchangedDeltaIsItsOwn(t *testing.T) {
	mem := newMemExporter()
	drops := newDropCounter("d")
	inner, adm := newAdmittedLogBatch(mem, 16, false, drops)
	p := &destProc{name: "d", inner: inner, content: true, drops: drops, adm: adm}
	const body = `{"type":"text_delta","run_id":"r","text":"hi"}`
	r := sdkRecordWith(t, "weft.delta", body, attribute.String("weft.record", "delta"), attribute.String("k1", "v"),
		attribute.String("k2", "v"), attribute.String("k3", "v"), attribute.String("k4", "v"), attribute.String("k5", "v"), attribute.String("k6", "v"))
	if err := p.OnEmit(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if r.Body().AsString() != body || r.AttributesLen() != 7 {
		t.Errorf("the chain changed the record: %s, %d attributes", r.Body().AsString(), r.AttributesLen())
	}
	r.SetBody(attribute.StringValue("changed"))
	setAttr(r, "k1", attribute.StringValue("changed"))
	r.AddAttributes(attribute.String("k6", "changed"))
	if err := p.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := mem.snapshot()
	if len(got) != 1 || got[0].Body().AsString() != body || attrOf(got[0], "k1") != "v" || attrOf(got[0], "k6") != "v" {
		t.Errorf("exported %v", got)
	}
	_ = p.Shutdown(context.Background())
}
