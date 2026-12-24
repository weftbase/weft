package engine

import (
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
)

// The metadata pair limits NewInfo holds stored metadata to are core's
// limits on run metadata: a pair at the limits rides a call, one over
// them is dropped there and refused by NewInfo, so every stored pair
// rides the session's calls.
func TestInfoLimitsAreCores(t *testing.T) {
	key, val := strings.Repeat("k", MaxMetaKeyBytes), strings.Repeat("v", MaxMetaValueBytes)
	md := core.MetadataFromContext(core.WithMetadata(t.Context(), map[string]string{
		key: "a", "b": val, key + "x": "c", "d": val + "x",
	}))
	if md[key] != "a" || md["b"] != val || len(md) != 2 {
		t.Fatalf("core kept %d pairs, want the two at the limits", len(md))
	}
	if _, err := NewInfo("", map[string]string{key: "a", "b": val}, ""); err != nil {
		t.Fatalf("NewInfo at the limits: %v", err)
	}
	for _, m := range []map[string]string{{key + "x": "c"}, {"d": val + "x"}, {"": "e"}} {
		if _, err := NewInfo("", m, ""); err == nil {
			t.Errorf("NewInfo took a pair core drops")
		}
	}
}
