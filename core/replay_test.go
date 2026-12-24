package core_test

import (
	"context"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// TestIdempotentClasses pins the core half of replay safety: the class
// a tool declares (Idempotent, IdempotentByKey), the honest default for
// a tool with neither, and the manifest line the runtime link's
// register payload reads it back through. The class strings are stored
// values (a durable session's tool intent): "safe", "keyed", "never".
func TestIdempotentClasses(t *testing.T) {
	handler := func(_ context.Context, _ struct{}) (string, error) { return "", nil }
	safe := core.Tool("lookup_order", "Look up an order.", handler, core.Idempotent(), core.NoApproval())
	keyed := core.Tool("charge", "Charge a card.", handler, core.IdempotentByKey(), core.NoApproval())
	refund := core.Tool("refund", "Refund an order.", handler, core.NoApproval())
	for _, c := range []struct {
		tool *core.ToolDef
		want string
	}{{safe, "safe"}, {keyed, "keyed"}, {refund, "never"}} {
		if got := seam.ToolFacts(c.tool).ReplayClass; got != c.want {
			t.Errorf("%s: ReplayClass = %q, want %q", c.tool.Name, got, c.want)
		}
	}
	if seam.ClassSafe != "safe" || seam.ClassKeyed != "keyed" || seam.ClassNever != "never" {
		t.Errorf("seam classes = %q, %q, %q; the stored values are safe, keyed, never", seam.ClassSafe, seam.ClassKeyed, seam.ClassNever)
	}

	agt := core.New(wefttest.Script(wefttest.Say("ok")), core.Name("replay-test"), safe, keyed, refund)
	b, err := core.Manifest(agt)
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	if !strings.Contains(doc, `"replay_policy": "safe"`) || !strings.Contains(doc, `"replay_policy": "keyed"`) {
		t.Errorf("manifest omits a class:\n%s", doc)
	}
	// never is the default: a tool with no class renders no
	// replay_policy line, exactly as before.
	if n := strings.Count(doc, `"replay_policy"`); n != 2 {
		t.Errorf("manifest carries %d replay_policy lines, want 2 (never is omitted):\n%s", n, doc)
	}
}

// The last class option wins, like every other tool option, through the
// constructor and through With alike.
func TestIdempotentLastOptionWins(t *testing.T) {
	handler := func(_ context.Context, _ struct{}) (string, error) { return "", nil }
	for _, tc := range []struct {
		name string
		tool *core.ToolDef
		want string
	}{
		{"safe then keyed", core.Tool("t", "", handler, core.Idempotent(), core.IdempotentByKey(), core.NoApproval()), seam.ClassKeyed},
		{"keyed then safe", core.Tool("t", "", handler, core.IdempotentByKey(), core.Idempotent(), core.NoApproval()), seam.ClassSafe},
		{"With keyed over safe", core.Tool("t", "", handler, core.Idempotent(), core.NoApproval()).With(core.IdempotentByKey()), seam.ClassKeyed},
		{"With safe over none", core.Tool("t", "", handler, core.NoApproval()).With(core.Idempotent()), seam.ClassSafe},
		// NotIdempotent states the default and, last, overrides a class
		// that came from shared defaults or an earlier With.
		{"NotIdempotent alone", core.Tool("t", "", handler, core.NotIdempotent(), core.NoApproval()), seam.ClassNever},
		{"defaults safe, tool NotIdempotent", core.Tool("t", "", handler, core.ToolOptions(core.Idempotent()), core.NotIdempotent(), core.NoApproval()), seam.ClassNever},
		{"keyed then NotIdempotent", core.Tool("t", "", handler, core.IdempotentByKey(), core.NotIdempotent(), core.NoApproval()), seam.ClassNever},
		{"NotIdempotent then safe", core.Tool("t", "", handler, core.NotIdempotent(), core.Idempotent(), core.NoApproval()), seam.ClassSafe},
		{"With NotIdempotent over safe", core.Tool("t", "", handler, core.Idempotent(), core.NoApproval()).With(core.NotIdempotent()), seam.ClassNever},
		{"With NotIdempotent over keyed", core.Tool("t", "", handler, core.IdempotentByKey(), core.NoApproval()).With(core.NotIdempotent()), seam.ClassNever},
	} {
		if got := seam.ToolFacts(tc.tool).ReplayClass; got != tc.want {
			t.Errorf("%s: ReplayClass = %q, want %q", tc.name, got, tc.want)
		}
	}
	// The original a With copy came from keeps its class.
	orig := core.Tool("t", "", handler, core.Idempotent(), core.NoApproval())
	_ = orig.With(core.NotIdempotent())
	if got := seam.ToolFacts(orig).ReplayClass; got != seam.ClassSafe {
		t.Errorf("the original after With(NotIdempotent()): %q, want safe", got)
	}
	// NotIdempotent writes no manifest line: the stored default.
	b, err := core.Manifest(core.New(wefttest.Script(), core.Name("n"), core.Tool("t", "", handler, core.Idempotent(), core.NotIdempotent(), core.NoApproval())))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "replay_policy") {
		t.Errorf("NotIdempotent rendered a replay_policy line:\n%s", b)
	}
}
