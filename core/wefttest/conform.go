package wefttest

import (
	"testing"

	"github.com/weftbase/weft/core"
)

// CheckMiddleware fails t when middleware m does not forward the inner
// model's identity unchanged: the convention ModelMiddleware documents
// ("implementations should forward Info"). The failure names the
// middleware and both identities. Use it in a middleware's own test
// suite to turn the documented convention into a checked fact.
func CheckMiddleware(t testing.TB, m core.ModelMiddleware) {
	t.Helper()
	inner := Script()
	if got, want := core.InfoOf(m(inner)), core.InfoOf(inner); got != want {
		t.Errorf("middleware %T dropped Info: got %+v, want %+v", m, got, want)
	}
}
