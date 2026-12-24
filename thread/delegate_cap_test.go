package thread_test

import (
	"context"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

func TestOversizedMessageWritesNothing(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	hold := core.New(wefttest.Script(wefttest.Say("x")), core.Name("a"))
	s := mustCreateManual(t, ctx, st, hold)
	kid := mustDefineAs(t, "kid", core.New(wefttest.Script()))
	mustWorker(t, st, kid)
	file := func(n int) core.Message {
		return core.UserParts(core.TextPart{Text: "x"}, core.FilePart{MediaType: "image/png", Data: make([]byte, n)})
	}
	turn, err := s.Send(ctx, file(1_570_000))
	if err != nil {
		t.Error("1.57 MB refused", err)
	}
	big := file(1_600_000)
	_, err = s.Send(ctx, big)
	t.Log(err)
	if !errors.Is(err, thread.ErrCap) {
		t.Error("send")
	}
	if err := turn.Steer(ctx, big); !errors.Is(err, thread.ErrCap) {
		t.Error("steer", err)
	}
	s2 := mustCreateManual(t, ctx, st, hold)
	if err := s2.AddMessage(ctx, "k", big); !errors.Is(err, thread.ErrCap) {
		t.Error("add", err)
	}
	if _, err := s.Delegate(ctx, kid, longText(2<<20), thread.IdempotencyKey("d")); !errors.Is(err, thread.ErrCap) {
		t.Error("delegate", err)
	}
	if n := len(childrenOf(t, ctx, s)); n != 0 {
		t.Errorf("a refused Delegate left %d children ('writes nothing')", n)
	}
}

func longText(n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = 'a'
	}
	return string(b)
}
