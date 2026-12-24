package sentinel_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/weftbase/weft/internal/sentinel"
)

func TestAliasMatchesBothWays(t *testing.T) {
	inner := errors.New("journal: fenced")
	e := sentinel.Wrap("session is busy", inner)
	pub := e.Alias("thread: busy")
	err := fmt.Errorf("wake: %w", e)
	switch {
	case pub.Error() != "thread: busy":
		t.Errorf("alias message %q", pub.Error())
	case !errors.Is(err, pub), !errors.Is(err, e), !errors.Is(pub, e), !errors.Is(err, inner):
		t.Error("an alias, its sentinel and what the sentinel wraps all match")
	case errors.Is(err, sentinel.New("session is busy").Alias("thread: busy")):
		t.Error("an alias of another sentinel matches")
	}
}

func TestAliasOfTwoSentinelsInAClass(t *testing.T) {
	a, b := sentinel.New("damaged"), sentinel.New("corrupt")
	class := errors.New("not servable")
	pub := sentinel.AliasOf(a, "thread: damaged").Or(b).In(class)
	switch {
	case pub.Error() != "thread: damaged":
		t.Errorf("alias message %q", pub.Error())
	case !errors.Is(fmt.Errorf("x: %w", a), pub), !errors.Is(fmt.Errorf("x: %w", b), pub):
		t.Error("an error wrapping either sentinel matches the alias")
	case !errors.Is(pub, a), !errors.Is(pub, b), !errors.Is(pub, class):
		t.Error("the alias matches both sentinels and its class")
	case errors.Is(fmt.Errorf("x: %w", a), sentinel.AliasOf(b, "other")):
		t.Error("an alias of the other sentinel alone matches")
	}
}
