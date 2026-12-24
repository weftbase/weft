package conformance

import (
	"strings"
	"testing"
)

// The delivery rows' checker refuses each invalid shape it exists to
// catch, so a green row means the request held.
func TestCheckDeliveryRefuses(t *testing.T) {
	text := func(s string) WirePart { return WirePart{Kind: WireText, Text: s} }
	call := func(id string) WirePart { return WirePart{Kind: WireCall, ID: id} }
	res := func(id string) WirePart { return WirePart{Kind: WireResult, ID: id, Text: "ok"} }
	user := func(ps ...WirePart) WireMessage { return WireMessage{Role: "user", Parts: ps} }
	asst := func(ps ...WirePart) WireMessage { return WireMessage{Role: "assistant", Parts: ps} }
	tool := func(ps ...WirePart) WireMessage { return WireMessage{Role: "tool", Parts: ps} }
	notice := text(deliveryNotice)
	good := []WireMessage{user(text("go")), asst(call("a"), call("b")), tool(res("a")), tool(res("b")), user(notice)}
	if err := checkDelivery(WireRequest{Messages: good}, []string{"a", "b"}); err != nil {
		t.Fatalf("a valid request: %v", err)
	}
	merged := []WireMessage{user(text("go")), asst(call("a")), user(res("a"), notice)}
	if err := checkDelivery(WireRequest{Messages: merged}, []string{"a"}); err != nil {
		t.Fatalf("results then the notice in one user message: %v", err)
	}
	for name, c := range map[string]struct {
		req  WireRequest
		want string
	}{
		"notice in the system text": {WireRequest{System: deliveryNotice, Messages: []WireMessage{user(text("go"))}}, "system"},
		"notice from the assistant": {WireRequest{Messages: []WireMessage{user(text("go")), asst(notice)}}, "assistant"},
		"notice dropped":            {WireRequest{Messages: []WireMessage{user(text("go"))}}, "missing"},
		"notice between call and result": {WireRequest{Messages: []WireMessage{
			user(text("go")), asst(call("a")), user(notice), tool(res("a")),
		}}, "between"},
		"notice before the results in one message": {WireRequest{Messages: []WireMessage{
			user(text("go")), asst(call("a")), user(notice, res("a")),
		}}, "between"},
		"a call left unanswered": {WireRequest{Messages: []WireMessage{
			user(text("go")), asst(call("a"), call("b")), tool(res("a")), asst(text("x")), user(notice),
		}}, "not answered"},
		"a stray result":   {WireRequest{Messages: []WireMessage{user(text("go")), tool(res("z")), user(notice)}}, "answers no call"},
		"an empty message": {WireRequest{Messages: []WireMessage{user(text("go")), {Role: "assistant"}, user(notice)}}, "empty"},
		"an empty text":    {WireRequest{Messages: []WireMessage{user(text("")), user(notice)}}, "empty"},
	} {
		err := checkDelivery(c.req, []string{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error naming %q", name, err, c.want)
		}
	}
}
