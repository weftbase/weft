package core

import (
	"context"
	"encoding/json"
)

// hostDenyKey carries a host's standing refusals (withHostDeny) into the
// runs its tool calls start.
type hostDenyKey struct{}

// withHostDeny is seam.WithDeny.
func withHostDeny(ctx context.Context, deny func(def *ToolDef, args json.RawMessage) (reason string, denied bool)) context.Context {
	return context.WithValue(ctx, hostDenyKey{}, deny)
}

// hostDenied reports whether the host's standing refusals on ctx refuse a
// call to def with args, and the reason the model reads.
func hostDenied(ctx context.Context, def *ToolDef, args json.RawMessage) (reason string, denied bool) {
	deny, _ := ctx.Value(hostDenyKey{}).(func(*ToolDef, json.RawMessage) (string, bool))
	if deny == nil || def == nil {
		return "", false
	}
	return deny(def, args)
}
