package thread

import (
	"context"
	"encoding/json"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
)

// QueuedTurn is a turn the session has accepted and not yet started, as
// Queue reports it.
type QueuedTurn struct {
	// Turn is the turn's id: Session.Turn(Turn) is its handle.
	Turn string `json:"turn"`
	// Message is the turn's input message.
	Message core.Message `json:"message"`
}

// Queue reads what the session has accepted and not yet started, in the
// order it starts: the queued turns, then the messages still in the
// inbox. A failed read returns its error (ErrNotFound for a session
// deleted, ErrErased, ErrClosed, ctx's error, ErrDamaged), prefixed
// "thread: queue of", and nothing else. To drop them all, cancel each:
// Session.Turn(q.Turn).Cancel(ctx); each ends TurnDropped.
func (s *Session) Queue(ctx context.Context) ([]QueuedTurn, error) {
	_, q, err := s.queued(ctx, "queue", func(*engine.View) {})
	if err != nil {
		return nil, err
	}
	out := make([]QueuedTurn, 0, len(q))
	for _, r := range q {
		var m core.Message
		if err := json.Unmarshal(r.Input, &m); err != nil {
			return nil, s.readError(ctx, "queue", errorf("turn %s: %w: %w", r.TurnID, ErrDamaged, err))
		}
		out = append(out, QueuedTurn{Turn: r.TurnID, Message: m})
	}
	return out, nil
}
