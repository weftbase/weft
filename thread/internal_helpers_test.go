package thread

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
)

// startTest starts a new session on st from the definition of agent
// under its own name, or fails the test, and returns it with the
// definition, which wakeTest runs it under.
func startTest(t testing.TB, st *Storage, agent *core.Agent, opts ...StartOption) (*Session, *Definition) {
	t.Helper()
	def, err := Define(agent.Name(), agent)
	if err != nil {
		t.Fatalf("Define: %v", err)
	}
	s := st.Session(SessionKey{ID: NewSessionID()})
	if _, err := s.Start(context.Background(), def, opts...); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// The test wakes it by hand (wakeTest), as a Wake-only process does:
	// the process builds its Worker now, so its writes have one.
	if _, err := NewWorker(st, def); err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	return s, def
}

// wakeTest runs one wake of s by a Worker of def, failing the test on
// an error.
func wakeTest(t testing.TB, s *Session, def *Definition) {
	t.Helper()
	w, err := NewWorker(s.st, def)
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	if _, err := w.Wake(context.Background(), s.key); err != nil {
		t.Fatalf("Wake: %v", err)
	}
}
