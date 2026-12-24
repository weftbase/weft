package thread_test

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The must* reads read s now, failing t when the read fails.

func mustEntries(t testing.TB, s *thread.Session) []thread.Entry {
	t.Helper()
	var out []thread.Entry
	for e, err := range s.Entries(context.Background()) {
		if err != nil {
			t.Fatalf("Entries: %v", err)
		}
		out = append(out, e)
	}
	return out
}

func mustMessages(t testing.TB, s *thread.Session) []core.Message {
	t.Helper()
	ms, err := s.Messages(context.Background())
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	return ms
}

func mustPending(t testing.TB, s *thread.Session) []thread.ToolApproval {
	t.Helper()
	rs, err := s.ToolApprovals(context.Background())
	if err != nil {
		t.Fatalf("ToolApprovals: %v", err)
	}
	remember(s, rs)
	return rs
}

func mustInfo(t testing.TB, s *thread.Session) thread.SessionInfo {
	t.Helper()
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatalf("Info: %v", err)
	}
	return info
}

func mustUsage(t testing.TB, s *thread.Session) thread.Usage {
	t.Helper()
	u, err := s.Usage(context.Background())
	if err != nil {
		t.Fatalf("Usage: %v", err)
	}
	return u
}

// mustGrants reads the session's grants, keyed by id for the tests'
// lookups (Grants returns them in record order).
func mustGrants(t testing.TB, s *thread.Session) map[string]thread.GrantState {
	t.Helper()
	gs, err := s.Grants(context.Background())
	if err != nil {
		t.Fatalf("Grants: %v", err)
	}
	m := make(map[string]thread.GrantState, len(gs))
	for _, g := range gs {
		m[g.ID] = g
	}
	return m
}

func mustCustoms(t testing.TB, s *thread.Session) []thread.CustomRecord {
	t.Helper()
	cs, err := s.Customs(context.Background())
	if err != nil {
		t.Fatalf("Customs: %v", err)
	}
	return cs
}

// mustLeaf is s's current branch tip (Status.Leaf).
func mustLeaf(t testing.TB, s *thread.Session) string {
	t.Helper()
	st, err := s.Status(context.Background())
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	return st.Leaf
}

// mustLabels is s's label names by the id of the entry each names, the
// last label of an entry winning: what a reader rebuilds from Entries.
func mustLabels(t testing.TB, s *thread.Session) map[string]string {
	t.Helper()
	var m map[string]string
	for _, e := range mustEntries(t, s) {
		if e.Kind == thread.KindLabel {
			if m == nil {
				m = map[string]string{}
			}
			m[e.Target] = e.Label
		}
	}
	return m
}

// records is s's stored records, heads and payloads as stored: what a
// tool reading the session's export sees.
func records(t testing.TB, s *thread.Session) []journal.StoredRecord {
	t.Helper()
	rs, err := thread.JournalOf(thread.StorageOf(s)).Read(context.Background(), s.Key(), 0, 0)
	if err != nil {
		t.Fatalf("records: %v", err)
	}
	return rs
}

// The *Of reads are the must* reads for helpers that hold no testing.TB
// (and for examples' helpers): a failed read panics, which fails the
// test or example that called them.

func entriesOf(s *thread.Session) []thread.Entry {
	var out []thread.Entry
	for e, err := range s.Entries(context.Background()) {
		if err != nil {
			panic(err)
		}
		out = append(out, e)
	}
	return out
}

func messagesOf(s *thread.Session) []core.Message {
	ms, err := s.Messages(context.Background())
	if err != nil {
		panic(err)
	}
	return ms
}

func pendingNow(s *thread.Session) []thread.ToolApproval {
	rs, err := s.ToolApprovals(context.Background())
	if err != nil {
		panic(err)
	}
	remember(s, rs)
	return rs
}

// storedOf is s's stored records (records).
func storedOf(s *thread.Session) []journal.StoredRecord {
	rs, err := thread.JournalOf(thread.StorageOf(s)).Read(context.Background(), s.Key(), 0, 0)
	if err != nil {
		panic(err)
	}
	return rs
}
