package sqlitestore

import (
	"strings"
	"testing"
)

// TestQueriesUseTheirIndex: no query that runs per call reads more than
// the rows it is about, by SQLite's own plan. The partial indexes are the
// ones a small change of a query silently loses.
func TestQueriesUseTheirIndex(t *testing.T) {
	s := newStore(t)
	for _, q := range []struct{ name, sql, want string }{
		{"session", qSession, "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (ns=? AND id=?)"},
		{"records", qRecords, "SEARCH records USING INDEX sqlite_autoindex_records_1 (ns=? AND id=? AND seq>?)"},
		{"stored", qStored, "SEARCH records USING INDEX sqlite_autoindex_records_2 (ns=? AND id=? AND rid=?)"},
		{"dedupe", qDedupe, "SEARCH inbox USING INDEX sqlite_autoindex_inbox_2 (ns=? AND id=? AND dedupe=?)"},
		{"inbox", qInbox, "SEARCH inbox USING INDEX inbox_open (ns=? AND id=?)"},
		{"open kinds", qOpenKinds, "SEARCH inbox USING INDEX inbox_open (ns=? AND id=?)"},
		{"list", qList, "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (ns=? AND id>?)"},
		{"list by parent", qListParent, "SEARCH sessions USING INDEX sessions_parent (ns=? AND parent=? AND id>?)"},
		{"due", qDue, "SEARCH sessions USING INDEX sessions_wake (wake_at"},
	} {
		args := make([]any, strings.Count(q.sql, "?"))
		for i := range args {
			args[i] = "1"
		}
		rows, err := s.db.Query("EXPLAIN QUERY PLAN "+q.sql, args...)
		if err != nil {
			t.Fatalf("%s: %v", q.name, err)
		}
		var plan strings.Builder
		for rows.Next() {
			var id, parent, notUsed int
			var detail string
			if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(detail + "\n")
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(plan.String(), q.want) {
			t.Errorf("%s: plan\n%swant %s", q.name, plan.String(), q.want)
		}
	}
}
