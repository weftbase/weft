package thread_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// testdata/grant-store-era.jsonl is the export of a session written by
// a build that still had the grant store (thread.WithGrantStore): a
// session grant with a random record id, then a call that parked, then
// an edit of it the worker left unapplied because the store failed,
// with the worker's own evidence record (outcome "error", via
// "grant_store") beside it. No build writes those records now; every
// build must still read them as they were meant.
func TestGrantStoreEraRecordsStillRead(t *testing.T) {
	ctx := context.Background()
	x, err := os.ReadFile(filepath.Join("testdata", "grant-store-era.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	eachJournal(t, func(t *testing.T, open openJournal) {
		st := over(t, open(t, time.Now))
		k, err := st.Import(ctx, bytes.NewReader(x))
		if err != nil {
			t.Fatal(err)
		}
		// The unapplied edit reads neutral: the tool is not blamed.
		got := refusedOf(t, st, k)
		if !errors.Is(got, thread.ErrNotApplied) || errors.Is(got, core.ErrInvalidDecision) || strings.Contains(got.Error(), "tool") || !strings.Contains(got.Error(), "the worker did not apply it") {
			t.Fatalf("Refused = %v, want a neutral reason that does not blame the tool", got)
		}
		// The store's failure is in the audit as it was written.
		var storeRows, grants int
		for e, err := range st.Session(k).ApprovalAudit(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			if e.Kind == thread.AuditDecision && e.Via == "grant_store" && e.Outcome == "error" && !e.Applied {
				storeRows++
			}
			if e.Kind == thread.AuditGrant {
				grants++
			}
		}
		if storeRows != 1 || grants != 1 {
			t.Fatalf("audit: %d grant_store/error rows, %d grants; want 1 and 1", storeRows, grants)
		}
		// The old grant, under its random id, lists and revokes.
		s := mustOpenManual(t, ctx, st, k.ID, oneCallAgent("grant-store-era", typedOrderTool(&argLog{})))
		gs := mustGrants(t, s)
		var id string
		for gid, g := range gs {
			if g.Grant.Tool == "refund" && !g.Revoked {
				id = gid
			}
		}
		if len(gs) != 1 || !strings.HasPrefix(id, "r") {
			t.Fatalf("Grants = %+v, want the one random-id grant", gs)
		}
		if err := s.Revoke(ctx, id); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		if g := mustGrants(t, s)[id]; !g.Revoked {
			t.Fatalf("grant %q = %+v, want revoked", id, g)
		}
	})
}

// testdata/grant-store-era-allowed.jsonl is the export of a session in
// which the grant store approved a call: an applied decision via
// "grant_store" named by the shared grant's id. It still reads as that
// close, and the call's result stands.
func TestGrantStoreEraApprovalStillReads(t *testing.T) {
	ctx := context.Background()
	x, err := os.ReadFile(filepath.Join("testdata", "grant-store-era-allowed.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	eachJournal(t, func(t *testing.T, open openJournal) {
		st := over(t, open(t, time.Now))
		k, err := st.Import(ctx, bytes.NewReader(x))
		if err != nil {
			t.Fatal(err)
		}
		var closed []thread.AuditEntry
		for e, err := range st.Session(k).ApprovalAudit(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			if e.Kind == thread.AuditClosed || e.Kind == thread.AuditDecision {
				closed = append(closed, e)
			}
		}
		if len(closed) != 2 {
			t.Fatalf("audit %+v, want the decision and the close", closed)
		}
		for _, e := range closed {
			if e.Via != "grant_store" || e.Outcome != core.OutcomeApprove || !e.Applied || e.Actor != "policy-refunds" {
				t.Fatalf("entry %+v, want an applied approve via grant_store by policy-refunds", e)
			}
		}
		info, err := st.ToolApproval(closed[0].ApprovalID).Info(ctx)
		if err != nil || info.State != thread.ToolApprovalApproved || info.DecidedBy != "policy-refunds" {
			t.Fatalf("Info = %+v, %v; want approved by policy-refunds", info, err)
		}
	})
}
