package engine

import (
	"context"
	"encoding/json"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// What a subagent spent (docs/journal-format.md §4, "What a subagent spent"):
// a child session's answer carries the usage of the run its parent
// started, in its row's head, and the parent's worker copies it onto the
// result or the note the answer becomes. The first number of a step
// (ToolStep.childSpent) counts for the limit of the run that made the
// call, and for Delegated once the child can no longer be read.

// limitUsage is what turn t's usage limit counts: TurnUsage and what the
// subagents its calls started reported, never what they spent and did not
// report yet. The session's own summaries are not in it.
func limitUsage(s *State, t *Turn) core.Usage {
	u := TurnUsage(s, t)
	for _, m := range t.Models {
		for _, id := range m.Tools {
			if ts := s.Steps[id]; ts != nil {
				u = u.Add(ts.childSpent)
			}
		}
	}
	return u
}

// parentTurnSpent is what the turn its parent started in the child session
// with header h and fold s spent so far, its summaries included; nil for
// nothing, or no such turn.
func parentTurnSpent(h journal.Header, s *State) *journal.Usage {
	t := turnFromParent(h, s)
	if t == nil {
		return nil
	}
	return headUsage(limitUsage(s, t).Add(summariesUsage(s, t.StartSeq, t.EndSeq)))
}

// summariesUsage sums what the summaries of st recorded after seq after,
// and before seq before unless it is 0, spent.
func summariesUsage(st *State, after, before uint64) core.Usage {
	var u core.Usage
	for _, c := range st.compacts {
		if c.seq > after && (before == 0 || c.seq < before) {
			u = u.Add(c.c.Usage)
		}
	}
	return u
}

// childReport is the child_usage of row, a child's answer to its step; nil
// for none, or for one that is no usage (usable).
func childReport(row journal.InboxRow) *journal.Usage {
	var h ResultRowHead
	var u *journal.Usage
	if decodeHead(row.Head, &h) != nil || len(h.ChildUsage) == 0 || json.Unmarshal(h.ChildUsage, &u) != nil {
		return nil
	}
	return usable(u)
}

// maxReport is the most tokens of one kind a report counts with: far above
// what a run can spend, and low enough that no sum of reports overflows.
const maxReport = 1 << 40

// usable is u, or nil when a field is no number a subagent can have spent:
// below 0, which would raise the limit it counts for, or above maxReport,
// which could make the sum overflow and do the same.
func usable(u *journal.Usage) *journal.Usage {
	if u == nil {
		return nil
	}
	for _, n := range []int64{u.InputTokens, u.OutputTokens, u.CacheReadTokens, u.CacheWriteTokens, u.ReasoningTokens} {
		if n < 0 || n > maxReport {
			return nil
		}
	}
	return u
}

// reported sets childSpent to the child_usage u of a record of the step,
// unless it is not usable or an earlier record had one.
func (t *ToolStep) reported(u *journal.Usage) {
	if t.childSpent == (core.Usage{}) {
		t.childSpent = coreUsage(usable(u))
	}
}

// waitingReports is, by step, what the children of refs reported in
// session k's records or, for one not read yet, in its inbox. It reads the
// inbox first: a row consumed since is in the records read next.
func (p Delegator) waitingReports(ctx context.Context, k journal.SessionKey, refs []childRef) (map[string]core.Usage, error) {
	rows, err := p.Store.Inbox(ctx, k, 0)
	if err != nil {
		return nil, err
	}
	out := map[string]core.Usage{}
	err = viewsOf(p.Store).View(ctx, k, func(v *View) error {
		for _, ref := range refs {
			if ts := v.State.Steps[ref.step]; ts != nil {
				out[ref.step] = ts.childSpent
			}
			for _, r := range rows {
				if out[ref.step] == (core.Usage{}) && r.Kind == RowToolResult && r.Target == ref.step && r.From == sessionSender(ref.id).id {
					out[ref.step] = coreUsage(childReport(r))
				}
			}
		}
		return nil
	})
	return out, err
}
