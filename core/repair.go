package core

import "slices"

// Repair makes a transcript valid model input: every tool call has a
// result (missing ones become visible error results), results with no
// call are dropped, everything else is untouched. The loop applies it
// to the input of every run; an app that stores transcripts may call
// it before persisting one. It is pure (the input is never mutated) and idempotent:
// Repair(Repair(m)) equals Repair(m). nil input yields nil; an empty
// non-nil input yields an empty non-nil transcript.
func Repair(msgs []Message) []Message { return repair(slices.Clone(msgs), false) }

// interruptedResult is the synthesised content for a call whose result
// never arrived — model-visible contract, pinned by tests (ADR 0001).
const interruptedResult = "no result recorded: the call was interrupted"

// repair is Repair; waiting leaves the calls of the transcript's last
// assistant message unanswered (unresolvedCalls): a resume settles those
// itself (ADR 0007). By place, not by id: a provider may give an older,
// interrupted call the same id.
//
// msgs is the caller's to give away: a transcript that needs nothing comes
// back as the same slice, its tool messages with a Content of their own.
//
// Semantics (ADR 0001, "Transcript invariants"):
//   - A tool message is matched against the assistant message
//     immediately before it, and only the first surviving tool message
//     after that assistant is kept. The canonical shape batches a
//     step's results on one message, so a second consecutive tool
//     message is non-canonical and dropped whole, as is a tool message
//     not preceded by an assistant message with calls.
//   - Within the kept message a part survives when its CallID names an
//     unserved call of that assistant message; the first result per
//     call id wins.
//   - Calls still missing a result are synthesised in call order as
//     visible error results (interruptedResult), appended to the kept
//     tool message or placed on a new one directly after the assistant
//     message — including when the assistant message is last.
//   - Drops carry no marker; synthesis does. Repair is visible in the
//     transcript, never hidden.
func repair(msgs []Message, waiting bool) []Message {
	if msgs == nil {
		return nil
	}
	if !waiting && canonical(msgs) {
		ownToolContent(msgs)
		return msgs
	}
	return rebuild(msgs, waiting)
}

// rebuild is repair's work on a transcript that may need some.
func rebuild(msgs []Message, waiting bool) []Message {
	out := make([]Message, 0, len(msgs)+1)
	var (
		pending []ToolCallPart // calls of the assistant awaiting results
		open    bool           // a tool message may still attach to it
		served  = map[string]bool{}
	)
	last := -1 // the message whose calls stay open
	if waiting {
		last = lastAssistantWithCalls(msgs)
	}
	keep := false // pending is that message's
	finalize := func() {
		defer func() { pending, open, served = nil, false, map[string]bool{} }()
		var missing []Part
		for _, c := range pending {
			if served[c.ID] || keep {
				continue
			}
			missing = append(missing, ToolResultPart{
				CallID:  c.ID,
				Name:    c.Name,
				Content: interruptedResult,
				IsError: true,
			})
		}
		if len(missing) == 0 {
			return
		}
		// The kept tool message, if any, sits directly after the
		// assistant message with nothing between (later tool messages
		// were dropped), so appending at the end places the missing
		// results on it — or creates the tool message it lacks. The
		// append clones first: purity must not depend on whose backing
		// array the kept message's Content happens to use.
		if n := len(out); n > 0 && out[n-1].Role == RoleTool {
			kept := out[n-1]
			kept.Content = append(slices.Clone(kept.Content), missing...)
			out[n-1] = kept
			return
		}
		out = append(out, Message{Role: RoleTool, Content: missing})
	}
	for i, m := range msgs {
		switch m.Role {
		case RoleAssistant:
			finalize()
			keep = i == last
			out = append(out, m)
			for _, p := range m.Content {
				if c, ok := p.(ToolCallPart); ok {
					pending = append(pending, c)
				}
			}
			open = len(pending) > 0
		case RoleTool:
			if len(pending) == 0 || !open {
				continue // orphans: no calls to match against
			}
			// Positional rule: only the first tool message after an
			// assistant message is considered, kept or dropped — the
			// canonical shape batches a step's results on one message.
			open = false
			var content []Part
			for _, p := range m.Content {
				r, ok := p.(ToolResultPart)
				if !ok || served[r.CallID] || !hasCall(pending, r.CallID) {
					continue
				}
				served[r.CallID] = true
				content = append(content, r)
			}
			if len(content) == 0 {
				continue
			}
			out = append(out, Message{Role: RoleTool, Content: content})
		default:
			finalize()
			out = append(out, m)
		}
	}
	finalize()
	return out
}

// maxCanonicalCalls bounds canonical's comparison of a message's call ids
// with each other; a wider step takes repair's own way.
const maxCanonicalCalls = 64

// canonical reports whether repair has nothing to do on msgs: every
// message with calls is followed by one tool message that answers each of
// them once, in call order, and there is no other tool message. That is the
// shape every run writes. false says nothing.
func canonical(msgs []Message) bool {
	for i := 0; i < len(msgs); i++ {
		if msgs[i].Role == RoleTool {
			return false // no calls directly before it
		}
		if msgs[i].Role != RoleAssistant {
			continue
		}
		var ids [maxCanonicalCalls]string
		n := 0
		for _, p := range msgs[i].Content {
			c, ok := p.(ToolCallPart)
			if !ok {
				continue
			}
			if n == len(ids) || slices.Contains(ids[:n], c.ID) {
				return false
			}
			ids[n] = c.ID
			n++
		}
		if n == 0 {
			continue
		}
		i++
		if i == len(msgs) || msgs[i].Role != RoleTool || len(msgs[i].Content) != n {
			return false
		}
		for j, p := range msgs[i].Content {
			if r, ok := p.(ToolResultPart); !ok || r.CallID != ids[j] {
				return false
			}
		}
	}
	return true
}

// ownToolContent gives each tool message of msgs its own copy of its
// Content, all of them in one array.
func ownToolContent(msgs []Message) {
	n := 0
	for _, m := range msgs {
		if m.Role == RoleTool {
			n += len(m.Content)
		}
	}
	parts := make([]Part, n)
	for i, m := range msgs {
		if m.Role == RoleTool {
			k := copy(parts, m.Content)
			msgs[i].Content, parts = parts[:k:k], parts[k:]
		}
	}
}

func hasCall(calls []ToolCallPart, id string) bool {
	for _, c := range calls {
		if c.ID == id {
			return true
		}
	}
	return false
}
