package engine

import (
	"cmp"
	"encoding/json"
	"math"
	"reflect"
	"slices"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/compaction"
	"github.com/weftbase/weft/journal"
)

// TestTranscriptAsBefore: what the model is shown, and the trigger's signal,
// on random sessions at every head and at many leaves, against the code of
// 0.29.0 (below): it made every message from the root and then dropped what
// a compaction hides.
func TestTranscriptAsBefore(t *testing.T) {
	t.Parallel()
	compacted, news, measured := 0, 0, 0
	for seed := range uint64(40) {
		g := newRandomJournal(seed, 150, seed%4 == 0)
		s, _ := FoldSession(g.h, nil)
		check := func(at int) {
			old := oldState{&s}
			got, want := s.modelContext(s.Leaf), old.modelContext(s.Leaf)
			if len(got) != len(want) || len(got) > 0 && !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d: head %d, leaf %q: the model is shown\n%v\nit was\n%v", seed, at, s.Leaf, msgsOf(got), msgsOf(want))
			}
			in, since, ok := s.measured()
			wantIn, wantSince, wantOK := old.measured()
			if in != wantIn || ok != wantOK || !reflect.DeepEqual(since, wantSince) {
				t.Fatalf("seed %d: head %d, leaf %q: measured %d %v %v, it was %d %v %v", seed, at, s.Leaf, in, since, ok, wantIn, wantSince, wantOK)
			}
			if raw, wantRaw := s.items(s.Leaf), old.items(s.Leaf); !reflect.DeepEqual(raw, wantRaw) {
				t.Fatalf("seed %d: head %d, leaf %q: items differ", seed, at, s.Leaf)
			}
			if ok {
				measured++
			}
			if raw, b := s.kept(s.Leaf); b.gov != nil && len(raw) < len(old.items(s.Leaf)) {
				compacted++
			}
			if slices.ContainsFunc(got, func(it item) bool { return it.about != 0 }) {
				news++
			}
		}
		for i, r := range g.recs {
			if err := s.Apply(r); err != nil {
				t.Fatal(err)
			}
			check(i + 1)
		}
		for _, r := range g.recs {
			s.Leaf = r.ID
			check(len(g.recs))
		}
	}
	t.Logf("%d contexts from a compaction's end of the session, %d with news of a late answer, %d measured", compacted, news, measured)
	if compacted < 500 || news < 500 || measured < 500 {
		t.Fatal("the random sessions do not reach all of it")
	}
}

// oldState has the transcript code of 0.29.0, word for word.
type oldState struct{ *State }

type oldRec struct {
	seq  uint64
	id   string
	read bool
}

type oldLine []oldRec

func (l oldLine) at(seq uint64) (id string, ok bool) {
	i, ok := slices.BinarySearchFunc(l, seq, func(r oldRec, seq uint64) int { return cmp.Compare(r.seq, seq) })
	if !ok {
		return "", false
	}
	return l[i].id, true
}

func (l oldLine) has(seq uint64) bool {
	_, ok := l.at(seq)
	return ok
}

func (l oldLine) find(seq uint64) (int, bool) {
	return slices.BinarySearchFunc(l, seq, func(r oldRec, seq uint64) int { return cmp.Compare(r.seq, seq) })
}

func (s oldState) line(id string) oldLine {
	var on oldLine
	for id != "" {
		n := s.node(id)
		on = append(on, oldRec{seq: n.seq, id: id, read: n.read})
		id = n.parent
	}
	slices.Reverse(on)
	return on
}

func (l oldLine) readBetween(from, to uint64) bool {
	i, _ := l.find(from + 1)
	for ; i < len(l) && l[i].seq < to; i++ {
		if l[i].read {
			return true
		}
	}
	return false
}

func (s oldState) lateAnswers(on oldLine) lateShown {
	var out lateShown
	var told map[uint64]uint64
	for id, t := range s.Steps {
		unknown, late, ok := t.replaced()
		if !ok {
			continue
		}
		cur := t.Current()
		at := s.models[cur.Model]
		model := s.Turns[at[0]].Models[at[1]].Seq
		tell := func(seq uint64, text string) {
			out.news = append(out.news, item{shown: shown{seq: seq, msg: core.User(text)}, about: model})
		}
		since := uint64(0) // what is newer than it is told here
		if on.has(model) {
			if on.readBetween(unknown.Seq, late.Seq) {
				if out.stays == nil {
					out.stays = map[string]Result{}
				}
				out.stays[id] = unknown
				tell(late.Seq, newsText(cur, late))
			}
		} else {
			if told == nil {
				told = s.summarized(on, nil)
			}
			by, ok := told[model]
			if !ok {
				continue
			}
			if since = by; late.Seq > since {
				tell(late.Seq, newsText(cur, late))
			}
		}
		// The first answer that does not agree with a person's is always
		// news: nothing can stand in the place of what the person said.
		if len(t.Conflicts) > 0 && t.Conflicts[0].Seq > since {
			tell(t.Conflicts[0].Seq, conflictText(cur, late, t.Conflicts[0]))
		}
	}
	slices.SortFunc(out.news, func(a, b item) int { return cmp.Compare(a.seq, b.seq) })
	return out
}

func (s oldState) summarized(on oldLine, only map[string]bool) map[uint64]uint64 {
	told := map[uint64]uint64{}
	for _, r := range on {
		if s.node(r.id).left == "" || only != nil && !only[r.id] {
			continue
		}
		for todo := []string{s.node(r.id).left}; len(todo) > 0; {
			id := todo[len(todo)-1]
			todo = todo[:len(todo)-1]
			for id != "" {
				n := s.node(id)
				if _, seen := told[n.seq]; seen || on.has(n.seq) {
					break
				}
				told[n.seq] = r.seq
				if n.left != "" {
					todo = append(todo, n.left)
				}
				id = n.parent
			}
		}
	}
	return told
}

func (s oldState) items(leaf string) []item {
	on := s.line(leaf)
	late := s.lateAnswers(on)
	out := make([]item, 0, len(on)/2) // about two records to a message
	extras, news := s.extras, late.news
	// flush adds what stands between the turns' messages and is older
	// than before. A turn's messages rise by seq, a step's results with
	// the step's own, so nothing gets between a call and its result.
	flush := func(before uint64) {
		for {
			switch {
			case len(news) > 0 && news[0].seq < before && (len(extras) == 0 || news[0].seq < extras[0].seq):
				out = append(out, news[0])
				news = news[1:]
			case len(extras) > 0 && extras[0].seq < before:
				if id, ok := on.at(extras[0].seq); ok {
					out = append(out, item{shown: extras[0], id: id})
				}
				extras = extras[1:]
			default:
				return
			}
		}
	}
	add := func(seq uint64, m core.Message) {
		if id, ok := on.at(seq); ok {
			flush(seq)
			out = append(out, item{shown: shown{seq: seq, msg: m}, id: id})
		}
	}
	for _, t := range s.Turns {
		if start := s.node(t.Start).seq; on.has(start) {
			s.turnMessages(&t, start, late.stays, add)
		}
	}
	flush(math.MaxUint64)
	return out
}

func (s oldState) turnMessages(t *Turn, start uint64, stays map[string]Result, add func(seq uint64, m core.Message)) {
	add(start, t.Input)
	steers := t.Steers
	steer := func(after int) {
		for len(steers) > 0 && steers[0].After == after {
			add(steers[0].Seq, steers[0].Input)
			steers = steers[1:]
		}
	}
	steer(0)
	for i, m := range t.Models {
		add(m.Seq, m.Response.Message)
		var results []core.Part
		for _, part := range s.results(m, stays) {
			results = append(results, part)
		}
		if len(results) > 0 {
			add(m.Seq, core.Message{Role: core.RoleTool, Content: results})
		}
		steer(i + 1)
	}
}

func (s oldState) results(m ModelStep, stays map[string]Result) []core.ToolResultPart {
	var out []core.ToolResultPart
	for _, id := range m.Tools {
		res, ok := s.Steps[id].Settled()
		if !ok {
			continue
		}
		if unknown, ok := stays[id]; ok {
			res = unknown
		}
		out = append(out, s.ResultPart(id, res))
	}
	return out
}

func (s oldState) ResultPart(step string, r Result) core.ToolResultPart {
	ts := s.Steps[step]
	cur := ts.Current()
	part := oldResultPart(cur.Call, cur.Name, r)
	if ts.edited && len(ts.Intents) > 0 {
		// The call ran on an edit's arguments, not the model's own: the
		// model is told so.
		part.Content = editedLine + string(cur.Args) + "\n" + part.Content
	}
	if s.capOf == nil || r.Late {
		return part
	}
	limit := s.capOf(cur.Name)
	switch {
	case r.person:
		part.Content = capResult(part.Content, limit)
	case ts.edited && limit > 0:
		part.Content = capResult(part.Content, max(limit, len(editedLine))) // the line itself stays whole
	}
	return part
}

func oldResultPart(call, name string, r Result) core.ToolResultPart {
	p := core.ToolResultPart{CallID: call, Name: name, Content: string(r.Payload)}
	if r.Resolved != "" {
		p.Content, p.IsError = personText(r), r.Status != journal.ToolOK
		return p
	}
	if r.Status == journal.ToolOK {
		var text string
		if json.Unmarshal(r.Payload, &text) == nil {
			p.Content = text
		}
		return p
	}
	p.IsError = true
	var e struct {
		Error  *string `json:"error"` // "" is an error with no text
		Detail string  `json:"detail"`
	}
	if json.Unmarshal(r.Payload, &e) != nil || e.Error == nil {
		return p
	}
	p.Content = *e.Error
	if r.Status == journal.ToolUnknown {
		p.Content = core.CodeOutcomeUnknown + ": " + *e.Error
		if e.Detail != "" {
			p.Content = core.CodeOutcomeUnknown + ": " + e.Detail + "; " + *e.Error
		}
	}
	return p
}

func (s oldState) modelContext(leaf string) []item {
	raw := s.items(leaf)
	b := s.boundary(leaf, raw)
	mute := func(it item) bool { return silent(it.msg) }
	if b.gov == nil && len(b.trims) == 0 {
		return slices.DeleteFunc(raw, mute)
	}
	stubs := map[string][]compaction.Stub{}
	for i := len(b.trims) - 1; i >= 0; i-- { // oldest first: a later stub wins
		for _, st := range b.trims[i].c.Stubs {
			list := stubs[st.Record]
			list = slices.DeleteFunc(list, func(x compaction.Stub) bool { return x.CallID == st.CallID })
			stubs[st.Record] = append(list, compaction.Stub{CallID: st.CallID, Content: st.Content, IsError: st.IsError})
		}
	}
	var strip uint64
	if len(b.trims) > 0 {
		strip = b.trims[0].seq
	} else {
		strip = b.gov.seq
	}
	open := uint64(math.MaxUint64) // the open turn's first seq
	if t := s.open(); t != nil {
		open = s.node(t.Start).seq
	}
	fix := func(it item) item {
		if it.seq < strip {
			if it.seq < open {
				it.msg = compaction.StripSigned(it.msg)
			}
			it.msg = compaction.ApplyStubs(it.msg, stubs[it.id])
		}
		return it
	}
	var out []item
	if b.gov != nil {
		out = append(out, item{shown: shown{seq: b.gov.seq, msg: compaction.SummaryMessage(b.gov.c.Summary)}})
		pinned := make(map[string]bool, len(b.gov.c.Pinned))
		for _, id := range b.gov.c.Pinned {
			pinned[s.owner(id)] = true
		}
		told := s.summarized(s.line(leaf), pinned)
		for i, it := range raw[:b.start] {
			if by, ok := told[it.about]; ok && by < it.seq {
				out = append(out, it) // news of a call a pinned branch summary tells of
				continue
			}
			if !pinned[it.id] {
				continue
			}
			out = append(out, fix(it))
			if raw[i+1].id == it.id {
				continue // the call's results are next
			}
			for _, n := range raw[:b.start] {
				if n.about == it.seq {
					out = append(out, n)
				}
			}
		}
	}
	for _, it := range raw[b.start:] {
		out = append(out, fix(it))
	}
	return slices.DeleteFunc(out, mute)
}

func (s oldState) measured() (input int64, since []core.Message, ok bool) {
	on := s.line(s.Leaf)
	var seq uint64
	for _, t := range s.Turns {
		for _, m := range t.Models {
			if on.has(m.Seq) && m.Seq > seq {
				seq, input = m.Seq, m.Response.Usage.InputTokens
			}
		}
	}
	if seq == 0 {
		return 0, nil, false
	}
	for _, c := range s.compacts {
		if on.has(c.seq) && c.seq > seq {
			return 0, nil, false
		}
	}
	for _, it := range s.modelContext(s.Leaf) {
		if it.seq >= seq {
			since = append(since, it.msg)
		}
	}
	return input, since, true
}
