package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/journal"
	"go.opentelemetry.io/otel/trace"
)

// The session's state log as OTel records (record contract §4, kind
// thread; the compaction marker). The journal is the record; these are
// an index of it (ADR 0021 §5). As a wake commits a batch it decides,
// from the records and the fold they leave, one record per fact — a call
// parked (approval.request), a decision (approval.decision), a grant
// minted, used, lapsed at its MaxUses or revoked (grant.*), a child
// session started and settled (subagent.call, subagent.result; for a call
// whose answer is delivered, a subagent.result when the answer comes,
// saying how: delivery steer, turn, undelivered or none), a
// navigation (branch, uncompact; a rollback's rewind), a label, a pin,
// a busy message's receipt (a send queued, a steer delivered or held
// for a queued turn, a queued send dropped), a busy Interrupt or
// Rollback that felled a turn (interrupt), a compaction (the
// compaction marker), a turn's end (turn.end), and, on a fork's first committed append, the
// fork on its origin — and hands them to the Observer's emitter, so no provider call ever runs on the
// wake's goroutine, where a slow exporter would eat the lease. Every
// record is filed under a turn: weft.run.id is the turn id, with the
// session's identity (RunMetadata) beside it. A fact of a step is filed
// under the step's turn; a navigation, a label, a pin, a compaction and
// a fork under the last turn on the line the record leaves or lands on;
// an interrupt and a rollback's rewind under the felled turn; an end
// under the turn it ends; a delivered steer under the turn it steers; any other fact under the
// session's latest turn. With no turn it is filed under none (no
// weft.run.id, no weft.turn).
// Observation only: a provider that panics changes nothing the wake
// does.

// ObserveScope is the instrumentation scope the session records go out
// under: thread's, so a reader keeps its filters.
const ObserveScope = "github.com/weftbase/weft/thread"

// The record kinds the engine derives (weft.thread.<kind> and the body's
// kind).
const (
	recApprovalRequest  = "approval.request"
	recApprovalDecision = "approval.decision"
	recGrantMint        = "grant.mint"
	recGrantUse         = "grant.use"
	recGrantRevoke      = "grant.revoke"
	recGrantExpire      = "grant.expire"
	recSubagentCall     = "subagent.call"
	recSubagentResult   = "subagent.result"
	recBranch           = "branch"
	recUncompact        = "uncompact"
	recRewind           = "rewind"
	recLabel            = "label"
	recPin              = "pin"
	recReceipt          = "receipt"
	recInterrupt        = "interrupt"
	recFork             = "fork"
	recTurnEnd          = "turn.end"
	recCallResolve      = "call.resolve"
)

// Observer reports a session's state log through an OTel LoggerProvider
// (Worker.Observe). One Observer may serve any number of wakes and
// sessions; it holds only its emitter's queue.
type Observer struct {
	// Logs is the provider the records go through, under ObserveScope;
	// nil: none is emitted.
	Logs log.LoggerProvider
	// Agent is gen_ai.agent.name on every record; "": absent.
	Agent string
	// Content says whether a record's content fields (who decided, a
	// deny reason, a grant's reason, a delegated prompt) ride: nil asks
	// the logger whether any destination wants weft.messages, the core's
	// rule.
	Content *bool
	// Logger takes a Debug line for a record a panicking provider
	// dropped, and a Warn line for records dropped at MaxQueue; nil:
	// none.
	Logger *slog.Logger
	// MaxQueue bounds the records queued for the emitter: while a slow
	// provider holds it, a record past the bound is dropped and counted
	// in the Warn line, so the wakes never wait on it and its memory stays
	// bounded. The journal keeps every fact the records index. 0:
	// DefaultObserveQueue.
	MaxQueue int

	mu      sync.Mutex
	queue   []observed
	busy    bool
	idle    chan struct{} // closed when the running emitter drains
	dropped uint64
}

// DefaultObserveQueue is the Observer's queue bound when MaxQueue is not
// set.
const DefaultObserveQueue = 10000

// ObservedRun names the run a session record is filed under: the
// session's header and its turn, by id and by its 1-based place among
// the session's turns, and the session's title and metadata as the
// record is decided ("" and nil: none; Meta is never edited in place:
// State.info replaces it). A zero Turn files the record under no run.
type ObservedRun struct {
	Header journal.Header
	TurnID string
	Turn   int
	Title  string
	Meta   map[string]string
}

// CompactionMarker is the body of the session's compaction marker
// (record contract §4 "compaction"): counts and the compaction's hash,
// never messages. Held marks a marker filed under no run.
type CompactionMarker struct {
	Scope           string          `json:"scope"`
	Hash            string          `json:"hash"`
	Entry           string          `json:"entry"`
	Reason          string          `json:"reason"`
	Replaced        int             `json:"replaced"`
	Entries         int             `json:"entries"`
	MessagesBefore  int             `json:"messages_before"`
	MessagesAfter   int             `json:"messages_after"`
	TokensBefore    int64           `json:"tokens_before"`
	TokensAfter     int64           `json:"tokens_after"`
	SummarizerModel *core.ModelInfo `json:"summarizer_model,omitempty"`
	SummarizerUsage *core.Usage     `json:"summarizer_usage,omitempty"`
	Held            bool            `json:"held,omitempty"`
}

// observed is one decided record: a thread record (kind set) or a
// compaction marker (marker set).
type observed struct {
	run     ObservedRun
	kind    string
	at      time.Time
	fields  map[string]any
	content map[string]string
	marker  *CompactionMarker
	// done tells the wake's host that the record left the queue, emitted or
	// dropped (seam.Running).
	done func()
}

// The session's own metadata keys, every one present in RunMetadata.
var sessionKeys = []string{
	"weft.session.id", "weft.session.namespace", "weft.turn", "weft.session.title",
	"weft.session.forked_from", "weft.session.parent", "weft.session.parent_call", PublicIDKey,
	"weft.eval.run", "weft.eval.suite", "weft.eval.case", "weft.eval.trial", "weft.eval.replay",
}

// RunMetadata is the session's stored metadata (run.Meta: its info
// records', the public id among them) and its identity: weft.session.id
// and weft.session.namespace from the header, weft.turn when the run has
// a turn, weft.session.title when the session has one (its info
// records'), weft.session.forked_from ("session#seq") for a fork,
// weft.session.parent and weft.session.parent_call (the parent's step
// id) for a child session, and the marks of a test run (weft.eval.run and
// so on, ExtEval). An identity key the session does not have,
// the public id included, is "" — core.WithMetadata's "none", so a call
// made inside another session's tool never reads as that session's. The
// stored keys never collide with the identity ones: a key under
// ReservedMetaPrefix other than PublicIDKey is refused when written and
// skipped when read.
func RunMetadata(run ObservedRun) map[string]string {
	md := make(map[string]string, len(run.Meta)+len(sessionKeys))
	for _, k := range sessionKeys {
		md[k] = ""
	}
	maps.Copy(md, run.Meta)
	h := run.Header
	md["weft.session.id"], md["weft.session.namespace"] = h.ID, h.Namespace
	if run.Turn > 0 {
		md["weft.turn"] = strconv.Itoa(run.Turn)
	}
	md["weft.session.title"] = run.Title
	if f := h.ForkOf; f != nil {
		md["weft.session.forked_from"] = f.Session + "#" + strconv.FormatUint(f.Seq, 10)
	}
	if l := h.Lineage; l != nil {
		md["weft.session.parent"], md["weft.session.parent_call"] = l.ParentSession, l.ParentStep
	}
	if m, marked, err := ReadEvalMarks(h); marked && err == nil {
		for k, v := range m.pairs() {
			md["weft.eval."+k] = v
		}
	}
	return md
}

// Idle returns a channel that is closed once every record queued so far
// has been emitted: closed already when none waits.
func (o *Observer) Idle() <-chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.busy {
		return closedIdle
	}
	return o.idle
}

// closedIdle is the closed channel Idle returns while nothing waits.
var closedIdle = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// enqueue queues recs, of a wake under ctx, in order, up to the queue
// bound (MaxQueue: the rest is dropped, counted and logged), and starts the
// emitter when none runs. Each counts as work of ctx's host (seam.Running)
// until it left the queue. Of a session erased or deleted under the wake
// none is queued: ctx ends with that cause before Drop is called.
func (o *Observer) enqueue(ctx context.Context, recs []observed) {
	if o.Logs == nil || len(recs) == 0 {
		return
	}
	limit := o.MaxQueue
	if limit <= 0 {
		limit = DefaultObserveQueue
	}
	o.mu.Lock()
	if cause := context.Cause(ctx); errors.Is(cause, journal.ErrErased) || errors.Is(cause, journal.ErrNotFound) {
		o.mu.Unlock()
		return
	}
	if room := limit - len(o.queue); len(recs) > room {
		drop := len(recs) - max(room, 0)
		o.dropped += uint64(drop)
		recs = recs[:len(recs)-drop]
		if o.Logger != nil {
			o.Logger.Warn("thread: session records dropped at the observer's queue bound", "dropped", drop, "max_queue", limit, "total_dropped", o.dropped)
		}
	}
	if len(recs) == 0 {
		o.mu.Unlock()
		return
	}
	for i := range recs {
		recs[i].done = seam.Running(ctx)
	}
	o.queue = append(o.queue, recs...)
	start := !o.busy
	if start {
		o.busy, o.idle = true, make(chan struct{})
	}
	o.mu.Unlock()
	if start {
		go o.drain()
	}
}

// drain is the emitter: it writes the queue in order until it is empty. A
// provider that ends its goroutine (runtime.Goexit) costs the record it was
// given: another emitter goes on with the rest.
func (o *Observer) drain() {
	drained := false
	defer func() {
		if !drained {
			go o.drain()
		}
	}()
	var l log.Logger
	for {
		o.mu.Lock()
		if len(o.queue) == 0 {
			o.queue, o.busy = nil, false
			close(o.idle)
			o.mu.Unlock()
			drained = true
			return
		}
		r := o.queue[0]
		o.queue[0] = observed{}
		o.queue = o.queue[1:]
		o.mu.Unlock()
		func() {
			defer r.done()
			o.emit(&l, r)
		}()
	}
}

// Drop takes session k's records out of the queue: they are never emitted.
// One the provider is being given is not waited for. A nil Observer holds
// none.
func (o *Observer) Drop(k journal.SessionKey) {
	if o == nil {
		return
	}
	var gone []observed
	o.mu.Lock()
	o.queue = slices.DeleteFunc(o.queue, func(r observed) bool {
		if r.run.Header.ID != k.ID || r.run.Header.Namespace != k.Namespace {
			return false
		}
		gone = append(gone, r)
		return true
	})
	o.mu.Unlock()
	for _, r := range gone {
		r.done()
	}
}

// emit writes one record through *lp, the provider's logger, asked for
// when nil. A panic of the provider or of its logger drops the record.
func (o *Observer) emit(lp *log.Logger, r observed) {
	defer func() {
		if p := recover(); p != nil && o.Logger != nil {
			o.Logger.Debug("thread: session record dropped", "session", r.run.Header.ID, "kind", r.kind, "panic", fmt.Sprint(p))
		}
	}()
	if *lp == nil {
		*lp = o.Logs.Logger(ObserveScope)
	}
	l, ctx := *lp, context.Background()
	event, record, content := "weft.thread."+r.kind, "thread", "none"
	var body any
	var own []attribute.KeyValue
	if m := r.marker; m != nil {
		event, record, body = "weft.compaction", "compaction", m
		own = []attribute.KeyValue{attribute.String("weft.compaction.scope", m.Scope), attribute.String("weft.compaction.hash", m.Hash)}
	} else {
		b := map[string]any{"kind": r.kind, "session": r.run.Header.ID, "at": r.at.UTC().Format(time.RFC3339Nano)}
		for k, v := range r.fields {
			if s, ok := v.(string); ok && s == "" {
				continue
			}
			b[k] = v
		}
		if c := nonEmpty(r.content); len(c) > 0 && o.capture(ctx, l) {
			content, b["content"] = "full", c
		}
		body = b
	}
	if !l.Enabled(ctx, log.EnabledParameters{EventName: event}) {
		return
	}
	data, err := json.Marshal(body)
	if err != nil {
		return
	}
	var rec log.Record
	rec.SetTimestamp(time.Now())
	rec.SetEventName(event)
	rec.SetSeverity(log.SeverityInfo)
	rec.SetBody(attribute.StringValue(string(data)))
	attrs := append([]attribute.KeyValue{attribute.String("weft.record", record), attribute.String("weft.content", content)}, own...)
	if r.run.Turn > 0 {
		attrs = append(attrs, attribute.String("weft.run.id", r.run.TurnID))
	}
	if o.Agent != "" {
		attrs = append(attrs, attribute.String("gen_ai.agent.name", o.Agent))
	}
	md := RunMetadata(r.run)
	for _, k := range slices.Sorted(maps.Keys(md)) {
		if md[k] == "" || slices.ContainsFunc(attrs, func(kv attribute.KeyValue) bool { return string(kv.Key) == k }) {
			continue // the record's own attributes win
		}
		attrs = append(attrs, attribute.String(k, md[k]))
	}
	rec.AddAttributes(attrs...)
	l.Emit(ctx, rec)
}

// capture is the content question: Content when set, else whether any
// destination wants message content.
func (o *Observer) capture(ctx context.Context, l log.Logger) bool {
	if o.Content != nil {
		return *o.Content
	}
	return l.Enabled(ctx, log.EnabledParameters{EventName: "weft.messages"})
}

func nonEmpty(m map[string]string) map[string]string {
	var out map[string]string
	for k, v := range m {
		if v == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[k] = v
	}
	return out
}

// observedRun is the run of the session's turn at index i (-1: none).
func (x *wake) observedRun(i int) ObservedRun {
	if i < 0 || i >= len(x.st.Turns) {
		return ObservedRun{Header: x.hdr, Title: x.st.Title, Meta: x.st.Meta}
	}
	return ObservedRun{Header: x.hdr, TurnID: x.st.Turns[i].ID, Turn: i + 1, Title: x.st.Title, Meta: x.st.Meta}
}

// runCtx is ctx carrying the identity of the turn at index i for the
// model or tool call made under it (core.WithMetadata). When ctx is
// another session's call (a wake inside its tool), that session's pairs
// are cleared too ("": none), not only its identity keys: a session's
// calls carry its own metadata, never the enclosing session's.
func (x *wake) runCtx(ctx context.Context, i int) context.Context {
	md := RunMetadata(x.observedRun(i))
	if in := core.MetadataFromContext(ctx); in["weft.session.id"] != "" &&
		(in["weft.session.id"] != x.hdr.ID || in["weft.session.namespace"] != x.hdr.Namespace) {
		for k := range in {
			if _, own := md[k]; !own {
				md[k] = ""
			}
		}
	}
	return core.WithMetadata(x.turnTrace(ctx, x.observedRun(i).TurnID), md)
}

// turnTrace is ctx in the trace of turn id of the wake's session: every
// wake of the turn, on any worker, works out the same trace id from the
// session's key and the turn's id, so nothing is stored for it. (A fork
// keeps the id of an open turn, in a session and so a trace of its own.) The context names a trace and no span: what starts under
// it is a root span of that trace, which the tracer's own sampler judges
// as any root (a made-up parent would decide for it, and never arrive).
// The span ctx carried is the wake's host's, never the turn's: it is left
// behind, for a link (seam.WithHostSpan). "" (no turn): ctx.
func (x *wake) turnTrace(ctx context.Context, turn string) context.Context {
	if turn == "" {
		return ctx
	}
	sum := sha256.Sum256([]byte("weft.turn\x00" + x.hdr.Namespace + "\x00" + x.hdr.ID + "\x00" + turn))
	return trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID(sum[:16])}))
}

// stepCtx is runCtx for what the wake runs for a call of model step
// model: its spans are children of that step's when this wake made it,
// else roots of the turn's trace.
func (x *wake) stepCtx(ctx context.Context, model string) context.Context {
	turn := -1
	if pos, ok := x.st.models[model]; ok {
		turn = pos[0]
	}
	ctx = x.runCtx(ctx, turn)
	if sc, ok := x.spans[model]; ok {
		ctx = trace.ContextWithSpanContext(ctx, sc)
	}
	return ctx
}

// stepTurn is the index of the turn a step belongs to, by its model
// step; -1 when unknown.
func (x *wake) stepTurn(ts *ToolStep) int {
	if ts == nil {
		return -1
	}
	if pos, ok := x.st.models[ts.Current().Model]; ok {
		return pos[0]
	}
	return -1
}

// observe decides the session records of a committed batch, its records
// at seqs and at, and queues them (Worker.Observe; none: nothing).
func (x *wake) observe(recs []journal.Record, seqs []uint64, at time.Time) {
	o := x.w.Observe
	if o == nil || o.Logs == nil {
		return
	}
	latest := len(x.st.Turns) - 1
	var out []observed
	add := func(turn int, kind string, f map[string]any, c map[string]string) {
		out = append(out, observed{run: x.observedRun(turn), kind: kind, at: at, fields: f, content: c})
	}
	if x.fresh {
		x.fresh = false
		out = append(out, x.forkRecord(at))
	}
	// A canceled turn's end in this batch (felled, its index; -1 none),
	// the open waits its cancel denied, and whether a leaf rolled it
	// back: with a turn start after it, a busy Interrupt or Rollback.
	felled, denied, rolled := -1, 0, false
	for i, r := range recs {
		r.Seq, r.At = seqs[i], at
		ts := x.st.Steps[r.Step]
		switch {
		case r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd:
			var h journal.TurnEndHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			turn := x.turnIndex(h.TurnID)
			if turn < 0 {
				continue
			}
			if h.Reason == EndCanceled {
				felled = turn
			}
			f := map[string]any{"entry": r.ID, "state": endState(&x.st, &x.st.Turns[turn]), "reason": h.Reason}
			if len(h.Causes) > 0 {
				f["causes"] = h.Causes
			}
			add(turn, recTurnEnd, f, nil)
		case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart && felled >= 0:
			var h journal.TurnStartHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			f := map[string]any{"policy": BusyInterrupt.String(), "target": "run", "by_run": h.TurnID, "by_turn": x.turnIndex(h.TurnID) + 1}
			if rolled {
				f["policy"] = BusyRollback.String()
			}
			if denied > 0 {
				f["target"], f["denied_calls"] = "boundary", denied
			}
			add(felled, recInterrupt, f, nil)
		case r.Kind == journal.KindTurn && r.Phase == journal.PhaseQueued:
			var h journal.TurnStartHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			add(latest, recReceipt, map[string]any{"entry": r.ID, "receipt_id": r.ID, "state": "accepted", "input": "send",
				"minted_run": h.TurnID}, nil)
		case r.Kind == journal.KindSteer:
			var h journal.SteerHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			f := map[string]any{"entry": r.ID, "receipt_id": r.ID, "state": "delivered", "input": "steer"}
			turn := x.turnIndex(h.TurnID)
			if turn < 0 { // held for a queued turn
				f["state"], f["minted_run"], turn = "queued", h.TurnID, latest
			}
			add(turn, recReceipt, f, map[string]string{"text": inputText(r.Payload.Inline)})
		case ts != nil && resolveState(r) != "":
			add(x.stepTurn(ts), recCallResolve, map[string]any{"entry": r.ID, "call_id": ts.Current().Call, "state": resolveState(r)}, nil)
		case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult && ts != nil:
			var h journal.ToolResultHead
			if decodeHead(r.Head, &h) != nil || ts.Wait == nil || len(ts.Intents) > 0 {
				continue
			}
			if h.Status == journal.ToolCanceled {
				denied++ // an open wait the cancel closed
			}
			if decided, step := decisionBefore(recs[:i]); decided && step == r.Step || ts.Approved != 0 {
				continue // the decision beside it, or an earlier one, closed the wait
			}
			f := map[string]any{"entry": r.ID, "wait_id": ts.Wait.Head.WaitID, "call_id": ts.Wait.Call, "outcome": ApprovalCanceled, "via": ViaCancel}
			if h.Status == journal.ToolDenied {
				f["outcome"], f["via"] = OutcomeDeny, viaToolChanged
			}
			add(x.stepTurn(ts), recApprovalDecision, f, nil)
		case r.Kind == journal.KindLeaf:
			var h journal.LeafHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			from := x.st.parentOf(r.ID)
			switch {
			case h.Abandoned:
				t := x.st.Turn()
				if t == nil {
					continue
				}
				receipt := x.st.queuedIDs[t.ID]
				if receipt == "" { // it started from the inbox, never queued
					receipt = t.Start
				}
				add(latest, recReceipt, map[string]any{"entry": r.ID, "receipt_id": receipt, "state": "dropped", "input": "send",
					"minted_run": t.ID}, nil)
			case felled >= 0:
				rolled = true
				add(felled, recRewind, map[string]any{"entry": r.ID, "from_entry": from, "to_entry": h.Target, "reason": "rollback"}, nil)
			default:
				kind, f, c := x.navigation(r, h, from, recs[i+1:])
				add(x.lineTurn(from), kind, f, c)
			}
		case r.Kind == journal.KindLabel:
			var h journal.LabelHead
			var name string
			if decodeHead(r.Head, &h) != nil || json.Unmarshal(r.Payload.Inline, &name) != nil {
				continue
			}
			add(x.lineTurn(x.st.parentOf(r.ID)), recLabel, map[string]any{"entry": r.ID, "target": h.Target, "name": name}, nil)
		case r.Kind == journal.KindPin:
			var h journal.PinHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			add(x.lineTurn(x.st.parentOf(r.ID)), recPin, map[string]any{"entry": r.ID, "target": h.Target}, nil)
		case r.Kind == journal.KindCompaction:
			if m, ok := x.compactionMarker(r); ok {
				out = append(out, observed{run: x.observedRun(x.lineTurn(x.st.parentOf(r.ID))), marker: m})
			}
		case r.Kind == journal.KindWait && ts != nil && ts.Wait != nil:
			w := ts.Wait
			f := map[string]any{"entry": r.ID, "wait_id": w.Head.WaitID, "call_id": w.Call, "tool": w.Name,
				"args_sha256": sha256Hex(w.Args), "expiry": at.Add(time.Duration(w.Head.DeadlineMs) * time.Millisecond).UTC().Format(time.RFC3339Nano)}
			if q := w.Head.Approvals(); q > 1 {
				f["quorum"] = q
			}
			if prev := editOf(recs[:i], r.Step); prev != "" {
				f["revision_of"] = prev
			}
			add(x.stepTurn(ts), recApprovalRequest, f, nil)
		case r.Kind == journal.KindDecision:
			var h journal.DecisionHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			f := map[string]any{"entry": r.ID, "wait_id": h.WaitID, "outcome": h.Outcome, "via": h.Via}
			if ts != nil {
				f["call_id"] = ts.Current().Call
			}
			if h.Sig != nil {
				f["key_id"] = h.Sig.KeyID
			}
			if h.Via == "" { // an inbox decision records no channel
				f["via"] = ViaUser
				if h.Sig != nil {
					f["via"] = "signed"
				}
			}
			if h.Outcome == OutcomeEdit {
				f["edited_args_sha256"] = sha256Hex(r.Payload.Inline)
			}
			if why := x.refused[r.ID]; why != "" {
				f["refused"] = string(why)
			}
			if alwaysAfter(recs[i+1:]) {
				f["always"] = true
			}
			c := map[string]string{"who": decisionWho(h, r.Actor)}
			switch h.Outcome {
			case OutcomeDeny:
				c["reason"], _ = denyReason(r.Payload.Inline)
			case OutcomeResolve, OutcomeResolveError:
				c["content"] = string(r.Payload.Inline)
			}
			add(x.stepTurn(ts), recApprovalDecision, f, c)
		case r.Kind == journal.KindGrant:
			g := x.st.Grants[r.ID]
			if g == nil {
				continue
			}
			f := map[string]any{"entry": r.ID, "grant_id": r.ID, "tool": g.Head.Tool, "scope": "session", "args": len(g.Grant.Args), "via": g.Head.Via}
			if g.Head.Deny {
				f["deny"] = true
			}
			if g.Head.MaxUses > 0 {
				f["max_uses"] = g.Head.MaxUses
			}
			if g.Head.ExpiryMs > 0 {
				f["expiry"] = at.Add(time.Duration(g.Head.ExpiryMs) * time.Millisecond).UTC().Format(time.RFC3339Nano)
			}
			turn := latest
			if d, step := decisionBefore(recs[:i]); d && g.Head.InputID == "" {
				f["via"] = "always"
				if dts := x.st.Steps[step]; dts != nil {
					f["call_id"], turn = dts.Current().Call, x.stepTurn(dts)
				}
			}
			add(turn, recGrantMint, f, map[string]string{"reason": g.Grant.Reason, "who": actorID(r.Actor)})
		case r.Kind == journal.KindGrantRevoked:
			var h journal.GrantRevokedHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			f := map[string]any{"entry": r.ID, "grant_id": h.Grant}
			if g := x.st.Grants[h.Grant]; g != nil {
				f["tool"], f["uses"] = g.Head.Tool, g.Uses
			}
			add(latest, recGrantRevoke, f, nil)
		case (r.Kind == journal.KindTool || r.Kind == journal.KindChild) && r.Phase == journal.PhaseIntent && ts != nil:
			turn := x.stepTurn(ts)
			cur := ts.Current()
			if r.Kind == journal.KindChild {
				add(turn, recSubagentCall, map[string]any{"entry": r.ID, "receipt_id": r.ID, "child_session": cur.Child,
					"call_id": cur.Call, "state": "accepted"}, map[string]string{"prompt": string(cur.Args)})
			}
			if ts.Intents[0].Seq == r.Seq {
				out = append(out, x.grantUses(ts, turn, at)...)
			}
		case r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && ts != nil && len(ts.Intents) > 0 && ts.Current().Deliver:
			var h journal.NoteHead
			if decodeHead(r.Head, &h) != nil || !childNote(h.Reason) {
				continue
			}
			cur := ts.Current()
			receipt, _ := journal.StepRecordID(r.Step, journal.PhaseIntent, cur.Rev, cur.Attempt)
			add(x.stepTurn(ts), recSubagentResult, map[string]any{"entry": r.ID, "receipt_id": receipt,
				"child_session": cur.Child, "call_id": cur.Call, "state": x.childState[r.Step], "delivery": delivery(recs, h)}, nil)
		case r.Kind == journal.KindChild && r.Phase == journal.PhaseResult && ts != nil && len(ts.Intents) > 0:
			var h journal.ToolResultHead
			if decodeHead(r.Head, &h) != nil {
				continue
			}
			cur := ts.Current()
			receipt, _ := journal.StepRecordID(r.Step, journal.PhaseIntent, cur.Rev, cur.Attempt)
			add(x.stepTurn(ts), recSubagentResult, map[string]any{"entry": r.ID, "receipt_id": receipt,
				"child_session": cur.Child, "call_id": cur.Call, "state": resultState(h.Status)}, nil)
		}
	}
	o.enqueue(x.ctx, out)
}

// resolveState is what record r says of a person's answer to a call that
// read `unknown`: the answer ("done", "not_done"), "refused" for one that
// could not apply, "conflict" for a tool's answer that does not agree with
// it; "" for any other record.
func resolveState(r journal.Record) string {
	switch {
	case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult:
		var h journal.ToolResultHead
		if decodeHead(r.Head, &h) == nil {
			return h.Resolved
		}
	case r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote:
		var h journal.NoteHead
		if decodeHead(r.Head, &h) != nil {
			return ""
		}
		switch h.Reason {
		case NoteResolveRefused:
			return "refused"
		case NoteResolvedConflict:
			return "conflict"
		}
	}
	return ""
}

// endState is how ended turn t ended, in the words of thread.TurnState
// (thread's endState is the same rule): "answered", "canceled",
// "dropped" (canceled before it started), or "failed" for every other
// reason, one this build does not know included.
func endState(st *State, t *Turn) string {
	switch {
	case t.Reason == "":
		return "answered"
	case t.Reason != EndCanceled:
		return "failed"
	case st.Dropped[t.ID] && !t.Called:
		return "dropped"
	}
	return "canceled"
}

// turnIndex is the index of the session's turn turnID; -1 when no turn
// started under it.
func (x *wake) turnIndex(turnID string) int {
	for i := len(x.st.Turns) - 1; i >= 0; i-- {
		if x.st.Turns[i].ID == turnID {
			return i
		}
	}
	return -1
}

// lineTurn is the index of the last turn on the line to id: the turn
// whose start is id's nearest ancestor (id included); -1 when none.
func (x *wake) lineTurn(id string) int {
	starts := make(map[string]int, len(x.st.Turns))
	for i, t := range x.st.Turns {
		starts[t.Start] = i
	}
	for ; id != ""; id = x.st.parentOf(id) {
		if i, ok := starts[id]; ok {
			return i
		}
	}
	return -1
}

// navigation is a leaf record r (head h, appended at from) that is
// neither a rollback nor an abandoned send: an uncompact when it moves
// to just before the latest compaction on from's path, else a branch,
// with the branch summary written after it in rest, if any.
func (x *wake) navigation(r journal.Record, h journal.LeafHead, from string, rest []journal.Record) (string, map[string]any, map[string]string) {
	f := map[string]any{"entry": r.ID, "from_entry": from, "to_entry": h.Target}
	for id := from; id != ""; id = x.st.parentOf(id) {
		if _, ok := x.st.compacts[id]; ok {
			if x.st.parentOf(id) == h.Target {
				f["compaction"] = id
				return recUncompact, f, nil
			}
			break
		}
	}
	f["summarized"] = false
	if len(rest) == 0 || rest[0].Kind != journal.KindBranchSummary {
		return recBranch, f, nil
	}
	var bh journal.BranchSummaryHead
	_ = decodeHead(rest[0].Head, &bh)
	f["summarized"], f["summary_entry"], f["branch_from"] = true, rest[0].ID, bh.From
	return recBranch, f, map[string]string{"summary": summaryText(rest[0].Payload.Inline)}
}

// compactionMarker is the marker of compaction record r, folded: its
// hash (lowercase hex SHA-256 of the record's JSON as committed, its id
// included), the model context before and after it by message and by
// estimated tokens, and the summarizer's model and usage. ok false: the
// fold does not hold it.
func (x *wake) compactionMarker(r journal.Record) (*CompactionMarker, bool) {
	c := x.st.compacts[r.ID]
	if c == nil {
		return nil, false
	}
	data, err := json.Marshal(r)
	if err != nil {
		return nil, false
	}
	var cfg CompactConfig
	if x.w.Compact != nil {
		cfg = *x.w.Compact
	}
	before, after := msgsOf(x.st.modelContext(x.st.parentOf(r.ID))), msgsOf(x.st.modelContext(r.ID))
	var tokensAfter int64
	if x.estimateErr == nil {
		tokensAfter, _ = cfg.estimate(after) // an Estimator that fails leaves 0; its panic is logged (Panicked)
	}
	m := &CompactionMarker{Scope: "session", Hash: sha256Hex(data), Entry: r.ID, Reason: c.c.Reason,
		MessagesBefore: len(before), MessagesAfter: len(after), TokensBefore: c.c.TokensBefore, TokensAfter: tokensAfter,
		Held: x.lineTurn(x.st.parentOf(r.ID)) < 0}
	m.Replaced, m.Entries = contextChange(before, after)
	if c.c.Provider != "" || c.c.Model != "" {
		m.SummarizerModel = &core.ModelInfo{Provider: c.c.Provider, Name: c.c.Model}
	}
	if c.c.Usage != (core.Usage{}) {
		u := c.c.Usage
		m.SummarizerUsage = &u
	}
	return m, true
}

// contextChange counts the messages of before that gave way (replaced)
// and the messages of after that took their place (entries): what lies
// between the prefix and the suffix the two share.
func contextChange(before, after []core.Message) (replaced, entries int) {
	same := func(a, b core.Message) bool {
		ja, ea := json.Marshal(a)
		jb, eb := json.Marshal(b)
		return ea == nil && eb == nil && bytes.Equal(ja, jb)
	}
	n, k, p := len(before), len(after), 0
	for p < n && p < k && same(before[p], after[p]) {
		p++
	}
	sfx := 0
	for sfx < n-p && sfx < k-p && same(before[n-1-sfx], after[k-1-sfx]) {
		sfx++
	}
	return n - p - sfx, k - p - sfx
}

// forkFresh reports a fork whose journal holds only what Fork imported:
// the copies up to the fork point, then at most the one append Fork
// wrote itself (its pins, expiries and revocations), at the point's
// epoch, whose last record alone carries the append-boundary flag. Any
// wake's append ends in a flagged record of a later epoch (the import's
// epoch is its highest record's, and a Claim mints above it).
func forkFresh(h journal.Header, recs []journal.StoredRecord) bool {
	f := h.ForkOf
	if f == nil || f.Seq == 0 || uint64(len(recs)) < f.Seq {
		return false
	}
	own := recs[f.Seq:]
	for i, r := range own {
		if r.End != (i == len(own)-1) || r.Epoch != recs[f.Seq-1].Epoch {
			return false
		}
	}
	return true
}

// forkRecord is the fork record of the session, a fresh fork, at its
// first committed append: filed on the origin (its id, this namespace)
// under the origin's last turn on the fork point's line, which the
// fork's copy holds by the same ids.
func (x *wake) forkRecord(at time.Time) observed {
	f := x.hdr.ForkOf
	run := ObservedRun{Header: journal.Header{ID: f.Session, Namespace: x.hdr.Namespace, Ext: map[string]json.RawMessage{}}}
	inheritEval(run.Header.Ext, x.hdr) // the origin's marks are the fork's
	if i := x.lineTurn(f.ID); i >= 0 {
		run.TurnID, run.Turn = x.st.Turns[i].ID, i+1
	}
	return observed{run: run, kind: recFork, at: at, fields: map[string]any{"entry": f.ID, "new_session": x.hdr.ID}}
}

// inputText is the text of an input payload (a user message); "" when
// it does not decode.
func inputText(p []byte) string {
	m, err := decodeInput(p)
	if err != nil {
		return ""
	}
	return m.Text()
}

// grantUses are the grant.use records of a step's first intent: one per
// session grant its authz names, and the grant's lapse (grant.expire,
// reason max_uses) when that use was its last.
func (x *wake) grantUses(ts *ToolStep, turn int, at time.Time) []observed {
	in := ts.Intents[0]
	var out []observed
	for _, ref := range in.Head.Authz {
		g := x.st.grantSeqs[ref.Seq]
		if g == nil {
			continue
		}
		run := x.observedRun(turn)
		entry, _ := journal.StepRecordID(ts.Step, journal.PhaseIntent, in.Rev, in.Attempt)
		f := map[string]any{"entry": entry, "call_id": in.Call, "grant_id": g.ID,
			"outcome": "approved", "scope": "session", "uses": g.Uses}
		if g.Head.Deny {
			f["outcome"] = "denied"
		}
		if g.Head.MaxUses > 0 {
			f["max_uses"] = g.Head.MaxUses
		}
		out = append(out, observed{run: run, kind: recGrantUse, at: at, fields: f})
		if g.Head.MaxUses > 0 && int64(g.Uses) == g.Head.MaxUses {
			out = append(out, observed{run: run, kind: recGrantExpire, at: at, fields: map[string]any{
				"grant_id": g.ID, "tool": g.Head.Tool, "reason": "max_uses", "uses": g.Uses, "max_uses": g.Head.MaxUses}})
		}
	}
	return out
}

// editOf is the wait id an edit decision among recs (the same batch, for
// step) revised; "" when none.
func editOf(recs []journal.Record, step string) string {
	for _, r := range slices.Backward(recs) {
		var h journal.DecisionHead
		if r.Kind == journal.KindDecision && r.Step == step && decodeHead(r.Head, &h) == nil && h.Outcome == OutcomeEdit {
			return h.WaitID
		}
	}
	return ""
}

// alwaysAfter reports an approve-always grant among recs (the rest of a
// decision's batch): a grant consuming no inbox row.
func alwaysAfter(recs []journal.Record) bool {
	for _, r := range recs {
		var h journal.GrantHead
		if r.Kind == journal.KindGrant && decodeHead(r.Head, &h) == nil && h.InputID == "" {
			return true
		}
	}
	return false
}

// decisionBefore reports a decision among recs (the batch before a
// grant) and its step.
func decisionBefore(recs []journal.Record) (bool, string) {
	for _, r := range slices.Backward(recs) {
		if r.Kind == journal.KindDecision {
			return true, r.Step
		}
	}
	return false, ""
}

// delivery is how the batch recs delivered the child's answer its note
// h keeps (a subagent.result's delivery): "steer" or "turn" for the notice
// the record consuming the same row is, "undelivered" for no room
// (NoteChildUndelivered), "none" when the call was not to be delivered
// any more (its turn canceled, off the branch).
func delivery(recs []journal.Record, h journal.NoteHead) string {
	if h.Reason == NoteChildUndelivered {
		return "undelivered"
	}
	for _, r := range recs {
		switch {
		case r.Kind == journal.KindSteer:
			var s journal.SteerHead
			if decodeHead(r.Head, &s) == nil && s.InputID == h.InputID {
				return "steer"
			}
		case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart:
			var s journal.TurnStartHead
			if decodeHead(r.Head, &s) == nil && s.InputID == h.InputID {
				return "turn"
			}
		}
	}
	return "none"
}

// resultState is a child result's status as a subagent.result state, in
// the words a child's turn state reads (thread.TurnState, ChildInfo):
// "answered", "failed", "canceled" — those a delivered answer's record
// uses too (childState).
func resultState(status string) string {
	switch status {
	case journal.ToolOK:
		return "answered"
	case journal.ToolError:
		return "failed"
	case journal.ToolCanceled:
		return "canceled"
	}
	return status
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
