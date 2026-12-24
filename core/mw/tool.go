package mw

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/internal/contentflag"
)

// Audit logs one line per tool call at Info level on the given logger
// (slog.Default when nil): run, step, call id, tool, duration, and the
// outcome — the model-visible error text, plus the internal cause when
// the error is a *core.ToolError with one. Under the running agent's
// core.Content(false) neither text is logged — a bridged line
// (otel.Slog) would store it on a content-on destination — only
// err_bytes, the error text's length, and a *core.ToolError's code. It
// changes nothing.
func Audit(l *slog.Logger) core.ToolMiddleware {
	// Named where it is made (core.NameToolMiddleware): the manifest
	// and the layer spans read "mw.Audit" however it is inlined.
	return core.NameToolMiddleware("mw.Audit", func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			log := l
			if log == nil {
				log = slog.Default()
			}
			c, _ := core.CallFromContext(ctx)
			start := time.Now()
			out, err := next(ctx, call)
			attrs := []any{
				"run", c.RunID,
				"step", c.Step,
				"call", call.ID,
				"tool", call.Name,
				"dur", time.Since(start),
			}
			switch {
			case err == nil:
				attrs = append(attrs, "result_bytes", len(out))
			case errors.Is(err, core.ErrApprovalRequired):
				attrs = append(attrs, "pending", true)
			case contentflag.Off(ctx):
				attrs = append(attrs, "err_bytes", len(err.Error()))
				var te *core.ToolError
				if errors.As(err, &te) && te.Code != "" {
					attrs = append(attrs, "code", te.Code)
				}
			default:
				attrs = append(attrs, "err", err.Error())
				var te *core.ToolError
				if errors.As(err, &te) && te.Err != nil {
					attrs = append(attrs, "cause", te.Err.Error())
				}
			}
			log.InfoContext(ctx, "tool call", attrs...)
			return out, err
		}
	})
}

// MapErrors shapes handler errors centrally before the loop renders
// them for the model. A *core.ToolError passes through untouched, and
// one inside other errors as itself: the model reads its Code and
// Message, never the text wrapped around it, which stays its cause.
// Once the call's own context has ended (its Timeout passed, or the run
// was canceled), a context error passes as that context's error, which
// the loop reads. A context error of anything else, such as an
// http.Client's own Timeout, is an ordinary failure. Every other error
// goes through fn, ErrApprovalRequired included: one a
// handler or a layer returns is an ordinary failure, and a call its own
// approval rule left to a person still waits, whatever fn makes of the
// error. A nil fn
// installs the default, which hides the text — database messages,
// stack fragments, wrapped internals — behind `INTERNAL: tool "x"
// failed` while keeping the original as the ToolError's cause for
// Audit and errors.As.
//
// Two texts never pass here, because the loop writes them outside this
// layer: a handler's panic, whose value the model (and an MCP client)
// reads, and a Timeout. A handler that may panic with a secret in the
// value must recover itself and return an error.
func MapErrors(fn func(error) error) core.ToolMiddleware {
	// Named where it is made (core.NameToolMiddleware): the manifest
	// and the layer spans read "mw.MapErrors" however it is inlined.
	return core.NameToolMiddleware("mw.MapErrors", func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			out, err := next(ctx, call)
			if err == nil {
				return out, nil
			}
			if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
				return out, endedError{ctx.Err(), err}
			}
			var te *core.ToolError
			if errors.As(err, &te) {
				if te.Error() == err.Error() {
					return out, err
				}
				core.ToolReportFromContext(ctx).Masked(err)
				return out, &core.ToolError{Code: te.Code, Message: te.Message, Err: err}
			}
			if fn == nil {
				// The hidden error's kind rides the call's span
				// (weft.tool.error_masked), never its text.
				core.ToolReportFromContext(ctx).Masked(err)
				return out, &core.ToolError{Code: "INTERNAL", Message: fmt.Sprintf("tool %q failed", call.Name), Err: err}
			}
			mapped := fn(err)
			if mapped == nil {
				mapped = err
			}
			// A mapping that only wraps the error — errors.Is still finds
			// it and the model still reads its text — hid nothing: no
			// report. A ToolError carrying it as the cause behind a text
			// of its own hid it, as the default does.
			if !sameError(mapped, err) && !wrapsVisibly(mapped, err) {
				core.ToolReportFromContext(ctx).Masked(err)
			}
			return out, mapped
		}
	})
}

// sameError compares two errors without panicking on an uncomparable
// dynamic type, which never reads as the same.
func sameError(a, b error) bool {
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	return ta == tb && ta != nil && ta.Comparable() && a == b
}

// wrapsVisibly reports a mapped error that only wraps the original:
// errors.Is finds it, and its text carries the original's.
func wrapsVisibly(mapped, original error) bool {
	return errors.Is(mapped, original) && strings.Contains(mapped.Error(), original.Error())
}

// endedError is the failure of a call whose context ended: it reads as
// the context's error alone, and err, what the handler made of it, stays
// on the chain.
type endedError struct{ ctxErr, err error }

func (e endedError) Error() string   { return e.ctxErr.Error() }
func (e endedError) Unwrap() []error { return []error{e.ctxErr, e.err} }
