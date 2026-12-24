package thread_test

import (
	"context"
	"iter"
	"sync"
	"sync/atomic"

	"github.com/weftbase/weft/core"
)

// gate holds a model call until opened.
type gate struct {
	ch      chan struct{}
	entered chan struct{}
	once    sync.Once
}

func newGate() *gate { return &gate{ch: make(chan struct{}), entered: make(chan struct{}, 16)} }

func (g *gate) open() { g.once.Do(func() { close(g.ch) }) }

// gatedModel holds the model call numbered at (0-based) until its gate
// opens; every other call passes straight through.
type gatedModel struct {
	inner core.Model
	g     *gate
	at    int32
	n     atomic.Int32
}

// gated wraps m so its call number at waits on g.
func gated(m core.Model, g *gate, at int) core.Model {
	return &gatedModel{inner: m, g: g, at: int32(at)}
}

func (m *gatedModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	if m.n.Add(1)-1 == m.at {
		m.g.entered <- struct{}{}
		select {
		case <-m.g.ch:
		case <-ctx.Done():
			return func(yield func(core.ModelEvent, error) bool) { yield(nil, ctx.Err()) }
		}
	}
	return m.inner.Stream(ctx, req)
}

func (m *gatedModel) Info() core.ModelInfo { return core.InfoOf(m.inner) }
