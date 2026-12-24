package otel

import "github.com/weftbase/weft/otel/internal/platformhook"

// The platform hooks package otel/platform exposes, registered when otel
// initialises (platform imports otel, so they are in place before any
// platform function can run) — core/seam's pattern.
func init() {
	platformhook.Hooks = platformhook.Table{
		Tag:       tag,
		TagOf:     tagOf,
		Tags:      func(p *Pipeline) []any { return p.tags() },
		Installed: installed,
		RawBodies: rawBodies,
		DevDetail: devDetail,
		RawBodiesOn: func(lp *LoggerProvider) bool {
			return lp != nil && lp.marked.RawBodies()
		},
		DevDetailOn: func(lp *LoggerProvider) bool {
			return lp != nil && lp.marked.DevDetail()
		},
	}
}
