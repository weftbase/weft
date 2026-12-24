package wefttest_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/weftbase/weft/internal/facadegen"
)

// The test kit's 0.27 names (design §2.18): each old name, the name
// that replaced it. None of the old names may come back, in core's kit
// or in this facade, and every new name is exported by both.
var renamedKitNames = map[string]string{
	"Turn":         "Step",
	"MaxTokens":    "Truncated",
	"Steers":       "SteerAt",
	"NewSteers":    "SteerAt",
	"ConformInfo":  "CheckMiddleware",
	"ConformInfoT": "CheckMiddleware",
}

func TestKitNamesFollowTheLibrary(t *testing.T) {
	core := filepath.Join("..", "core", "wefttest")
	if _, err := os.Stat(core); err != nil {
		t.Skip("core/ is not beside this module (module cache?); the surface gate runs from the repository")
	}
	for _, dir := range []string{core, "."} {
		decls, err := facadegen.Exported(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(decls) < 20 {
			t.Fatalf("%s exports %d names; the parse found too few to trust", dir, len(decls))
		}
		have := map[string]bool{}
		for _, d := range decls {
			have[d.Name] = true
			if now, ok := renamedKitNames[d.Name]; ok {
				t.Errorf("%s exports %s %s: the name is %s since 0.27", dir, d.Kind, d.Name, now)
			}
		}
		for _, want := range []string{"Step", "Truncated", "SteerAt", "CheckMiddleware", "NoLiveModels", "Respond"} {
			if !have[want] {
				t.Errorf("%s does not export %s", dir, want)
			}
		}
	}
}
