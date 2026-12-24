package journal

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

// TestChainHash: ChainHash is h1 over the stored bytes as given, and the
// golden hashes are ChainHash of the golden files' bytes.
func TestChainHash(t *testing.T) {
	in := []byte(`{"kind":"turn","seq":1}`)
	sum := sha256.Sum256(in)
	if got, want := ChainHash(in), "h1:"+hex.EncodeToString(sum[:]); got != want {
		t.Fatalf("ChainHash = %s, want %s", got, want)
	}
	if tag, d, err := parseHash(ChainHash(nil)); err != nil || tag != TagH1 || len(d) != sha256.Size {
		t.Fatalf("ChainHash(nil) parses as %q, %d bytes, %v", tag, len(d), err)
	}
	// Bytes, not meaning: a re-encoded copy of the same record links
	// differently, so a store that re-encodes breaks the chain.
	if ChainHash([]byte(`{"seq":1,"kind":"turn"}`)) == ChainHash(in) {
		t.Fatal("ChainHash ignores byte order")
	}

	want := map[string]string{}
	sc := bufio.NewScanner(bytes.NewReader(readGolden(t, "hashes.txt")))
	for sc.Scan() {
		name, h, _ := strings.Cut(sc.Text(), " ")
		want[name] = h
	}
	files := goldenFiles(t, "")
	if len(files) == 0 {
		t.Fatal("no golden files")
	}
	for file, b := range files {
		name := strings.TrimSuffix(file, ".json")
		if got := ChainHash(b); got != want[name] {
			t.Errorf("%s: ChainHash = %s, hashes.txt says %s", name, got, want[name])
		}
	}
}

// FuzzParseHash: parseHash never panics, refuses with one of its three
// sentinels, and what it accepts is exactly tag ":" lowercase hex of the
// tag's digest length.
func FuzzParseHash(f *testing.F) {
	hex64 := strings.Repeat("0f", 32)
	for _, s := range []string{
		"h1:" + hex64, "m1:" + hex64, "", ":", hex64, ":" + hex64, "h1:", "h1:" + strings.ToUpper(hex64),
		"h1:" + hex64 + "0", "x9:" + hex64, "h1:" + hex64[:63] + "g", "h1::" + hex64, "m1:" + hex64 + "\n",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		tag, d, err := parseHash(s)
		if err != nil {
			if !errors.Is(err, ErrUntaggedHash) && !errors.Is(err, ErrUnknownHashTag) && !errors.Is(err, ErrBadHash) {
				t.Fatalf("parseHash(%q): unexpected error %v", s, err)
			}
			if tag != "" || d != nil {
				t.Fatalf("parseHash(%q) failed but returned %q, %x", s, tag, d)
			}
			return
		}
		if len(d) != sha256.Size || s != tag+":"+hex.EncodeToString(d) {
			t.Fatalf("parseHash(%q) accepted as %q, %x", s, tag, d)
		}
	})
}
