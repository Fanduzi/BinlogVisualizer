package binlogviz

import (
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Cloudflare publishes only docs/landing. Keep the binary exceptions exact so a
// stray file under media/ still goes through the normal landing checks.
var landingAssets = map[string]struct {
	mime     string
	maxBytes int64
}{
	"media/binlogviz-en.jpg":         {"image/jpeg", 256 << 10},
	"media/binlogviz-zh-CN.jpg":      {"image/jpeg", 256 << 10},
	"media/binlogviz-en-720p.mp4":    {"video/mp4", 7 << 20},
	"media/binlogviz-zh-CN-720p.mp4": {"video/mp4", 7 << 20},
	"media/binlogviz-en.mp4":         {"video/mp4", 16 << 20},
	"media/binlogviz-zh-CN.mp4":      {"video/mp4", 16 << 20},
}

func TestLandingDemoAssets(t *testing.T) {
	page := readLandingFiles(t)["index.html"]
	for name, asset := range landingAssets {
		t.Run(name, func(t *testing.T) {
			attr := "src"
			if asset.mime == "image/jpeg" {
				attr = "poster"
			}
			if !strings.Contains(page, attr+`="`+name+`"`) {
				t.Errorf("unreferenced demo asset %s", name)
			}
			path := filepath.Join(repoRoot(t), landingDir, name)
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatal(err)
			}
			if !info.Mode().IsRegular() || info.Size() > asset.maxBytes {
				t.Fatalf("%s must be a regular file of at most %d bytes", name, asset.maxBytes)
			}
			// A Git LFS pointer or a text file with a media extension won't play.
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = f.Close() })
			var header [512]byte
			if _, err := io.ReadFull(f, header[:]); err != nil {
				t.Fatal(err)
			}
			if got := http.DetectContentType(header[:]); got != asset.mime {
				t.Errorf("%s contains %s, want %s", name, got, asset.mime)
			}
		})
	}
}
