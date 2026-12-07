package binlogviz

import (
	"bytes"
	"errors"
	"testing"

	"binlogviz/internal/i18n"
)

// #227: the error line prefix follows the output language.
func TestPrintCommandErrorPrefixFollowsLanguage(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	for _, tc := range []struct{ lang, want string }{
		{"en", "Error: boom\n"},
		{"zh-CN", "错误：boom\n"},
	} {
		if err := i18n.Init(tc.lang); err != nil {
			t.Fatal(err)
		}
		var b bytes.Buffer
		PrintCommandError(&b, errors.New("boom"))
		if b.String() != tc.want {
			t.Errorf("%s: %q, want %q", tc.lang, b.String(), tc.want)
		}
	}
}
