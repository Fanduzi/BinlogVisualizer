package analyzer

import (
	"testing"

	"binlogviz/internal/i18n"
)

// #244: the MariaDB GTID error is translated.
func TestParseMariaDBGTIDErrorLocalized(t *testing.T) {
	t.Cleanup(func() { _ = i18n.Init("en") })
	for lang, want := range map[string]string{
		"en":    `invalid MariaDB GTID "AUTOMATIC"`,
		"zh-CN": `无效的 MariaDB GTID "AUTOMATIC"`,
	} {
		if err := i18n.Init(lang); err != nil {
			t.Fatal(err)
		}
		if _, err := parseMariaDBGTID("AUTOMATIC"); err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %s", lang, err, want)
		}
	}
}
