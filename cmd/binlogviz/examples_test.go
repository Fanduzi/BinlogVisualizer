package binlogviz

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/i18n"
)

func TestCommandExamplesIncludeSpikeRecipe(t *testing.T) {
	wants := map[string][]string{
		"analyze":   {"Examples:", "--detect-spikes", "--diagnostics summary", "flashback", "--plan", "--conflict guard"},
		"flashback": {"Examples:", "--plan", "--conflict guard"},
		"snapshot":  {"Examples:", "snapshot list"},
		"compare":   {"Examples:", "compare", "--current-snapshot"},
		"trend":     {"Examples:", "trend"},
		"workflow":  {"Examples:", "workflow run"},
	}
	for name, tokens := range wants {
		t.Run(name, func(t *testing.T) {
			root := NewRootCommand()
			var out strings.Builder
			root.SetOut(&out)
			root.SetErr(&out)
			root.SetArgs([]string{name, "--help"})
			if err := root.Execute(); err != nil {
				t.Fatal(err)
			}
			help := out.String()
			for _, token := range tokens {
				if !strings.Contains(help, token) {
					t.Fatalf("%s --help missing %q:\n%s", name, token, help)
				}
			}
		})
	}
}

func TestFlashbackGraduatedContract(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	for _, args := range [][]string{
		{"flashback", "--help"},
		{"--lang", "zh-CN", "flashback", "--help"},
		{"flashback", "verify", "--help"},
		{"redo", "--help"},
		{"--lang", "zh-CN", "redo", "--help"},
	} {
		code, stdout, stderr := runRoot(t, args...)
		out := stdout + stderr
		if code != 0 || strings.Contains(strings.ToLower(out), "[experimental]") {
			t.Fatalf("%v exit %d, help still contains [experimental] marker:\n%s", args, code, out)
		}
	}

	langFlag = ""
	if err := i18n.Init("en"); err != nil {
		t.Fatal(err)
	}
	code, stdout, stderr := runRoot(t, "flashback", mustFixturePath(t, "minimal.binlog"), "--plan")
	if strings.Contains(strings.ToLower(stderr), "experimental") {
		t.Fatalf("exit %d, unexpected experimental stderr warning:\n%s", code, stderr)
	}
	if strings.HasPrefix(strings.TrimSpace(stdout), "{") {
		var plan map[string]any
		if err := json.Unmarshal([]byte(stdout), &plan); err != nil {
			t.Fatalf("plan: %v\n%s", err, stdout)
		}
		if plan["plan_version"] != float64(3) {
			t.Fatalf("plan_version = %v, want 3\n%s", plan["plan_version"], stdout)
		}
		if _, exists := plan["experimental"]; exists {
			t.Fatalf("plan must not carry experimental key after GA graduation:\n%s", stdout)
		}
	}
	code, _, stderr = runRoot(t, "flashback", "verify", filepath.Join(t.TempDir(), "missing.sql"))
	if code == 0 || strings.Contains(strings.ToLower(stderr), "experimental") {
		t.Fatalf("verify exit %d, unexpected experimental stderr warning:\n%s", code, stderr)
	}
}

func TestFlashbackSQLContextHelpIsNotAnalyzeWording(t *testing.T) {
	cases := []struct {
		lang      string
		want      string
		forbidden string
	}{
		{lang: "en", want: "Neither changes the undo SQL", forbidden: "including default text, DDL statements, and --show-patterns"},
		{lang: "zh-CN", want: "两者都不改变撤销 SQL", forbidden: "所有格式里的查询文本"},
	}
	for _, tc := range cases {
		t.Run(tc.lang, func(t *testing.T) {
			t.Cleanup(func() {
				langFlag = ""
				_ = i18n.Init("en")
			})
			langFlag = tc.lang
			root := NewRootCommand()
			var out strings.Builder
			root.SetOut(&out)
			root.SetErr(&out)
			root.SetArgs([]string{"--lang", tc.lang, "flashback", "--help"})
			if err := root.Execute(); err != nil {
				t.Fatal(err)
			}
			help := out.String()
			if !strings.Contains(help, tc.want) {
				t.Fatalf("flashback --help missing %q:\n%s", tc.want, help)
			}
			if strings.Contains(help, tc.forbidden) {
				t.Fatalf("flashback --help still uses analyze wording %q:\n%s", tc.forbidden, help)
			}
		})
	}
}
