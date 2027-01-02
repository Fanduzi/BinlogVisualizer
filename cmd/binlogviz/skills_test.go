// Package binlogviz guards the root installable DBA agent skill surface under skills/.
package binlogviz

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/spf13/pflag"
	"gopkg.in/yaml.v3"
)

const (
	skillDocMaxLines = 260
	skillDocMaxBytes = 12 * 1024
)

var requiredSkillFiles = []string{
	"skills/README.md",
	"skills/binlogviz/SKILL.md",
	"skills/binlogviz/references/exit-codes.md",
}

var staleSkillTerms = []string{
	"--detail-store",
	"[experimental]",
	"go-duckdb",
	"manylinux2014",
}

type skillFrontmatter struct {
	Name        string `yaml:"name"`
	Description string `yaml:"description"`
}

func TestSkillsFilesExistAndNonEmpty(t *testing.T) {
	root := repoRoot(t)
	for _, rel := range requiredSkillFiles {
		body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("missing required skill file %s: %v", rel, err)
		}
		if strings.TrimSpace(string(body)) == "" {
			t.Errorf("required skill file %s is empty", rel)
		}
	}
}

func TestSkillsFrontmatterValid(t *testing.T) {
	root := repoRoot(t)
	raw, err := os.ReadFile(filepath.Join(root, "skills", "binlogviz", "SKILL.md"))
	if err != nil {
		t.Fatalf("read SKILL.md: %v", err)
	}
	fmText, body, ok := splitYAMLFrontmatter(string(raw))
	if !ok {
		t.Fatal("skills/binlogviz/SKILL.md must open with valid --- YAML frontmatter ---")
	}
	var fm skillFrontmatter
	if err := yaml.Unmarshal([]byte(fmText), &fm); err != nil {
		t.Fatalf("invalid YAML frontmatter in skills/binlogviz/SKILL.md: %v", err)
	}
	if fm.Name != "binlogviz" {
		t.Errorf("frontmatter name = %q, want %q", fm.Name, "binlogviz")
	}
	if strings.TrimSpace(fm.Description) == "" {
		t.Error("frontmatter description must be non-empty")
	}
	if strings.TrimSpace(body) == "" {
		t.Error("skills/binlogviz/SKILL.md body must be non-empty")
	}
}

func TestSkillsNoStaleReferencesOrVersionPins(t *testing.T) {
	root := repoRoot(t)
	for _, rel := range walkSkillFiles(t, root) {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		lower := strings.ToLower(text)
		for _, term := range staleSkillTerms {
			if strings.Contains(lower, strings.ToLower(term)) {
				t.Errorf("%s contains stale reference %q; remove it", rel, term)
			}
		}
		for _, tok := range versionTokens(versionScanText(text)) {
			if isReleaseShaped(tok) {
				t.Errorf("%s contains BinlogViz version pin %q; keep skills/ version-free", rel, tok)
			}
		}
	}
}

func TestSkillsRelativeLinksResolve(t *testing.T) {
	root := repoRoot(t)
	cleanRoot := filepath.Clean(root)
	skillDir := filepath.Clean(filepath.Join(cleanRoot, "skills", "binlogviz"))
	linkRe := regexp.MustCompile(`\]\(([^)]*)\)`)

	for _, rel := range walkSkillFiles(t, root) {
		if !strings.HasSuffix(rel, ".md") {
			continue
		}
		abs := filepath.Join(cleanRoot, filepath.FromSlash(rel))
		raw, err := os.ReadFile(abs)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range linkRe.FindAllStringSubmatch(string(raw), -1) {
			dest, ok := relativeReadmeLink(match[1])
			if !ok {
				continue
			}
			target := filepath.Clean(filepath.Join(filepath.Dir(abs), filepath.FromSlash(dest)))
			if !pathWithinDir(target, cleanRoot) {
				t.Errorf("%s links outside repository: %q", rel, match[1])
				continue
			}
			info, err := os.Stat(target)
			if err != nil {
				t.Errorf("%s has broken relative link %q: %v", rel, match[1], err)
				continue
			}
			if info.IsDir() {
				t.Errorf("%s links to directory %q instead of a file", rel, match[1])
			}
			// Files inside skills/binlogviz/ are installed standalone by npx skills,
			// so their relative links must stay within skills/binlogviz/.
			if pathWithinDir(abs, skillDir) && !pathWithinDir(target, skillDir) {
				t.Errorf("%s links outside skills/binlogviz/ (%q); standalone skill installs will break", rel, match[1])
			}
		}
	}
}

func TestSkillsTokenBudget(t *testing.T) {
	root := repoRoot(t)
	raw, err := os.ReadFile(filepath.Join(root, "skills", "binlogviz", "SKILL.md"))
	if err != nil {
		t.Fatalf("read SKILL.md: %v", err)
	}
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) > skillDocMaxLines {
		t.Errorf("skills/binlogviz/SKILL.md has %d lines, want <= %d", len(lines), skillDocMaxLines)
	}
	if len(raw) > skillDocMaxBytes {
		t.Errorf("skills/binlogviz/SKILL.md is %d bytes, want <= %d", len(raw), skillDocMaxBytes)
	}
}

func TestSkillsRequiredContracts(t *testing.T) {
	root := repoRoot(t)
	raw, err := os.ReadFile(filepath.Join(root, "skills", "binlogviz", "SKILL.md"))
	if err != nil {
		t.Fatalf("read SKILL.md: %v", err)
	}
	text := string(raw)
	required := []string{
		"analyze_binlog",
		"compare_reports",
		"trend_snapshots",
		"plan_flashback",
		"plan_redo",
		"list_snapshots",
		"show_snapshot",
		"describe_workflow",
		"BINLOGVIZ_MYSQL_PASSWORD",
		"--defaults-file",
		"--error-format json",
		"--diagnostics summary",
		"flashback verify",
		"references/exit-codes.md",
	}
	for _, token := range required {
		if !strings.Contains(text, token) {
			t.Errorf("skills/binlogviz/SKILL.md missing required contract token %q", token)
		}
	}
	if strings.Contains(text, ".agents/skills") {
		t.Error("skills/binlogviz/SKILL.md must stay decoupled from internal .agents/skills/")
	}
}

func TestSkillsAlignWithMCPServerContract(t *testing.T) {
	root := repoRoot(t)
	srv, err := newMCPServer(&mcpOptions{allowAnyPath: true})
	if err != nil {
		t.Fatalf("newMCPServer: %v", err)
	}
	var mcpFlags []string
	newMCPCommand().Flags().VisitAll(func(f *pflag.Flag) {
		mcpFlags = append(mcpFlags, "--"+f.Name)
	})
	if len(mcpFlags) == 0 {
		t.Fatal("binlogviz mcp registered no flags")
	}

	docs := []string{"skills/README.md", "skills/binlogviz/SKILL.md"}
	for _, rel := range docs {
		raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(raw)
		for _, tool := range srv.Catalog().Tools {
			if !strings.Contains(text, tool.Name) {
				t.Errorf("%s missing MCP tool %q from binlogviz mcp catalog", rel, tool.Name)
			}
		}
		for _, flag := range mcpFlags {
			if !strings.Contains(text, flag) {
				t.Errorf("%s missing MCP CLI flag %q from binlogviz mcp command", rel, flag)
			}
		}
		if !strings.Contains(text, "docs/recipe/mcp.md") {
			t.Errorf("%s missing reference to docs/recipe/mcp.md", rel)
		}
	}
}

func splitYAMLFrontmatter(content string) (frontmatter, body string, ok bool) {
	norm := strings.ReplaceAll(content, "\r\n", "\n")
	if !strings.HasPrefix(norm, "---\n") {
		return "", "", false
	}
	rest := norm[len("---\n"):]
	idx := strings.Index(rest, "\n---\n")
	if idx < 0 {
		if strings.HasSuffix(rest, "\n---") {
			return rest[:len(rest)-len("\n---")], "", true
		}
		return "", "", false
	}
	return rest[:idx], rest[idx+len("\n---\n"):], true
}

func walkSkillFiles(t *testing.T, root string) []string {
	t.Helper()
	skillsDir := filepath.Join(root, "skills")
	var files []string
	err := filepath.WalkDir(skillsDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		t.Fatalf("walk skills/: %v", err)
	}
	if len(files) == 0 {
		t.Fatal("skills/ directory contains no files")
	}
	return files
}

func pathWithinDir(target, dir string) bool {
	rel, err := filepath.Rel(dir, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}
