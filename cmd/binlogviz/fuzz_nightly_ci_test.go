package binlogviz

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type nightlyFuzzTarget struct{ pkg, name string }

func TestFuzzNightlyWorkflowCoversEveryFuzzTarget(t *testing.T) {
	root := repoRoot(t)
	targets := nightlyFuzzTargets(t, root)
	if len(targets) < 7 {
		t.Fatalf("found %d fuzz targets, want at least 7", len(targets))
	}

	const workflowPath = ".github/workflows/fuzz-nightly.yml"
	body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(workflowPath)))
	if err != nil {
		t.Fatal(err)
	}
	var workflow struct {
		On   map[string]yaml.Node
		Jobs map[string]struct {
			If              string
			ContinueOnError bool `yaml:"continue-on-error"`
			Steps           []struct {
				Run, If, Uses   string
				ContinueOnError bool `yaml:"continue-on-error"`
			}
		}
	}
	if err := yaml.Unmarshal(body, &workflow); err != nil {
		t.Fatalf("%s: %v", workflowPath, err)
	}
	for _, event := range []string{"schedule", "workflow_dispatch"} {
		if _, ok := workflow.On[event]; !ok {
			t.Errorf("%s must declare %s", workflowPath, event)
		}
	}

	command := regexp.MustCompile(`(?m)^[\t ]*go test -count=1 -run=\^\$ -fuzz=\^(Fuzz[A-Za-z0-9_]+)\$ -fuzztime="\$\{FUZZTIME\}" (\.(?:/\S+)?)[\t ]*$`)
	actions := make(map[string]bool)
	covered := make(map[nightlyFuzzTarget]bool)
	for name, job := range workflow.Jobs {
		if job.ContinueOnError {
			t.Errorf("job %s must propagate failures", name)
		}
		for _, step := range job.Steps {
			if step.ContinueOnError {
				t.Errorf("a step in job %s has continue-on-error: true", name)
			}
			actions[step.Uses] = true
			for _, match := range command.FindAllStringSubmatch(step.Run, -1) {
				target := nightlyFuzzTarget{pkg: match[2], name: match[1]}
				if !slices.Contains(targets, target) {
					t.Errorf("%s runs %s in %s, but no such fuzz target exists", workflowPath, target.name, target.pkg)
				}
				if job.If == "" && step.If == "" {
					covered[target] = true
				}
			}
		}
	}
	for _, action := range []string{"actions/checkout@v7", "actions/setup-go@v7"} {
		if !actions[action] {
			t.Errorf("%s must use %s", workflowPath, action)
		}
	}
	for _, target := range targets {
		if !covered[target] {
			t.Errorf("wire %s in %s into %s with an unconditional go test -fuzz command", target.name, target.pkg, workflowPath)
		}
	}
}

func nightlyFuzzTargets(t *testing.T, root string) []nightlyFuzzTarget {
	t.Helper()
	namePattern := regexp.MustCompile(`^Fuzz[A-Za-z0-9_]+$`)
	var targets []nightlyFuzzTarget
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			// Skip directories Go omits from ./... package discovery.
			if name := entry.Name(); path != root && (strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") || name == "testdata" || name == "vendor") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		dir, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		pkg := "."
		if dir != "." {
			pkg = "./" + filepath.ToSlash(dir)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if ok && namePattern.MatchString(fn.Name.Name) && takesFuzzParam(fn) {
				targets = append(targets, nightlyFuzzTarget{pkg: pkg, name: fn.Name.Name})
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return targets
}

func takesFuzzParam(fn *ast.FuncDecl) bool {
	if fn.Recv != nil || fn.Type.Params.NumFields() != 1 {
		return false
	}
	pointer, ok := fn.Type.Params.List[0].Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	selector, ok := pointer.X.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "F" {
		return false
	}
	pkg, ok := selector.X.(*ast.Ident)
	return ok && pkg.Name == "testing"
}
