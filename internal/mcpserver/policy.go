// Package mcpserver implements BinlogViz's read-only stdio MCP server and security sandbox.
package mcpserver

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"binlogviz/internal/clierr"
	"binlogviz/internal/redact"
	"binlogviz/internal/snapshot"
)

const (
	// DefaultMaxOutputBytes is the default fail-closed byte cap for any MCP tool response.
	DefaultMaxOutputBytes = 262144
	// DefaultMaxConcurrent is the default concurrency limit for heavy analysis tools.
	DefaultMaxConcurrent = 2

	maxSymlinkDepth = 40
)

// PolicyConfig configures the read-only security sandbox and runtime limits.
type PolicyConfig struct {
	AllowDirs      []string
	AllowAnyPath   bool
	SnapshotDir    string
	AllowRemote    bool
	MaxOutputBytes int
	MaxConcurrent  int
}

// PolicySummary is the machine-readable active policy reported by --list-tools.
type PolicySummary struct {
	AllowDirs      []string `json:"allow_dirs"`
	AllowAnyPath   bool     `json:"allow_any_path"`
	SnapshotDir    string   `json:"snapshot_dir,omitempty"`
	AllowRemote    bool     `json:"allow_remote"`
	MaxOutputBytes int      `json:"max_output_bytes"`
	MaxConcurrent  int      `json:"max_concurrent"`
}

type allowedRoot struct {
	abs  string
	real string
}

// Policy enforces local path containment, remote gating, output size limits, and concurrency bounds.
type Policy struct {
	allowRoots     []allowedRoot
	snapshotRoot   *allowedRoot
	allowAnyPath   bool
	allowRemote    bool
	maxOutputBytes int
	maxConcurrent  int
	sem            chan struct{}
}

// NewPolicy validates cfg and constructs an immutable sandbox policy.
func NewPolicy(cfg PolicyConfig) (*Policy, error) {
	if !cfg.AllowAnyPath && len(cfg.AllowDirs) == 0 {
		return nil, clierr.New(
			clierr.KindUsage,
			"binlogviz mcp requires at least one --allow-dir <dir> (or explicit --allow-any-path) before starting the stdio MCP server",
		)
	}
	maxOutput := cfg.MaxOutputBytes
	if maxOutput == 0 {
		maxOutput = DefaultMaxOutputBytes
	}
	if maxOutput < 0 {
		return nil, clierr.Errorf(clierr.KindUsage, "invalid --max-output-bytes %d: must be positive", cfg.MaxOutputBytes)
	}
	maxConcurrent := cfg.MaxConcurrent
	if maxConcurrent == 0 {
		maxConcurrent = DefaultMaxConcurrent
	}
	if maxConcurrent < 0 {
		return nil, clierr.Errorf(clierr.KindUsage, "invalid --max-concurrent %d: must be positive", cfg.MaxConcurrent)
	}

	roots := make([]allowedRoot, 0, len(cfg.AllowDirs))
	seen := make(map[string]bool, len(cfg.AllowDirs))
	for _, raw := range cfg.AllowDirs {
		dir := strings.TrimSpace(raw)
		if dir == "" {
			return nil, clierr.New(clierr.KindUsage, "invalid --allow-dir: directory path must not be empty")
		}
		root, err := resolveExistingDirRoot("--allow-dir", dir)
		if err != nil {
			return nil, err
		}
		if !seen[root.real] {
			seen[root.real] = true
			roots = append(roots, root)
		}
	}

	var snapRoot *allowedRoot
	if strings.TrimSpace(cfg.SnapshotDir) != "" {
		root, err := resolveSnapshotDirRoot(strings.TrimSpace(cfg.SnapshotDir))
		if err != nil {
			return nil, err
		}
		snapRoot = &root
	}

	return &Policy{
		allowRoots:     roots,
		snapshotRoot:   snapRoot,
		allowAnyPath:   cfg.AllowAnyPath,
		allowRemote:    cfg.AllowRemote,
		maxOutputBytes: maxOutput,
		maxConcurrent:  maxConcurrent,
		sem:            make(chan struct{}, maxConcurrent),
	}, nil
}

// Summary returns the active policy settings for discovery output.
func (p *Policy) Summary() PolicySummary {
	dirs := make([]string, 0, len(p.allowRoots))
	for _, root := range p.allowRoots {
		dirs = append(dirs, root.abs)
	}
	summary := PolicySummary{
		AllowDirs:      dirs,
		AllowAnyPath:   p.allowAnyPath,
		AllowRemote:    p.allowRemote,
		MaxOutputBytes: p.maxOutputBytes,
		MaxConcurrent:  p.maxConcurrent,
	}
	if p.snapshotRoot != nil {
		summary.SnapshotDir = p.snapshotRoot.abs
	}
	return summary
}

// AllowRemote reports whether read-only remote binlog streaming is enabled.
func (p *Policy) AllowRemote() bool { return p.allowRemote }

// CheckRemote refuses remote requests unless --allow-remote was explicitly enabled.
func (p *Policy) CheckRemote() error {
	if p.allowRemote {
		return nil
	}
	return clierr.Reasonf(
		clierr.KindRefused,
		"remote_disabled",
		"remote binlog streaming is disabled; restart binlogviz mcp with --allow-remote to permit read-only remote connections",
	)
}

// CheckFile validates a local file path against the sandbox policy and rejects stdin/device paths.
func (p *Policy) CheckFile(rawPath string) (string, error) {
	resolved, err := p.checkPath(rawPath, p.allowRoots, true)
	if err != nil {
		return "", err
	}
	return resolved, nil
}

// CheckDir validates a local directory path against the sandbox policy.
func (p *Policy) CheckDir(rawPath string) (string, error) {
	return p.checkPath(rawPath, p.allowRoots, false)
}

// ResolveSnapshotDir authorizes and resolves the snapshot store directory for snapshot/compare/trend tools.
func (p *Policy) ResolveSnapshotDir(requested string) (string, error) {
	roots := p.snapshotRoots()
	if strings.TrimSpace(requested) != "" {
		return p.checkPath(requested, roots, false)
	}
	if p.snapshotRoot != nil {
		return p.snapshotRoot.abs, nil
	}
	def, err := snapshot.DefaultSnapshotDir("")
	if err != nil {
		return "", err
	}
	resolved, err := p.checkPath(def, roots, false)
	if err != nil {
		return "", clierr.Reasonf(
			clierr.KindRefused,
			"path_not_allowed",
			"default snapshot directory %q is outside --allow-dir; start binlogviz mcp with --snapshot-dir or pass an allowed snapshot_dir",
			def,
		)
	}
	return resolved, nil
}

// CheckSnapshotFile validates the snapshot name and ensures its backing JSON file does not escape the sandbox.
func (p *Policy) CheckSnapshotFile(snapshotDir, name string) error {
	if err := snapshot.ValidateName(name); err != nil {
		return err
	}
	path := filepath.Join(snapshotDir, name+".json")
	_, err := p.checkPath(path, p.snapshotRoots(), true)
	return err
}

// Acquire claims one heavy-analysis concurrency slot until the returned release func runs.
func (p *Policy) Acquire(ctx context.Context) (func(), error) {
	select {
	case p.sem <- struct{}{}:
		return func() { <-p.sem }, nil
	case <-ctx.Done():
		return nil, clierr.Errorf(clierr.KindError, "request canceled while waiting for execution slot: %w", ctx.Err())
	}
}

// CheckOutputBytes enforces the fail-closed response byte cap.
func (p *Policy) CheckOutputBytes(size int) error {
	if size <= p.maxOutputBytes {
		return nil
	}
	return clierr.WithDetails(
		clierr.KindResource,
		clierr.Errorf(
			clierr.KindResource,
			"MCP tool output (%d bytes) exceeds --max-output-bytes limit (%d bytes); narrow filters, lower top, or set diagnostics to off",
			size, p.maxOutputBytes,
		),
		map[string]any{
			"reason": "mcp_output_limit",
			"bytes":  size,
			"limit":  p.maxOutputBytes,
		},
	)
}

func (p *Policy) snapshotRoots() []allowedRoot {
	if p.snapshotRoot == nil {
		return p.allowRoots
	}
	out := make([]allowedRoot, 0, len(p.allowRoots)+1)
	out = append(out, p.allowRoots...)
	out = append(out, *p.snapshotRoot)
	return out
}

func (p *Policy) checkPath(rawPath string, roots []allowedRoot, rejectDevices bool) (string, error) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return "", clierr.New(clierr.KindUsage, "path must not be empty")
	}
	if strings.ContainsRune(trimmed, 0) {
		return "", pathNotAllowedError(rawPath)
	}
	if isStdinPath(trimmed) {
		return "", stdinNotAllowedError(rawPath)
	}

	abs, err := filepath.Abs(trimmed)
	if err != nil {
		return "", pathNotAllowedError(rawPath)
	}
	abs = filepath.Clean(abs)
	if isStdinPath(abs) {
		return "", stdinNotAllowedError(rawPath)
	}

	if !p.allowAnyPath && !containedLexically(roots, abs) {
		return "", pathNotAllowedError(rawPath)
	}

	realPath, err := resolveRealPath(abs, 0)
	if err != nil {
		return "", pathNotAllowedError(rawPath)
	}
	if isStdinPath(realPath) {
		return "", stdinNotAllowedError(rawPath)
	}
	if !p.allowAnyPath && !containedPhysically(roots, realPath) {
		return "", pathNotAllowedError(rawPath)
	}

	if rejectDevices {
		if info, statErr := os.Stat(realPath); statErr == nil {
			mode := info.Mode()
			if mode&(os.ModeNamedPipe|os.ModeCharDevice|os.ModeSocket) != 0 {
				return "", stdinNotAllowedError(rawPath)
			}
		}
	}
	return abs, nil
}

func resolveExistingDirRoot(flagName, dir string) (allowedRoot, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "resolve %s %q: %w", flagName, dir, err)
	}
	abs = filepath.Clean(abs)
	info, err := os.Stat(abs)
	if err != nil {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "%s %q: %w", flagName, dir, err)
	}
	if !info.IsDir() {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "%s %q is not a directory", flagName, dir)
	}
	realPath, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "resolve symlinks for %s %q: %w", flagName, dir, err)
	}
	return allowedRoot{abs: abs, real: filepath.Clean(realPath)}, nil
}

func resolveSnapshotDirRoot(dir string) (allowedRoot, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "resolve --snapshot-dir %q: %w", dir, err)
	}
	abs = filepath.Clean(abs)
	if info, statErr := os.Stat(abs); statErr == nil && !info.IsDir() {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "--snapshot-dir %q is not a directory", dir)
	}
	realPath, err := resolveRealPath(abs, 0)
	if err != nil {
		return allowedRoot{}, clierr.Errorf(clierr.KindInput, "resolve --snapshot-dir %q: %w", dir, err)
	}
	return allowedRoot{abs: abs, real: realPath}, nil
}

func resolveRealPath(abs string, depth int) (string, error) {
	if depth > maxSymlinkDepth {
		return "", clierr.New(clierr.KindRefused, "too many symlinks")
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved), nil
	}
	if info, lerr := os.Lstat(abs); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
		target, rerr := os.Readlink(abs)
		if rerr != nil {
			return "", rerr
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(abs), target)
		}
		return resolveRealPath(filepath.Clean(target), depth+1)
	}
	parent := filepath.Dir(abs)
	if parent == abs {
		return abs, nil
	}
	resolvedParent, err := resolveRealPath(parent, depth)
	if err != nil {
		return "", err
	}
	return filepath.Join(resolvedParent, filepath.Base(abs)), nil
}

func containedLexically(roots []allowedRoot, abs string) bool {
	for _, root := range roots {
		if withinRoot(root.abs, abs) || withinRoot(root.real, abs) {
			return true
		}
	}
	return false
}

func containedPhysically(roots []allowedRoot, realPath string) bool {
	for _, root := range roots {
		if withinRoot(root.real, realPath) {
			return true
		}
	}
	return false
}

func withinRoot(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func isStdinPath(raw string) bool {
	if raw == "-" {
		return true
	}
	clean := filepath.Clean(raw)
	switch clean {
	case "/dev/stdin", "/dev/fd/0", "/proc/self/fd/0":
		return true
	}
	return strings.HasPrefix(clean, "/proc/") && strings.HasSuffix(clean, "/fd/0")
}

func pathNotAllowedError(path string) error {
	return clierr.Reasonf(
		clierr.KindRefused,
		"path_not_allowed",
		"path %q is outside the allowed directories configured via --allow-dir",
		path,
	)
}

func stdinNotAllowedError(path string) error {
	return clierr.Reasonf(
		clierr.KindRefused,
		"stdin_not_allowed",
		"stdin or non-regular device input %q is not allowed in MCP mode",
		path,
	)
}

// FormatToolError encodes err as a single redacted structured JSON error document matching clierr.JSONLine.
func FormatToolError(err error) string {
	kind, details := clierr.Of(err)
	msg := redactErrorText(err.Error())
	return strings.TrimSpace(string(clierr.JSONLine(kind, clierr.Code(kind), msg, details)))
}

func redactErrorText(msg string) string {
	msg = redact.Credentials(msg)
	if pw := os.Getenv("BINLOGVIZ_MYSQL_PASSWORD"); pw != "" {
		msg = strings.ReplaceAll(msg, pw, "<secret>")
	}
	return msg
}
