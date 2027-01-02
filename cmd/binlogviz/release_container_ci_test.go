package binlogviz

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type containerWorkflow struct {
	Permissions map[string]string          `yaml:"permissions"`
	Jobs        map[string]containerJobDef `yaml:"jobs"`
}

type containerJobDef struct {
	Name            string              `yaml:"name"`
	Needs           yaml.Node           `yaml:"needs"`
	RunsOn          string              `yaml:"runs-on"`
	TimeoutMinutes  int                 `yaml:"timeout-minutes"`
	If              string              `yaml:"if"`
	ContinueOnError bool                `yaml:"continue-on-error"`
	Permissions     map[string]string   `yaml:"permissions"`
	Steps           []containerStepSpec `yaml:"steps"`
}

type containerStepSpec struct {
	ID              string            `yaml:"id"`
	Name            string            `yaml:"name"`
	If              string            `yaml:"if"`
	Uses            string            `yaml:"uses"`
	Run             string            `yaml:"run"`
	ContinueOnError bool              `yaml:"continue-on-error"`
	Env             map[string]string `yaml:"env"`
	With            map[string]string `yaml:"with"`
}

// The container image must stay minimal, non-root, and read-only friendly,
// with a release stage for pre-verified Linux binaries and source as the
// default final stage for local builds.
func TestContainerDockerfileRuntimeAndTargets(t *testing.T) {
	root := repoRoot(t)
	dockerfile := readContainerFile(t, filepath.Join(root, "Dockerfile"))
	dockerignore := readContainerFile(t, filepath.Join(root, ".dockerignore"))

	for _, want := range []string{
		"FROM gcr.io/distroless/static-debian12:nonroot AS runtime",
		"WORKDIR /work",
		"USER nonroot:nonroot",
		`ENTRYPOINT ["/usr/local/bin/binlogviz"]`,
		"org.opencontainers.image.title=",
		"org.opencontainers.image.description=",
		"org.opencontainers.image.source=",
		"org.opencontainers.image.licenses=",
		"org.opencontainers.image.version=",
		"org.opencontainers.image.revision=",
		"FROM runtime AS release",
		"ARG TARGETARCH",
		"${TARGETARCH}/binlogviz /usr/local/bin/binlogviz",
		"FROM golang:1.26.10-bookworm AS builder",
		"CGO_ENABLED=0",
		"go build -buildvcs=false -trimpath",
		"FROM runtime AS source",
		"/out/binlogviz /usr/local/bin/binlogviz",
	} {
		if !strings.Contains(dockerfile, want) {
			t.Errorf("Dockerfile is missing %q", want)
		}
	}
	for _, banned := range []string{"distroless/cc-", "CGO_ENABLED=1", "-static-libstdc++", "-static-libgcc", "-linkmode external"} {
		if strings.Contains(dockerfile, banned) {
			t.Errorf("Dockerfile must remain pure Go without %q", banned)
		}
	}

	stageMatches := regexp.MustCompile(`(?m)^FROM\s+\S+\s+AS\s+(\S+)\s*$`).FindAllStringSubmatch(dockerfile, -1)
	if len(stageMatches) < 4 {
		t.Fatalf("Dockerfile has %d named stages, want at least 4 (runtime, release, builder, source)", len(stageMatches))
	}
	if last := stageMatches[len(stageMatches)-1][1]; last != "source" {
		t.Errorf("Dockerfile final stage is %q, want %q so local docker build . builds from source", last, "source")
	}

	for _, want := range []string{"*", "!go.mod", "!go.sum", "!main.go", "!cmd/", "!internal/"} {
		if !strings.Contains(dockerignore, want) {
			t.Errorf(".dockerignore is missing %q", want)
		}
	}
}

// Every container smoke invocation must run read-only, reject root images,
// verify mcp --allow-dir . --list-tools outputs the 8-tool JSON catalog, and
// verify removed --detail-store exits 3 as an unknown flag.
func TestContainerSmokeScriptEnforcesReadOnlyAndPureGoContract(t *testing.T) {
	path := filepath.Join(repoRoot(t), "scripts", "container_smoke.sh")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Errorf("scripts/container_smoke.sh must be executable, mode is %04o", info.Mode().Perm())
	}

	script := readContainerFile(t, path)
	for _, want := range []string{
		"set -euo pipefail",
		"docker image inspect",
		"{{.Config.User}}",
		"version --format json",
		"BINLOGVIZ_SMOKE_EXPECT_COMMIT",
		"analyze /work/minimal.binlog",
		"analyze -",
		"--tz Asia/Shanghai --format json",
		"+08:00",
		"mcp --allow-dir . --list-tools",
		"analyze_binlog",
		"--detail-store none",
		"--detail-store duckdb",
		"unknown flag: --detail-store",
		"--tmpfs /tmp",
		"TMPDIR=/tmp",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("scripts/container_smoke.sh is missing %q", want)
		}
	}

	runLines := regexp.MustCompile(`(?m)^docker run\b.*$`).FindAllString(script, -1)
	if len(runLines) < 7 {
		t.Fatalf("scripts/container_smoke.sh has %d docker run checks, want at least 7", len(runLines))
	}
	for _, line := range runLines {
		if !strings.Contains(line, "--rm") || !strings.Contains(line, "--read-only") {
			t.Errorf("every docker run in container_smoke.sh must pass --rm --read-only, got %q", line)
		}
	}
}

// CI must build and smoke-test the default container image on every run
// without continue-on-error or conditional skipping.
func TestContainerSmokeCIJobCannotBeSilenced(t *testing.T) {
	wf := parseContainerWorkflow(t, ".github/workflows/ci.yml")
	job, ok := wf.Jobs["container-smoke"]
	if !ok {
		t.Fatal("ci.yml is missing the container-smoke job")
	}
	if job.If != "" || job.ContinueOnError {
		t.Fatal("ci.yml container-smoke job must run unconditionally and propagate failures")
	}
	if job.RunsOn != "ubuntu-latest" || job.TimeoutMinutes <= 0 {
		t.Errorf("container-smoke must run on ubuntu-latest with an explicit timeout, got runs-on=%q timeout=%d", job.RunsOn, job.TimeoutMinutes)
	}

	var hasCheckout, hasBuild, hasSmoke bool
	for _, step := range job.Steps {
		if step.If != "" || step.ContinueOnError {
			t.Errorf("container-smoke step %q must not skip or continue-on-error", step.Name)
		}
		if step.Uses == "actions/checkout@v7" {
			hasCheckout = true
		}
		if strings.Contains(step.Run, "docker build") &&
			strings.Contains(step.Run, "COMMIT=${GITHUB_SHA}") &&
			strings.Contains(step.Run, "git log") &&
			strings.Contains(step.Run, "binlogviz:ci-smoke") {
			hasBuild = true
		}
		if strings.Contains(step.Run, "bash scripts/container_smoke.sh binlogviz:ci-smoke") &&
			step.Env["BINLOGVIZ_SMOKE_EXPECT_COMMIT"] == "${{ github.sha }}" {
			hasSmoke = true
		}
	}
	if !hasCheckout || !hasBuild || !hasSmoke {
		t.Fatalf("container-smoke job incomplete: checkout=%v build=%v smoke=%v", hasCheckout, hasBuild, hasSmoke)
	}
}

// Release container publishing must wait for build, scope packages: write to
// the container job only, smoke-test before pushing, use Node 24 Docker
// actions, and publish exclusively on version tag pushes.
const releaseTagPushGate = "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')"

func TestReleaseContainerPublishJobContract(t *testing.T) {
	raw := readContainerFile(t, filepath.Join(repoRoot(t), ".github", "workflows", "release.yml"))
	wf := parseContainerWorkflow(t, ".github/workflows/release.yml")

	if wf.Permissions["contents"] != "read" || len(wf.Permissions) != 1 {
		t.Errorf("release.yml top-level permissions must stay minimal (contents: read only), got %v", wf.Permissions)
	}

	releaseJob, ok := wf.Jobs["release"]
	if !ok {
		t.Fatal("release.yml is missing the release job")
	}
	if strings.TrimSpace(releaseJob.If) != releaseTagPushGate {
		t.Errorf("release.yml release job must be gated by %q, got %q", releaseTagPushGate, releaseJob.If)
	}

	job, ok := wf.Jobs["container"]
	if !ok {
		t.Fatal("release.yml is missing the container job")
	}
	if !slices.Contains(decodeJobNeeds(t, job.Needs), "build") {
		t.Fatal("release.yml container job must need build")
	}
	if job.If != "" || job.ContinueOnError {
		t.Fatal("release.yml container job must not set a job-level if or continue-on-error")
	}
	if strings.Contains(ciJob(t, raw, "container"), "if: always()") {
		t.Fatal("release.yml container job must not use if: always()")
	}
	if job.Permissions["contents"] != "read" ||
		job.Permissions["packages"] != "write" ||
		job.Permissions["id-token"] != "write" ||
		job.Permissions["attestations"] != "write" {
		t.Errorf("release.yml container job permissions must include contents: read, packages: write, id-token: write, attestations: write; got %v", job.Permissions)
	}

	assertReleaseContainerSteps(t, job.Steps)
}

type releaseContainerSeen struct {
	actions       map[string]bool
	amd64Download bool
	arm64Download bool
	staged        bool
	localBuild    bool
	smokeRun      bool
	ghcrLogin     bool
	metadata      bool
	multiArchPush bool
	imageAttest   bool
	smokeIdx      int
	firstPushIdx  int
	attestIdx     int
}

func assertReleaseContainerSteps(t *testing.T, steps []containerStepSpec) {
	t.Helper()

	allowedDockerActions := map[string]bool{
		"docker/setup-buildx-action@v4": true,
		"docker/login-action@v4":        true,
		"docker/metadata-action@v6":     true,
		"docker/build-push-action@v7":   true,
	}

	seen := &releaseContainerSeen{
		actions:      map[string]bool{},
		smokeIdx:     -1,
		firstPushIdx: -1,
		attestIdx:    -1,
	}

	for i, step := range steps {
		if step.ContinueOnError {
			t.Errorf("release.yml container step %q must not continue-on-error", step.Name)
		}
		inspectReleaseContainerStep(t, i, step, releaseTagPushGate, allowedDockerActions, seen)
	}

	for action := range allowedDockerActions {
		if !seen.actions[action] {
			t.Errorf("release.yml container job must use %s", action)
		}
	}
	if !seen.amd64Download || !seen.arm64Download || !seen.staged {
		t.Errorf("release.yml container job must download and stage both Linux artifacts: amd64=%v arm64=%v staged=%v", seen.amd64Download, seen.arm64Download, seen.staged)
	}
	if !seen.localBuild || !seen.smokeRun {
		t.Errorf("release.yml container job must build and smoke-test linux/amd64 locally: build=%v smoke=%v", seen.localBuild, seen.smokeRun)
	}
	if !seen.ghcrLogin || !seen.metadata || !seen.multiArchPush || !seen.imageAttest {
		t.Errorf("release.yml container job must publish and attest multi-arch image to ghcr.io: login=%v meta=%v push=%v attest=%v", seen.ghcrLogin, seen.metadata, seen.multiArchPush, seen.imageAttest)
	}
	if seen.smokeIdx < 0 || seen.firstPushIdx < 0 || seen.smokeIdx > seen.firstPushIdx {
		t.Errorf("release.yml container job must run container_smoke.sh before pushing: smokeIdx=%d pushIdx=%d", seen.smokeIdx, seen.firstPushIdx)
	}
	if seen.attestIdx <= seen.firstPushIdx {
		t.Errorf("release.yml container job must attest image provenance after pushing: pushIdx=%d attestIdx=%d", seen.firstPushIdx, seen.attestIdx)
	}
}

func inspectReleaseContainerStep(t *testing.T, idx int, step containerStepSpec, tagGate string, allowedDockerActions map[string]bool, seen *releaseContainerSeen) {
	t.Helper()

	if strings.HasPrefix(step.Uses, "docker/") {
		if !allowedDockerActions[step.Uses] {
			t.Errorf("release.yml container step %q uses unapproved Docker action %q", step.Name, step.Uses)
		}
		seen.actions[step.Uses] = true
	}

	switch step.Uses {
	case "actions/download-artifact@v8":
		if step.With["name"] == "dist-linux-amd64" {
			seen.amd64Download = true
		}
		if step.With["name"] == "dist-linux-arm64" {
			seen.arm64Download = true
		}
	case "docker/login-action@v4":
		assertTagGatedStep(t, step, tagGate)
		if step.With["registry"] == "ghcr.io" && strings.Contains(step.With["password"], "GITHUB_TOKEN") {
			seen.ghcrLogin = true
		}
	case "docker/metadata-action@v6":
		assertTagGatedStep(t, step, tagGate)
		if strings.Contains(step.With["images"], "ghcr.io/fanduzi/binlogviz") &&
			strings.Contains(step.With["tags"], "v{{version}}") &&
			strings.Contains(step.With["tags"], "v{{major}}.{{minor}}") {
			seen.metadata = true
		}
	case "docker/build-push-action@v7":
		inspectBuildPushStep(t, idx, step, tagGate, seen)
	case "actions/attest@v4":
		assertTagGatedStep(t, step, tagGate)
		if step.With["subject-name"] == "ghcr.io/fanduzi/binlogviz" &&
			step.With["subject-digest"] == "${{ steps.push.outputs.digest }}" &&
			step.With["push-to-registry"] == "true" {
			seen.imageAttest = true
			seen.attestIdx = idx
		}
	}

	if strings.Contains(step.Run, "amd64") && strings.Contains(step.Run, "arm64") && strings.Contains(step.Run, "tar -xzf") {
		seen.staged = true
	}
	if strings.Contains(step.Run, "bash scripts/container_smoke.sh binlogviz:release-smoke") &&
		step.Env["BINLOGVIZ_SMOKE_EXPECT_COMMIT"] == "${{ github.sha }}" {
		seen.smokeRun = true
		seen.smokeIdx = idx
	}
}

func inspectBuildPushStep(t *testing.T, idx int, step containerStepSpec, tagGate string, seen *releaseContainerSeen) {
	t.Helper()
	if step.With["push"] == "true" {
		assertTagGatedStep(t, step, tagGate)
		if seen.firstPushIdx < 0 {
			seen.firstPushIdx = idx
		}
		if step.ID == "push" &&
			step.With["target"] == "release" &&
			step.With["platforms"] == "linux/amd64,linux/arm64" &&
			step.With["sbom"] == "true" &&
			step.With["provenance"] == "mode=max" &&
			strings.Contains(step.With["tags"], "steps.meta.outputs.tags") {
			seen.multiArchPush = true
		}
		return
	}
	if step.With["target"] == "release" &&
		step.With["platforms"] == "linux/amd64" &&
		step.With["load"] == "true" &&
		step.With["tags"] == "binlogviz:release-smoke" {
		seen.localBuild = true
	}
}

func assertTagGatedStep(t *testing.T, step containerStepSpec, wantIf string) {
	t.Helper()
	if strings.TrimSpace(step.If) != wantIf {
		t.Errorf("release.yml container step %q must be gated by %q, got %q", step.Name, wantIf, step.If)
	}
}

// Manual workflow_dispatch runs can target an existing v* tag as well as a
// branch; both GitHub Release publication and GHCR pushes must stay skipped
// unless the event is an actual push of a refs/tags/v* ref.
func TestReleasePublishGateBlocksManualTagDispatch(t *testing.T) {
	wf := parseContainerWorkflow(t, ".github/workflows/release.yml")

	gates := map[string]string{
		"job release": strings.TrimSpace(wf.Jobs["release"].If),
	}
	for _, name := range []string{
		"Publish GitHub Release",
		"Attest build provenance for release artifacts",
		"Attest SPDX SBOM for release artifacts",
		"Sync Homebrew tap cask",
	} {
		step := findWorkflowStep(t, wf.Jobs["release"].Steps, name)
		gates["release step "+name] = strings.TrimSpace(step.If)
	}
	for _, name := range []string{
		"Log in to GitHub Container Registry",
		"Compute container tags and labels",
		"Build and push multi-arch container image to GHCR",
		"Attest container image provenance",
	} {
		step := findWorkflowStep(t, wf.Jobs["container"].Steps, name)
		gates["container step "+name] = strings.TrimSpace(step.If)
	}

	cases := []struct {
		name      string
		eventName string
		ref       string
		want      bool
	}{
		{name: "version tag push", eventName: "push", ref: "refs/tags/v0.48.0", want: true},
		{name: "manual dispatch on tag", eventName: "workflow_dispatch", ref: "refs/tags/v0.48.0", want: false},
		{name: "manual dispatch on main", eventName: "workflow_dispatch", ref: "refs/heads/main", want: false},
		{name: "manual dispatch on slash branch", eventName: "workflow_dispatch", ref: "refs/heads/release/v0.49.0", want: false},
		{name: "branch push", eventName: "push", ref: "refs/heads/main", want: false},
		{name: "non-version tag push", eventName: "push", ref: "refs/tags/notes", want: false},
	}

	for target, expr := range gates {
		if expr != releaseTagPushGate {
			t.Errorf("%s if = %q, want %q", target, expr, releaseTagPushGate)
		}
		for _, tc := range cases {
			if got := evalReleaseGateExpr(t, expr, tc.eventName, tc.ref); got != tc.want {
				t.Errorf("%s (%s: %s %s) = %v, want %v", target, tc.name, tc.eventName, tc.ref, got, tc.want)
			}
		}
	}

	if !evalReleaseGateExpr(t, "startsWith(github.ref, 'refs/tags/v')", "workflow_dispatch", "refs/tags/v0.48.0") {
		t.Fatal("negative control: ref-only gate must admit manual tag dispatch so the test proves event_name is required")
	}
}

// Branch validation runs (including branches with slashes like release/v0.49.0)
// must use a slash-safe version token in every archive and container staging
// step while preserving GITHUB_REF_NAME#v for real tag runs.
func TestReleaseBranchArchiveVersionIsSlashSafe(t *testing.T) {
	raw := readContainerFile(t, filepath.Join(repoRoot(t), ".github", "workflows", "release.yml"))
	wf := parseContainerWorkflow(t, ".github/workflows/release.yml")
	targets := []struct {
		job   string
		step  string
		ciVer string
	}{
		{job: "build", step: "Build archive", ciVer: `VERSION="ci-${GITHUB_SHA}"`},
		{job: "package-linux", step: "Build Linux deb and rpm packages", ciVer: `VERSION="0.0.0-ci.${GITHUB_SHA:0:12}"`},
		{job: "sbom", step: "Prepare SPDX SBOM output path", ciVer: `VERSION="ci-${GITHUB_SHA}"`},
		{job: "container", step: "Stage pre-verified Linux binaries", ciVer: `VERSION="ci-${GITHUB_SHA}"`},
	}

	for _, target := range targets {
		step := findWorkflowStep(t, wf.Jobs[target.job].Steps, target.step)
		for _, want := range []string{
			`if [[ "${GITHUB_REF_TYPE:-}" == "tag" ]]; then`,
			`VERSION="${GITHUB_REF_NAME#v}"`,
			target.ciVer,
		} {
			if !strings.Contains(step.Run, want) {
				t.Errorf("release.yml %s/%q missing %q", target.job, target.step, want)
			}
		}
	}

	buildStep := findWorkflowStep(t, wf.Jobs["build"].Steps, "Build archive")
	for _, want := range []string{"CGO_ENABLED=0", "-buildvcs=false -trimpath", "readelf -d dist/binlogviz"} {
		if !strings.Contains(buildStep.Run, want) {
			t.Errorf("release.yml build/Build archive missing %q", want)
		}
	}
	for _, banned := range []string{"manylinux2014", "CGO_ENABLED=1", "-static-libstdc++", "-static-libgcc"} {
		if strings.Contains(raw, banned) {
			t.Errorf("release.yml must remain pure Go without %q", banned)
		}
	}
}

func findWorkflowStep(t *testing.T, steps []containerStepSpec, name string) containerStepSpec {
	t.Helper()
	for _, step := range steps {
		if step.Name == name {
			return step
		}
	}
	t.Fatalf("release.yml is missing step %q", name)
	return containerStepSpec{}
}

func evalReleaseGateExpr(t *testing.T, expr, eventName, ref string) bool {
	t.Helper()
	for _, part := range strings.Split(expr, "&&") {
		clause := strings.TrimSpace(part)
		switch {
		case strings.HasPrefix(clause, "github.event_name == '") && strings.HasSuffix(clause, "'"):
			want := strings.TrimSuffix(strings.TrimPrefix(clause, "github.event_name == '"), "'")
			if eventName != want {
				return false
			}
		case strings.HasPrefix(clause, "startsWith(github.ref, '") && strings.HasSuffix(clause, "')"):
			prefix := strings.TrimSuffix(strings.TrimPrefix(clause, "startsWith(github.ref, '"), "')")
			if !strings.HasPrefix(ref, prefix) {
				return false
			}
		default:
			t.Fatalf("unexpected release gate clause %q in %q", clause, expr)
		}
	}
	return true
}

func parseContainerWorkflow(t *testing.T, relPath string) containerWorkflow {
	t.Helper()
	body := readContainerFile(t, filepath.Join(repoRoot(t), filepath.FromSlash(relPath)))
	var wf containerWorkflow
	if err := yaml.Unmarshal([]byte(body), &wf); err != nil {
		t.Fatalf("%s: %v", relPath, err)
	}
	return wf
}

func decodeJobNeeds(t *testing.T, node yaml.Node) []string {
	t.Helper()
	switch node.Kind {
	case yaml.ScalarNode:
		return []string{node.Value}
	case yaml.SequenceNode:
		var out []string
		if err := node.Decode(&out); err != nil {
			t.Fatalf("decode needs: %v", err)
		}
		return out
	default:
		return nil
	}
}

func readContainerFile(t *testing.T, path string) string {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}
