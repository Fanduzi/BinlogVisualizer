package binlogviz

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type nfpmConfigSpec struct {
	Name        string            `yaml:"name"`
	Arch        string            `yaml:"arch"`
	Platform    string            `yaml:"platform"`
	Version     string            `yaml:"version"`
	Section     string            `yaml:"section"`
	Priority    string            `yaml:"priority"`
	Maintainer  string            `yaml:"maintainer"`
	Homepage    string            `yaml:"homepage"`
	License     string            `yaml:"license"`
	Description string            `yaml:"description"`
	Contents    []nfpmContentSpec `yaml:"contents"`
}

type nfpmContentSpec struct {
	Src      string `yaml:"src"`
	Dst      string `yaml:"dst"`
	Expand   bool   `yaml:"expand"`
	FileInfo struct {
		Mode int `yaml:"mode"`
	} `yaml:"file_info"`
}

// Linux .deb/.rpm packaging, SPDX 2.3 SBOM generation, 10-asset checksums, and
// GitHub Artifact Attestations must stay wired across nfpm, smoke, ci, and release.
func TestReleasePackagesAndSupplyChainContract(t *testing.T) {
	root := repoRoot(t)
	assertNFPMConfigContract(t, root)
	assertPackageSmokeScriptContract(t, root)
	assertReleasePackagesWorkflowContract(t, root)
	assertCIPackageSmokeContract(t)
}

func assertNFPMConfigContract(t *testing.T, root string) {
	t.Helper()
	raw := readContainerFile(t, filepath.Join(root, "packaging", "nfpm.yaml"))
	var cfg nfpmConfigSpec
	if err := yaml.Unmarshal([]byte(raw), &cfg); err != nil {
		t.Fatalf("packaging/nfpm.yaml: %v", err)
	}
	checks := [][3]string{
		{"name", cfg.Name, "binlogviz"},
		{"arch", cfg.Arch, "${ARCH}"},
		{"platform", cfg.Platform, "linux"},
		{"version", cfg.Version, "${VERSION}"},
		{"section", cfg.Section, "database"},
		{"priority", cfg.Priority, "optional"},
		{"maintainer", cfg.Maintainer, "Fan() <18501341937@163.com>"},
		{"homepage", cfg.Homepage, "https://github.com/Fanduzi/BinlogVisualizer"},
		{"license", cfg.License, "Apache-2.0"},
	}
	for _, c := range checks {
		if c[1] != c[2] {
			t.Errorf("packaging/nfpm.yaml %s = %q, want %q", c[0], c[1], c[2])
		}
	}
	if strings.TrimSpace(cfg.Description) == "" {
		t.Error("packaging/nfpm.yaml description must not be empty")
	}

	assertNFPMContents(t, root, cfg.Contents)
	assertGoReleaserNFPMConfig(t, root)
}

func assertNFPMContents(t *testing.T, root string, contents []nfpmContentSpec) {
	t.Helper()
	wantDst := map[string]string{
		"${BIN_PATH}":                               "/usr/bin/binlogviz",
		"LICENSE":                                   "/usr/share/licenses/binlogviz/LICENSE",
		"README.md":                                 "/usr/share/doc/binlogviz/README.md",
		"README_ZH.md":                              "/usr/share/doc/binlogviz/README_ZH.md",
		"COMPATIBILITY.md":                          "/usr/share/doc/binlogviz/COMPATIBILITY.md",
		"docs/agents/USING-BINLOGVIZ.md":            "/usr/share/doc/binlogviz/USING-BINLOGVIZ.md",
		"docs/agents/USING-BINLOGVIZ.zh-CN.md":      "/usr/share/doc/binlogviz/USING-BINLOGVIZ.zh-CN.md",
		"docs/schema/*.json":                        "/usr/share/doc/binlogviz/schema/",
		"skills/README.md":                          "/usr/share/doc/binlogviz/skills/README.md",
		"skills/binlogviz/SKILL.md":                 "/usr/share/doc/binlogviz/skills/binlogviz/SKILL.md",
		"skills/binlogviz/references/exit-codes.md": "/usr/share/doc/binlogviz/skills/binlogviz/references/exit-codes.md",
	}
	gotDst := map[string]nfpmContentSpec{}
	for _, item := range contents {
		gotDst[item.Src] = item
	}
	for src, dst := range wantDst {
		item, ok := gotDst[src]
		if !ok {
			t.Errorf("packaging/nfpm.yaml contents missing src %q", src)
			continue
		}
		if item.Dst != dst {
			t.Errorf("packaging/nfpm.yaml contents[%q].dst = %q, want %q", src, item.Dst, dst)
		}
		if src == "${BIN_PATH}" {
			if !item.Expand || item.FileInfo.Mode != 0o755 {
				t.Errorf("packaging/nfpm.yaml binary entry must set expand: true and mode 0755, got expand=%v mode=%04o", item.Expand, item.FileInfo.Mode)
			}
			continue
		}
		matches, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(src)))
		if err != nil || len(matches) == 0 {
			t.Errorf("packaging/nfpm.yaml content src %q matches no files in repo", src)
		}
	}
}

func assertGoReleaserNFPMConfig(t *testing.T, root string) {
	t.Helper()
	goreleaser := readContainerFile(t, filepath.Join(root, ".goreleaser.yml"))
	for _, want := range []string{
		"nfpms:",
		"package_name: binlogviz",
		"- deb",
		"- rpm",
		"bindir: /usr/bin",
		"/usr/share/licenses/binlogviz/LICENSE",
		"/usr/share/doc/binlogviz/COMPATIBILITY.md",
		"/usr/share/doc/binlogviz/schema/",
		"/usr/share/doc/binlogviz/skills/README.md",
		"/usr/share/doc/binlogviz/skills/binlogviz/SKILL.md",
		"/usr/share/doc/binlogviz/skills/binlogviz/references/exit-codes.md",
	} {
		if !strings.Contains(goreleaser, want) {
			t.Errorf(".goreleaser.yml missing nfpms setting %q", want)
		}
	}
}

func assertPackageSmokeScriptContract(t *testing.T, root string) {
	t.Helper()
	path := filepath.Join(root, "scripts", "package_smoke.sh")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm()&0o111 == 0 {
		t.Errorf("scripts/package_smoke.sh must be executable, mode is %04o", info.Mode().Perm())
	}
	script := readContainerFile(t, path)
	for _, want := range []string{
		"set -euo pipefail",
		"dpkg-deb --info",
		"dpkg-deb --contents",
		"dpkg-deb -x",
		"rpm -qpi",
		"rpm -qplv",
		"rpm2cpio",
		"cpio",
		"readelf -d",
		"(NEEDED)",
		"version --format json",
		"BINLOGVIZ_SMOKE_EXPECT_COMMIT",
		"/usr/bin/binlogviz",
		"/usr/share/licenses/binlogviz/LICENSE",
		"/usr/share/doc/binlogviz/COMPATIBILITY.md",
		"/usr/share/doc/binlogviz/schema/",
		"/usr/share/doc/binlogviz/skills/README.md",
		"/usr/share/doc/binlogviz/skills/binlogviz/SKILL.md",
		"/usr/share/doc/binlogviz/skills/binlogviz/references/exit-codes.md",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("scripts/package_smoke.sh missing %q", want)
		}
	}
}

func assertReleasePackagesWorkflowContract(t *testing.T, root string) {
	t.Helper()
	raw := readContainerFile(t, filepath.Join(root, ".github", "workflows", "release.yml"))
	wf := parseContainerWorkflow(t, ".github/workflows/release.yml")
	assertPackageLinuxJobContract(t, raw, wf)
	assertSBOMJobContract(t, raw, wf)
	assertReleaseAssetsAndAttestationsContract(t, wf)
}

func assertPackageLinuxJobContract(t *testing.T, raw string, wf containerWorkflow) {
	t.Helper()
	pkgJob, ok := wf.Jobs["package-linux"]
	if !ok {
		t.Fatal("release.yml is missing the package-linux job")
	}
	if !slices.Contains(decodeJobNeeds(t, pkgJob.Needs), "build") {
		t.Error("release.yml package-linux job must need build")
	}
	if pkgJob.RunsOn != "ubuntu-latest" || pkgJob.If != "" || pkgJob.ContinueOnError || strings.Contains(ciJob(t, raw, "package-linux"), "if: always()") {
		t.Error("release.yml package-linux job must run unconditionally on ubuntu-latest without continue-on-error")
	}
	installStep := findWorkflowStep(t, pkgJob.Steps, "Install nfpm and Linux package tools")
	for _, want := range []string{"NFPM_VERSION=", "NFPM_SHA256=", "sha256sum -c", "apt-get install -y rpm cpio"} {
		if !strings.Contains(installStep.Run, want) {
			t.Errorf("release.yml package-linux install step missing %q", want)
		}
	}
	buildPkgStep := findWorkflowStep(t, pkgJob.Steps, "Build Linux deb and rpm packages")
	for _, want := range []string{"nfpm package --config packaging/nfpm.yaml --packager deb", "--packager rpm", "amd64 arm64"} {
		if !strings.Contains(buildPkgStep.Run, want) {
			t.Errorf("release.yml package-linux build step missing %q", want)
		}
	}
	smokePkgStep := findWorkflowStep(t, pkgJob.Steps, "Smoke test Linux packages")
	if !strings.Contains(smokePkgStep.Run, "bash scripts/package_smoke.sh") || smokePkgStep.Env["BINLOGVIZ_SMOKE_EXPECT_COMMIT"] != "${{ github.sha }}" {
		t.Error("release.yml package-linux smoke step must run scripts/package_smoke.sh with BINLOGVIZ_SMOKE_EXPECT_COMMIT")
	}
	uploadPkgStep := findWorkflowStep(t, pkgJob.Steps, "Upload Linux packages")
	if uploadPkgStep.With["name"] != "dist-linux-packages" {
		t.Errorf("release.yml package-linux upload artifact name = %q, want dist-linux-packages", uploadPkgStep.With["name"])
	}
}

func assertSBOMJobContract(t *testing.T, raw string, wf containerWorkflow) {
	t.Helper()
	sbomJob, ok := wf.Jobs["sbom"]
	if !ok {
		t.Fatal("release.yml is missing the sbom job")
	}
	if !slices.Contains(decodeJobNeeds(t, sbomJob.Needs), "build") || sbomJob.RunsOn != "ubuntu-latest" || sbomJob.If != "" || sbomJob.ContinueOnError || strings.Contains(ciJob(t, raw, "sbom"), "if: always()") {
		t.Error("release.yml sbom job must run unconditionally on ubuntu-latest after build")
	}
	genSBOM := findWorkflowStep(t, sbomJob.Steps, "Generate SPDX 2.3 SBOM")
	if !strings.HasPrefix(genSBOM.Uses, "anchore/sbom-action@v") ||
		genSBOM.With["format"] != "spdx-json" ||
		genSBOM.With["upload-artifact"] != "false" ||
		genSBOM.With["upload-release-assets"] != "false" {
		t.Errorf("release.yml sbom generation step misconfigured: uses=%q with=%v", genSBOM.Uses, genSBOM.With)
	}
	valSBOM := findWorkflowStep(t, sbomJob.Steps, "Validate SPDX 2.3 SBOM")
	if !strings.Contains(valSBOM.Run, "SPDX-2.3") {
		t.Error("release.yml sbom validation step must assert SPDX-2.3")
	}
	uploadSBOM := findWorkflowStep(t, sbomJob.Steps, "Upload SPDX SBOM artifact")
	if uploadSBOM.With["name"] != "dist-sbom" {
		t.Errorf("release.yml sbom upload artifact name = %q, want dist-sbom", uploadSBOM.With["name"])
	}
}

func assertReleaseAssetsAndAttestationsContract(t *testing.T, wf containerWorkflow) {
	t.Helper()
	relJob := wf.Jobs["release"]
	relNeeds := decodeJobNeeds(t, relJob.Needs)
	for _, wantNeed := range []string{"build", "package-linux", "sbom", "validate-homebrew"} {
		if !slices.Contains(relNeeds, wantNeed) {
			t.Errorf("release.yml release job needs %v, missing %q", relNeeds, wantNeed)
		}
	}
	for _, perm := range []string{"contents", "id-token", "attestations"} {
		if relJob.Permissions[perm] != "write" {
			t.Errorf("release.yml release job permission %s = %q, want write", perm, relJob.Permissions[perm])
		}
	}
	collectStep := findWorkflowStep(t, relJob.Steps, "Collect artifacts, checksums, and release notes")
	for _, want := range []string{
		"binlogviz_${VERSION}_darwin_amd64.tar.gz",
		"binlogviz_${VERSION}_darwin_arm64.tar.gz",
		"binlogviz_${VERSION}_linux_amd64.tar.gz",
		"binlogviz_${VERSION}_linux_arm64.tar.gz",
		"binlogviz_${VERSION}_linux_amd64.deb",
		"binlogviz_${VERSION}_linux_arm64.deb",
		"binlogviz_${VERSION}_linux_amd64.rpm",
		"binlogviz_${VERSION}_linux_arm64.rpm",
		"binlogviz_${VERSION}_sbom.spdx.json",
		"binlogviz_${VERSION}_checksums.txt",
	} {
		if !strings.Contains(collectStep.Run, want) {
			t.Errorf("release.yml release collect step missing checksum entry %q", want)
		}
	}
	pubStep := findWorkflowStep(t, relJob.Steps, "Publish GitHub Release")
	for _, want := range []string{"release/*.tar.gz", "release/*.deb", "release/*.rpm", "release/*_sbom.spdx.json", "release/*_checksums.txt"} {
		if !strings.Contains(pubStep.With["files"], want) {
			t.Errorf("release.yml Publish GitHub Release missing files glob %q", want)
		}
	}
	provStep := findWorkflowStep(t, relJob.Steps, "Attest build provenance for release artifacts")
	if provStep.Uses != "actions/attest@v4" || provStep.With["sbom-path"] != "" {
		t.Errorf("release.yml provenance attestation must use actions/attest@v4 without sbom-path: uses=%q with=%v", provStep.Uses, provStep.With)
	}
	sbomAttestStep := findWorkflowStep(t, relJob.Steps, "Attest SPDX SBOM for release artifacts")
	if sbomAttestStep.Uses != "actions/attest@v4" || !strings.Contains(sbomAttestStep.With["sbom-path"], "_sbom.spdx.json") {
		t.Errorf("release.yml SBOM attestation must use actions/attest@v4 with sbom-path: uses=%q with=%v", sbomAttestStep.Uses, sbomAttestStep.With)
	}
	for _, st := range []containerStepSpec{provStep, sbomAttestStep} {
		for _, glob := range []string{"release/*.tar.gz", "release/*.deb", "release/*.rpm"} {
			if !strings.Contains(st.With["subject-path"], glob) {
				t.Errorf("release.yml step %q subject-path missing %q", st.Name, glob)
			}
		}
	}
}

func assertCIPackageSmokeContract(t *testing.T) {
	t.Helper()
	wf := parseContainerWorkflow(t, ".github/workflows/ci.yml")
	verify := wf.Jobs["verify"]
	buildPkg := findWorkflowStep(t, verify.Steps, "Build local Linux packages")
	for _, want := range []string{"packaging/nfpm.yaml", "--packager deb", "--packager rpm", "sha256sum -c"} {
		if !strings.Contains(buildPkg.Run, want) {
			t.Errorf("ci.yml verify Build local Linux packages missing %q", want)
		}
	}
	smokePkg := findWorkflowStep(t, verify.Steps, "Smoke test Linux packages")
	if !strings.Contains(smokePkg.Run, "bash scripts/package_smoke.sh") || smokePkg.Env["BINLOGVIZ_SMOKE_EXPECT_COMMIT"] != "${{ github.sha }}" {
		t.Error("ci.yml verify Smoke test Linux packages must run scripts/package_smoke.sh with BINLOGVIZ_SMOKE_EXPECT_COMMIT")
	}
}
