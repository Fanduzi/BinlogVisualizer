#!/usr/bin/env bash
set -euo pipefail

binary="${1:-}"
archive="${2:-}"
if [[ -z "${binary}" || -z "${archive}" ]]; then
  echo "usage: pack_release_archive.sh <binary> <archive.tar.gz>" >&2
  exit 1
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"

if [[ ! -f "${binary}" ]]; then
  echo "missing binary: ${binary}" >&2
  exit 1
fi

binary_dir="$(cd -- "$(dirname -- "${binary}")" && pwd)"
binary="${binary_dir}/$(basename -- "${binary}")"

sample="${repo_root}/cmd/binlogviz/testdata/minimal.binlog"
discovery_sample="${repo_root}/cmd/binlogviz/testdata/sample-binlog/mysql-bin.000001"
plan="${repo_root}/scripts/release-incident.yaml"
readme="${repo_root}/README.md"
readme_zh="${repo_root}/README_ZH.md"
license="${repo_root}/LICENSE"
guide="${repo_root}/docs/agents/USING-BINLOGVIZ.md"
guide_zh="${repo_root}/docs/agents/USING-BINLOGVIZ.zh-CN.md"
skills_readme="${repo_root}/skills/README.md"
skill_doc="${repo_root}/skills/binlogviz/SKILL.md"
skill_exit_codes="${repo_root}/skills/binlogviz/references/exit-codes.md"

for extra in "${sample}" "${discovery_sample}" "${plan}" "${readme}" "${readme_zh}" "${license}" "${guide}" "${guide_zh}" "${skills_readme}" "${skill_doc}" "${skill_exit_codes}"; do
  if [[ ! -f "${extra}" ]]; then
    echo "missing extra file: ${extra}" >&2
    exit 1
  fi
done

archive_dir="$(dirname -- "${archive}")"
mkdir -p "${archive_dir}"
archive_dir="$(cd -- "${archive_dir}" && pwd)"
archive="${archive_dir}/$(basename -- "${archive}")"

staging="$(mktemp -d)"
trap 'rm -rf "${staging}"' EXIT

mkdir -p "${staging}/testdata/sample-binlog" "${staging}/docs/agents" "${staging}/docs/schema" \
  "${staging}/docs/reference" "${staging}/docs/recipe" "${staging}/docs/concept" \
  "${staging}/skills/binlogviz/references"
cp "${binary}" "${staging}/binlogviz"
chmod +x "${staging}/binlogviz"
cp "${sample}" "${staging}/testdata/minimal.binlog"
cp "${discovery_sample}" "${staging}/testdata/sample-binlog/mysql-bin.000001"
cp "${plan}" "${staging}/incident.yaml"
cp "${readme}" "${staging}/README.md"
cp "${readme_zh}" "${staging}/README_ZH.md"
cp "${license}" "${staging}/LICENSE"
cp "${guide}" "${staging}/docs/agents/USING-BINLOGVIZ.md"
cp "${guide_zh}" "${staging}/docs/agents/USING-BINLOGVIZ.zh-CN.md"
cp "${repo_root}/docs/reference/analyze-behavior.md" "${staging}/docs/reference/analyze-behavior.md"
cp "${repo_root}/docs/reference/analyze-behavior.zh-CN.md" "${staging}/docs/reference/analyze-behavior.zh-CN.md"
cp "${repo_root}/docs/recipe/flashback.md" "${staging}/docs/recipe/flashback.md"
cp "${repo_root}/docs/recipe/flashback.zh-CN.md" "${staging}/docs/recipe/flashback.zh-CN.md"
cp "${repo_root}/docs/recipe/compare-trend-workflow.md" "${staging}/docs/recipe/compare-trend-workflow.md"
cp "${repo_root}/docs/recipe/compare-trend-workflow.zh-CN.md" "${staging}/docs/recipe/compare-trend-workflow.zh-CN.md"
cp "${repo_root}/docs/concept/architecture.md" "${staging}/docs/concept/architecture.md"
cp "${repo_root}/docs/concept/architecture.zh-CN.md" "${staging}/docs/concept/architecture.zh-CN.md"
cp "${repo_root}/docs/schema/analyze.json" "${staging}/docs/schema/analyze.json"
cp "${repo_root}/docs/schema/flashback-plan.json" "${staging}/docs/schema/flashback-plan.json"
cp "${repo_root}/docs/schema/redo-plan.json" "${staging}/docs/schema/redo-plan.json"
cp "${repo_root}/docs/schema/compare.json" "${staging}/docs/schema/compare.json"
cp "${repo_root}/docs/schema/trend.json" "${staging}/docs/schema/trend.json"
cp "${repo_root}/docs/schema/snapshot-list.json" "${staging}/docs/schema/snapshot-list.json"
cp "${repo_root}/docs/schema/snapshot-show.json" "${staging}/docs/schema/snapshot-show.json"
cp "${repo_root}/docs/schema/workflow-validate.json" "${staging}/docs/schema/workflow-validate.json"
cp "${repo_root}/docs/schema/workflow-describe.json" "${staging}/docs/schema/workflow-describe.json"
cp "${repo_root}/docs/schema/workflow-status.json" "${staging}/docs/schema/workflow-status.json"
cp "${repo_root}/docs/schema/workflow-clean.json" "${staging}/docs/schema/workflow-clean.json"
cp "${repo_root}/docs/schema/workflow-export.json" "${staging}/docs/schema/workflow-export.json"
cp "${repo_root}/docs/schema/version.json" "${staging}/docs/schema/version.json"
cp "${repo_root}/docs/schema/flashback-verify.json" "${staging}/docs/schema/flashback-verify.json"
cp "${skills_readme}" "${staging}/skills/README.md"
cp "${skill_doc}" "${staging}/skills/binlogviz/SKILL.md"
cp "${skill_exit_codes}" "${staging}/skills/binlogviz/references/exit-codes.md"

tar -C "${staging}" -czf "${archive}" binlogviz testdata incident.yaml README.md README_ZH.md LICENSE docs skills
