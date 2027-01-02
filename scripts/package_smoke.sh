#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "usage: package_smoke.sh <package.deb|package.rpm> [package...]" >&2
  exit 1
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"
fixture="${repo_root}/cmd/binlogviz/testdata/minimal.binlog"

case "$(uname -m)" in
  x86_64|amd64) host_arch="amd64" ;;
  aarch64|arm64) host_arch="arm64" ;;
  *) host_arch="$(uname -m)" ;;
esac

schema_files=()
shopt -s nullglob
for schema in "${repo_root}/docs/schema/"*.json; do
  schema_files+=("$(basename -- "${schema}")")
done
shopt -u nullglob
if [[ "${#schema_files[@]}" -eq 0 ]]; then
  echo "package_smoke: no schema files found under ${repo_root}/docs/schema" >&2
  exit 1
fi

required_paths=(
  "/usr/bin/binlogviz"
  "/usr/share/licenses/binlogviz/LICENSE"
  "/usr/share/doc/binlogviz/README.md"
  "/usr/share/doc/binlogviz/README_ZH.md"
  "/usr/share/doc/binlogviz/COMPATIBILITY.md"
  "/usr/share/doc/binlogviz/USING-BINLOGVIZ.md"
  "/usr/share/doc/binlogviz/USING-BINLOGVIZ.zh-CN.md"
  "/usr/share/doc/binlogviz/skills/README.md"
  "/usr/share/doc/binlogviz/skills/binlogviz/SKILL.md"
  "/usr/share/doc/binlogviz/skills/binlogviz/references/exit-codes.md"
)
for schema_name in "${schema_files[@]}"; do
  required_paths+=("/usr/share/doc/binlogviz/schema/${schema_name}")
done

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

normalize_pkg_version() {
  local raw="$1"
  # nfpm semver schema maps the first prerelease hyphen to '~' for both deb and rpm.
  printf '%s' "${raw/-/\~}"
}

verify_extracted_binary() {
  local bin="$1"
  local label="$2"

  if [[ ! -x "${bin}" ]]; then
    echo "package_smoke (${label}): expected executable binary at ${bin}" >&2
    exit 1
  fi

  local dyn_info
  dyn_info="$(readelf -d "${bin}")"
  if printf '%s\n' "${dyn_info}" | grep -q '(NEEDED)'; then
    echo "package_smoke (${label}): expected static pure-Go binary, found dynamic dependencies:" >&2
    printf '%s\n' "${dyn_info}" >&2
    exit 1
  fi

  "${bin}" --version | grep -E '.+' >/dev/null

  local ver_json="${workdir}/version.json"
  "${bin}" version --format json > "${ver_json}"
  sed -n 1p "${ver_json}" | grep -q '^{$' || {
    echo "package_smoke (${label}): version --format json is not a JSON object" >&2
    exit 1
  }
  sed -n 2p "${ver_json}" | grep -Eq '^  "schema_version": [0-9]+,$' || {
    echo "package_smoke (${label}): schema_version is not the first key" >&2
    exit 1
  }

  local built_commit built_commit_time
  built_commit="$(sed -n 's/^  "commit": "\([^"]*\)",$/\1/p' "${ver_json}")"
  built_commit_time="$(sed -n 's/^  "commit_time": "\([^"]*\)",$/\1/p' "${ver_json}")"
  echo "package_smoke (${label}): binary commit=${built_commit:-<empty>} commit_time=${built_commit_time:-<empty>}"

  if [[ -n "${BINLOGVIZ_SMOKE_EXPECT_COMMIT:-}" ]] && [[ "${built_commit}" != "${BINLOGVIZ_SMOKE_EXPECT_COMMIT}" ]]; then
    echo "package_smoke (${label}): commit is \"${built_commit}\", want \"${BINLOGVIZ_SMOKE_EXPECT_COMMIT}\"" >&2
    exit 1
  fi
  if [[ "${BINLOGVIZ_SMOKE_REQUIRE_COMMIT:-}" == "1" ]] && { [[ -z "${built_commit}" ]] || [[ -z "${built_commit_time}" ]]; }; then
    echo "package_smoke (${label}): commit or commit_time is empty" >&2
    exit 1
  fi

  if [[ -f "${fixture}" ]]; then
    local analyze_json="${workdir}/analyze.json"
    "${bin}" analyze "${fixture}" --format json > "${analyze_json}"
    test -s "${analyze_json}"
    sed -n 1p "${analyze_json}" | grep -q '^{$' || {
      echo "package_smoke (${label}): analyze --format json did not output a JSON object" >&2
      exit 1
    }
  fi
}

verify_deb() {
  local pkg="$1"
  local base
  base="$(basename -- "${pkg}")"
  if [[ ! "${base}" =~ ^binlogviz_(.+)_linux_(amd64|arm64)\.deb$ ]]; then
    echo "package_smoke: unexpected deb filename format: ${base}" >&2
    exit 1
  fi
  local raw_ver="${BASH_REMATCH[1]}"
  local pkg_arch="${BASH_REMATCH[2]}"
  local want_ver
  want_ver="$(normalize_pkg_version "${raw_ver}")"

  local info contents
  info="$(dpkg-deb --info "${pkg}")"
  for expected in \
    "Package: binlogviz" \
    "Version: ${want_ver}" \
    "Architecture: ${pkg_arch}" \
    "Section: database" \
    "Priority: optional" \
    "Maintainer: Fan() <18501341937@163.com>" \
    "Homepage: https://github.com/Fanduzi/BinlogVisualizer"; do
    if ! grep -Fq -- "${expected}" <<<"${info}"; then
      echo "package_smoke (${base}): dpkg-deb --info missing ${expected}" >&2
      printf '%s\n' "${info}" >&2
      exit 1
    fi
  done

  contents="$(dpkg-deb --contents "${pkg}")"
  if ! grep -Eq '^-rwxr-xr-x .* \./usr/bin/binlogviz$' <<<"${contents}"; then
    echo "package_smoke (${base}): /usr/bin/binlogviz missing or not mode 0755 in deb contents" >&2
    printf '%s\n' "${contents}" >&2
    exit 1
  fi
  for rel_path in "${required_paths[@]}"; do
    if ! grep -Fq -- " .${rel_path}" <<<"${contents}"; then
      echo "package_smoke (${base}): missing ${rel_path} in deb contents" >&2
      printf '%s\n' "${contents}" >&2
      exit 1
    fi
  done

  if [[ "${pkg_arch}" == "${host_arch}" ]]; then
    local extract_dir="${workdir}/deb_${pkg_arch}"
    rm -rf "${extract_dir}"
    mkdir -p "${extract_dir}"
    dpkg-deb -x "${pkg}" "${extract_dir}"
    verify_extracted_binary "${extract_dir}/usr/bin/binlogviz" "${base}"
    host_exec_count=$((host_exec_count + 1))
    echo "package_smoke: PASS ${base} (metadata + contents + host-arch exec + static check)"
  else
    echo "package_smoke: PASS ${base} (metadata + contents; cross-arch ${pkg_arch} on ${host_arch})"
  fi
}

verify_rpm() {
  local pkg="$1"
  local base
  base="$(basename -- "${pkg}")"
  if [[ ! "${base}" =~ ^binlogviz_(.+)_linux_(amd64|arm64)\.rpm$ ]]; then
    echo "package_smoke: unexpected rpm filename format: ${base}" >&2
    exit 1
  fi
  local raw_ver="${BASH_REMATCH[1]}"
  local pkg_arch="${BASH_REMATCH[2]}"
  local want_ver rpm_arch
  want_ver="$(normalize_pkg_version "${raw_ver}")"
  case "${pkg_arch}" in
    amd64) rpm_arch="x86_64" ;;
    arm64) rpm_arch="aarch64" ;;
  esac

  local info contents
  info="$(rpm -qpi "${pkg}")"
  for expected in \
    "Name        : binlogviz" \
    "Version     : ${want_ver}" \
    "Architecture: ${rpm_arch}" \
    "License     : Apache-2.0" \
    "Packager    : Fan() <18501341937@163.com>" \
    "URL         : https://github.com/Fanduzi/BinlogVisualizer"; do
    if ! grep -Fq -- "${expected}" <<<"${info}"; then
      echo "package_smoke (${base}): rpm -qpi missing ${expected}" >&2
      printf '%s\n' "${info}" >&2
      exit 1
    fi
  done

  contents="$(rpm -qplv "${pkg}")"
  if ! grep -Eq '^-rwxr-xr-x .* /usr/bin/binlogviz$' <<<"${contents}"; then
    echo "package_smoke (${base}): /usr/bin/binlogviz missing or not mode 0755 in rpm contents" >&2
    printf '%s\n' "${contents}" >&2
    exit 1
  fi
  for rel_path in "${required_paths[@]}"; do
    if ! grep -Fq -- " ${rel_path}" <<<"${contents}"; then
      echo "package_smoke (${base}): missing ${rel_path} in rpm contents" >&2
      printf '%s\n' "${contents}" >&2
      exit 1
    fi
  done

  if [[ "${pkg_arch}" == "${host_arch}" ]]; then
    local extract_dir="${workdir}/rpm_${pkg_arch}"
    rm -rf "${extract_dir}"
    mkdir -p "${extract_dir}"
    rpm2cpio "${pkg}" | (cd "${extract_dir}" && cpio -idm --quiet)
    verify_extracted_binary "${extract_dir}/usr/bin/binlogviz" "${base}"
    host_exec_count=$((host_exec_count + 1))
    echo "package_smoke: PASS ${base} (metadata + contents + host-arch exec + static check)"
  else
    echo "package_smoke: PASS ${base} (metadata + contents; cross-arch ${pkg_arch} on ${host_arch})"
  fi
}

host_exec_count=0
for pkg in "$@"; do
  if [[ ! -f "${pkg}" ]]; then
    echo "package_smoke: package not found: ${pkg}" >&2
    exit 1
  fi
  case "${pkg}" in
    *.deb) verify_deb "${pkg}" ;;
    *.rpm) verify_rpm "${pkg}" ;;
    *)
      echo "package_smoke: unsupported package extension (expected .deb or .rpm): ${pkg}" >&2
      exit 1
      ;;
  esac
done

if [[ "${host_exec_count}" -eq 0 ]]; then
  echo "package_smoke: expected at least one host-arch (${host_arch}) package to be extracted and executed" >&2
  exit 1
fi
