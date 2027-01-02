#!/usr/bin/env bash
set -euo pipefail

image="${1:-}"
if [[ -z "${image}" ]]; then
  echo "usage: container_smoke.sh <image-ref>" >&2
  exit 1
fi

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd -- "${script_dir}/.." && pwd)"
fixture="${repo_root}/cmd/binlogviz/testdata/minimal.binlog"

if [[ ! -f "${fixture}" ]]; then
  echo "expected fixture at ${fixture}" >&2
  exit 1
fi

user="$(docker image inspect --format '{{.Config.User}}' "${image}")"
if [[ -z "${user}" ]] || [[ "${user}" == "root" ]] || [[ "${user}" == "0" ]] || [[ "${user}" == root:* ]] || [[ "${user}" == 0:* ]]; then
  echo "container image must configure a non-root user, got Config.User=${user:-<empty>}" >&2
  exit 1
fi
echo "smoke: image=${image} user=${user}"

workdir="$(mktemp -d)"
trap 'rm -rf "${workdir}"' EXIT

# 1. version --format json under read-only rootfs.
docker run --rm --read-only "${image}" version --format json > "${workdir}/version.json"
python3 - "${workdir}/version.json" "${BINLOGVIZ_SMOKE_EXPECT_COMMIT:-}" <<'PY'
import json
import sys

path, expect_commit = sys.argv[1], sys.argv[2]
with open(path, encoding="utf-8") as fh:
    doc = json.load(fh)

if not isinstance(doc, dict):
    raise SystemExit("version --format json: expected JSON object")

version = doc.get("version")
if not isinstance(version, str) or not version.strip():
    raise SystemExit(f"version --format json: expected non-empty version, got {version!r}")

commit = doc.get("commit", "")
commit_time = doc.get("commit_time", "")
modified = doc.get("modified")
print(f"smoke: version={version} commit={commit or '<empty>'} commit_time={commit_time or '<empty>'} modified={modified}")

if expect_commit:
    if commit != expect_commit:
        raise SystemExit(f"version --format json: commit={commit!r}, want {expect_commit!r}")
    if modified is not False:
        raise SystemExit(f"version --format json: modified={modified!r}, want False")
PY

# 2. analyze bind-mounted binlog under read-only rootfs.
docker run --rm --read-only \
  -v "${fixture}:/work/minimal.binlog:ro" \
  "${image}" analyze /work/minimal.binlog > "${workdir}/analyze.txt"
test -s "${workdir}/analyze.txt"
grep -q "=== Summary ===" "${workdir}/analyze.txt"
grep -q "testdb.users" "${workdir}/analyze.txt"

# 3. analyze stdin (-) under read-only rootfs with bounded /tmp tmpfs for stdin spooling.
docker run --rm --read-only -i \
  --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  -e TMPDIR=/tmp \
  "${image}" analyze - < "${fixture}" > "${workdir}/stdin.txt"
test -s "${workdir}/stdin.txt"
grep -q "=== Summary ===" "${workdir}/stdin.txt"
grep -q "testdb.users" "${workdir}/stdin.txt"

# 4. analyze with explicit IANA timezone under read-only rootfs.
docker run --rm --read-only \
  -v "${fixture}:/work/minimal.binlog:ro" \
  "${image}" analyze /work/minimal.binlog --tz Asia/Shanghai --format json > "${workdir}/tz.json"
python3 - "${workdir}/tz.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as fh:
    raw = fh.read()
doc = json.loads(raw)
if not isinstance(doc, dict):
    raise SystemExit("analyze --format json: expected JSON object")
if "+08:00" not in raw:
    raise SystemExit("analyze --tz Asia/Shanghai --format json: missing +08:00 offset")
PY

# 5. mcp --allow-dir . --list-tools outputs the 8-tool JSON catalog cleanly under read-only rootfs.
docker run --rm --read-only \
  "${image}" mcp --allow-dir . --list-tools > "${workdir}/mcp-tools.json"
python3 - "${workdir}/mcp-tools.json" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as fh:
    doc = json.load(fh)

if not isinstance(doc, dict):
    raise SystemExit("mcp --list-tools: expected JSON object")

server = doc.get("server", {})
if server.get("transport") != "stdio":
    raise SystemExit(f"mcp --list-tools: expected stdio transport, got {server.get('transport')!r}")

policy = doc.get("policy", {})
if policy.get("allow_remote") is not False:
    raise SystemExit(f"mcp --list-tools: expected allow_remote=False, got {policy.get('allow_remote')!r}")

tools = doc.get("tools")
if not isinstance(tools, list) or len(tools) != 8:
    raise SystemExit(f"mcp --list-tools: expected 8 tools, got {len(tools) if isinstance(tools, list) else type(tools).__name__}")

expected = {
    "analyze_binlog",
    "compare_reports",
    "trend_snapshots",
    "plan_flashback",
    "plan_redo",
    "list_snapshots",
    "show_snapshot",
    "describe_workflow",
}
got = {t.get("name") for t in tools if isinstance(t, dict)}
if got != expected:
    raise SystemExit(f"mcp --list-tools: tools mismatch got={sorted(got)} want={sorted(expected)}")
PY

# 6. Removed --detail-store flag (none) fails cleanly as unknown flag with exit 3.
set +e
docker run --rm --read-only \
  -v "${fixture}:/work/minimal.binlog:ro" \
  "${image}" analyze /work/minimal.binlog --detail-store none > "${workdir}/none.out" 2> "${workdir}/none.err"
none_rc=$?
set -e
if [[ "${none_rc}" -ne 3 ]]; then
  echo "expected exit 3 for removed --detail-store none, got ${none_rc}" >&2
  cat "${workdir}/none.err" >&2
  exit 1
fi
grep -q "unknown flag: --detail-store" "${workdir}/none.err"

# 7. Removed --detail-store flag (duckdb) fails cleanly as unknown flag with exit 3.
set +e
docker run --rm --read-only \
  -v "${fixture}:/work/minimal.binlog:ro" \
  "${image}" analyze /work/minimal.binlog --detail-store duckdb > "${workdir}/duckdb.out" 2> "${workdir}/duckdb.err"
duckdb_rc=$?
set -e
if [[ "${duckdb_rc}" -ne 3 ]]; then
  echo "expected exit 3 for removed --detail-store duckdb, got ${duckdb_rc}" >&2
  cat "${workdir}/duckdb.err" >&2
  exit 1
fi
grep -q "unknown flag: --detail-store" "${workdir}/duckdb.err"

echo "smoke: all container checks passed"
