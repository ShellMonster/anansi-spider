#!/usr/bin/env bash
set -euo pipefail

ROOT_MODULE="github.com/ShellMonster/anansi-spider"
EXT_MODULES=(
  "ext/redis"
  "ext/sql"
  "ext/rod"
  "ext/tls"
  "ext/selector"
  "ext/mongo"
  "ext/js"
)

usage() {
  cat <<'EOF'
Usage: scripts/verify_release_tags.sh (<version> | --check-current)

Verify ADR-01 zero-dependency root go.mod, synchronized multi-module versions
across all 7 ext/* modules, and standalone GOWORK=off vet + test -race in an
isolated temporary copy without mutating the repository.

Arguments:
  <version>        Release tag version to verify (e.g. v0.1.0). Flags v0.0.0
                   replace-only pins and local replace directives in ext/*/go.mod.
  --check-current  Verify current workspace consistency (all 7 ext/* modules
                   share one root version pin and pass GOWORK=off vet + test -race).
  -h, --help       Show this help message.
EOF
}

if [[ $# -ne 1 ]]; then
  usage >&2
  exit 2
fi

MODE=""
TARGET_VERSION=""
case "$1" in
  -h|--help)
    usage
    exit 0
    ;;
  --check-current)
    MODE="current"
    ;;
  v[0-9]*.[0-9]*.[0-9]*)
    if [[ ! "$1" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([+-][0-9A-Za-z.-]+)?$ ]]; then
      echo "ERROR: invalid semver tag '$1' (expected e.g. v0.1.0)" >&2
      exit 2
    fi
    MODE="release"
    TARGET_VERSION="$1"
    ;;
  *)
    echo "ERROR: unrecognized argument '$1' (expected semver tag like v0.1.0 or --check-current)" >&2
    usage >&2
    exit 2
    ;;
esac

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

echo "==> [1/3] Checking root go.mod (ADR-01 zero external requires)"
ROOT_GOMOD="$REPO_ROOT/go.mod"
[[ -f "$ROOT_GOMOD" ]] || fail "missing root go.mod at $ROOT_GOMOD"

if ! grep -Eq "^module[[:space:]]+${ROOT_MODULE}[[:space:]]*$" "$ROOT_GOMOD"; then
  fail "root go.mod module path is not ${ROOT_MODULE}"
fi

REQUIRE_VIOLATIONS="$(awk '
  {
    line = $0
    sub(/\/\/.*/, "", line)
    gsub(/^[[:space:]]+|[[:space:]]+$/, "", line)
    if (line ~ /^require($|[[:space:]\(])/) {
      printf "go.mod:%d: %s\n", NR, line
    }
  }
' "$ROOT_GOMOD")"

if [[ -n "$REQUIRE_VIOLATIONS" ]]; then
  fail "root go.mod must have zero require directives (ADR-01):\n$REQUIRE_VIOLATIONS"
fi
echo "    OK: root go.mod declares ${ROOT_MODULE} with zero require entries."

echo "==> [2/3] Checking synchronized root module version across all ${#EXT_MODULES[@]} ext/* modules"
extract_root_pin() {
  local gomod="$1"
  awk -v mod="$ROOT_MODULE" '
    {
      line = $0
      sub(/\/\/.*/, "", line)
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", line)
      if (line ~ /^replace([[:space:]]|\()/) {
        in_replace = (line ~ /\(/) ? 1 : 0
        next
      }
      if (in_replace) {
        if (line == ")") in_replace = 0
        next
      }
      if (line ~ /^require[[:space:]]*\(/) {
        in_require = 1
        next
      }
      if (in_require && line == ")") {
        in_require = 0
        next
      }
      if (line ~ /^require[[:space:]]+/) {
        sub(/^require[[:space:]]+/, "", line)
        split(line, f, /[[:space:]]+/)
        if (f[1] == mod) {
          print f[2]
          exit
        }
      } else if (in_require) {
        split(line, f, /[[:space:]]+/)
        if (f[1] == mod) {
          print f[2]
          exit
        }
      }
    }
  ' "$gomod"
}

has_local_root_replace() {
  local gomod="$1"
  awk -v mod="$ROOT_MODULE" '
    {
      line = $0
      sub(/\/\/.*/, "", line)
      if (line ~ ("replace.*" mod "[[:space:]]*=>") || line ~ ("^[[:space:]]*" mod "[[:space:]]*=>")) {
        found = 1
      }
    }
    END { exit (found ? 0 : 1) }
  ' "$gomod"
}

PIN_ERRORS=()
CURRENT_PIN=""

for mod in "${EXT_MODULES[@]}"; do
  gomod="$REPO_ROOT/$mod/go.mod"
  if [[ ! -f "$gomod" ]]; then
    PIN_ERRORS+=("$mod/go.mod: file missing")
    continue
  fi
  pin="$(extract_root_pin "$gomod")"
  if [[ -z "$pin" ]]; then
    PIN_ERRORS+=("$mod/go.mod: missing require entry for $ROOT_MODULE")
    continue
  fi

  if [[ "$MODE" == "release" ]]; then
    if [[ "$pin" == "v0.0.0" ]]; then
      PIN_ERRORS+=("$mod/go.mod: replace-only dev pin v0.0.0 is forbidden for release $TARGET_VERSION")
    elif [[ "$pin" != "$TARGET_VERSION" ]]; then
      PIN_ERRORS+=("$mod/go.mod: pinned to $pin, expected $TARGET_VERSION")
    fi
    if has_local_root_replace "$gomod"; then
      PIN_ERRORS+=("$mod/go.mod: contains local replace directive for $ROOT_MODULE (remove before tagging $TARGET_VERSION)")
    fi
  else
    if [[ -z "$CURRENT_PIN" ]]; then
      CURRENT_PIN="$pin"
    elif [[ "$pin" != "$CURRENT_PIN" ]]; then
      PIN_ERRORS+=("$mod/go.mod: pinned to $pin, inconsistent with other ext/* modules ($CURRENT_PIN)")
    fi
  fi
  echo "    $mod/go.mod -> $ROOT_MODULE $pin"
done

if [[ ${#PIN_ERRORS[@]} -gt 0 ]]; then
  echo "FAIL: multi-module version pin violations:" >&2
  for err in "${PIN_ERRORS[@]}"; do
    echo "  - $err" >&2
  done
  exit 1
fi

if [[ "$MODE" == "current" && "$CURRENT_PIN" == "v0.0.0" ]]; then
  echo "    NOTE: all ext/* modules currently use dev pin v0.0.0 (pass a semver tag like v0.1.0 to verify a release)."
else
  echo "    OK: all ${#EXT_MODULES[@]} ext/* modules are synchronized on ${TARGET_VERSION:-$CURRENT_PIN}."
fi

echo "==> [3/3] Running isolated GOWORK=off vet & test -race in clean temp copy"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/anansi-release-verify.XXXXXX")"
cleanup() {
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

# Copy repository files into TMP_DIR excluding .git, go.work*, benchmarks, e2e,
# and examples/ext so verification runs strictly with GOWORK=off and never
# mutates REPO_ROOT.
tar -C "$REPO_ROOT" \
  --exclude='.git' \
  --exclude='go.work' \
  --exclude='go.work.sum' \
  --exclude='benchmarks' \
  --exclude='e2e' \
  --exclude='examples/ext' \
  -cf - . | tar -C "$TMP_DIR" -xf -

echo "    -> root module (GOWORK=off go vet & architecture guard)"
(
  cd "$TMP_DIR"
  GOWORK=off go vet ./...
  GOWORK=off go test -run TestArchitectureGuard -count=1 ./anansi
)

for mod in "${EXT_MODULES[@]}"; do
  echo "    -> $mod (GOWORK=off go vet & go test -race -count=1 ./...)"
  (
    cd "$TMP_DIR/$mod"
    # In pre-tag release verification, the target tag is not yet published on
    # proxy.golang.org, so bind the temp copy alone to the local root snapshot.
    if [[ "$MODE" == "release" ]] && ! has_local_root_replace "go.mod"; then
      GOWORK=off go mod edit -replace="${ROOT_MODULE}=../.."
    fi
    GOWORK=off go vet ./...
    GOWORK=off go test -race -count=1 ./...
  )
done

echo "PASS: multi-module release tag verification succeeded (mode=${MODE}${TARGET_VERSION:+, version=$TARGET_VERSION})."
