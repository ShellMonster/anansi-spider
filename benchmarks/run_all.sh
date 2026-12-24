#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if [[ -n "${BENCH_PAGES:-}" && -z "${BENCH_SCALES:-}" ]]; then
    SCALES="${BENCH_PAGES}"
else
    SCALES="${BENCH_SCALES:-500 2000 10000}"
fi
CONCURRENCY="${BENCH_CONCURRENCY:-16}"
RUNS="${BENCH_RUNS:-3}"
VENV_DIR="${BENCH_VENV:-/tmp/anansi-bench-venv}"
BENCHTIME="${BENCH_TIME:-500ms}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/anansi-bench-XXXXXX")"
MOCK_PID=""

stop_mockserver() {
    if [[ -n "${MOCK_PID}" ]]; then
        kill "${MOCK_PID}" 2>/dev/null || true
        wait "${MOCK_PID}" 2>/dev/null || true
        MOCK_PID=""
    fi
}

cleanup() {
    stop_mockserver
    rm -rf "${TMP_DIR}"
}
trap cleanup EXIT INT TERM

start_mockserver() {
    local pages="$1"
    stop_mockserver
    local url_file="${TMP_DIR}/mockserver_${pages}.url"
    rm -f "${url_file}"
    "${TMP_DIR}/mockserver" -addr "127.0.0.1:0" -pages "${pages}" >"${url_file}" 2>"${TMP_DIR}/mockserver_${pages}.err" &
    MOCK_PID=$!

    BASE_URL=""
    for _ in $(seq 1 100); do
        if [[ -s "${url_file}" ]]; then
            BASE_URL="$(head -n 1 "${url_file}" | tr -d '\r\n')"
            break
        fi
        sleep 0.05
    done
    if [[ -z "${BASE_URL}" ]]; then
        echo "ERROR: mockserver (${pages} pages) did not report a bound URL" >&2
        cat "${TMP_DIR}/mockserver_${pages}.err" >&2 || true
        exit 1
    fi
}

OS_NAME="$(uname -s)"
ARCH_NAME="$(uname -m)"

echo "================================================================================"
echo "Anansi Spider Reproducible Benchmark Suite"
echo "================================================================================"
echo "OS/Arch      : ${OS_NAME}/${ARCH_NAME}"
if [[ "${OS_NAME}" == "Darwin" ]]; then
    echo "CPU          : $(sysctl -n machdep.cpu.brand_string)"
    echo "Logical CPUs : $(sysctl -n hw.ncpu)"
    echo "RAM          : $(( $(sysctl -n hw.memsize) / 1024 / 1024 / 1024 )) GiB"
    echo "macOS        : $(sw_vers -productVersion) ($(sw_vers -buildVersion))"
else
    echo "CPU          : $(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | xargs || uname -p)"
    echo "Logical CPUs : $(nproc 2>/dev/null || echo unknown)"
fi
echo "Go           : $(go version)"
echo "Git Commit   : $(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
echo "Crawl Scales : ${SCALES} pages (+ /index per scale)"
echo "Concurrency  : ${CONCURRENCY} workers"
echo "Measured Runs: ${RUNS} (plus 1 warmup per scale)"
echo ""

echo "==> [1/6] Building Go benchmark binaries (mockserver, crawl_anansi, crawl_colly)..."
(
    cd "${SCRIPT_DIR}"
    GOWORK=off go build -o "${TMP_DIR}/mockserver" ./cmd/mockserver
    GOWORK=off go build -o "${TMP_DIR}/crawl_anansi" ./cmd/crawl_anansi
    GOWORK=off go build -o "${TMP_DIR}/crawl_colly" ./cmd/crawl_colly
)

echo "==> [2/6] Setting up ephemeral Python 3.12 virtualenv for real feapder (${VENV_DIR})..."
if [[ ! -x "${VENV_DIR}/bin/python" ]] || ! "${VENV_DIR}/bin/python" -W ignore -c "import feapder, bitarray" >/dev/null 2>&1; then
    rm -rf "${VENV_DIR}"
    uv venv --python 3.12 "${VENV_DIR}" >/dev/null
    # feapder 1.9.x depends on redis 3.5.3 (which imports distutils on Python 3.12,
    # provided by setuptools) and uses bitarray for its built-in MemoryFilter dedup.
    uv pip install --python "${VENV_DIR}/bin/python" feapder setuptools bitarray >/dev/null
fi
PY_BIN="${VENV_DIR}/bin/python"

echo "Python       : $("${PY_BIN}" --version)"
"${PY_BIN}" -W ignore -c '
import importlib.metadata as m
for pkg in ("feapder", "lxml", "parsel", "requests", "urllib3", "bitarray"):
    print(f"{pkg:12s} : {m.version(pkg)}")
'
echo ""

# Helper: run a command under /usr/bin/time (-l on macOS, -v on Linux) and emit
# accurate wall_ms, user_s, sys_s, cpu_s, peak_rss_mib (handling macOS bytes vs Linux KiB).
measure_cmd() {
    local label="$1"
    shift
    "${PY_BIN}" - "$OS_NAME" "$label" "$@" <<'PYEOF'
import json
import re
import subprocess
import sys
import time

os_name = sys.argv[1]
label = sys.argv[2]
cmd = sys.argv[3:]

if os_name == "Darwin":
    time_cmd = ["/usr/bin/time", "-l"] + cmd
else:
    time_cmd = ["/usr/bin/time", "-v"] + cmd

t0 = time.perf_counter()
proc = subprocess.run(time_cmd, capture_output=True, text=True)
wall_ms = (time.perf_counter() - t0) * 1000.0

if proc.returncode != 0:
    sys.stderr.write(f"ERROR running {label}: exit {proc.returncode}\n")
    sys.stderr.write(proc.stderr)
    sys.exit(proc.returncode)

stderr = proc.stderr
user_s = 0.0
sys_s = 0.0
rss_mib = 0.0

if os_name == "Darwin":
    m_time = re.search(r"([0-9.]+)\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys", stderr)
    if m_time:
        user_s = float(m_time.group(2))
        sys_s = float(m_time.group(3))
    m_rss = re.search(r"(\d+)\s+maximum resident set size", stderr)
    if m_rss:
        # On macOS (Darwin), ru_maxrss is in BYTES.
        rss_mib = int(m_rss.group(1)) / (1024.0 * 1024.0)
else:
    m_u = re.search(r"User time \(seconds\):\s*([0-9.]+)", stderr)
    m_s = re.search(r"System time \(seconds\):\s*([0-9.]+)", stderr)
    m_rss = re.search(r"Maximum resident set size \(kbytes\):\s*(\d+)", stderr)
    if m_u:
        user_s = float(m_u.group(1))
    if m_s:
        sys_s = float(m_s.group(1))
    if m_rss:
        # On Linux, ru_maxrss is in KiB.
        rss_mib = int(m_rss.group(1)) / 1024.0

stdout_line = proc.stdout.strip().splitlines()[-1] if proc.stdout.strip() else ""
result = {
    "label": label,
    "wall_ms": round(wall_ms, 3),
    "user_s": round(user_s, 3),
    "sys_s": round(sys_s, 3),
    "cpu_s": round(user_s + sys_s, 3),
    "peak_rss_mib": round(rss_mib, 2),
}
try:
    payload = json.loads(stdout_line)
    if isinstance(payload, dict):
        result["runner"] = payload
except Exception:
    result["stdout"] = stdout_line

print(json.dumps(result))
PYEOF
}

echo "==> [3/6] Measuring Cold Startup Time & Idle RSS (${RUNS} runs each; 1 warmup to clear macOS first-exec AMFI check)..."
"${TMP_DIR}/crawl_anansi" -startup-only >/dev/null
"${TMP_DIR}/crawl_colly" -startup-only >/dev/null
"${PY_BIN}" -W ignore "${SCRIPT_DIR}/py_feapder/bench_feapder.py" --startup-only >/dev/null
for i in $(seq 1 "${RUNS}"); do
    measure_cmd "startup_anansi_${i}" "${TMP_DIR}/crawl_anansi" -startup-only
done
for i in $(seq 1 "${RUNS}"); do
    measure_cmd "startup_colly_${i}" "${TMP_DIR}/crawl_colly" -startup-only
done
for i in $(seq 1 "${RUNS}"); do
    measure_cmd "startup_feapder_${i}" "${PY_BIN}" -W ignore "${SCRIPT_DIR}/py_feapder/bench_feapder.py" --startup-only
done
echo ""

echo "==> [4/6] Running Multi-Scale End-to-End Local Crawl Benchmarks (scales: ${SCALES}, ${CONCURRENCY} workers)..."
for scale in ${SCALES}; do
    echo "--------------------------------------------------------------------------------"
    echo "Scale: N = ${scale} pages ($((scale + 1)) unique pages, $((scale * 30)) discovered links)"
    echo "--------------------------------------------------------------------------------"
    start_mockserver "${scale}"
    echo "Mockserver   : ${BASE_URL} (N=${scale})"

    echo "--- Warmup runs (discarded) ---"
    "${TMP_DIR}/crawl_anansi" -base-url "${BASE_URL}" -pages "${scale}" -concurrency "${CONCURRENCY}" >/dev/null
    "${TMP_DIR}/crawl_colly" -base-url "${BASE_URL}" -pages "${scale}" -concurrency "${CONCURRENCY}" >/dev/null
    "${PY_BIN}" -W ignore "${SCRIPT_DIR}/py_feapder/bench_feapder.py" --base-url "${BASE_URL}" --pages "${scale}" --concurrency "${CONCURRENCY}" >/dev/null

    echo "--- Measured runs (${RUNS} each) ---"
    for i in $(seq 1 "${RUNS}"); do
        measure_cmd "e2e_${scale}_anansi_${i}" "${TMP_DIR}/crawl_anansi" -base-url "${BASE_URL}" -pages "${scale}" -concurrency "${CONCURRENCY}"
    done
    for i in $(seq 1 "${RUNS}"); do
        measure_cmd "e2e_${scale}_colly_${i}" "${TMP_DIR}/crawl_colly" -base-url "${BASE_URL}" -pages "${scale}" -concurrency "${CONCURRENCY}"
    done
    for i in $(seq 1 "${RUNS}"); do
        measure_cmd "e2e_${scale}_feapder_${i}" "${PY_BIN}" -W ignore "${SCRIPT_DIR}/py_feapder/bench_feapder.py" --base-url "${BASE_URL}" --pages "${scale}" --concurrency "${CONCURRENCY}"
    done
    stop_mockserver
    echo ""
done

echo "==> [5/6] Running Pure CPU & Memory Micro-Benchmarks (Go)..."
echo "--- Go Micro-Benchmarks (benchmarks/) ---"
(
    cd "${SCRIPT_DIR}"
    GOWORK=off go test -bench=. -benchmem -benchtime="${BENCHTIME}" -run='^$' .
)
echo ""

echo "--- Go Multi-Scale URL Dedup Exact Heap Memory Report (10k / 100k / 1M) ---"
(
    cd "${SCRIPT_DIR}"
    GOWORK=off go test -v -count=1 -run='^TestDedupMultiScaleMemoryReport$' .
)
echo ""

echo "--- Go ext/tls Pure In-Memory Pooled Decompression Micro-Benchmarks ---"
(
    cd "${REPO_ROOT}/ext/tls"
    go test -bench='^BenchmarkDecode' -benchmem -benchtime="${BENCHTIME}" -run='^$' .
)
echo ""

echo "==> [6/6] Running Python feapder Multi-Scale CPU & Memory Micro-Benchmarks..."
start_mockserver 2000
"${PY_BIN}" -W ignore "${SCRIPT_DIR}/py_feapder/bench_micro.py" --base-url "${BASE_URL}"
stop_mockserver
echo ""
echo "================================================================================"
echo "Benchmark Suite Complete!"
echo "================================================================================"
