#!/usr/bin/env bash
# Copyright 2026. projectsveltos.io. All rights reserved.
#
# Reproducible real-cluster benchmark & OpenTelemetry trace harness for
# projectsveltos/addon-controller. Runs the 16-operation suite (plus optional
# same-QPS apples-to-apples and 50-cluster fleet stress tests) in isolated
# namespaces and outputs Markdown + Slack-ready maintainer performance tables.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

KUBECONFIG_PATH="${KUBECONFIG:-/etc/rancher/k3s/k3s.yaml}"
BENCH_NS="sveltos-bench"
CLUSTERS=20
OUT_DIR="${REPO_ROOT}/bench-results/$(date +%Y%m%d-%H%M%S)"
BASELINE_REF=""
BASELINE_BIN=""
BASELINE_REPORT=""
OPTIMIZED_BIN=""
OPTIMIZED_REPORT=""
BENCH_BIN=""
RUN_SAME_QPS=false
RUN_STRESS_50=false
SKIP_CLEANUP=false
ONLY_FILTER=""
CTRL_TIMEOUT="180s"

# Track active controller PID so EXIT trap terminates only our own process.
ACTIVE_CTRL_PID=""
TMP_WORKTREE=""

usage() {
  cat <<'EOF'
Usage: hack/bench/run_benchmark.sh [OPTIONS]

Run real-cluster Sveltos addon-controller benchmarks with OpenTelemetry NDJSON
span capture and emit Markdown + Slack-ready comparison tables.

Options:
  --kubeconfig PATH       Path to kubeconfig (default: $KUBECONFIG or /etc/rancher/k3s/k3s.yaml)
  --namespace NAME        Isolated benchmark namespace (default: sveltos-bench)
  --clusters N            Cluster count for main suite (default: 20)
  --out-dir DIR           Directory for JSON reports, OTel traces, and logs
  --baseline-ref REF      Build baseline addon-controller from git REF via temporary worktree
  --baseline-bin PATH     Use pre-built baseline addon-controller binary
  --baseline-report PATH  Skip running baseline; compare against an existing JSON report
  --optimized-bin PATH    Use pre-built optimized addon-controller binary (default: build HEAD)
  --optimized-report PATH Skip running benchmarks; compare --baseline-report vs --optimized-report
  --bench-bin PATH        Use pre-built sveltos-bench binary (default: build ./hack/bench)
  --same-qps              Also run optimized build with upstream QPS/Burst (40/20, 10 reconcilers)
  --stress-50             Also run 50-cluster fan-out deploy/delete stress test
  --only LIST             Comma-separated subset of benchmarks to run
  --timeout DUR           Per-benchmark timeout (default: 180s)
  --skip-cleanup          Leave benchmark namespaces & ClusterProfiles in place after run
  -h, --help              Show this help message

Examples:
  # 1. Run full baseline (main) vs HEAD comparison + same-QPS + 50-cluster stress:
  ./hack/bench/run_benchmark.sh --kubeconfig /etc/rancher/k3s/k3s.yaml \
      --baseline-ref main --same-qps --stress-50

  # 2. Re-run optimized HEAD against a saved baseline report:
  ./hack/bench/run_benchmark.sh --kubeconfig /etc/rancher/k3s/k3s.yaml \
      --baseline-report ./bench-results/report-baseline.json --same-qps --stress-50

  # 3. Format Markdown + Slack tables from two existing JSON reports (no cluster needed):
  ./hack/bench/run_benchmark.sh \
      --baseline-report ./report-baseline.json \
      --optimized-report ./report-optimized.json
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --kubeconfig)       KUBECONFIG_PATH="$2"; shift 2 ;;
    --namespace)        BENCH_NS="$2"; shift 2 ;;
    --clusters)         CLUSTERS="$2"; shift 2 ;;
    --out-dir)          OUT_DIR="$2"; shift 2 ;;
    --baseline-ref)     BASELINE_REF="$2"; shift 2 ;;
    --baseline-bin)     BASELINE_BIN="$2"; shift 2 ;;
    --baseline-report)  BASELINE_REPORT="$2"; shift 2 ;;
    --optimized-bin)    OPTIMIZED_BIN="$2"; shift 2 ;;
    --optimized-report) OPTIMIZED_REPORT="$2"; shift 2 ;;
    --bench-bin)        BENCH_BIN="$2"; shift 2 ;;
    --same-qps)         RUN_SAME_QPS=true; shift ;;
    --stress-50)        RUN_STRESS_50=true; shift ;;
    --only)             ONLY_FILTER="$2"; shift 2 ;;
    --timeout)          CTRL_TIMEOUT="$2"; shift 2 ;;
    --skip-cleanup)     SKIP_CLEANUP=true; shift ;;
    -h|--help)          usage; exit 0 ;;
    *)                  echo "Unknown argument: $1" >&2; usage; exit 2 ;;
  esac
done

stop_controller() {
  if [[ -n "${ACTIVE_CTRL_PID}" ]] && kill -0 "${ACTIVE_CTRL_PID}" 2>/dev/null; then
    kill -TERM "${ACTIVE_CTRL_PID}" 2>/dev/null || true
    for _ in $(seq 1 30); do
      kill -0 "${ACTIVE_CTRL_PID}" 2>/dev/null || break
      sleep 0.2
    done
    kill -KILL "${ACTIVE_CTRL_PID}" 2>/dev/null || true
    wait "${ACTIVE_CTRL_PID}" 2>/dev/null || true
  fi
  ACTIVE_CTRL_PID=""
}

cleanup_cluster() {
  if [[ "${SKIP_CLEANUP}" == "true" ]]; then
    return
  fi
  if command -v kubectl >/dev/null 2>&1 && [[ -f "${KUBECONFIG_PATH}" ]]; then
    echo "==> Cleaning up isolated benchmark namespaces (${BENCH_NS}*) and bench ClusterProfiles..."
    KUBECONFIG="${KUBECONFIG_PATH}" kubectl delete clusterprofiles -l sveltos-bench=true --ignore-not-found --wait=false >/dev/null 2>&1 || true
    local ns_list
    ns_list="$(KUBECONFIG="${KUBECONFIG_PATH}" kubectl get ns -o name 2>/dev/null | grep -E "^namespace/${BENCH_NS}($|-t-)" || true)"
    if [[ -n "${ns_list}" ]]; then
      echo "${ns_list}" | xargs -r env KUBECONFIG="${KUBECONFIG_PATH}" kubectl delete --ignore-not-found --wait=false >/dev/null 2>&1 || true
    fi
  fi
}

cleanup() {
  stop_controller
  if [[ -n "${TMP_WORKTREE}" && -d "${TMP_WORKTREE}" ]]; then
    git -C "${REPO_ROOT}" worktree remove --force "${TMP_WORKTREE}" >/dev/null 2>&1 || rm -rf "${TMP_WORKTREE}"
  fi
}
trap cleanup EXIT

emit_tables() {
  local base_json="$1"
  local opt_json="$2"
  local same_qps_json="${3:-}"
  local stress_json="${4:-}"

  python3 - "${base_json}" "${opt_json}" "${same_qps_json}" "${stress_json}" <<'PY'
import json, sys, os

base_path, opt_path, same_qps_path, stress_path = sys.argv[1:5]

def load(p):
    if not p or not os.path.exists(p):
        return None
    with open(p) as f:
        return json.load(f)

base = load(base_path)
opt = load(opt_path)
same_qps = load(same_qps_path)
stress = load(stress_path)

if not opt:
    print("No optimized report available to format.", file=sys.stderr)
    sys.exit(1)

def by_name(rep):
    return {r["name"]: r for r in rep.get("results", [])} if rep else {}

bmap = by_name(base)
omap = by_name(opt)
sqmap = by_name(same_qps)

def fmt_ms(v):
    if v >= 10000:
        return f"{v/1000:.2f}s"
    return f"{v:.1f}ms"

print("\n================ MARKDOWN COMPARISON TABLE ================\n")
if base:
    hdr = "| Benchmark | Baseline | Optimized | Speedup |"
    sep = "|---|---:|---:|---:|"
    if same_qps:
        hdr = "| Benchmark | Baseline (40 QPS) | Opt Same-QPS (40 QPS) | Opt Full | Full Speedup |"
        sep = "|---|---:|---:|---:|---:|"
    print(hdr)
    print(sep)
    b_tot, o_tot, sq_tot = 0.0, 0.0, 0.0
    for r in opt.get("results", []):
        name = r["name"]
        oms = r["durationMs"]
        o_tot += oms
        br = bmap.get(name)
        bms = br["durationMs"] if br else 0.0
        b_tot += bms
        sp = f"**{bms/oms:.1f}x**" if (bms > 0 and oms > 0) else "-"
        if same_qps:
            sqr = sqmap.get(name)
            sqms = sqr["durationMs"] if sqr else 0.0
            sq_tot += sqms
            print(f"| `{name}` | {fmt_ms(bms)} | {fmt_ms(sqms)} | {fmt_ms(oms)} | {sp} |")
        else:
            print(f"| `{name}` | {fmt_ms(bms)} | {fmt_ms(oms)} | {sp} |")
    tot_sp = f"**{b_tot/o_tot:.1f}x**" if (b_tot > 0 and o_tot > 0) else "-"
    if same_qps:
        print(f"| **TOTAL ({len(opt.get('results', []))} ops)** | **{fmt_ms(b_tot)}** | **{fmt_ms(sq_tot)}** | **{fmt_ms(o_tot)}** | {tot_sp} |")
    else:
        print(f"| **TOTAL ({len(opt.get('results', []))} ops)** | **{fmt_ms(b_tot)}** | **{fmt_ms(o_tot)}** | {tot_sp} |")

    print("\n### OpenTelemetry & API Server Telemetry")
    print("| Metric | Baseline | Optimized | Reduction |")
    print("|---|---:|---:|---:|")
    for label, key in [
        ("K8s API Calls", "k8sApiCalls"),
        ("Discovery Calls", "k8sDiscoveryCalls"),
        ("HTTP 409 Conflicts", "k8s409Conflicts"),
        ("OTel Spans Recorded", "otelSpansTotal"),
    ]:
        bv = base.get(key, 0)
        ov = opt.get(key, 0)
        red = f"{bv/ov:.1f}x fewer" if (bv > 0 and ov > 0) else ("eliminated" if bv > 0 and ov == 0 else "-")
        print(f"| {label} | {bv} | {ov} | {red} |")
else:
    print("| Benchmark | Duration | Status |")
    print("|---|---:|---|")
    for r in opt.get("results", []):
        status = "PASS" if r.get("passed") else f"FAIL ({r.get('error', '')})"
        print(f"| `{r['name']}` | {fmt_ms(r['durationMs'])} | {status} |")
    print(f"| **TOTAL** | **{fmt_ms(opt.get('totalDurationMs', 0))}** | K8s API={opt.get('k8sApiCalls',0)} 409s={opt.get('k8s409Conflicts',0)} |")

if stress:
    print("\n### 50-Cluster Fleet Stress Test")
    print("| Operation | Duration | K8s API Calls | HTTP 409s |")
    print("|---|---:|---:|---:|")
    for r in (stress.get("results") or []):
        print(f"| `{r['name']}` | {fmt_ms(r['durationMs'])} | {stress.get('k8sApiCalls',0)} (total) | {stress.get('k8s409Conflicts',0)} (total) |")

print("\n================ SLACK-READY TABLE (COPY/PASTE) ================\n")
print("```")
if base:
    b_tot = sum(bmap[r["name"]]["durationMs"] for r in opt.get("results", []) if r["name"] in bmap)
    o_tot = sum(r["durationMs"] for r in opt.get("results", []))
    print(f"Sveltos addon-controller Benchmark ({len(opt.get('results',[]))} real-cluster ops)")
    print(f"Total: {fmt_ms(b_tot)} -> {fmt_ms(o_tot)} ({b_tot/o_tot:.1f}x faster)" if o_tot > 0 else "")
    if same_qps:
        sq_tot = sum(sqmap[r["name"]]["durationMs"] for r in opt.get("results", []) if r["name"] in sqmap)
        print(f"Same-QPS (40/20): {fmt_ms(b_tot)} -> {fmt_ms(sq_tot)} ({b_tot/sq_tot:.1f}x faster)" if sq_tot > 0 else "")
    print("")
    print(f"{'Benchmark':<32} {'Baseline':>10} {'Optimized':>10} {'Speedup':>9}")
    print("-" * 64)
    for r in opt.get("results", []):
        name = r["name"]
        oms = r["durationMs"]
        bms = bmap.get(name, {}).get("durationMs", 0.0)
        sp = f"{bms/oms:.1f}x" if (bms > 0 and oms > 0) else "-"
        print(f"{name:<32} {fmt_ms(bms):>10} {fmt_ms(oms):>10} {sp:>9}")
    print("-" * 64)
    print(f"{'TOTAL':<32} {fmt_ms(b_tot):>10} {fmt_ms(o_tot):>10} {f'{b_tot/o_tot:.1f}x':>9}")
    print("")
    print(f"OTel Telemetry: API calls {base.get('k8sApiCalls',0)} -> {opt.get('k8sApiCalls',0)} | "
          f"Discovery {base.get('k8sDiscoveryCalls',0)} -> {opt.get('k8sDiscoveryCalls',0)} | "
          f"409s {base.get('k8s409Conflicts',0)} -> {opt.get('k8s409Conflicts',0)}")
else:
    for r in opt.get("results", []):
        print(f"{r['name']:<32} {fmt_ms(r['durationMs']):>10}  {'PASS' if r.get('passed') else 'FAIL'}")
print("```")
PY
}

# Report-only comparison mode (no cluster needed).
if [[ -n "${OPTIMIZED_REPORT}" ]]; then
  emit_tables "${BASELINE_REPORT}" "${OPTIMIZED_REPORT}"
  exit 0
fi

mkdir -p "${OUT_DIR}"

if [[ ! -f "${KUBECONFIG_PATH}" ]]; then
  echo "ERROR: kubeconfig not found at ${KUBECONFIG_PATH}" >&2
  exit 1
fi

# Build benchmark harness binary if not supplied.
if [[ -z "${BENCH_BIN}" ]]; then
  BENCH_BIN="${OUT_DIR}/sveltos-bench"
  echo "==> Building sveltos-bench -> ${BENCH_BIN}"
  (cd "${REPO_ROOT}" && go build -o "${BENCH_BIN}" ./hack/bench)
fi

# Build optimized addon-controller binary if not supplied.
if [[ -z "${OPTIMIZED_BIN}" ]]; then
  OPTIMIZED_BIN="${OUT_DIR}/addon-controller-optimized"
  echo "==> Building optimized addon-controller (HEAD) -> ${OPTIMIZED_BIN}"
  (cd "${REPO_ROOT}" && go build -o "${OPTIMIZED_BIN}" ./cmd)
fi

# Optionally build baseline addon-controller from a git ref in a temporary worktree.
if [[ -z "${BASELINE_REPORT}" && -z "${BASELINE_BIN}" && -n "${BASELINE_REF}" ]]; then
  TMP_WORKTREE="$(mktemp -d "${TMPDIR:-/tmp}/sveltos-baseline-XXXXXX")"
  echo "==> Creating temporary worktree for baseline ref '${BASELINE_REF}' at ${TMP_WORKTREE}"
  git -C "${REPO_ROOT}" worktree add --detach "${TMP_WORKTREE}" "${BASELINE_REF}" >/dev/null
  BASELINE_BIN="${OUT_DIR}/addon-controller-baseline"
  echo "==> Building baseline addon-controller (${BASELINE_REF}) -> ${BASELINE_BIN}"
  (cd "${TMP_WORKTREE}" && go build -o "${BASELINE_BIN}" ./cmd)
fi

run_suite() {
  local run_label="$1"
  local ctrl_bin="$2"
  local clusters_n="$3"
  local only_arg="$4"
  shift 4
  local extra_ctrl_flags=("$@")

  local trace_file="${OUT_DIR}/trace-${run_label}.ndjson"
  local report_file="${OUT_DIR}/report-${run_label}.json"
  local ctrl_log="${OUT_DIR}/controller-${run_label}.log"

  rm -f "${trace_file}" "${report_file}" "${ctrl_log}"

  # Detect whether this binary supports --otel-trace-file (optimized/instrumented builds do).
  local otel_flags=()
  if "${ctrl_bin}" --help 2>&1 | grep -q -- "--otel-trace-file"; then
    otel_flags=(--otel-trace-file="${trace_file}")
  fi

  echo "==> Starting addon-controller [${run_label}] (clusters=${clusters_n})..."
  NAMESPACE="${BENCH_NS}" KUBECONFIG="${KUBECONFIG_PATH}" \
    "${ctrl_bin}" \
    --kubeconfig="${KUBECONFIG_PATH}" \
    --diagnostics-address=0 \
    --health-addr=0 \
    --disable-telemetry \
    --v=2 \
    "${otel_flags[@]}" \
    "${extra_ctrl_flags[@]}" \
    >"${ctrl_log}" 2>&1 &
  ACTIVE_CTRL_PID=$!

  sleep 2
  if ! kill -0 "${ACTIVE_CTRL_PID}" 2>/dev/null; then
    echo "ERROR: addon-controller [${run_label}] exited early; last 30 lines of ${ctrl_log}:" >&2
    tail -n 30 "${ctrl_log}" >&2
    exit 1
  fi

  local bench_args=(
    --kubeconfig-path="${KUBECONFIG_PATH}"
    --namespace="${BENCH_NS}"
    --label="${run_label}"
    --clusters="${clusters_n}"
    --timeout="${CTRL_TIMEOUT}"
    --report-file="${report_file}"
  )
  if [[ -n "${otel_flags[*]:-}" ]]; then
    bench_args+=(--trace-file="${trace_file}")
  fi
  if [[ -n "${only_arg}" ]]; then
    bench_args+=(--only="${only_arg}")
  fi

  echo "==> Running sveltos-bench [${run_label}]..."
  "${BENCH_BIN}" "${bench_args[@]}"

  stop_controller
  echo "==> Completed [${run_label}] -> ${report_file}"
}

if [[ -z "${BASELINE_REPORT}" && -n "${BASELINE_BIN}" ]]; then
  run_suite "baseline" "${BASELINE_BIN}" "${CLUSTERS}" "${ONLY_FILTER}"
  BASELINE_REPORT="${OUT_DIR}/report-baseline.json"
fi

run_suite "optimized" "${OPTIMIZED_BIN}" "${CLUSTERS}" "${ONLY_FILTER}"
OPT_REPORT="${OUT_DIR}/report-optimized.json"

SAME_QPS_REPORT=""
if [[ "${RUN_SAME_QPS}" == "true" ]]; then
  run_suite "optimized-same-qps" "${OPTIMIZED_BIN}" "${CLUSTERS}" "${ONLY_FILTER}" \
    --concurrent-reconciles=10 --worker-number=20 \
    --kube-api-qps=40 --kube-api-burst=120 \
    --managed-cluster-kube-api-qps=20 --managed-cluster-kube-api-burst=60
  SAME_QPS_REPORT="${OUT_DIR}/report-optimized-same-qps.json"
fi

STRESS_REPORT=""
if [[ "${RUN_STRESS_50}" == "true" ]]; then
  run_suite "stress-50c" "${OPTIMIZED_BIN}" 50 "fanout_50_clusters,fanout_50_delete"
  STRESS_REPORT="${OUT_DIR}/report-stress-50c.json"
fi

cleanup_cluster

emit_tables "${BASELINE_REPORT}" "${OPT_REPORT}" "${SAME_QPS_REPORT}" "${STRESS_REPORT}" | tee "${OUT_DIR}/summary.md"
echo ""
echo "All reports and OTel traces saved under: ${OUT_DIR}"
