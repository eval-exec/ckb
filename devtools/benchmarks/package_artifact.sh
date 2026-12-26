#!/usr/bin/env bash
# Package a standalone, lightweight Artifact repository for Experiment 3.
#
# Can be run in two stages:
#   1. Skeleton (before 96-core results exist): exports README.md, the Rust
#      harness patch against upstream CKB, and the benchmark/analysis scripts.
#   2. With results (after run_suite.sh finishes): also copies env.json and all
#      window results (workload_stats.json, runs.jsonl, raw/*.csv, raw/*.log),
#      optionally anonymizing host/user paths, and regenerates summary.md,
#      summary.json, and tables/*.csv so every number is guaranteed consistent.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

BASE_COMMIT="9e665a688"
RESULTS_DIR=""
OUT_DIR=""
ANONYMIZE=0
INIT_GIT=0

usage() {
    cat <<'EOF'
Usage: package_artifact.sh --out-dir <artifact-dir> [options]

Required:
  --out-dir <path>          Destination directory for the standalone artifact repo

Options:
  --results-dir <path>      Optional output directory produced by run_suite.sh
                            (omit to generate the code/scripts skeleton first,
                            then re-run with --results-dir once measurements finish)
  --base-commit <rev>       Upstream CKB base commit for the Rust harness patch
                            (default: 9e665a688)
  --anonymize               Redact hostname and local absolute paths in env.json
                            and copied logs (recommended for double-blind review)
  --init-git                Run `git init` in --out-dir if not already a git repo
  -h, --help                Show this help message

Examples:
  # Stage 1: build skeleton repo now (no results yet)
  devtools/benchmarks/package_artifact.sh \
    --out-dir ../ckb-parallel-verify-artifact --init-git

  # Stage 2: add 96-core results later and commit to the artifact repo
  devtools/benchmarks/package_artifact.sh \
    --out-dir ../ckb-parallel-verify-artifact \
    --results-dir /path/to/exp3-results \
    --anonymize
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --out-dir)
            OUT_DIR="$2"; shift 2 ;;
        --results-dir)
            RESULTS_DIR="$2"; shift 2 ;;
        --base-commit)
            BASE_COMMIT="$2"; shift 2 ;;
        --anonymize)
            ANONYMIZE=1; shift ;;
        --init-git)
            INIT_GIT=1; shift ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2 ;;
    esac
done

if [[ -z "$OUT_DIR" ]]; then
    echo "error: --out-dir is required" >&2
    usage >&2
    exit 2
fi

if [[ -n "$RESULTS_DIR" && ! -d "$RESULTS_DIR" ]]; then
    echo "error: --results-dir does not exist: $RESULTS_DIR" >&2
    exit 1
fi

BASE_FULL="$(git -C "$REPO_ROOT" rev-parse --verify "${BASE_COMMIT}^{commit}")"
HEAD_FULL="$(git -C "$REPO_ROOT" rev-parse HEAD)"

mkdir -p "$OUT_DIR/patches" "$OUT_DIR/scripts"

# 1. Generate clean unified Rust harness patch (author-free for double-blind friendliness)
PATCH_PATH="$OUT_DIR/patches/ckb-exp3-harness.patch"
git -C "$REPO_ROOT" diff "$BASE_FULL..HEAD" -- \
    Cargo.lock ckb-bin/ util/app-config/ verification/ \
    > "$PATCH_PATH"

if [[ ! -s "$PATCH_PATH" ]]; then
    echo "error: generated patch is empty (check --base-commit $BASE_COMMIT)" >&2
    exit 1
fi

# 2. Copy benchmark & analysis scripts
for f in run_suite.sh summarize_suite.py iqr_speedup.py pick_windows.py; do
    cp "$SCRIPT_DIR/$f" "$OUT_DIR/scripts/$f"
    chmod +x "$OUT_DIR/scripts/$f"
done

# 3. Generate standalone Artifact README.md
cat > "$OUT_DIR/README.md" <<EOF
# Experiment 3 Artifact: CKB Native Parallel Block Verification

Lightweight, self-contained reproducibility artifact for the CKB native
parallel transaction verification benchmark (Experiment 3).

## Repository Layout

\`\`\`text
.
├── README.md                          # Build, reproduction, and verification instructions
├── env.json                           # Hardware, OS, kernel, disk, compiler, and CKB metadata
├── patches/
│   └── ckb-exp3-harness.patch         # Unified Rust patch on top of upstream CKB (${BASE_FULL:0:9})
├── scripts/
│   ├── run_suite.sh                   # Multi-round runner (env capture + warm-up + interleaved rounds)
│   ├── summarize_suite.py             # Stdlib-only aggregator (Mean ± SD, 95% CI, IQR, p95, workload)
│   ├── iqr_speedup.py                 # Single-round per-block speedup helper
│   └── pick_windows.py                # Optional helper to inspect --scan-windows CSV output
└── results/                           # Raw per-round CSVs, logs, workload stats, and summary tables
    ├── summary.md
    ├── summary.json
    ├── tables/
    └── <window>/
        ├── workload_stats.json
        ├── runs.jsonl
        └── raw/
\`\`\`

## 1. Verify Paper Tables Offline (Takes ~2 Seconds, No CKB Node Required)

Using only Python 3 standard library, recompute every table directly from the
published raw per-block CSVs:

\`\`\`bash
python3 scripts/summarize_suite.py \\
    --input-dir results \\
    --min-txs 1,100 \\
    --out-md results/summary.md \\
    --out-json results/summary.json \\
    --out-csv-dir results/tables
\`\`\`

## 2. Reproduce From Scratch on a Synced CKB Mainnet Node

### 2.1 Apply the Harness Patch and Build (\`--profile prod\`)

\`\`\`bash
git clone https://github.com/nervosnetwork/ckb.git
cd ckb
git checkout ${BASE_FULL}
git apply /path/to/patches/ckb-exp3-harness.patch

# Production profile: lto = true, codegen-units = 1, overflow-checks = true
make prod
./target/prod/ckb replay --help | grep -E "timing-csv|workload-stats"
\`\`\`

### 2.2 Run the Multi-Round Suite

Stop the CKB node (or point \`--data-dir\` at a dedicated copy of the chain
data directory). Do not run benchmark processes concurrently.

\`\`\`bash
/path/to/scripts/run_suite.sh \\
    --ckb ./target/prod/ckb \\
    --data-dir <ckb-node-data-dir> \\
    --out-dir ./results \\
    --window window_a:11990222:11991221 \\
    --window window_b:12675923:12676922 \\
    --rounds 5 \\
    --warmup-rounds 1
\`\`\`

## 3. Measurement & Methodology Notes

- **Dedicated thread pool**: \`CKB_CONTEXTUAL_VERIFY_THREADS\` configures a
  dedicated \`ContextualVerify\` rayon thread pool without altering CKB's global
  rayon pool.
- **Warm-up & cache isolation**: Each warm-up and timed run executes in a fresh
  \`ckb replay --verify-only\` OS process. Discarded warm-up run(s) at high
  thread count warm the OS page cache for the window's RocksDB SST pages, while
  every timed run starts with an empty in-memory \`txs_verify_cache\` so every
  transaction script executes in full.
- **Alternating round order**: Odd rounds run thread counts ascending
  (\`1→2→4→8→16→32\`) and even rounds run descending (\`32→16→8→4→2→1\`) to
  mitigate monotonic system or thermal drift.
- **Per-block timing columns**: \`block,tx_count,txs_verify_ns,block_level_ns,resolve_ns,cycles\`.
  - \`txs_verify_ns\` measures only the parallel per-transaction verification phase
    inside the \`ContextualVerify\` pool (excluding resolution, block-level checks,
    and CSV I/O).
  - \`resolve_ns\` is a conservative upper bound relative to live-tip block import:
    \`HistoricalCellProvider\` reconstructs spent historical inputs from their
    creating transactions and recomputes \`calc_data_hash\`, whereas live import
    reads live cells directly. \`txs_verify_ns\` is unaffected.
  - \`Switch::DISABLE_UNCLES\` is set because a synced tip DB's global uncle index
    already contains historical uncles in the verified range; uncle checks are
    minor block-level metadata checks outside \`txs_verify_ns\`.
- **Per-block speedup distributions**: \`summarize_suite.py\` reports \`Mean\`,
  \`Median\`, \`Q1\`, \`Q3\`, \`IQR\`, and \`p95\` under both:
  - *Method A*: ratio of cross-round mean per-block times (\`mean_r(T_1(b)) / mean_r(T_k(b))\`);
  - *Method B*: cross-round \`Mean ± SD\` of each round's per-block distribution
    statistics.
EOF

# 4. Copy and (optionally) anonymize results when --results-dir is provided
if [[ -n "$RESULTS_DIR" ]]; then
    RESULTS_ABS="$(cd "$RESULTS_DIR" && pwd)"
    mkdir -p "$OUT_DIR/results"

    if [[ -f "$RESULTS_ABS/env.json" ]]; then
        cp "$RESULTS_ABS/env.json" "$OUT_DIR/env.json"
    fi

    # Copy each window directory (excluding any top-level suite.log / suite.pid)
    copied_windows=0
    for child in "$RESULTS_ABS"/*; do
        [[ -d "$child" ]] || continue
        base="$(basename "$child")"
        [[ "$base" == "tables" ]] && continue
        if [[ -d "$child/raw" ]] || compgen -G "$child/*.csv" > /dev/null; then
            rm -rf "$OUT_DIR/results/$base"
            mkdir -p "$OUT_DIR/results/$base"
            [[ -f "$child/workload_stats.json" ]] && cp "$child/workload_stats.json" "$OUT_DIR/results/$base/"
            [[ -f "$child/runs.jsonl" ]] && cp "$child/runs.jsonl" "$OUT_DIR/results/$base/"
            if [[ -d "$child/raw" ]]; then
                cp -r "$child/raw" "$OUT_DIR/results/$base/raw"
            else
                cp "$child"/*.csv "$OUT_DIR/results/$base/" 2>/dev/null || true
                cp "$child"/*.log "$OUT_DIR/results/$base/" 2>/dev/null || true
            fi
            copied_windows=$((copied_windows + 1))
        fi
    done

    if [[ "$ANONYMIZE" -eq 1 ]]; then
        python3 - "$OUT_DIR" "$RESULTS_ABS" "$REPO_ROOT" <<'PY'
import json
import os
import sys
from pathlib import Path

out_dir = Path(sys.argv[1])
results_abs = sys.argv[2]
repo_root = sys.argv[3]
home_dir = os.path.expanduser("~")

env_path = out_dir / "env.json"
ckb_bin_orig = None
if env_path.is_file():
    env = json.loads(env_path.read_text(encoding="utf-8"))
    ckb_bin_orig = env.get("ckb_bin")
    env["hostname"] = "bench-server"
    env["ckb_bin"] = "./target/prod/ckb"
    if isinstance(env.get("uname"), str):
        parts = env["uname"].split()
        if len(parts) >= 2:
            parts[1] = "bench-server"
            env["uname"] = " ".join(parts)
    env_path.write_text(json.dumps(env, indent=2) + "\n", encoding="utf-8")

replacements = [
    (results_abs, "<RESULTS_DIR>"),
    (repo_root, "<CKB_REPO>"),
]
if ckb_bin_orig and ckb_bin_orig not in ("./target/prod/ckb", "<dry-run>"):
    replacements.append((ckb_bin_orig, "./target/prod/ckb"))
if home_dir and home_dir != "/":
    replacements.append((home_dir, "<HOME>"))

for log_file in (out_dir / "results").rglob("*.log"):
    text = log_file.read_text(encoding="utf-8", errors="replace")
    new_text = text
    for old, new in replacements:
        if old:
            new_text = new_text.replace(old, new)
    if new_text != text:
        log_file.write_text(new_text, encoding="utf-8")
PY
    fi

    if [[ "$copied_windows" -gt 0 ]]; then
        python3 "$OUT_DIR/scripts/summarize_suite.py" \
            --input-dir "$OUT_DIR/results" \
            --min-txs 1,100 \
            --out-md "$OUT_DIR/results/summary.md" \
            --out-json "$OUT_DIR/results/summary.json" \
            --out-csv-dir "$OUT_DIR/results/tables"
    fi
fi

if [[ "$INIT_GIT" -eq 1 && ! -d "$OUT_DIR/.git" ]]; then
    git -C "$OUT_DIR" init -b main >/dev/null 2>&1 || git -C "$OUT_DIR" init >/dev/null 2>&1
fi

echo "Packaged artifact at: $OUT_DIR"
echo "  base commit: $BASE_FULL"
echo "  head commit: $HEAD_FULL"
echo "  patch:       $PATCH_PATH ($(wc -l < "$PATCH_PATH") lines)"
if [[ -n "$RESULTS_DIR" ]]; then
    echo "  results:     packaged from $RESULTS_DIR (anonymize=$ANONYMIZE)"
else
    echo "  results:     skeleton only (re-run with --results-dir once 96-core runs finish)"
fi
