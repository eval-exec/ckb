#!/usr/bin/env bash
# Automated multi-round benchmark runner for `ckb replay --verify-only`.
#
# Features:
#   - Captures hardware, OS, kernel, git commit, rustc, and CKB version to env.json
#   - Optionally exports per-window transaction/script workload stats via --workload-stats
#   - Runs separate-process warm-up(s) at high thread count (default: 1x at k=32)
#     and discards results so OS page cache is warm while in-process txs_verify_cache
#     starts empty on every timed run
#   - Runs R timed rounds across all configured thread counts, alternating thread
#     order between odd/even rounds to mitigate monotonic drift
#   - Records UTC timestamps, load averages, wall-clock elapsed time, raw logs,
#     and per-block CSVs for every run
#   - Automatically invokes summarize_suite.py at the end

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

CKB_BIN="${CKB_BIN:-$REPO_ROOT/target/prod/ckb}"
DATA_DIR=""
OUT_DIR=""
THREADS_CSV="1,2,4,8,16,32"
ROUNDS=5
WARMUP_ROUNDS=1
WARMUP_THREADS=""
SKIP_WORKLOAD_STATS=0
SKIP_SUMMARY=0
DRY_RUN=0
WINDOWS=()

usage() {
    cat <<'EOF'
Usage: run_suite.sh --data-dir <ckb-data-dir> --out-dir <output-dir> [options]

Required:
  --data-dir <path>         CKB node data directory passed to `-C` (node must be stopped,
                            or point to a copy of the data directory)
  --out-dir <path>          Output directory for raw CSVs, logs, env.json, and summaries

Options:
  --ckb <path>              Path to ckb binary (default: ./target/prod/ckb)
  --window <name:from:to>   Window to benchmark (repeatable).
                            Default: window_a:11990222:11991221
  --threads <csv>           Comma-separated thread counts (default: 1,2,4,8,16,32)
  --rounds <N>              Timed rounds per thread count (default: 5)
  --warmup-rounds <N>       Discarded warm-up runs per window before timing (default: 1)
  --warmup-threads <K>      Thread count for warm-up runs (default: max of --threads)
  --skip-workload-stats     Skip running `--workload-stats` for each window
  --skip-summary            Skip running summarize_suite.py at the end
  --dry-run                 Print planned commands without executing ckb
  -h, --help                Show this help message

Example:
  devtools/benchmarks/run_suite.sh \
    --data-dir /data/ckb-mainnet \
    --out-dir /data/exp3-results \
    --window window_a:11990222:11991221 \
    --window window_b:14000000:14000999 \
    --rounds 5 --warmup-rounds 1
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --ckb)
            CKB_BIN="$2"; shift 2 ;;
        --data-dir)
            DATA_DIR="$2"; shift 2 ;;
        --out-dir)
            OUT_DIR="$2"; shift 2 ;;
        --window)
            WINDOWS+=("$2"); shift 2 ;;
        --threads)
            THREADS_CSV="$2"; shift 2 ;;
        --rounds)
            ROUNDS="$2"; shift 2 ;;
        --warmup-rounds)
            WARMUP_ROUNDS="$2"; shift 2 ;;
        --warmup-threads)
            WARMUP_THREADS="$2"; shift 2 ;;
        --skip-workload-stats)
            SKIP_WORKLOAD_STATS=1; shift ;;
        --skip-summary)
            SKIP_SUMMARY=1; shift ;;
        --dry-run)
            DRY_RUN=1; shift ;;
        -h|--help)
            usage; exit 0 ;;
        *)
            echo "error: unknown argument: $1" >&2
            usage >&2
            exit 2 ;;
    esac
done

if [[ -z "$DATA_DIR" || -z "$OUT_DIR" ]]; then
    echo "error: --data-dir and --out-dir are required" >&2
    usage >&2
    exit 2
fi

if [[ ${#WINDOWS[@]} -eq 0 ]]; then
    WINDOWS=("window_a:11990222:11991221")
fi

IFS=',' read -r -a THREADS <<< "$THREADS_CSV"
if [[ ${#THREADS[@]} -eq 0 ]]; then
    echo "error: --threads cannot be empty" >&2
    exit 2
fi

if [[ -z "$WARMUP_THREADS" ]]; then
    max_t=0
    for t in "${THREADS[@]}"; do
        if (( t > max_t )); then
            max_t=$t
        fi
    done
    WARMUP_THREADS="$max_t"
fi

if [[ "$DRY_RUN" -eq 0 ]]; then
    if [[ ! -x "$CKB_BIN" ]]; then
        echo "error: ckb binary not executable: $CKB_BIN" >&2
        echo "hint: build with 'make prod' or pass --ckb <path>" >&2
        exit 1
    fi
    if [[ ! -d "$DATA_DIR" ]]; then
        echo "error: data directory does not exist: $DATA_DIR" >&2
        exit 1
    fi
    if ! "$CKB_BIN" replay --help 2>&1 | grep -q "timing-csv"; then
        echo "error: $CKB_BIN does not support 'replay --verify-only --timing-csv'" >&2
        exit 1
    fi
fi

mkdir -p "$OUT_DIR"

collect_env_json() {
    local env_path="$1"
    python3 - "$env_path" "$CKB_BIN" "$REPO_ROOT" "$THREADS_CSV" "$ROUNDS" "$WARMUP_ROUNDS" "$WARMUP_THREADS" "${WINDOWS[@]}" <<'PY'
import json
import os
import platform
import subprocess
import sys
from datetime import datetime, timezone

env_path, ckb_bin, repo_root, threads_csv, rounds, warmup_rounds, warmup_threads, *windows = sys.argv[1:]

def run_cmd(cmd, cwd=None):
    try:
        out = subprocess.check_output(cmd, cwd=cwd, stderr=subprocess.STDOUT, text=True, timeout=10)
        return out.strip()
    except Exception as exc:
        return f"<unavailable: {exc}>"

def read_file(path):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            return f.read().strip()
    except Exception:
        return None

os_release = {}
raw_os = read_file("/etc/os-release")
if raw_os:
    for line in raw_os.splitlines():
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            os_release[k] = v.strip().strip('"')

mem_total_kb = None
raw_mem = read_file("/proc/meminfo")
if raw_mem:
    for line in raw_mem.splitlines():
        if line.startswith("MemTotal:"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                mem_total_kb = int(parts[1])
            break

parsed_windows = []
for spec in windows:
    parts = spec.split(":")
    if len(parts) == 3:
        parsed_windows.append({"name": parts[0], "from": int(parts[1]), "to": int(parts[2])})
    else:
        parsed_windows.append({"raw": spec})

env = {
    "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
    "hostname": platform.node(),
    "uname": run_cmd(["uname", "-a"]),
    "os_pretty_name": os_release.get("PRETTY_NAME"),
    "kernel": platform.release(),
    "lscpu": run_cmd(["lscpu"]),
    "mem_total_kib": mem_total_kb,
    "mem_total_gib": round(mem_total_kb / (1024 * 1024), 2) if mem_total_kb else None,
    "block_devices": run_cmd(["lsblk", "-d", "-o", "NAME,ROTA,SIZE,MODEL,TRAN"]),
    "ckb_bin": ckb_bin,
    "ckb_version": run_cmd([ckb_bin, "--version"]) if os.path.exists(ckb_bin) else "<dry-run>",
    "rustc_version": run_cmd(["rustc", "--version"]),
    "cargo_version": run_cmd(["cargo", "--version"]),
    "git_commit": run_cmd(["git", "rev-parse", "HEAD"], cwd=repo_root),
    "git_branch": run_cmd(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=repo_root),
    "git_dirty": bool(run_cmd(["git", "status", "--porcelain"], cwd=repo_root)),
    "suite_config": {
        "threads": [int(x) for x in threads_csv.split(",") if x.strip()],
        "rounds": int(rounds),
        "warmup_rounds": int(warmup_rounds),
        "warmup_threads": int(warmup_threads),
        "warmup_protocol": (
            "Separate-process `ckb replay --verify-only` invocation(s) discarded before timed rounds. "
            "Warms OS page cache while keeping per-process `txs_verify_cache` cold on every timed run."
        ),
        "round_ordering": "Alternating thread order (odd rounds ascending, even rounds descending).",
        "windows": parsed_windows,
    },
}

with open(env_path, "w", encoding="utf-8") as f:
    json.dump(env, f, indent=2)
    f.write("\n")
PY
}

append_run_record() {
    python3 - "$@" <<'PY'
import json
import sys

(
    jsonl_path,
    window_name,
    from_block,
    to_block,
    round_num,
    threads,
    order_index,
    start_utc,
    end_utc,
    wall_secs,
    load_before,
    load_after,
    csv_rel,
    log_rel,
) = sys.argv[1:]

record = {
    "window": window_name,
    "from_block": int(from_block),
    "to_block": int(to_block),
    "round": int(round_num),
    "threads": int(threads),
    "order_index": int(order_index),
    "start_utc": start_utc,
    "end_utc": end_utc,
    "wall_secs": float(wall_secs),
    "loadavg_before": load_before,
    "loadavg_after": load_after,
    "csv": csv_rel,
    "log": log_rel,
}
with open(jsonl_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(record) + "\n")
PY
}

now_utc() {
    date -u +"%Y-%m-%dT%H:%M:%SZ"
}

now_epoch_ms() {
    python3 -c 'import time; print(f"{time.monotonic():.6f}")'
}

read_loadavg() {
    if [[ -r /proc/loadavg ]]; then
        cat /proc/loadavg
    else
        echo "unavailable"
    fi
}

echo "=== Recording environment to $OUT_DIR/env.json ==="
collect_env_json "$OUT_DIR/env.json"

for spec in "${WINDOWS[@]}"; do
    IFS=':' read -r win_name win_from win_to <<< "$spec"
    if [[ -z "$win_name" || -z "$win_from" || -z "$win_to" ]]; then
        echo "error: invalid --window spec '$spec' (expected name:from:to)" >&2
        exit 2
    fi

    win_dir="$OUT_DIR/$win_name"
    raw_dir="$win_dir/raw"
    runs_jsonl="$win_dir/runs.jsonl"
    mkdir -p "$raw_dir"

    echo ""
    echo "================================================================"
    echo "Window: $win_name ($win_from..=$win_to)"
    echo "  threads: $THREADS_CSV | rounds: $ROUNDS | warmup: ${WARMUP_ROUNDS}x @ k=$WARMUP_THREADS"
    echo "================================================================"

    # 1. Workload composition stats (standalone, no VM execution)
    if [[ "$SKIP_WORKLOAD_STATS" -eq 0 ]]; then
        stats_json="$win_dir/workload_stats.json"
        stats_log="$raw_dir/workload_stats.log"
        echo "[$(now_utc)] Collecting workload stats -> $stats_json"
        if [[ "$DRY_RUN" -eq 1 ]]; then
            echo "  DRY-RUN: $CKB_BIN -C $DATA_DIR replay --workload-stats $stats_json $win_from $win_to"
        else
            "$CKB_BIN" -C "$DATA_DIR" replay --workload-stats "$stats_json" "$win_from" "$win_to" \
                2>&1 | tee "$stats_log"
        fi
    fi

    # 2. Separate-process warm-up runs (discarded)
    for (( w=1; w<=WARMUP_ROUNDS; w++ )); do
        warmup_log="$raw_dir/warmup_r${w}_n${WARMUP_THREADS}.log"
        echo "[$(now_utc)] Warm-up $w/$WARMUP_ROUNDS (k=$WARMUP_THREADS, discarded)"
        if [[ "$DRY_RUN" -eq 1 ]]; then
            echo "  DRY-RUN: CKB_CONTEXTUAL_VERIFY_THREADS=$WARMUP_THREADS $CKB_BIN -C $DATA_DIR replay --verify-only $win_from $win_to"
        else
            CKB_CONTEXTUAL_VERIFY_THREADS="$WARMUP_THREADS" \
                "$CKB_BIN" -C "$DATA_DIR" replay --verify-only "$win_from" "$win_to" \
                2>&1 | tee "$warmup_log"
        fi
    done

    # 3. Timed rounds with alternating thread ordering
    if [[ "$DRY_RUN" -eq 0 ]]; then
        : > "$runs_jsonl"
    fi

    for (( r=1; r<=ROUNDS; r++ )); do
        round_threads=()
        if (( r % 2 == 1 )); then
            round_threads=("${THREADS[@]}")
        else
            for (( idx=${#THREADS[@]}-1; idx>=0; idx-- )); do
                round_threads+=("${THREADS[$idx]}")
            done
        fi

        echo ""
        echo "[$(now_utc)] --- Window $win_name | Round $r/$ROUNDS | Order: ${round_threads[*]} ---"
        order_idx=0
        for k in "${round_threads[@]}"; do
            order_idx=$((order_idx + 1))
            csv_file="$raw_dir/r${r}_n${k}.csv"
            log_file="$raw_dir/r${r}_n${k}.log"
            start_utc="$(now_utc)"
            load_before="$(read_loadavg)"
            t0="$(now_epoch_ms)"

            echo "[$start_utc]   round=$r threads=$k -> $csv_file"
            if [[ "$DRY_RUN" -eq 1 ]]; then
                echo "  DRY-RUN: CKB_CONTEXTUAL_VERIFY_THREADS=$k $CKB_BIN -C $DATA_DIR replay --verify-only --timing-csv $csv_file $win_from $win_to"
            else
                CKB_CONTEXTUAL_VERIFY_THREADS="$k" \
                    "$CKB_BIN" -C "$DATA_DIR" replay --verify-only --timing-csv "$csv_file" \
                    "$win_from" "$win_to" \
                    2>&1 | tee "$log_file"
                t1="$(now_epoch_ms)"
                end_utc="$(now_utc)"
                load_after="$(read_loadavg)"
                wall_secs="$(python3 -c "print(f'{float(\"$t1\") - float(\"$t0\"):.3f}')")"
                append_run_record \
                    "$runs_jsonl" "$win_name" "$win_from" "$win_to" \
                    "$r" "$k" "$order_idx" "$start_utc" "$end_utc" "$wall_secs" \
                    "$load_before" "$load_after" "raw/r${r}_n${k}.csv" "raw/r${r}_n${k}.log"
            fi
        done
    done
done

if [[ "$DRY_RUN" -eq 0 && "$SKIP_SUMMARY" -eq 0 && -f "$SCRIPT_DIR/summarize_suite.py" ]]; then
    echo ""
    echo "=== Generating summary report ==="
    python3 "$SCRIPT_DIR/summarize_suite.py" \
        --input-dir "$OUT_DIR" \
        --out-md "$OUT_DIR/summary.md" \
        --out-json "$OUT_DIR/summary.json" \
        --out-csv-dir "$OUT_DIR/tables"
    echo "Summary written to:"
    echo "  $OUT_DIR/summary.md"
    echo "  $OUT_DIR/summary.json"
    echo "  $OUT_DIR/tables/"
fi
