#!/usr/bin/env python3
"""Aggregate multi-round `ckb replay --verify-only --timing-csv` benchmark suites.

Produces all statistics required for Experiment 3 (R1/R2/R4 revision):
  1. Across-round summary per thread count k (Mean ± SD, min-max, exact 95% Student-t CI):
       - txs_verify total time (s), throughput (tx/s), aggregate txs_verify speedup
       - serial resolve total time (s) and share of end-to-end time (%)
       - block_level total time (s)
       - end-to-end total time (s) and end-to-end speedup
  2. Per-block txs_verify speedup distribution (T_1(b) / T_k(b)):
       - Mean, Median (p50), Q1 (p25), Q3 (p75), IQR (Q3-Q1), p95
       - Reported under BOTH definitions:
           (A) Ratio of per-block cross-round mean timings: mean_r(T_1(b)) / mean_r(T_k(b))
           (B) Cross-round Mean ± SD of each round's distribution summary statistics
       - Supports multiple --min-txs thresholds (default: 1 and 100) so normal/mixed
         windows and high-activity burst windows are both accurately summarized.
  3. Optional workload composition summary from `workload_stats.json`.

Pure Python 3 standard library (no numpy/scipy required).
"""

import argparse
import csv
import json
import math
import re
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

# Two-sided 95% Student-t critical values t_{0.975, df} for df = 1..30.
T_CRIT_95 = {
    1: 12.706205,
    2: 4.302653,
    3: 3.182446,
    4: 2.776445,
    5: 2.570582,
    6: 2.446912,
    7: 2.364624,
    8: 2.306004,
    9: 2.262157,
    10: 2.228139,
    11: 2.200985,
    12: 2.178813,
    13: 2.160369,
    14: 2.144787,
    15: 2.131450,
    16: 2.119905,
    17: 2.109816,
    18: 2.100922,
    19: 2.093024,
    20: 2.085963,
    21: 2.079614,
    22: 2.073873,
    23: 2.068658,
    24: 2.063899,
    25: 2.059539,
    26: 2.055529,
    27: 2.051831,
    28: 2.048407,
    29: 2.045230,
    30: 2.042272,
}

# System script hashes verified directly from docs/hashes.toml and CKB consensus.
BUILTIN_SCRIPT_LABELS = {
    ("0x9bd7e06f3ecf4be0f2fcd2188b23f1b9fcc88e5d4b65a8637b17723bbda3cce8", "type"): "secp256k1_blake160_sighash_all",
    ("0x709f3fda12f561cfacf92273c57a98fede188a3f1a59b1f888d113f9cce08649", "data"): "secp256k1_blake160_sighash_all (data)",
    ("0x5c5069eb0857efc65e1bca0c07df34c31663b3622fd3876c876320fc9634e2a8", "type"): "secp256k1_blake160_multisig_all",
    ("0x43400de165f0821abf63dcac299bbdf7fd73898675ee4ddb099b0a0d8db63bfb", "data"): "secp256k1_blake160_multisig_all (data)",
    ("0x82d76d1b75fe2fd9a27dfbaa65a039221a380d76c926f378d3f81cf3e7e13f2e", "type"): "nervos_dao",
    ("0x32064a14ce10d95d4b7343054cc19d73b25b16ae61a6c681011ca781a60c7923", "data"): "nervos_dao (data)",
    ("0x00000000000000000000000000000000000000000000000000545950455f4944", "type"): "type_id",
}

RUN_FILE_RE = re.compile(r"^r(\d+)_n(\d+)\.csv$")
SINGLE_FILE_RE = re.compile(r"^n(\d+)\.csv$")
LOG_RESOLVE_RE = re.compile(r"^\s*resolve:\s*([0-9.]+)s", re.MULTILINE)
LOG_TOTAL_RE = re.compile(r"^\s*total:\s*([0-9.]+)s", re.MULTILINE)


def percentile(sorted_values, quantile):
    """Linear interpolation percentile, matching numpy's default."""
    if not sorted_values:
        return float("nan")
    pos = quantile * (len(sorted_values) - 1)
    lower = int(pos)
    upper = min(lower + 1, len(sorted_values) - 1)
    frac = pos - lower
    return sorted_values[lower] * (1.0 - frac) + sorted_values[upper] * frac


def summarize_samples(values):
    """Return n, mean, sd (sample, ddof=1), min, max, ci95_low, ci95_high, ci95_half."""
    n = len(values)
    if n == 0:
        return None
    mean = sum(values) / n
    vmin = min(values)
    vmax = max(values)
    if n == 1:
        return {
            "n": 1,
            "mean": mean,
            "sd": 0.0,
            "min": vmin,
            "max": vmax,
            "ci95_half": None,
            "ci95_low": None,
            "ci95_high": None,
        }
    var = sum((x - mean) ** 2 for x in values) / (n - 1)
    sd = math.sqrt(var)
    t_crit = T_CRIT_95.get(n - 1, 1.959964)
    half = t_crit * sd / math.sqrt(n)
    return {
        "n": n,
        "mean": mean,
        "sd": sd,
        "min": vmin,
        "max": vmax,
        "ci95_half": half,
        "ci95_low": mean - half,
        "ci95_high": mean + half,
    }


def load_run_csv(csv_path):
    """Load one run CSV (and sibling .log fallback for legacy CSVs without resolve_ns)."""
    blocks = {}
    total_txs = 0
    txs_verify_ns = 0
    block_level_ns = 0
    resolve_ns = 0
    cycles_total = 0
    has_resolve_col = False
    has_cycles_col = False

    with open(csv_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        fields = set(reader.fieldnames or [])
        has_resolve_col = "resolve_ns" in fields
        has_cycles_col = "cycles" in fields
        for row in reader:
            b = int(row["block"])
            tx_count = int(row["tx_count"])
            tv = int(row["txs_verify_ns"])
            bl = int(row["block_level_ns"])
            rs = int(row["resolve_ns"]) if has_resolve_col and row.get("resolve_ns") else 0
            cy = int(row["cycles"]) if has_cycles_col and row.get("cycles") else 0
            blocks[b] = (tx_count, tv, bl, rs, cy)
            total_txs += tx_count
            txs_verify_ns += tv
            block_level_ns += bl
            resolve_ns += rs
            cycles_total += cy

    txs_verify_s = txs_verify_ns / 1e9
    block_level_s = block_level_ns / 1e9
    resolve_s = resolve_ns / 1e9 if has_resolve_col else None
    e2e_s = (resolve_ns + block_level_ns + txs_verify_ns) / 1e9 if has_resolve_col else None

    # Fallback to sibling .log file if CSV came from older harness without resolve_ns
    if resolve_s is None:
        log_path = csv_path.with_suffix(".log")
        if log_path.is_file():
            log_text = log_path.read_text(encoding="utf-8", errors="replace")
            m_res = LOG_RESOLVE_RE.search(log_text)
            if m_res:
                resolve_s = float(m_res.group(1))
            m_tot = LOG_TOTAL_RE.search(log_text)
            if m_tot:
                e2e_s = float(m_tot.group(1))
            elif resolve_s is not None:
                e2e_s = resolve_s + block_level_s + txs_verify_s

    return {
        "path": str(csv_path),
        "block_count": len(blocks),
        "total_txs": total_txs,
        "txs_verify_s": txs_verify_s,
        "block_level_s": block_level_s,
        "resolve_s": resolve_s,
        "e2e_s": e2e_s,
        "txs_per_sec": (total_txs / txs_verify_s) if txs_verify_s > 0 else float("nan"),
        "cycles_total": cycles_total if has_cycles_col else None,
        "blocks": blocks,
    }


def discover_window_runs(window_dir):
    """Return {threads: {round_num: run_data}} from <window_dir>/raw or <window_dir>."""
    raw_dir = window_dir / "raw"
    search_dir = raw_dir if raw_dir.is_dir() else window_dir
    runs_by_k = defaultdict(dict)

    for path in sorted(search_dir.glob("*.csv")):
        m = RUN_FILE_RE.match(path.name)
        if m:
            r = int(m.group(1))
            k = int(m.group(2))
            runs_by_k[k][r] = load_run_csv(path)
            continue
        m_single = SINGLE_FILE_RE.match(path.name)
        if m_single:
            k = int(m_single.group(1))
            runs_by_k[k][1] = load_run_csv(path)

    return dict(sorted(runs_by_k.items()))


def compute_ratio_distribution(base_timings, sample_timings, min_txs):
    """Given {block: (tx_count, txs_verify_ns_float)}, return per-block speedup stats."""
    blocks = [
        b
        for b in base_timings
        if b in sample_timings
        and base_timings[b][0] >= min_txs
        and base_timings[b][1] > 0
        and sample_timings[b][1] > 0
    ]
    if not blocks:
        return None

    ratios = sorted(base_timings[b][1] / sample_timings[b][1] for b in blocks)
    agg = sum(base_timings[b][1] for b in blocks) / sum(sample_timings[b][1] for b in blocks)
    p25 = percentile(ratios, 0.25)
    median = percentile(ratios, 0.50)
    p75 = percentile(ratios, 0.75)
    p95 = percentile(ratios, 0.95)
    mean = sum(ratios) / len(ratios)
    return {
        "blocks": len(blocks),
        "aggregate": agg,
        "mean": mean,
        "median": median,
        "p25": p25,
        "p75": p75,
        "iqr": p75 - p25,
        "p95": p95,
    }


def analyze_window(window_name, window_dir, min_txs_list, baseline_k=1):
    runs_by_k = discover_window_runs(window_dir)
    if not runs_by_k:
        return None
    if baseline_k not in runs_by_k:
        raise SystemExit(
            f"error: baseline thread count k={baseline_k} not found in {window_dir}"
        )

    base_rounds = runs_by_k[baseline_k]
    sample_run = next(iter(base_rounds.values()))
    all_threads = sorted(runs_by_k.keys())

    # 1. Across-round aggregate metrics per thread count
    aggregate_rows = {}
    for k in all_threads:
        k_rounds = runs_by_k[k]
        round_ids = sorted(k_rounds.keys())
        paired_rounds = sorted(set(base_rounds.keys()) & set(k_rounds.keys()))

        txs_verify_vals = [k_rounds[r]["txs_verify_s"] for r in round_ids]
        tps_vals = [k_rounds[r]["txs_per_sec"] for r in round_ids]
        block_level_vals = [k_rounds[r]["block_level_s"] for r in round_ids]

        resolve_vals = [
            k_rounds[r]["resolve_s"]
            for r in round_ids
            if k_rounds[r]["resolve_s"] is not None
        ]
        e2e_vals = [
            k_rounds[r]["e2e_s"]
            for r in round_ids
            if k_rounds[r]["e2e_s"] is not None
        ]
        resolve_pct_vals = [
            (k_rounds[r]["resolve_s"] / k_rounds[r]["e2e_s"]) * 100.0
            for r in round_ids
            if k_rounds[r]["resolve_s"] is not None
            and k_rounds[r]["e2e_s"] is not None
            and k_rounds[r]["e2e_s"] > 0
        ]

        # Paired per-round speedup (round r baseline / round r at k)
        verify_speedup_vals = [
            base_rounds[r]["txs_verify_s"] / k_rounds[r]["txs_verify_s"]
            for r in paired_rounds
            if k_rounds[r]["txs_verify_s"] > 0
        ]
        e2e_speedup_vals = [
            base_rounds[r]["e2e_s"] / k_rounds[r]["e2e_s"]
            for r in paired_rounds
            if base_rounds[r]["e2e_s"] is not None
            and k_rounds[r]["e2e_s"] is not None
            and k_rounds[r]["e2e_s"] > 0
        ]

        base_verify_mean = sum(r["txs_verify_s"] for r in base_rounds.values()) / len(base_rounds)
        k_verify_mean = sum(txs_verify_vals) / len(txs_verify_vals)
        ratio_of_means_verify = base_verify_mean / k_verify_mean if k_verify_mean > 0 else None

        base_e2e_list = [r["e2e_s"] for r in base_rounds.values() if r["e2e_s"] is not None]
        ratio_of_means_e2e = None
        if base_e2e_list and e2e_vals:
            base_e2e_mean = sum(base_e2e_list) / len(base_e2e_list)
            k_e2e_mean = sum(e2e_vals) / len(e2e_vals)
            if k_e2e_mean > 0:
                ratio_of_means_e2e = base_e2e_mean / k_e2e_mean

        aggregate_rows[k] = {
            "threads": k,
            "rounds": len(round_ids),
            "txs_verify_s": summarize_samples(txs_verify_vals),
            "txs_per_sec": summarize_samples(tps_vals),
            "verify_speedup": summarize_samples(verify_speedup_vals),
            "verify_speedup_ratio_of_means": ratio_of_means_verify,
            "resolve_s": summarize_samples(resolve_vals),
            "resolve_pct": summarize_samples(resolve_pct_vals),
            "block_level_s": summarize_samples(block_level_vals),
            "e2e_s": summarize_samples(e2e_vals),
            "e2e_speedup": summarize_samples(e2e_speedup_vals),
            "e2e_speedup_ratio_of_means": ratio_of_means_e2e,
        }

    # 2. Per-block speedup distributions for each min_txs threshold
    # Compute mean per-block txs_verify_ns across rounds for each k (Method A)
    mean_blocks_by_k = {}
    for k, k_rounds in runs_by_k.items():
        acc = defaultdict(list)
        tx_counts = {}
        for run in k_rounds.values():
            for b, (tx_c, tv_ns, _bl, _rs, _cy) in run["blocks"].items():
                acc[b].append(tv_ns)
                tx_counts[b] = tx_c
        mean_blocks_by_k[k] = {
            b: (tx_counts[b], sum(vals) / len(vals)) for b, vals in acc.items()
        }

    per_block_by_threshold = {}
    for min_txs in min_txs_list:
        method_a = {}
        method_b = {}
        for k in all_threads:
            if k == baseline_k:
                continue
            # Method A: ratio of per-block cross-round means
            dist_a = compute_ratio_distribution(
                mean_blocks_by_k[baseline_k], mean_blocks_by_k[k], min_txs
            )
            if dist_a is not None:
                method_a[k] = dist_a

            # Method B: per-round distributions -> Mean ± SD across rounds
            paired_rounds = sorted(set(base_rounds.keys()) & set(runs_by_k[k].keys()))
            round_dists = []
            for r in paired_rounds:
                b_map = {
                    b: (v[0], float(v[1])) for b, v in base_rounds[r]["blocks"].items()
                }
                k_map = {
                    b: (v[0], float(v[1])) for b, v in runs_by_k[k][r]["blocks"].items()
                }
                d = compute_ratio_distribution(b_map, k_map, min_txs)
                if d is not None:
                    round_dists.append(d)
            if round_dists:
                method_b[k] = {
                    "rounds": len(round_dists),
                    "blocks": round_dists[0]["blocks"],
                    "mean": summarize_samples([d["mean"] for d in round_dists]),
                    "median": summarize_samples([d["median"] for d in round_dists]),
                    "p25": summarize_samples([d["p25"] for d in round_dists]),
                    "p75": summarize_samples([d["p75"] for d in round_dists]),
                    "iqr": summarize_samples([d["iqr"] for d in round_dists]),
                    "p95": summarize_samples([d["p95"] for d in round_dists]),
                }
        per_block_by_threshold[min_txs] = {
            "min_txs": min_txs,
            "method_a_mean_block_timings": method_a,
            "method_b_per_round_stats": method_b,
        }

    workload_stats = None
    ws_path = window_dir / "workload_stats.json"
    if ws_path.is_file():
        workload_stats = json.loads(ws_path.read_text(encoding="utf-8"))

    blocks_sorted = sorted(sample_run["blocks"].keys())
    return {
        "window": window_name,
        "from_block": blocks_sorted[0] if blocks_sorted else None,
        "to_block": blocks_sorted[-1] if blocks_sorted else None,
        "blocks": sample_run["block_count"],
        "total_txs": sample_run["total_txs"],
        "cycles_total": sample_run["cycles_total"],
        "threads": all_threads,
        "baseline_threads": baseline_k,
        "aggregate": aggregate_rows,
        "per_block": per_block_by_threshold,
        "workload_stats": workload_stats,
    }


def fmt_mean_sd(stat, decimals=2, suffix=""):
    if stat is None:
        return "—"
    if stat["n"] <= 1:
        return f"{stat['mean']:.{decimals}f}{suffix}"
    return f"{stat['mean']:.{decimals}f} ± {stat['sd']:.{decimals}f}{suffix}"


def fmt_range(stat, decimals=2, suffix=""):
    if stat is None:
        return "—"
    return f"{stat['min']:.{decimals}f}–{stat['max']:.{decimals}f}{suffix}"


def fmt_ci(stat, decimals=2, suffix=""):
    if stat is None or stat["ci95_low"] is None:
        return "—"
    return f"[{stat['ci95_low']:.{decimals}f}, {stat['ci95_high']:.{decimals}f}]{suffix}"


def format_utc_ms(ms):
    if not ms:
        return "—"
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def render_markdown(suite_results, env_data, script_labels):
    lines = []
    lines.append("# Experiment 3: CKB Native Parallel Verification Summary")
    lines.append("")

    if env_data:
        lines.append("## Environment")
        lines.append("")
        lines.append(f"- **Recorded (UTC)**: `{env_data.get('recorded_at_utc', '—')}`")
        lines.append(f"- **Host / Kernel**: `{env_data.get('hostname', '—')}` / `{env_data.get('kernel', '—')}`")
        if env_data.get("os_pretty_name"):
            lines.append(f"- **OS**: `{env_data['os_pretty_name']}`")
        if env_data.get("mem_total_gib") is not None:
            lines.append(f"- **Memory**: `{env_data['mem_total_gib']} GiB`")
        lines.append(f"- **CKB**: `{env_data.get('ckb_version', '—')}` (commit `{env_data.get('git_commit', '—')}`)")
        lines.append(f"- **Rust**: `{env_data.get('rustc_version', '—')}`")
        cfg = env_data.get("suite_config", {})
        if cfg:
            lines.append(
                f"- **Protocol**: {cfg.get('warmup_rounds', '?')} warm-up run(s) at "
                f"`k={cfg.get('warmup_threads', '?')}` (separate process, discarded), "
                f"followed by {cfg.get('rounds', '?')} timed rounds with alternating thread order."
            )
        lines.append("")

    for res in suite_results:
        lines.append(
            f"## Window `{res['window']}` (blocks `{res['from_block']}`–`{res['to_block']}`, "
            f"{res['blocks']:,} blocks, {res['total_txs']:,} txs)"
        )
        lines.append("")
        if res["cycles_total"] is not None:
            lines.append(f"- **Total cycles**: `{res['cycles_total']:,}`")
            lines.append("")

        # Table 1: Across-round aggregate summary
        lines.append("### Across-Round Summary (Mean ± SD, 95% Student-t CI, min–max)")
        lines.append("")
        lines.append(
            "| Threads (k) | Rounds | `txs_verify` (s) | `txs_verify` 95% CI (s) | Throughput (tx/s) "
            "| `txs_verify` Speedup | `resolve` (s) | `resolve` Share (%) | End-to-End (s) | End-to-End Speedup |"
        )
        lines.append("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for k in res["threads"]:
            row = res["aggregate"][k]
            lines.append(
                f"| {k} | {row['rounds']} "
                f"| {fmt_mean_sd(row['txs_verify_s'], 2)} "
                f"| {fmt_ci(row['txs_verify_s'], 2)} "
                f"| {fmt_mean_sd(row['txs_per_sec'], 1)} "
                f"| {fmt_mean_sd(row['verify_speedup'], 2, '×')} "
                f"| {fmt_mean_sd(row['resolve_s'], 2)} "
                f"| {fmt_mean_sd(row['resolve_pct'], 1, '%')} "
                f"| {fmt_mean_sd(row['e2e_s'], 2)} "
                f"| {fmt_mean_sd(row['e2e_speedup'], 2, '×')} |"
            )
        lines.append("")

        lines.append("### Across-Round Min–Max Ranges")
        lines.append("")
        lines.append(
            "| Threads (k) | `txs_verify` min–max (s) | Throughput min–max (tx/s) "
            "| `txs_verify` Speedup min–max | `resolve` min–max (s) | End-to-End min–max (s) | End-to-End Speedup min–max |"
        )
        lines.append("|---:|---:|---:|---:|---:|---:|---:|")
        for k in res["threads"]:
            row = res["aggregate"][k]
            lines.append(
                f"| {k} "
                f"| {fmt_range(row['txs_verify_s'], 2)} "
                f"| {fmt_range(row['txs_per_sec'], 1)} "
                f"| {fmt_range(row['verify_speedup'], 2, '×')} "
                f"| {fmt_range(row['resolve_s'], 2)} "
                f"| {fmt_range(row['e2e_s'], 2)} "
                f"| {fmt_range(row['e2e_speedup'], 2, '×')} |"
            )
        lines.append("")

        # Table 2: Per-block speedup distribution
        for min_txs, dist_bundle in res["per_block"].items():
            method_a = dist_bundle["method_a_mean_block_timings"]
            method_b = dist_bundle["method_b_per_round_stats"]
            if not method_a:
                lines.append(
                    f"### Per-Block `txs_verify` Speedup (`min_txs >= {min_txs}`): no matching blocks"
                )
                lines.append("")
                continue

            sample_blocks = next(iter(method_a.values()))["blocks"]
            lines.append(
                f"### Per-Block `txs_verify` Speedup Distribution (`min_txs >= {min_txs}`, {sample_blocks:,} blocks)"
            )
            lines.append("")
            lines.append(
                "**Method A** (ratio of cross-round per-block mean times: "
                r"$\bar{T}_1(b) / \bar{T}_k(b)$):"
            )
            lines.append("")
            lines.append(
                "| Threads (k) | Aggregate | Mean | Median (p50) | Q1 (p25) | Q3 (p75) | IQR (Q3−Q1) | p95 |"
            )
            lines.append("|---:|---:|---:|---:|---:|---:|---:|---:|")
            for k, row in method_a.items():
                lines.append(
                    f"| {k} | {row['aggregate']:.2f}× | {row['mean']:.2f}× "
                    f"| {row['median']:.2f}× | {row['p25']:.2f}× | {row['p75']:.2f}× "
                    f"| {row['iqr']:.2f} | {row['p95']:.2f}× |"
                )
            lines.append("")

            if method_b:
                lines.append(
                    "**Method B** (per-round distribution statistics averaged across rounds: Mean ± SD):"
                )
                lines.append("")
                lines.append(
                    "| Threads (k) | Mean | Median (p50) | Q1 (p25) | Q3 (p75) | IQR (Q3−Q1) | p95 |"
                )
                lines.append("|---:|---:|---:|---:|---:|---:|---:|")
                for k, row in method_b.items():
                    lines.append(
                        f"| {k} "
                        f"| {fmt_mean_sd(row['mean'], 2, '×')} "
                        f"| {fmt_mean_sd(row['median'], 2, '×')} "
                        f"| {fmt_mean_sd(row['p25'], 2, '×')} "
                        f"| {fmt_mean_sd(row['p75'], 2, '×')} "
                        f"| {fmt_mean_sd(row['iqr'], 2)} "
                        f"| {fmt_mean_sd(row['p95'], 2, '×')} |"
                    )
                lines.append("")

        # Table 3: Workload stats if available
        ws = res["workload_stats"]
        if ws:
            lines.append("### Workload & Script Composition")
            lines.append("")
            total_txs = max(ws.get("total_txs", 0), 1)
            with_type = ws.get("txs_with_type_script", 0)
            without_type = ws.get("txs_without_type_script", 0)
            dist = ws.get("txs_per_block", {})
            lines.append(
                f"- **Time span**: {format_utc_ms(ws.get('start_timestamp_ms'))} "
                f"to {format_utc_ms(ws.get('end_timestamp_ms'))}"
            )
            lines.append(
                f"- **Blocks**: {ws.get('blocks', 0):,} total, "
                f"{ws.get('non_empty_blocks', 0):,} non-empty, "
                f"{ws.get('blocks_ge_32_txs', 0):,} with ≥32 txs, "
                f"{ws.get('blocks_ge_100_txs', 0):,} with ≥100 txs"
            )
            lines.append(
                f"- **Txs/block**: mean={dist.get('mean', 0):.2f}, "
                f"median={dist.get('median', 0):.1f}, "
                f"IQR={dist.get('p25', 0):.1f}–{dist.get('p75', 0):.1f}, "
                f"p95={dist.get('p95', 0):.1f}, max={dist.get('max', 0)}"
            )
            lines.append(
                f"- **Type script usage**: {with_type:,} txs ({with_type / total_txs * 100:.1f}%) "
                f"invoke ≥1 type script; {without_type:,} txs ({without_type / total_txs * 100:.1f}%) are lock-only"
            )
            lines.append(
                f"- **Distinct executed script codes**: "
                f"{ws.get('distinct_lock_scripts', 0)} lock, {ws.get('distinct_type_scripts', 0)} type"
            )
            lines.append("")

            def label_for(code_hash, hash_type):
                return script_labels.get((code_hash.lower(), hash_type), "—")

            lines.append("Top executed **Lock Scripts** (by tx count):")
            lines.append("")
            lines.append("| Code Hash | Hash Type | Label | Txs | Share (%) | Script Groups | Input Cells |")
            lines.append("|---|---|---|---:|---:|---:|---:|")
            for item in ws.get("lock_scripts", [])[:10]:
                ch = item["code_hash"]
                ht = item["hash_type"]
                lines.append(
                    f"| `{ch[:14]}…{ch[-6:]}` | `{ht}` | {label_for(ch, ht)} "
                    f"| {item['tx_count']:,} | {item['tx_pct']:.2f}% "
                    f"| {item['script_groups']:,} | {item['input_cells']:,} |"
                )
            lines.append("")

            if ws.get("type_scripts"):
                lines.append("Top executed **Type Scripts** (by tx count):")
                lines.append("")
                lines.append(
                    "| Code Hash | Hash Type | Label | Txs | Share (%) | Script Groups | Input Cells | Output Cells |"
                )
                lines.append("|---|---|---|---:|---:|---:|---:|---:|")
                for item in ws.get("type_scripts", [])[:10]:
                    ch = item["code_hash"]
                    ht = item["hash_type"]
                    lines.append(
                        f"| `{ch[:14]}…{ch[-6:]}` | `{ht}` | {label_for(ch, ht)} "
                        f"| {item['tx_count']:,} | {item['tx_pct']:.2f}% "
                        f"| {item['script_groups']:,} | {item['input_cells']:,} | {item['output_cells']:,} |"
                    )
                lines.append("")

    return "\n".join(lines)


def write_csv_tables(suite_results, out_csv_dir):
    out_csv_dir.mkdir(parents=True, exist_ok=True)
    for res in suite_results:
        win = res["window"]
        agg_path = out_csv_dir / f"{win}_aggregate.csv"
        with open(agg_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "threads",
                "rounds",
                "txs_verify_mean_s",
                "txs_verify_sd_s",
                "txs_verify_min_s",
                "txs_verify_max_s",
                "txs_verify_ci95_low_s",
                "txs_verify_ci95_high_s",
                "tps_mean",
                "tps_sd",
                "verify_speedup_mean",
                "verify_speedup_sd",
                "verify_speedup_min",
                "verify_speedup_max",
                "verify_speedup_ratio_of_means",
                "resolve_mean_s",
                "resolve_sd_s",
                "resolve_pct_mean",
                "resolve_pct_sd",
                "block_level_mean_s",
                "block_level_sd_s",
                "e2e_mean_s",
                "e2e_sd_s",
                "e2e_min_s",
                "e2e_max_s",
                "e2e_speedup_mean",
                "e2e_speedup_sd",
                "e2e_speedup_ratio_of_means",
            ])
            for k in res["threads"]:
                r = res["aggregate"][k]

                def get(stat, field):
                    if stat is None or stat.get(field) is None:
                        return ""
                    return f"{stat[field]:.6f}"

                writer.writerow([
                    k,
                    r["rounds"],
                    get(r["txs_verify_s"], "mean"),
                    get(r["txs_verify_s"], "sd"),
                    get(r["txs_verify_s"], "min"),
                    get(r["txs_verify_s"], "max"),
                    get(r["txs_verify_s"], "ci95_low"),
                    get(r["txs_verify_s"], "ci95_high"),
                    get(r["txs_per_sec"], "mean"),
                    get(r["txs_per_sec"], "sd"),
                    get(r["verify_speedup"], "mean"),
                    get(r["verify_speedup"], "sd"),
                    get(r["verify_speedup"], "min"),
                    get(r["verify_speedup"], "max"),
                    f"{r['verify_speedup_ratio_of_means']:.6f}" if r["verify_speedup_ratio_of_means"] is not None else "",
                    get(r["resolve_s"], "mean"),
                    get(r["resolve_s"], "sd"),
                    get(r["resolve_pct"], "mean"),
                    get(r["resolve_pct"], "sd"),
                    get(r["block_level_s"], "mean"),
                    get(r["block_level_s"], "sd"),
                    get(r["e2e_s"], "mean"),
                    get(r["e2e_s"], "sd"),
                    get(r["e2e_s"], "min"),
                    get(r["e2e_s"], "max"),
                    get(r["e2e_speedup"], "mean"),
                    get(r["e2e_speedup"], "sd"),
                    f"{r['e2e_speedup_ratio_of_means']:.6f}" if r["e2e_speedup_ratio_of_means"] is not None else "",
                ])

        for min_txs, bundle in res["per_block"].items():
            method_a = bundle["method_a_mean_block_timings"]
            if not method_a:
                continue
            pb_path = out_csv_dir / f"{win}_per_block_min{min_txs}.csv"
            with open(pb_path, "w", newline="", encoding="utf-8") as f:
                writer = csv.writer(f)
                writer.writerow([
                    "threads",
                    "blocks",
                    "aggregate",
                    "mean",
                    "median",
                    "p25",
                    "p75",
                    "iqr",
                    "p95",
                ])
                for k, row in method_a.items():
                    writer.writerow([
                        k,
                        row["blocks"],
                        f"{row['aggregate']:.6f}",
                        f"{row['mean']:.6f}",
                        f"{row['median']:.6f}",
                        f"{row['p25']:.6f}",
                        f"{row['p75']:.6f}",
                        f"{row['iqr']:.6f}",
                        f"{row['p95']:.6f}",
                    ])


def load_script_labels(path):
    labels = dict(BUILTIN_SCRIPT_LABELS)
    if path is None:
        return labels
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    for key, val in data.items():
        if ":" in key:
            ch, ht = key.split(":", 1)
            labels[(ch.lower(), ht)] = val
        else:
            for ht in ("type", "data", "data1", "data2"):
                labels.setdefault((key.lower(), ht), val)
    return labels


def main():
    parser = argparse.ArgumentParser(
        description="Summarize multi-round CKB verify-only benchmark suite results."
    )
    parser.add_argument(
        "--input-dir",
        required=True,
        help="Suite root directory (containing window subdirs) or a single window directory",
    )
    parser.add_argument(
        "--min-txs",
        default="1,100",
        help="Comma-separated --min-txs thresholds for per-block speedup distributions (default: 1,100)",
    )
    parser.add_argument(
        "--baseline-threads",
        type=int,
        default=1,
        help="Baseline thread count for speedup ratios (default: 1)",
    )
    parser.add_argument(
        "--script-labels",
        default=None,
        help="Optional JSON mapping '0xcode_hash:hash_type' (or '0xcode_hash') to human-readable script names",
    )
    parser.add_argument("--out-md", default=None, help="Write Markdown report to this path (default: stdout)")
    parser.add_argument("--out-json", default=None, help="Write machine-readable JSON summary to this path")
    parser.add_argument("--out-csv-dir", default=None, help="Write flat CSV tables into this directory")
    args = parser.parse_args()

    input_dir = Path(args.input_dir)
    if not input_dir.is_dir():
        sys.exit(f"error: input directory not found: {input_dir}")

    min_txs_list = [int(x) for x in args.min_txs.split(",") if x.strip()]
    script_labels = load_script_labels(args.script_labels)

    env_data = None
    env_path = input_dir / "env.json"
    if not env_path.is_file() and (input_dir.parent / "env.json").is_file():
        env_path = input_dir.parent / "env.json"
    if env_path.is_file():
        env_data = json.loads(env_path.read_text(encoding="utf-8"))

    # Discover whether input_dir is a single window or a suite of windows
    window_dirs = []
    if discover_window_runs(input_dir):
        window_dirs.append((input_dir.name, input_dir))
    else:
        for child in sorted(input_dir.iterdir()):
            if child.is_dir() and discover_window_runs(child):
                window_dirs.append((child.name, child))

    if not window_dirs:
        sys.exit(f"error: no r<R>_n<K>.csv or n<K>.csv files found under {input_dir}")

    suite_results = [
        analyze_window(name, path, min_txs_list, baseline_k=args.baseline_threads)
        for name, path in window_dirs
    ]

    md_text = render_markdown(suite_results, env_data, script_labels)
    if args.out_md:
        Path(args.out_md).write_text(md_text + "\n", encoding="utf-8")
    else:
        print(md_text)

    if args.out_json:
        payload = {"env": env_data, "windows": suite_results}
        Path(args.out_json).write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")

    if args.out_csv_dir:
        write_csv_tables(suite_results, Path(args.out_csv_dir))


if __name__ == "__main__":
    main()
