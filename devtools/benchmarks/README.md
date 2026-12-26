# Experiment 3: CKB Native Parallel Verification Benchmark Suite

Reproducible benchmark harness, workload characterization tools, and analysis
scripts for measuring CKB contextual block verification scaling across thread
counts (`CKB_CONTEXTUAL_VERIFY_THREADS`) using `ckb replay --verify-only`.

## 1. Build

Build the production-optimized binary (`--profile prod`: `lto = true`,
`codegen-units = 1`, `overflow-checks = true`, see workspace `Cargo.toml`):

```bash
make prod
./target/prod/ckb replay --help | grep -E "timing-csv|workload-stats|scan-windows"
```

The CKB node must be stopped while the benchmark opens the chain DB, or point
`--data-dir` / `-C` at a dedicated copy of the node data directory.

## 2. Optional: Scan Mainnet DB to Select Additional Windows (Window B / C)

To choose additional contiguous 1,000-block windows objectively (e.g., a
typical/mixed workload window and an alternative high-activity window), scan a
block range with `--scan-windows` (reads block bodies only, no input resolution
or script execution):

```bash
./target/prod/ckb -C <node-data> replay \
    --scan-windows /tmp/mainnet-windows.csv \
    --window-size 1000 \
    11000000 16000000

python3 devtools/benchmarks/pick_windows.py /tmp/mainnet-windows.csv
```

To inspect exact executed Lock/Type script composition for any candidate window
(resolves inputs without running CKB-VM scripts):

```bash
./target/prod/ckb -C <node-data> replay \
    --workload-stats /tmp/window_a_workload.json \
    11990222 11991221
```

## 3. Run the Multi-Round Benchmark Suite

`run_suite.sh` automates:
1. Capturing exact hardware, OS, kernel, disk, `rustc`, `ckb`, and git commit
   metadata into `<out-dir>/env.json`.
2. Exporting `workload_stats.json` for each window.
3. Executing **1 separate-process warm-up run at `k=32`** per window (discarded)
   so the OS page cache is warmed while the in-process `txs_verify_cache` starts
   cold on every timed run.
4. Executing **5 timed rounds** across `k ∈ {1, 2, 4, 8, 16, 32}` with
   alternating thread order (odd rounds `1→32`, even rounds `32→1`) to mitigate
   monotonic system/thermal drift, recording UTC timestamps, load averages,
   raw logs, and per-block CSVs (`block,tx_count,txs_verify_ns,block_level_ns,resolve_ns,cycles`).
5. Running `summarize_suite.py` to produce `summary.md`, `summary.json`, and
   flat CSV tables under `<out-dir>/tables/`.

Single window (original Experiment 3 window, 1,000 blocks / 491,026 txs):

```bash
devtools/benchmarks/run_suite.sh \
    --data-dir <node-data> \
    --out-dir <out-dir> \
    --window window_a:11990222:11991221 \
    --rounds 5 \
    --warmup-rounds 1
```

Multiple windows in one unattended batch:

```bash
devtools/benchmarks/run_suite.sh \
    --data-dir <node-data> \
    --out-dir <out-dir> \
    --window window_a:11990222:11991221 \
    --window window_b:<from_b>:<to_b> \
    --window window_c:<from_c>:<to_c> \
    --rounds 5 \
    --warmup-rounds 1
```

Use `--dry-run` first to verify the exact command sequence without running `ckb`.
Do not run multiple benchmark instances concurrently — they compete for CPU and
invalidate the measurements.

## 4. Recompute Summary Tables Offline

`summarize_suite.py` uses only the Python 3 standard library and recomputes all
tables directly from the raw CSVs:

```bash
python3 devtools/benchmarks/summarize_suite.py \
    --input-dir <out-dir> \
    --min-txs 1,100 \
    --out-md <out-dir>/summary.md \
    --out-json <out-dir>/summary.json \
    --out-csv-dir <out-dir>/tables
```

You can also pass `--script-labels labels.json` to annotate ecosystem script
`code_hash`es (e.g. Omnilock, JoyID, xUDT, RGB++, Spore) in the workload tables.

The single-round helper `devtools/benchmarks/iqr_speedup.py` remains compatible
with the extended `--timing-csv` columns:

```bash
python3 devtools/benchmarks/iqr_speedup.py --input-dir /tmp/ckb-iqr --min-txs 1
```

## 5. Export a Standalone Artifact Repository

`package_artifact.sh` builds a lightweight, self-contained Artifact repository
(README, unified Rust harness patch against upstream CKB, benchmark/analysis
scripts, and optionally the measurement results):

```bash
# Stage 1 (optional): export code + patch + scripts skeleton before runs finish
devtools/benchmarks/package_artifact.sh \
    --out-dir ../ckb-parallel-verify-artifact \
    --init-git

# Stage 2: add finished 96-core results (add --anonymize for double-blind review)
devtools/benchmarks/package_artifact.sh \
    --out-dir ../ckb-parallel-verify-artifact \
    --results-dir <out-dir> \
    --anonymize
```

Then commit and push inside `../ckb-parallel-verify-artifact`.

## 6. Methodology Notes (for Appendix D / Artifact Documentation)

- **Warm-up & `txs_verify_cache` isolation**: Each warm-up and timed run is a
  fresh `ckb replay --verify-only` OS process. Warm-up populates the OS page
  cache for the window's RocksDB SST pages, while every timed run starts with
  an empty in-memory `txs_verify_cache` so all transaction scripts execute in
  full (no cached script cycle hits).
- **Per-block timing breakdown**:
  - `txs_verify_ns`: parallel per-transaction verification phase inside the
    dedicated `ContextualVerify` rayon pool (excludes transaction resolution,
    block-level checks, and CSV I/O).
  - `resolve_ns`: sequential transaction input/cell-dep resolution.
  - `block_level_ns`: sequential block-level contextual checks (epoch, two-phase
    commit, DAO header, reward, block extension).
- **`resolve_ns` is a conservative upper bound on live-node resolution**:
  `HistoricalCellProvider` reconstructs spent historical inputs by reading the
  creating transaction from the transaction index and recomputing
  `CellOutput::calc_data_hash`. Live-tip block import reads live cells directly
  without reconstructing historical transactions. `txs_verify_ns` is unaffected
  because it runs on already-resolved transactions.
- **Uncles check**: `ckb replay --verify-only` sets `Switch::DISABLE_UNCLES`
  because a synced tip DB's global uncle index already contains historical
  uncles from the verified range. Uncle verification is minor block-level
  metadata validation outside `txs_verify_ns`.
- **Per-block speedup definitions**: `summarize_suite.py` reports per-block
  speedup distributions (`Mean`, `Median`, `Q1`, `Q3`, `IQR`, `p95`) under both:
  - *Method A*: ratio of cross-round mean per-block times
    ($\bar{T}_1(b) / \bar{T}_k(b)$), which avoids ratio-of-noisy-variables bias;
  - *Method B*: Mean ± SD across rounds of each round's per-block distribution
    statistics, showing run-to-run stability.
- **Hardware scaling note**: On hybrid CPUs (Intel P/E cores), throughput can
  peak at the P-core count and degrade above it. On homogeneous server CPUs,
  scaling continues to the physical core count and SMT adds little.
