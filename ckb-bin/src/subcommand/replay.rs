use ckb_app_config::{ExitCode, ProfileArgs, ReplayArgs};
use ckb_async_runtime::Handle;
use ckb_chain::ChainController;
use ckb_chain_iter::ChainIterator;
use ckb_instrument::{ProgressBar, ProgressStyle};
use ckb_shared::{ChainServicesBuilder, Shared, SharedBuilder};
use ckb_store::ChainStore;
use ckb_types::{
    core::{
        ScriptHashType,
        cell::{
            BlockCellProvider, CellMeta, CellProvider, CellStatus, OverlayCellProvider,
            ResolvedTransaction, resolve_transaction,
        },
    },
    packed::{Byte32, CellOutput, OutPoint, Script},
    prelude::*,
};
use ckb_verification::cache::init_cache;
use ckb_verification_contextual::{ContextualBlockVerifier, VerifyContext};
use ckb_verification_traits::Switch;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

const MIN_PROFILING_TIME: u64 = 2;
const VERIFY_THREADS_ENV: &str = "CKB_CONTEXTUAL_VERIFY_THREADS";

pub fn replay(args: ReplayArgs, async_handle: Handle) -> Result<(), ExitCode> {
    let shared_builder = SharedBuilder::new(
        &args.config.bin_name,
        args.config.root_dir.as_path(),
        &args.config.db,
        None,
        async_handle.clone(),
        args.consensus.clone(),
    )?;
    let (shared, _) = shared_builder
        .tx_pool_config(args.config.tx_pool.clone())
        .build()?;

    if args.verify_only {
        return verify_range(
            &shared,
            &async_handle,
            args.profile,
            args.timing_csv.as_deref(),
        );
    }

    if let Some(stats_path) = args.workload_stats.as_deref() {
        return workload_stats_range(&shared, args.profile, stats_path);
    }

    if let Some(scan_path) = args.scan_windows.as_deref() {
        return scan_windows_range(&shared, args.profile, scan_path, args.window_size);
    }

    let tmp_target = args.tmp_target.as_ref().ok_or_else(|| {
        eprintln!(
            "Replay error: --tmp-target is required unless --verify-only, --workload-stats, or --scan-windows is used"
        );
        ExitCode::Cli
    })?;
    if !tmp_target.is_dir() {
        eprintln!(
            "Replay error: {:?}",
            "The specified path does not exist or not directory"
        );
        return Err(ExitCode::Failure);
    }
    let tmp_db_dir = tempfile::tempdir_in(tmp_target).map_err(|err| {
        eprintln!("Replay error: {err:?}");
        ExitCode::Failure
    })?;
    {
        let mut tmp_db_config = args.config.db.clone();
        tmp_db_config.path = tmp_db_dir.path().to_path_buf();

        let shared_builder = SharedBuilder::new(
            &args.config.bin_name,
            args.config.root_dir.as_path(),
            &tmp_db_config,
            None,
            async_handle,
            args.consensus,
        )?;
        let (_tmp_shared, mut pack) = shared_builder.tx_pool_config(args.config.tx_pool).build()?;
        let chain_service_builder: ChainServicesBuilder = pack.take_chain_services_builder();
        let chain_controller = ckb_chain::start_chain_services(chain_service_builder);

        if let Some((from, to)) = args.profile {
            profile(shared, chain_controller, from, to);
        } else if args.sanity_check {
            sanity_check(shared, chain_controller, args.full_verification);
        }
    }
    tmp_db_dir.close().map_err(|err| {
        eprintln!("Replay error: {err:?}");
        ExitCode::Failure
    })?;

    Ok(())
}

fn profile(shared: Shared, chain_controller: ChainController, from: Option<u64>, to: Option<u64>) {
    let tip_number = shared.snapshot().tip_number();
    let from = from.map(|v| std::cmp::max(1, v)).unwrap_or(1);
    let to = to
        .map(|v| std::cmp::min(v, tip_number))
        .unwrap_or(tip_number);
    process_range_block(&shared, chain_controller.clone(), 1..from);
    println!("Start profiling, re-process blocks {from}..{to}:");
    let now = std::time::Instant::now();
    let tx_count = process_range_block(&shared, chain_controller, from..=to);
    let duration = std::time::Instant::now().saturating_duration_since(now);
    if duration.as_secs() < MIN_PROFILING_TIME {
        println!(
            concat!(
                "----------------------------\n",
                r#"Profiling with too short time({:?}) is inaccurate and referential; it's recommended to modify"#,
                "\n",
                r#"parameters(--from, --to) to increase block range, to make profiling time is greater than "#,
                "{} seconds\n----------------------------",
            ),
            duration, MIN_PROFILING_TIME
        );
    }
    let tps = if duration.as_secs() == 0 {
        0
    } else {
        tx_count as u64 / duration.as_secs()
    };
    println!(
        "\n----------------------------\nEnd profiling, duration:{:?}, txs:{}, tps:{}\n----------------------------",
        duration, tx_count, tps
    );
}

fn process_range_block(
    shared: &Shared,
    chain_controller: ChainController,
    range: impl Iterator<Item = u64>,
) -> usize {
    let mut tx_count = 0;
    let snapshot = shared.snapshot();
    for index in range {
        let block = snapshot
            .get_block_hash(index)
            .and_then(|hash| snapshot.get_block(&hash))
            .expect("read block from store");
        tx_count += block.transactions().len().saturating_sub(1);
        chain_controller
            .blocking_process_block_with_switch(Arc::new(block), Switch::NONE)
            .unwrap();
    }
    tx_count
}

fn sanity_check(shared: Shared, chain_controller: ChainController, full_verification: bool) {
    let tip_header = shared.snapshot().tip_header().clone();
    let chain_iter = ChainIterator::new(shared.store());
    let pb = ProgressBar::new(chain_iter.len());
    pb.set_style(
        ProgressStyle::default_bar()
            .template(
                "{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} ({eta})",
            )
            .expect("Failed to set progress bar template")
            .progress_chars("#>-"),
    );
    let switch = if full_verification {
        Switch::NONE
    } else {
        Switch::DISABLE_ALL - Switch::DISABLE_NON_CONTEXTUAL
    };
    let mut cursor = shared.consensus().genesis_block().header();
    for block in chain_iter {
        let header = block.header();
        if let Err(e) = chain_controller.blocking_process_block_with_switch(Arc::new(block), switch)
        {
            eprintln!(
                "Replay sanity-check error: {:?} at block({}-{})",
                e,
                header.number(),
                header.hash(),
            );
            pb.finish_with_message("replay finish");
            return;
        } else {
            pb.inc(1);
            cursor = header;
        }
    }
    pb.finish_with_message("finish");

    if cursor != tip_header {
        eprintln!(
            "Sanity-check break at block({}-{}); expect tip({}-{})",
            cursor.number(),
            cursor.hash(),
            tip_header.number(),
            tip_header.hash(),
        );
    } else {
        println!(
            "Sanity-check pass, tip({}-{})",
            tip_header.number(),
            tip_header.hash()
        );
    }

    println!("Finishing replay; please wait...");
}

/// Cell provider for contextual verification of historical blocks.
///
/// The chain DB only keeps live cells, so inputs that have been spent since the
/// verified block are normally unavailable. Reconstruct those cells from the
/// transaction that created them, which the transaction index keeps. Cells that
/// are still live take the regular path.
///
/// This does not check whether a reconstructed cell was already spent before
/// the verified block; it is meant for benchmarking known-valid mainnet blocks.
struct HistoricalCellProvider<S> {
    store: S,
}

impl<S: ChainStore> CellProvider for HistoricalCellProvider<&S> {
    fn cell(&self, out_point: &OutPoint, eager_load: bool) -> CellStatus {
        if let Some(mut cell_meta) = self.store.get_cell(out_point) {
            if eager_load && let Some((data, data_hash)) = self.store.get_cell_data(out_point) {
                cell_meta.mem_cell_data = Some(data);
                cell_meta.mem_cell_data_hash = Some(data_hash);
            }
            return CellStatus::live_cell(cell_meta);
        }

        let tx_hash = out_point.tx_hash();
        let (transaction, _) = match self.store.get_transaction(&tx_hash) {
            Some(transaction) => transaction,
            None => return CellStatus::Unknown,
        };
        let index: usize = out_point.index().into();
        let cell_output = match transaction.outputs().get(index) {
            Some(cell_output) => cell_output,
            None => return CellStatus::Unknown,
        };
        let data = transaction
            .outputs_data()
            .get(index)
            .map(|data| data.raw_data())
            .unwrap_or_default();
        let data_hash = CellOutput::calc_data_hash(&data);
        CellStatus::live_cell(CellMeta {
            cell_output,
            out_point: out_point.clone(),
            transaction_info: self.store.get_transaction_info(&tx_hash),
            data_bytes: data.len() as u64,
            mem_cell_data: Some(data),
            mem_cell_data_hash: Some(data_hash),
        })
    }
}

/// Contextually verify blocks `[from, to]` against the existing chain DB.
///
/// Unlike the profiling mode, this neither replays the chain prefix nor attaches
/// the blocks: it resolves each block against the current DB and runs the same
/// [`ContextualBlockVerifier`] used during block import. The parallelism of the
/// transaction verification is controlled by `CKB_CONTEXTUAL_VERIFY_THREADS`.
///
/// Besides the total contextual verification time, the per-transaction
/// verification phase is reported separately.
fn verify_range(
    shared: &Shared,
    async_handle: &Handle,
    range: ProfileArgs,
    timing_csv: Option<&Path>,
) -> Result<(), ExitCode> {
    let snapshot = Arc::clone(&shared.snapshot());
    let tip_number = snapshot.tip_number();
    let (from, to) = range.unwrap_or((None, None));
    let from = from.map(|value| std::cmp::max(1, value)).unwrap_or(1);
    let to = to
        .map(|value| std::cmp::min(value, tip_number))
        .unwrap_or(tip_number);
    if from > to {
        eprintln!("Verify error: invalid block range {from}..={to}");
        return Err(ExitCode::Cli);
    }

    let mut timing_writer = match timing_csv {
        Some(path) => {
            let file = File::create(path).map_err(|err| {
                eprintln!("Verify error: create {}: {err}", path.display());
                ExitCode::Failure
            })?;
            let mut writer = BufWriter::new(file);
            writeln!(
                writer,
                "block,tx_count,txs_verify_ns,block_level_ns,resolve_ns,cycles"
            )
            .map_err(|err| {
                eprintln!("Verify error: write {}: {err}", path.display());
                ExitCode::Failure
            })?;
            Some(writer)
        }
        None => None,
    };

    let context = VerifyContext::new(Arc::clone(&snapshot), Arc::new(shared.consensus().clone()));
    let txs_verify_cache = Arc::new(RwLock::new(init_cache()));
    let cell_provider = HistoricalCellProvider { store: &*snapshot };

    // Skip uncles: their double-inclusion check consults the DB's global uncle
    // index, which at tip already contains the uncles included by this very
    // block (and by later blocks).
    let switch = Switch::DISABLE_UNCLES;

    let blocks = to - from + 1;
    let mut tx_count: usize = 0;
    let mut cycles_total: u64 = 0;
    let mut resolve_elapsed = Duration::ZERO;
    let mut verify_elapsed = Duration::ZERO;
    let mut block_level_elapsed = Duration::ZERO;
    let mut txs_verify_elapsed = Duration::ZERO;

    for number in from..=to {
        let block_hash = snapshot.get_block_hash(number).ok_or_else(|| {
            eprintln!("Verify error: block {number} not found");
            ExitCode::Failure
        })?;
        let block = snapshot.get_block(&block_hash).ok_or_else(|| {
            eprintln!("Verify error: block body {number} not found");
            ExitCode::Failure
        })?;

        let block_cell_provider = BlockCellProvider::new(&block).map_err(|err| {
            eprintln!("Verify error: cell provider for block {number}: {err:?}");
            ExitCode::Failure
        })?;
        let overlay = OverlayCellProvider::new(&block_cell_provider, &cell_provider);

        let resolve_start = Instant::now();
        let mut seen_inputs = HashSet::new();
        let resolved = block
            .transactions()
            .iter()
            .cloned()
            .map(|tx| resolve_transaction(tx, &mut seen_inputs, &overlay, &*snapshot).map(Arc::new))
            .collect::<Result<Vec<Arc<ResolvedTransaction>>, _>>()
            .map_err(|err| {
                eprintln!("Verify error: resolve block {number}: {err:?}");
                ExitCode::Failure
            })?;
        let resolve_block_elapsed = resolve_start.elapsed();
        resolve_elapsed += resolve_block_elapsed;
        tx_count += resolved.len().saturating_sub(1);

        let mmr = snapshot.chain_root_mmr(number.saturating_sub(1));
        let verifier = ContextualBlockVerifier::new(
            context.clone(),
            async_handle,
            switch,
            Arc::clone(&txs_verify_cache),
            &mmr,
        );

        let verify_start = Instant::now();
        let (cycles, _, timings) =
            verifier
                .verify_with_timing(&resolved, &block)
                .map_err(|err| {
                    eprintln!("Verify error: contextual verification of block {number}: {err:?}");
                    ExitCode::Failure
                })?;
        verify_elapsed += verify_start.elapsed();
        block_level_elapsed += timings.block_level;
        txs_verify_elapsed += timings.txs;
        cycles_total += cycles;

        if let Some(writer) = timing_writer.as_mut() {
            let block_tx_count = resolved.len().saturating_sub(1);
            writeln!(
                writer,
                "{number},{block_tx_count},{},{},{},{cycles}",
                timings.txs.as_nanos(),
                timings.block_level.as_nanos(),
                resolve_block_elapsed.as_nanos(),
            )
            .map_err(|err| {
                eprintln!("Verify error: write per-block timing: {err}");
                ExitCode::Failure
            })?;
        }
    }

    if let Some(mut writer) = timing_writer {
        writer.flush().map_err(|err| {
            eprintln!("Verify error: flush per-block timings: {err}");
            ExitCode::Failure
        })?;
    }

    let verify_secs = verify_elapsed.as_secs_f64();
    let blocks_per_sec = blocks as f64 / verify_secs.max(f64::EPSILON);
    let txs_per_sec = tx_count as f64 / verify_secs.max(f64::EPSILON);
    let txs_secs = txs_verify_elapsed.as_secs_f64();
    let txs_blocks_per_sec = blocks as f64 / txs_secs.max(f64::EPSILON);
    let txs_txs_per_sec = tx_count as f64 / txs_secs.max(f64::EPSILON);

    println!("verified blocks {from}..={to} ({blocks} blocks, {tx_count} txs)");
    println!("  resolve:           {:.3}s", resolve_elapsed.as_secs_f64());
    println!(
        "  block-level:       {:.3}s",
        block_level_elapsed.as_secs_f64()
    );
    println!(
        "  txs verify:        {:.3}s ({txs_blocks_per_sec:.2} blocks/s, {txs_txs_per_sec:.2} txs/s)",
        txs_secs
    );
    println!(
        "  contextual verify: {:.3}s ({blocks_per_sec:.2} blocks/s, {txs_per_sec:.2} txs/s)",
        verify_secs
    );
    println!(
        "  total:             {:.3}s",
        (resolve_elapsed + verify_elapsed).as_secs_f64()
    );
    println!("  total cycles:      {cycles_total}");
    println!(
        "  threads:           {}",
        std::env::var(VERIFY_THREADS_ENV).unwrap_or_else(|_| "all CPU cores".to_string())
    );

    Ok(())
}

fn resolve_block_range(range: ProfileArgs, tip_number: u64) -> Result<(u64, u64), ExitCode> {
    let (from, to) = range.unwrap_or((None, None));
    let from = from.map(|value| std::cmp::max(1, value)).unwrap_or(1);
    let to = to
        .map(|value| std::cmp::min(value, tip_number))
        .unwrap_or(tip_number);
    if from > to {
        eprintln!("Replay error: invalid block range {from}..={to}");
        return Err(ExitCode::Cli);
    }
    Ok((from, to))
}

fn script_hash_type_string(byte: u8) -> String {
    match ScriptHashType::try_from(byte) {
        Ok(ScriptHashType::Data) => "data".to_string(),
        Ok(ScriptHashType::Type) => "type".to_string(),
        Ok(ScriptHashType::Data1) => "data1".to_string(),
        Ok(ScriptHashType::Data2) => "data2".to_string(),
        Ok(other) => format!("{other:?}").to_lowercase(),
        Err(_) => format!("unknown({byte})"),
    }
}

fn script_key(script: &Script) -> (Byte32, u8) {
    (script.code_hash(), script.hash_type().into())
}

fn percentile_sorted_u64(sorted: &[u64], quantile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let pos = quantile * (sorted.len() - 1) as f64;
    let lower = pos.floor() as usize;
    let upper = std::cmp::min(lower + 1, sorted.len() - 1);
    let frac = pos - lower as f64;
    sorted[lower] as f64 * (1.0 - frac) + sorted[upper] as f64 * frac
}

#[derive(Serialize)]
struct DistributionStats {
    min: u64,
    p25: f64,
    median: f64,
    p75: f64,
    p95: f64,
    max: u64,
    mean: f64,
}

impl DistributionStats {
    fn from_values(mut values: Vec<u64>) -> Self {
        if values.is_empty() {
            return Self {
                min: 0,
                p25: 0.0,
                median: 0.0,
                p75: 0.0,
                p95: 0.0,
                max: 0,
                mean: 0.0,
            };
        }
        values.sort_unstable();
        let sum: u128 = values.iter().map(|&v| u128::from(v)).sum();
        Self {
            min: values[0],
            p25: percentile_sorted_u64(&values, 0.25),
            median: percentile_sorted_u64(&values, 0.50),
            p75: percentile_sorted_u64(&values, 0.75),
            p95: percentile_sorted_u64(&values, 0.95),
            max: *values.last().unwrap(),
            mean: sum as f64 / values.len() as f64,
        }
    }
}

#[derive(Default)]
struct LockScriptAccum {
    tx_count: u64,
    script_groups: u64,
    input_cells: u64,
}

#[derive(Default)]
struct TypeScriptAccum {
    tx_count: u64,
    script_groups: u64,
    input_cells: u64,
    output_cells: u64,
}

#[derive(Serialize)]
struct LockScriptStat {
    code_hash: String,
    hash_type: String,
    tx_count: u64,
    tx_pct: f64,
    script_groups: u64,
    input_cells: u64,
}

#[derive(Serialize)]
struct TypeScriptStat {
    code_hash: String,
    hash_type: String,
    tx_count: u64,
    tx_pct: f64,
    script_groups: u64,
    input_cells: u64,
    output_cells: u64,
}

#[derive(Serialize)]
struct WorkloadStatsReport {
    from_block: u64,
    to_block: u64,
    blocks: u64,
    non_empty_blocks: u64,
    blocks_ge_32_txs: u64,
    blocks_ge_100_txs: u64,
    start_timestamp_ms: u64,
    end_timestamp_ms: u64,
    total_txs: u64,
    txs_with_type_script: u64,
    txs_without_type_script: u64,
    total_inputs: u64,
    total_outputs: u64,
    total_cell_deps: u64,
    total_block_bytes: u64,
    txs_per_block: DistributionStats,
    txs_per_non_empty_block: DistributionStats,
    distinct_lock_scripts: usize,
    distinct_type_scripts: usize,
    lock_scripts: Vec<LockScriptStat>,
    type_scripts: Vec<TypeScriptStat>,
}

/// Inspect `[from, to]` against the existing chain DB without running script verification,
/// recording exact transaction and executed lock/type script composition statistics.
fn workload_stats_range(
    shared: &Shared,
    range: ProfileArgs,
    output_path: &Path,
) -> Result<(), ExitCode> {
    let snapshot = Arc::clone(&shared.snapshot());
    let (from, to) = resolve_block_range(range, snapshot.tip_number())?;
    let cell_provider = HistoricalCellProvider { store: &*snapshot };

    let blocks = to - from + 1;
    let mut non_empty_blocks: u64 = 0;
    let mut blocks_ge_32_txs: u64 = 0;
    let mut blocks_ge_100_txs: u64 = 0;
    let mut start_timestamp_ms: u64 = 0;
    let mut end_timestamp_ms: u64 = 0;
    let mut total_txs: u64 = 0;
    let mut txs_with_type_script: u64 = 0;
    let mut txs_without_type_script: u64 = 0;
    let mut total_inputs: u64 = 0;
    let mut total_outputs: u64 = 0;
    let mut total_cell_deps: u64 = 0;
    let mut total_block_bytes: u64 = 0;
    let mut txs_per_block = Vec::with_capacity(blocks as usize);
    let mut txs_per_non_empty_block = Vec::new();
    let mut lock_accums: HashMap<(Byte32, u8), LockScriptAccum> = HashMap::new();
    let mut type_accums: HashMap<(Byte32, u8), TypeScriptAccum> = HashMap::new();

    for number in from..=to {
        let block_hash = snapshot.get_block_hash(number).ok_or_else(|| {
            eprintln!("Workload stats error: block {number} not found");
            ExitCode::Failure
        })?;
        let block = snapshot.get_block(&block_hash).ok_or_else(|| {
            eprintln!("Workload stats error: block body {number} not found");
            ExitCode::Failure
        })?;

        let ts = block.header().timestamp();
        if number == from {
            start_timestamp_ms = ts;
        }
        if number == to {
            end_timestamp_ms = ts;
        }
        total_block_bytes += block.data().as_slice().len() as u64;

        let block_tx_count = block.transactions().len().saturating_sub(1) as u64;
        txs_per_block.push(block_tx_count);
        if block_tx_count > 0 {
            non_empty_blocks += 1;
            txs_per_non_empty_block.push(block_tx_count);
        }
        if block_tx_count >= 32 {
            blocks_ge_32_txs += 1;
        }
        if block_tx_count >= 100 {
            blocks_ge_100_txs += 1;
        }
        if block_tx_count == 0 {
            continue;
        }

        let block_cell_provider = BlockCellProvider::new(&block).map_err(|err| {
            eprintln!("Workload stats error: cell provider for block {number}: {err:?}");
            ExitCode::Failure
        })?;
        let overlay = OverlayCellProvider::new(&block_cell_provider, &cell_provider);

        let mut seen_inputs = HashSet::new();
        for (idx, tx) in block.transactions().iter().cloned().enumerate() {
            let rtx =
                resolve_transaction(tx, &mut seen_inputs, &overlay, &*snapshot).map_err(|err| {
                    eprintln!("Workload stats error: resolve block {number} tx {idx}: {err:?}");
                    ExitCode::Failure
                })?;
            if idx == 0 {
                continue; // skip cellbase
            }

            total_txs += 1;
            total_inputs += rtx.resolved_inputs.len() as u64;
            total_outputs += rtx.transaction.outputs().len() as u64;
            total_cell_deps += rtx.resolved_cell_deps.len() as u64;

            let mut tx_lock_keys: HashSet<(Byte32, u8)> = HashSet::new();
            let mut tx_lock_groups: HashMap<Byte32, (Byte32, u8)> = HashMap::new();
            let mut tx_type_keys: HashSet<(Byte32, u8)> = HashSet::new();
            let mut tx_type_groups: HashMap<Byte32, (Byte32, u8)> = HashMap::new();

            for input in &rtx.resolved_inputs {
                let lock = input.cell_output.lock();
                let key = script_key(&lock);
                tx_lock_keys.insert(key.clone());
                tx_lock_groups
                    .entry(lock.calc_script_hash())
                    .or_insert_with(|| key.clone());
                lock_accums.entry(key).or_default().input_cells += 1;

                if let Some(type_script) = input.cell_output.type_().to_opt() {
                    let key = script_key(&type_script);
                    tx_type_keys.insert(key.clone());
                    tx_type_groups
                        .entry(type_script.calc_script_hash())
                        .or_insert_with(|| key.clone());
                    type_accums.entry(key).or_default().input_cells += 1;
                }
            }

            for output in rtx.transaction.outputs() {
                if let Some(type_script) = output.type_().to_opt() {
                    let key = script_key(&type_script);
                    tx_type_keys.insert(key.clone());
                    tx_type_groups
                        .entry(type_script.calc_script_hash())
                        .or_insert_with(|| key.clone());
                    type_accums.entry(key).or_default().output_cells += 1;
                }
            }

            if tx_type_keys.is_empty() {
                txs_without_type_script += 1;
            } else {
                txs_with_type_script += 1;
            }

            for key in tx_lock_keys {
                lock_accums.entry(key).or_default().tx_count += 1;
            }
            for (_, key) in tx_lock_groups {
                lock_accums.entry(key).or_default().script_groups += 1;
            }
            for key in tx_type_keys {
                type_accums.entry(key).or_default().tx_count += 1;
            }
            for (_, key) in tx_type_groups {
                type_accums.entry(key).or_default().script_groups += 1;
            }
        }
    }

    let denom = total_txs.max(1) as f64;
    let mut lock_scripts: Vec<LockScriptStat> = lock_accums
        .into_iter()
        .map(|((code_hash, hash_type), acc)| LockScriptStat {
            code_hash: format!("0x{code_hash:x}"),
            hash_type: script_hash_type_string(hash_type),
            tx_count: acc.tx_count,
            tx_pct: (acc.tx_count as f64 / denom) * 100.0,
            script_groups: acc.script_groups,
            input_cells: acc.input_cells,
        })
        .collect();
    lock_scripts.sort_by(|a, b| {
        b.tx_count
            .cmp(&a.tx_count)
            .then_with(|| b.script_groups.cmp(&a.script_groups))
            .then_with(|| a.code_hash.cmp(&b.code_hash))
    });

    let mut type_scripts: Vec<TypeScriptStat> = type_accums
        .into_iter()
        .map(|((code_hash, hash_type), acc)| TypeScriptStat {
            code_hash: format!("0x{code_hash:x}"),
            hash_type: script_hash_type_string(hash_type),
            tx_count: acc.tx_count,
            tx_pct: (acc.tx_count as f64 / denom) * 100.0,
            script_groups: acc.script_groups,
            input_cells: acc.input_cells,
            output_cells: acc.output_cells,
        })
        .collect();
    type_scripts.sort_by(|a, b| {
        b.tx_count
            .cmp(&a.tx_count)
            .then_with(|| b.script_groups.cmp(&a.script_groups))
            .then_with(|| a.code_hash.cmp(&b.code_hash))
    });

    let report = WorkloadStatsReport {
        from_block: from,
        to_block: to,
        blocks,
        non_empty_blocks,
        blocks_ge_32_txs,
        blocks_ge_100_txs,
        start_timestamp_ms,
        end_timestamp_ms,
        total_txs,
        txs_with_type_script,
        txs_without_type_script,
        total_inputs,
        total_outputs,
        total_cell_deps,
        total_block_bytes,
        txs_per_block: DistributionStats::from_values(txs_per_block),
        txs_per_non_empty_block: DistributionStats::from_values(txs_per_non_empty_block),
        distinct_lock_scripts: lock_scripts.len(),
        distinct_type_scripts: type_scripts.len(),
        lock_scripts,
        type_scripts,
    };

    let file = File::create(output_path).map_err(|err| {
        eprintln!(
            "Workload stats error: create {}: {err}",
            output_path.display()
        );
        ExitCode::Failure
    })?;
    serde_json::to_writer_pretty(BufWriter::new(file), &report).map_err(|err| {
        eprintln!(
            "Workload stats error: write {}: {err}",
            output_path.display()
        );
        ExitCode::Failure
    })?;

    println!(
        "workload stats {from}..={to} ({blocks} blocks, {non_empty_blocks} non-empty, {total_txs} txs)"
    );
    println!(
        "  txs/block:      mean={:.2}, median={:.1}, p95={:.1}, max={}, >=32: {}, >=100: {}",
        report.txs_per_block.mean,
        report.txs_per_block.median,
        report.txs_per_block.p95,
        report.txs_per_block.max,
        blocks_ge_32_txs,
        blocks_ge_100_txs
    );
    println!(
        "  type scripts:   {txs_with_type_script} txs with type ({:.1}%), {txs_without_type_script} lock-only ({:.1}%)",
        (txs_with_type_script as f64 / denom) * 100.0,
        (txs_without_type_script as f64 / denom) * 100.0
    );
    println!(
        "  distinct codes: {} lock, {} type -> {}",
        report.distinct_lock_scripts,
        report.distinct_type_scripts,
        output_path.display()
    );

    Ok(())
}

/// Scan `[from, to]` in contiguous windows of `window_size` blocks (reading bodies only,
/// without resolving inputs or running scripts) to help select benchmark windows with
/// desired transaction density and script diversity.
fn scan_windows_range(
    shared: &Shared,
    range: ProfileArgs,
    output_path: &Path,
    window_size: u64,
) -> Result<(), ExitCode> {
    let snapshot = Arc::clone(&shared.snapshot());
    let (from, to) = resolve_block_range(range, snapshot.tip_number())?;

    let file = File::create(output_path).map_err(|err| {
        eprintln!(
            "Scan windows error: create {}: {err}",
            output_path.display()
        );
        ExitCode::Failure
    })?;
    let mut writer = BufWriter::new(file);
    writeln!(
        writer,
        "from_block,to_block,start_ts_ms,end_ts_ms,blocks,non_empty_blocks,tx_count,mean_txs_per_block,median_txs_per_block,p95_txs_per_block,max_txs_per_block,blocks_ge_32_txs,blocks_ge_100_txs,txs_with_output_type,distinct_output_type_scripts,top_output_type_code_hash,top_output_type_hash_type,top_output_type_tx_share"
    )
    .map_err(|err| {
        eprintln!("Scan windows error: write header: {err}");
        ExitCode::Failure
    })?;

    let mut windows_written: u64 = 0;
    let mut start = from;
    while start <= to {
        let end = std::cmp::min(start.saturating_add(window_size - 1), to);
        let blocks = end - start + 1;
        // Skip trailing partial window if we already have at least one full window.
        if blocks < window_size && windows_written > 0 {
            break;
        }

        let start_hash = snapshot.get_block_hash(start).ok_or_else(|| {
            eprintln!("Scan windows error: block {start} not found");
            ExitCode::Failure
        })?;
        let end_hash = snapshot.get_block_hash(end).ok_or_else(|| {
            eprintln!("Scan windows error: block {end} not found");
            ExitCode::Failure
        })?;
        let start_ts_ms = snapshot
            .get_block_header(&start_hash)
            .map(|h| h.timestamp())
            .unwrap_or(0);
        let end_ts_ms = snapshot
            .get_block_header(&end_hash)
            .map(|h| h.timestamp())
            .unwrap_or(0);

        let mut non_empty_blocks: u64 = 0;
        let mut blocks_ge_32_txs: u64 = 0;
        let mut blocks_ge_100_txs: u64 = 0;
        let mut tx_count: u64 = 0;
        let mut txs_with_output_type: u64 = 0;
        let mut txs_per_block = Vec::with_capacity(blocks as usize);
        let mut output_type_tx_counts: HashMap<(Byte32, u8), u64> = HashMap::new();

        for number in start..=end {
            let hash = snapshot.get_block_hash(number).ok_or_else(|| {
                eprintln!("Scan windows error: block {number} not found");
                ExitCode::Failure
            })?;
            let body = snapshot.get_block_body(&hash);
            let block_txs = body.len().saturating_sub(1) as u64;
            txs_per_block.push(block_txs);
            if block_txs > 0 {
                non_empty_blocks += 1;
            }
            if block_txs >= 32 {
                blocks_ge_32_txs += 1;
            }
            if block_txs >= 100 {
                blocks_ge_100_txs += 1;
            }
            tx_count += block_txs;

            for tx in body.into_iter().skip(1) {
                let mut seen_types: HashSet<(Byte32, u8)> = HashSet::new();
                for output in tx.outputs() {
                    if let Some(type_script) = output.type_().to_opt() {
                        seen_types.insert(script_key(&type_script));
                    }
                }
                if !seen_types.is_empty() {
                    txs_with_output_type += 1;
                    for key in seen_types {
                        *output_type_tx_counts.entry(key).or_insert(0) += 1;
                    }
                }
            }
        }

        let dist = DistributionStats::from_values(txs_per_block);
        let distinct_output_type_scripts = output_type_tx_counts.len();
        let (top_code_hash, top_hash_type, top_share) = output_type_tx_counts
            .into_iter()
            .max_by(|(ka, va), (kb, vb)| {
                va.cmp(vb)
                    .then_with(|| kb.0.as_slice().cmp(ka.0.as_slice()))
            })
            .map(|((code_hash, hash_type), count)| {
                (
                    format!("0x{code_hash:x}"),
                    script_hash_type_string(hash_type),
                    if tx_count > 0 {
                        count as f64 / tx_count as f64
                    } else {
                        0.0
                    },
                )
            })
            .unwrap_or_else(|| (String::new(), String::new(), 0.0));

        writeln!(
            writer,
            "{start},{end},{start_ts_ms},{end_ts_ms},{blocks},{non_empty_blocks},{tx_count},{:.2},{:.2},{:.2},{},{blocks_ge_32_txs},{blocks_ge_100_txs},{txs_with_output_type},{distinct_output_type_scripts},{top_code_hash},{top_hash_type},{top_share:.4}",
            dist.mean, dist.median, dist.p95, dist.max,
        )
        .map_err(|err| {
            eprintln!("Scan windows error: write row: {err}");
            ExitCode::Failure
        })?;

        windows_written += 1;
        if end == to {
            break;
        }
        start = end.saturating_add(1);
    }

    writer.flush().map_err(|err| {
        eprintln!("Scan windows error: flush: {err}");
        ExitCode::Failure
    })?;

    println!(
        "scanned {from}..={to} -> {windows_written} windows (window_size={window_size}) -> {}",
        output_path.display()
    );
    Ok(())
}
