//! Convert a published Parquet pool into a keyed store, bucket by bucket (resumable).
//!
//! Every bucket is read back after writing and its position, row, game and sidecar sums compared
//! with what the source held. `--check-every N` (outcome pools) also checks every Nth position
//! against the stored data: its EPD hashes to its key, every SAN names one legal move, and that
//! move's child hashes to the stored child key.

use anyhow::{bail, ensure, Context, Result};
use chess_core::Key;
use clap::Parser;
use keyed_store::convert::{check_position, push_moves, Checks};
use keyed_store::format::{PosRec, AUX_COUNTS};
use keyed_store::reader::{Bucket, StoreManifest, STORE_SCHEMA};
use keyed_store::source::*;
use keyed_store::writer::{file_sha256, BucketSummary, BucketWriter};
use rayon::prelude::*;
use serde::Serialize;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    /// outcome (edges + sidecar) or counts (moves only)
    #[arg(long)]
    kind: String,
    /// edges.json (outcome) or pool.json (counts)
    #[arg(long)]
    source: PathBuf,
    #[arg(long)]
    out: PathBuf,
    /// e.g. 0-511, or 0,5,9
    #[arg(long, default_value = "0-511")]
    buckets: String,
    /// buckets converted at once
    #[arg(long, default_value_t = 4)]
    jobs: usize,
    #[arg(long, default_value_t = 3)]
    level: i32,
    /// check every Nth position against its EPD and child keys (0 = off; outcome pools only)
    #[arg(long, default_value_t = 0)]
    check_every: u64,
    #[arg(long, default_value_t = 65536)]
    batch: usize,
    /// raw bytes per block before compression
    #[arg(long, default_value_t = keyed_store::format::TARGET_BLOCK_BYTES)]
    block_bytes: usize,
}

fn parse_buckets(s: &str) -> Result<Vec<u32>> {
    let mut v = Vec::new();
    for part in s.split(',') {
        if let Some((a, b)) = part.split_once('-') {
            v.extend(a.trim().parse::<u32>()?..=b.trim().parse::<u32>()?);
        } else {
            v.push(part.trim().parse()?);
        }
    }
    ensure!(v.iter().all(|&b| b < 512), "bucket out of range");
    v.sort();
    v.dedup();
    Ok(v)
}

#[derive(Serialize)]
struct BucketReport {
    bucket: u32,
    seconds: f64,
    source_bytes: u64,
    summary: BucketSummary,
    checks: Option<Checks>,
}

fn convert_bucket(args: &Args, b: u32, edges: Vec<PathBuf>, aux: Option<PathBuf>) -> Result<BucketReport> {
    let t0 = Instant::now();
    let path = args.out.join(format!("b{b:03}.kst"));
    let source_bytes = edges.iter().chain(aux.iter()).map(|p| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0)).sum();
    let check = args.kind == "outcome" && args.check_every > 0;
    let (cols, conv): (Vec<&'static str>, fn(&_) -> Result<Vec<EdgeRow>>) = match (args.kind.as_str(), check) {
        ("outcome", false) => (OUTCOME_EDGE_COLS.to_vec(), outcome_edge_rows),
        ("outcome", true) => {
            let mut c = OUTCOME_EDGE_COLS.to_vec();
            c.extend(OUTCOME_CHECK_COLS);
            (c, outcome_edge_rows_checked)
        }
        ("counts", _) => (COUNT_COLS.to_vec(), count_rows),
        (k, _) => bail!("unknown kind {k}"),
    };
    let mut es = RowStream::new(edges, cols, args.batch, conv, |r: &EdgeRow| r.key);
    let mut aux_stream = aux.map(|p| RowStream::new(vec![p], aux_cols(), args.batch, aux_rows, |r: &AuxRow| r.key));
    let mut w = BucketWriter::with_block_bytes(&path, b, args.level, args.block_bytes)?;
    let mut rec = PosRec::empty();
    let mut group: Vec<EdgeRow> = Vec::new();
    let mut checks = check.then(Checks::default);
    // source-side sums, compared with the read-back store
    let (mut src_rows, mut src_games, mut src_aux, mut src_aux_rows) = (0u64, [0u64; 3], vec![0u64; AUX_COUNTS], 0u64);
    let mut npos = 0u64;
    loop {
        let ek = es.peek_key()?;
        let ak = match aux_stream.as_mut() {
            Some(s) => s.peek_key()?,
            None => None,
        };
        let k: Key = match (ek, ak) {
            (None, None) => break,
            (Some(e), None) => e,
            (None, Some(a)) => a,
            (Some(e), Some(a)) => e.min(a),
        };
        rec.key = k;
        rec.aux = None;
        if ak == Some(k) {
            let a = aux_stream.as_mut().unwrap().next()?.unwrap();
            for (t, c) in src_aux.iter_mut().zip(a.aux.counts.iter()) {
                *t += c;
            }
            src_aux_rows += 1;
            rec.aux = Some(a.aux);
            ensure!(aux_stream.as_mut().unwrap().peek_key()? != Some(k), "duplicate sidecar key {k:?}");
        }
        group.clear();
        while es.peek_key()? == Some(k) {
            let r = es.next()?.unwrap();
            src_rows += 1;
            src_games[0] += r.w as u64;
            src_games[1] += r.d as u64;
            src_games[2] += r.b as u64;
            group.push(r);
        }
        if let Some(c) = checks.as_mut() {
            if !group.is_empty() && npos % args.check_every == 0 {
                check_position(&group, c);
            }
        }
        push_moves(&mut w, &group, &mut rec)?;
        w.push(&rec)?;
        npos += 1;
    }
    let summary = w.finish()?;
    // read back
    let bucket = Bucket::open(&path)?;
    let (mut n, mut rows, mut games, mut aux_sum, mut aux_n) = (0u64, 0u64, [0u64; 3], vec![0u64; AUX_COUNTS], 0u64);
    let mut last: Option<Key> = None;
    bucket.for_each(|r| {
        if let Some(l) = last {
            ensure!(r.key > l, "read-back keys out of order");
        }
        last = Some(r.key);
        n += 1;
        rows += r.moves.len() as u64;
        for m in &r.moves {
            games[0] += m.white_wins;
            games[1] += m.draws;
            games[2] += m.black_wins;
            ensure!((m.san as usize) < summary.san_dictionary as usize, "SAN id past dictionary");
        }
        if let Some(a) = &r.aux {
            aux_n += 1;
            for (t, c) in aux_sum.iter_mut().zip(a.counts.iter()) {
                *t += c;
            }
        }
        Ok(())
    })?;
    ensure!(n == npos && n == summary.positions, "bucket {b}: positions {n} read back, {npos} written");
    ensure!(rows == src_rows && rows == summary.rows, "bucket {b}: rows {rows} read back, {src_rows} in source");
    ensure!(games == src_games, "bucket {b}: games {games:?} read back, {src_games:?} in source");
    ensure!(aux_n == src_aux_rows && aux_sum == src_aux, "bucket {b}: sidecar differs on read-back");
    ensure!(es.rows == src_rows, "edge stream count");
    Ok(BucketReport { bucket: b, seconds: t0.elapsed().as_secs_f64(), source_bytes, summary, checks })
}

fn write_manifest(out: &Path, kind: &str, source: &serde_json::Value, buckets: &[BucketSummary]) -> Result<()> {
    let mut bs = buckets.to_vec();
    bs.sort_by_key(|b| b.bucket);
    let m = StoreManifest {
        schema: STORE_SCHEMA.into(),
        kind: kind.into(),
        complete: bs.len() == 512,
        source: source.clone(),
        buckets: bs,
    };
    let tmp = out.join("store.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(&m)?)?;
    std::fs::rename(&tmp, out.join("store.json"))?;
    Ok(())
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.kind == "outcome" || args.kind == "counts", "--kind outcome|counts");
    std::fs::create_dir_all(&args.out)?;
    let wanted = parse_buckets(&args.buckets)?;
    let (schema, files) = manifest_files(&args.source)?;
    let aux_files = if args.kind == "outcome" {
        ensure!(schema == "partitioned-outcome-pool-128-v1", "{} is {schema}", args.source.display());
        let aux = args.source.parent().unwrap().join("aux.json");
        Some(manifest_files(&aux)?.1)
    } else {
        ensure!(schema == "complete-policy-counts-v1", "{} is {schema}", args.source.display());
        None
    };
    let source = serde_json::json!({
        "manifest": args.source.display().to_string(),
        "manifest_sha256": file_sha256(&args.source)?,
        "schema": schema,
    });
    // resume: keep buckets already converted from the same source
    let mut done: Vec<BucketSummary> = Vec::new();
    let mpath = args.out.join("store.json");
    if mpath.exists() {
        let m: StoreManifest = serde_json::from_slice(&std::fs::read(&mpath)?)?;
        ensure!(m.kind == args.kind && m.source == source, "{} was built from another source", mpath.display());
        for b in m.buckets {
            let p = args.out.join(&b.file);
            if std::fs::metadata(&p).map(|x| x.len() == b.bytes).unwrap_or(false) {
                done.push(b);
            }
        }
    }
    let have: std::collections::HashSet<u32> = done.iter().map(|b| b.bucket).collect();
    let todo: Vec<u32> = wanted.into_iter().filter(|b| !have.contains(b)).collect();
    eprintln!("{} buckets to convert ({} already done)", todo.len(), have.len());
    let done = Mutex::new(done);
    let pool = rayon::ThreadPoolBuilder::new().num_threads(args.jobs).build()?;
    let reports_path = args.out.join("convert-reports.jsonl");
    let log = Mutex::new(std::fs::OpenOptions::new().create(true).append(true).open(&reports_path)?);
    let t0 = Instant::now();
    pool.install(|| {
        todo.par_iter().try_for_each(|&b| -> Result<()> {
            let edges: Vec<PathBuf> = files.iter().filter(|f| f.0 == b).map(|f| f.2.clone()).collect();
            ensure!(!edges.is_empty(), "no source files for bucket {b}");
            let aux = match &aux_files {
                Some(a) => {
                    let v: Vec<_> = a.iter().filter(|f| f.0 == b).collect();
                    ensure!(v.len() == 1, "bucket {b}: {} sidecar files", v.len());
                    Some(v[0].2.clone())
                }
                None => None,
            };
            let r = convert_bucket(&args, b, edges, aux).with_context(|| format!("bucket {b}"))?;
            eprintln!(
                "bucket {b:3}: {:.1} s, {} positions, {} rows, {:.1} MB from {:.1} MB{}",
                r.seconds,
                r.summary.positions,
                r.summary.rows,
                r.summary.bytes as f64 / 1e6,
                r.source_bytes as f64 / 1e6,
                r.checks.as_ref().map(|c| format!(
                    ", checked {} positions / {} moves: key {} san {} child {} epd-fail {}",
                    c.positions_checked, c.moves_checked, c.epd_key_mismatch, c.san_unresolved,
                    c.child_key_mismatch, c.epd_parse_fail
                )).unwrap_or_default()
            );
            {
                use std::io::Write;
                let mut l = log.lock().unwrap();
                writeln!(l, "{}", serde_json::to_string(&r)?)?;
            }
            let mut d = done.lock().unwrap();
            d.push(r.summary);
            write_manifest(&args.out, &args.kind, &source, &d)?;
            Ok(())
        })
    })?;
    eprintln!("done in {:.1} s", t0.elapsed().as_secs_f64());
    Ok(())
}
