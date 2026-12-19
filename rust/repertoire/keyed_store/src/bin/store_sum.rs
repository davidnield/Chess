//! Combine independent keyed stores from disjoint sets of games.
//! Inputs must be complete stores of one kind (outcome or counts; an OTB "totals" split is never
//! summed with itself). Each bucket is written to a temporary name and renamed; store.json, written
//! last, records the inputs' manifests and every bucket's conservation check (games and sidecar
//! counts in = out). A finished bucket is skipped on rerun if its file matches its saved summary.

use anyhow::{ensure, Context, Result};
use clap::Parser;
use keyed_store::reader::{Store, StoreManifest, STORE_SCHEMA};
use keyed_store::sum::{sum_bucket, SumStats};
use keyed_store::writer::BucketSummary;
use rayon::prelude::*;
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[arg(long, required = true)]
    input: Vec<PathBuf>,
    #[arg(long)]
    out: PathBuf,
    #[arg(long, default_value_t = 8)]
    jobs: usize,
    #[arg(long, default_value_t = 3)]
    level: i32,
    /// after summing, compare every record with this store (built directly from the same games)
    #[arg(long)]
    verify_against: Option<PathBuf>,
}

type Rec = (chess_core::Key, Option<Vec<u64>>, Vec<(Vec<u8>, u8, u64, u64, u64)>);

fn records(b: &keyed_store::reader::Bucket) -> Result<Vec<Rec>> {
    let mut v = Vec::new();
    b.for_each(|r| {
        let mut mv: Vec<_> = r.moves.iter().map(|m| (b.san(m.san).to_vec(), m.ply, m.white_wins, m.draws, m.black_wins)).collect();
        mv.sort();
        v.push((r.key, r.aux.as_ref().map(|a| a.counts.to_vec()), mv));
        Ok(())
    })?;
    Ok(v)
}

fn main() -> Result<()> {
    let a = Args::parse();
    ensure!(a.input.len() >= 2, "at least two inputs");
    ensure!(!a.out.join("store.json").exists(), "{} already holds a finished store", a.out.display());
    let stores: Vec<Store> = a.input.iter().map(|p| Store::open(p).with_context(|| format!("{}", p.display()))).collect::<Result<_>>()?;
    let kind = stores[0].manifest.kind.clone();
    for (s, p) in stores.iter().zip(&a.input) {
        ensure!(s.manifest.complete, "{} is not complete", p.display());
        ensure!(s.manifest.kind == kind, "{} is {}, the first input {kind}", p.display(), s.manifest.kind);
    }
    ensure!(kind == "outcome" || kind == "counts", "refusing to sum {kind} stores");
    std::fs::create_dir_all(&a.out)?;
    let pool = rayon::ThreadPoolBuilder::new().num_threads(a.jobs).build()?;
    let t0 = std::time::Instant::now();
    let done = std::sync::atomic::AtomicUsize::new(0);
    let res: Vec<Result<(BucketSummary, SumStats)>> = pool.install(|| {
        (0..chess_core::BUCKETS)
            .into_par_iter()
            .map(|b| {
                let ins = stores.iter().map(|s| s.bucket(b)).collect::<Result<Vec<_>>>()?;
                let file = format!("b{b:03}.kst");
                let (mut s, st) = sum_bucket(&ins, &a.out.join(&file), b, a.level)?;
                s.file = file;
                let n = done.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                if n % 64 == 0 {
                    eprintln!("store-sum: {n}/512 buckets, {:.0} s", t0.elapsed().as_secs_f64());
                }
                Ok((s, st))
            })
            .collect()
    });
    let mut buckets = Vec::new();
    let mut tot = SumStats::default();
    for r in res {
        let (s, st) = r?;
        tot.positions_in += st.positions_in;
        tot.positions_out += st.positions_out;
        tot.rows_in += st.rows_in;
        tot.rows_out += st.rows_out;
        tot.rows_matched += st.rows_matched;
        tot.duplicate_san_in_input += st.duplicate_san_in_input;
        buckets.push(s);
    }
    buckets.sort_by_key(|b| b.bucket);
    let source = serde_json::json!({
        "kind": "sum",
        "inputs": a.input.iter().zip(&stores).map(|(p, s)| serde_json::json!({"path": p.display().to_string(), "source": s.manifest.source, "kind": s.manifest.kind})).collect::<Vec<_>>(),
        "stats": tot,
        "rule": "disjoint game sets, min_games 1: rows matched by SAN, games added, first ply the minimum, sidecar counts added",
    });
    let m = StoreManifest { schema: STORE_SCHEMA.into(), kind: kind.clone(), complete: buckets.len() == 512, source, buckets };
    let tmp = a.out.join("store.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(&m)?)?;
    std::fs::rename(&tmp, a.out.join("store.json"))?;
    if let Some(refp) = &a.verify_against {
        let (mine, other) = (Store::open(&a.out)?, Store::open(refp)?);
        let bad: Vec<String> = pool.install(|| {
            (0..chess_core::BUCKETS)
                .into_par_iter()
                .filter_map(|b| {
                    let r = (|| -> Result<Option<String>> {
                        let (x, y) = (records(mine.bucket(b)?)?, records(other.bucket(b)?)?);
                        if x == y {
                            return Ok(None);
                        }
                        let first = x.iter().zip(&y).position(|(p, q)| p != q).unwrap_or(x.len().min(y.len()));
                        Ok(Some(format!("bucket {b}: {} vs {} positions, first difference at {first}: {:?} / {:?}",
                                        x.len(), y.len(), x.get(first), y.get(first))))
                    })();
                    match r {
                        Ok(o) => o,
                        Err(e) => Some(format!("bucket {b}: {e}")),
                    }
                })
                .collect()
        });
        ensure!(bad.is_empty(), "{} buckets differ from {}; first: {}", bad.len(), refp.display(), bad[0]);
        eprintln!("store-sum: every record of all 512 buckets equals {}", refp.display());
    }
    eprintln!("store-sum: {kind}, {} positions in -> {} out, rows {} -> {} ({} matched), {} duplicate SANs in inputs, {:.0} s",
              tot.positions_in, tot.positions_out, tot.rows_in, tot.rows_out, tot.rows_matched, tot.duplicate_san_in_input, t0.elapsed().as_secs_f64());
    Ok(())
}
