//! `sf-overlay`: publish the shared fresh-search store as a `fresh-stockfish-v1` eval-lookup overlay
//! on a base lookup (`keyed_store::fresh`).
//!
//!
//! The output is a new directory every time (never overwritten); point recipes' `eval` at it.

use anyhow::{Context, Result};
use clap::Parser;
use keyed_store::eval::EvalLookup;
use keyed_store::fresh::{base_sources, cloud_knodes, decide, derive, read_store, write_overlay, Rule, CLOUD};
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::PathBuf;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    store: PathBuf,
    /// the base lookup the overlay replaces values of
    #[arg(long)]
    base: PathBuf,
    /// the eval DB behind the base (its cloud evals' node counts)
    #[arg(long)]
    eval_db: PathBuf,
    /// the engine binary whose searches are published (by sha256)
    #[arg(long)]
    engine: PathBuf,
    #[arg(long, default_value_t = 5_000_000)]
    min_nodes: i64,
    #[arg(long, default_value_t = 20_000_000)]
    auxiliary_min_nodes: i64,
    /// a cloud value is replaced only by a search of at least this many times its nodes
    #[arg(long, default_value_t = 1.0)]
    cloud_factor: f64,
    #[arg(long)]
    out: PathBuf,
}

fn sha256(p: &PathBuf) -> Result<String> {
    let mut f = std::fs::File::open(p).with_context(|| format!("{}", p.display()))?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn main() -> Result<()> {
    let a = Args::parse();
    let sha = sha256(&a.engine)?;
    let (searches, shards) = read_store(&a.store)?;
    let (values, dst) = derive(&searches, &sha)?;
    eprintln!("sf-overlay: {} searches in {} shards -> {} positions valued ({:?})", searches.len(), shards.len(), values.len(), dst);
    let base = EvalLookup::open(&a.base)?;
    let keys: Vec<_> = values.keys().copied().collect();
    let src = base_sources(&base, &keys)?;
    let cloud: Vec<_> = keys.iter().copied().filter(|k| src.get(k).copied().flatten() == Some(CLOUD)).collect();
    let kn = cloud_knodes(&a.eval_db, &cloud)?;
    eprintln!("sf-overlay: {} positions over cloud values, {} with their node counts", cloud.len(), kn.len());
    let rule = Rule { min_nodes: a.min_nodes, auxiliary_min_nodes: a.auxiliary_min_nodes, cloud_factor: a.cloud_factor };
    let (rows, st) = decide(&values, &src, &kn, rule);
    eprintln!("sf-overlay: {}", serde_json::to_string(&st)?);
    let meta = serde_json::json!({
        "engine": {"path": a.engine.display().to_string(), "sha256": sha},
        "store": a.store.display().to_string(),
        "shards": shards.iter().map(|(n, len)| serde_json::json!({"name": n, "bytes": len})).collect::<Vec<_>>(),
        "eval_db": a.eval_db.display().to_string(),
        "rule": rule,
        "derive": dst,
        "decide": st,
        "built": format!("{:?}", std::time::SystemTime::now()),
    });
    write_overlay(&a.out, &a.base, &rows, meta)?;
    eprintln!("sf-overlay: {} values published to {}", rows.len(), a.out.display());
    Ok(())
}
