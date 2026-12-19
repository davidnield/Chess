//! Lookup speed of a keyed store.
//!
//! Samples every Nth stored key of the given buckets plus as many absent keys (a stored key with
//! its high half changed), shuffles them, and times `Store::lookup` on the whole set with each
//! thread count. The store's files are whatever the OS has cached: say so when quoting numbers.

use anyhow::Result;
use chess_core::Key;
use clap::Parser;
use keyed_store::Store;
use std::path::PathBuf;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    #[arg(long)]
    store: PathBuf,
    #[arg(long, default_value = "0")]
    buckets: String,
    #[arg(long, default_value_t = 50)]
    every: u64,
    #[arg(long, default_value = "1,8,16")]
    threads: String,
    #[arg(long, default_value_t = 3)]
    repeats: usize,
    /// also time this eval lookup (a lookup.json directory) on the same keys
    #[arg(long)]
    eval: Option<PathBuf>,
    /// also time reading the same keys straight from this Parquet pool (edges.json / pool.json),
    /// and check both give the same rows
    #[arg(long)]
    parquet: Option<PathBuf>,
}

fn main() -> Result<()> {
    let a = Args::parse();
    let store = Store::open(&a.store)?;
    let mut buckets = Vec::new();
    for p in a.buckets.split(',') {
        match p.split_once('-') {
            Some((x, y)) => buckets.extend(x.parse::<u32>()?..=y.parse::<u32>()?),
            None => buckets.push(p.parse::<u32>()?),
        }
    }
    let mut keys: Vec<Key> = Vec::new();
    for &b in &buckets {
        let t = Instant::now();
        let bucket = store.bucket(b)?;
        let (mut n, mut rows) = (0u64, 0u64);
        bucket.for_each(|r| {
            if n % a.every == 0 {
                keys.push(r.key);
                keys.push(Key { lo: r.key.lo, hi: r.key.hi ^ 0x5555_5555_5555_5555 });
            }
            n += 1;
            rows += r.moves.len() as u64;
            Ok(())
        })?;
        let s = t.elapsed().as_secs_f64();
        eprintln!(
            "bucket {b}: full decode {:.2} s, {n} positions ({:.1} M/s), {rows} rows, {} blocks",
            s,
            n as f64 / s / 1e6,
            bucket.blocks()
        );
    }
    // deterministic shuffle
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    for i in (1..keys.len()).rev() {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        keys.swap(i, (x % (i as u64 + 1)) as usize);
    }
    eprintln!("{} keys ({} present by construction)", keys.len(), keys.len() / 2);
    if let Some(e) = &a.eval {
        let lk = keyed_store::eval::EvalLookup::open(e)?;
        eprintln!("eval lookup {} ({})", e.display(), lk.schema);
        for t in a.threads.split(',') {
            let t: usize = t.parse()?;
            let pool = rayon::ThreadPoolBuilder::new().num_threads(t).build()?;
            for rep in 0..a.repeats {
                let t0 = Instant::now();
                let out = pool.install(|| lk.lookup(&keys))?;
                let s = t0.elapsed().as_secs_f64();
                println!(
                    "eval threads {t:2} rep {rep}: {:.3} s, {:.2} us/key, found {}",
                    s,
                    s * 1e6 / keys.len() as f64,
                    out.iter().filter(|r| r.is_some()).count()
                );
            }
        }
    }
    if let Some(m) = &a.parquet {
        let pq = keyed_store::parquet_lookup::ParquetPool::open(m)?;
        let t0 = Instant::now();
        pq.warm_footers(&buckets)?;
        eprintln!("parquet footers: {:.2} s for {} buckets", t0.elapsed().as_secs_f64(), buckets.len());
        let (want, _) = store.lookup(&keys)?;
        for t in a.threads.split(',') {
            let t: usize = t.parse()?;
            let pool = rayon::ThreadPoolBuilder::new().num_threads(t).build()?;
            for rep in 0..a.repeats {
                let t0 = Instant::now();
                let (out, st) = pool.install(|| pq.lookup(&keys))?;
                let s = t0.elapsed().as_secs_f64();
                println!(
                    "parquet threads {t:2} rep {rep}: {:.3} s, {:.2} us/key, found {}, row groups {}, rows read {}",
                    s,
                    s * 1e6 / keys.len() as f64,
                    out.iter().filter(|r| r.is_some()).count(),
                    st.row_groups,
                    st.rows_read
                );
                if rep == 0 && t == 1 {
                    // the two layouts must give the same rows
                    for (k, (p, w)) in keys.iter().zip(out.iter().zip(want.iter())) {
                        let w = w.as_ref().map(|r| {
                            let b = store.bucket(k.bucket()).unwrap();
                            let mut mv: Vec<_> = r.moves.iter().map(|m| (String::from_utf8(b.san(m.san).to_vec()).unwrap(), m.ply, m.white_wins, m.draws, m.black_wins)).collect();
                            mv.sort();
                            (r.aux.clone(), mv)
                        });
                        let p = p.as_ref().map(|r| {
                            let mut mv = r.moves.clone();
                            mv.sort();
                            (r.aux.clone(), mv)
                        });
                        anyhow::ensure!(w == p, "store and parquet differ at {k:?}");
                    }
                    println!("parquet and store agree on all {} keys", keys.len());
                }
            }
        }
    }
    for t in a.threads.split(',') {
        let t: usize = t.parse()?;
        let pool = rayon::ThreadPoolBuilder::new().num_threads(t).build()?;
        for rep in 0..a.repeats {
            let t0 = Instant::now();
            let (out, st) = pool.install(|| store.lookup(&keys))?;
            let s = t0.elapsed().as_secs_f64();
            let hits = out.iter().filter(|r| r.is_some()).count();
            println!(
                "threads {t:2} rep {rep}: {:.3} s, {:.0} keys/s, {:.2} us/key, hits {hits}, blocks {} ({:.2}/key), {:.1} MB decompressed",
                s,
                keys.len() as f64 / s,
                s * 1e6 / keys.len() as f64,
                st.blocks,
                st.blocks as f64 / keys.len() as f64,
                st.raw_bytes as f64 / 1e6
            );
        }
    }
    Ok(())
}
