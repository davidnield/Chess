//! Convert a single-file pool (one Parquet file for all buckets, in no particular key order) into a
//! keyed store.
//!
//! * `outcome`: rows carry white wins / draws / black wins (the rapid and classical pools).
//! * `totals`: rows carry only a game count (the OTB counts). Stored with `white_wins` = the count
//!   and draws = black wins = 0, under store kind `totals`, so a reader never mistakes them for
//!   results.
//!
//! Pass 1 reads the file once and appends every row to its bucket's spill file under `--tmp`
//! (recording per-bucket row and game sums). Pass 2 converts buckets in parallel: sort by
//! (key, SAN), write, read back, compare with pass 1's sums. A position is checked against its EPD
//! and child key when `(lo >> 9) % check_every == 0`, which picks whole positions. Resumable: pass 1
//! uses a dedicated directory per source and output. Only verified buckets
//! go into progress.json. Only a complete store gets store.json. Outcome files
//! can include --aux PATH to create a verified outcomes/ pack, also on resume.
//! Without --aux, the existing aux_pack command can add it later.

#[path = "../outcome_pack.rs"]
mod outcome_pack;

use anyhow::{bail, ensure, Context, Result};
use chess_core::{Key, BUCKETS};
use clap::Parser;
use keyed_store::convert::{check_position, push_moves, Checks};
use keyed_store::format::PosRec;
use keyed_store::reader::{Bucket, StoreManifest, STORE_SCHEMA};
use keyed_store::source::{i64s, keys, open_parquet, strings, EdgeRow};
use keyed_store::writer::{file_sha256, BucketSummary, BucketWriter};
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Instant;

#[derive(Parser)]
struct Args {
    /// outcome (w/d/b) or totals (a game count)
    #[arg(long)]
    kind: String,
    #[arg(long)]
    source: PathBuf,
    /// Companion position outcome parquet with its .meta.json. Only for --kind outcome.
    #[arg(long)]
    aux: Option<PathBuf>,
    #[arg(long)]
    out: PathBuf,
    /// parent for a private staging directory derived from the output and source
    #[arg(long)]
    tmp: PathBuf,
    #[arg(long, default_value_t = 8)]
    jobs: usize,
    #[arg(long, default_value_t = 3)]
    level: i32,
    /// check positions whose (lo >> 9) % N == 0 against EPD and child key (0 = off)
    #[arg(long, default_value_t = 97)]
    check_every: u64,
    #[arg(long, default_value_t = 65536)]
    batch: usize,
    #[arg(long, default_value_t = keyed_store::format::TARGET_BLOCK_BYTES)]
    block_bytes: usize,
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Debug)]
struct SourceId {
    path: String,
    bytes: u64,
    sha256: String,
    kind: String,
    check_every: u64,
}

#[derive(Serialize, Deserialize, Clone, Copy, Default, Debug)]
struct Sums {
    rows: u64,
    games: [u64; 3],
}

#[derive(Serialize, Deserialize)]
struct Spill {
    source: SourceId,
    rows: u64,
    buckets: Vec<Sums>,
}

fn checked(check_every: u64, k: Key) -> bool {
    check_every > 0 && ((k.lo as u64) >> 9) % check_every == 0
}

fn write_row(w: &mut impl Write, r: &EdgeRow) -> Result<()> {
    w.write_all(&r.key.lo.to_le_bytes())?;
    w.write_all(&r.key.hi.to_le_bytes())?;
    w.write_all(&(r.ply as u16).to_le_bytes())?;
    for v in [r.w, r.d, r.b] {
        w.write_all(&(v as u64).to_le_bytes())?;
    }
    ensure!(r.san.len() < 256, "SAN too long");
    w.write_all(&[r.san.len() as u8])?;
    w.write_all(r.san.as_bytes())?;
    match (&r.epd, r.child) {
        (Some(e), Some(c)) => {
            w.write_all(&[1])?;
            w.write_all(&c.lo.to_le_bytes())?;
            w.write_all(&c.hi.to_le_bytes())?;
            w.write_all(&(e.len() as u16).to_le_bytes())?;
            w.write_all(e.as_bytes())?;
        }
        _ => w.write_all(&[0])?,
    }
    Ok(())
}

fn read_rows(path: &Path) -> Result<Vec<EdgeRow>> {
    let mut buf = Vec::new();
    BufReader::new(File::open(path)?).read_to_end(&mut buf)?;
    let mut out = Vec::new();
    let mut p = 0usize;
    let take = |p: &mut usize, n: usize| -> Result<&[u8]> {
        ensure!(*p + n <= buf.len(), "truncated spill file {}", path.display());
        let s = &buf[*p..*p + n];
        *p += n;
        Ok(s)
    };
    let i64_ = |b: &[u8]| i64::from_le_bytes(b.try_into().unwrap());
    while p < buf.len() {
        let lo = i64_(take(&mut p, 8)?);
        let hi = i64_(take(&mut p, 8)?);
        let ply = u16::from_le_bytes(take(&mut p, 2)?.try_into().unwrap()) as i64;
        let w = i64_(take(&mut p, 8)?);
        let d = i64_(take(&mut p, 8)?);
        let b = i64_(take(&mut p, 8)?);
        let n = take(&mut p, 1)?[0] as usize;
        let san = String::from_utf8(take(&mut p, n)?.to_vec())?;
        let (epd, child) = if take(&mut p, 1)?[0] == 1 {
            let c = Key { lo: i64_(take(&mut p, 8)?), hi: i64_(take(&mut p, 8)?) };
            let n = u16::from_le_bytes(take(&mut p, 2)?.try_into().unwrap()) as usize;
            (Some(String::from_utf8(take(&mut p, n)?.to_vec())?), Some(c))
        } else {
            (None, None)
        };
        out.push(EdgeRow { key: Key { lo, hi }, san, ply, w, d, b, epd, child });
    }
    Ok(out)
}

/// Pass 1: every row to its bucket's spill file.
fn spill(args: &Args, id: &SourceId, dir: &Path) -> Result<Spill> {
    let t0 = Instant::now();
    std::fs::create_dir(dir).with_context(|| format!("refusing to reuse unverified spill {}",dir.display()))?;
    let mut writers: Vec<BufWriter<File>> = (0..BUCKETS)
        .map(|b| Ok(BufWriter::with_capacity(1 << 16, File::create(dir.join(format!("b{b:03}.spill")))?)))
        .collect::<Result<_>>()?;
    let mut sums = vec![Sums::default(); BUCKETS as usize];
    let mut cols = vec!["parent_hash", "move_san", "ply"];
    cols.extend(if args.kind == "outcome" { &["white_wins", "draws", "black_wins", "total"][..] } else { &["total"][..] });
    if args.check_every > 0 {
        cols.extend(["parent_epd", "child_hash"]);
    }
    let mut n = 0u64;
    for batch in open_parquet(&args.source, &cols, args.batch)? {
        let batch = batch?;
        let k = keys(&batch, "parent_hash")?;
        let san = strings(&batch, "move_san")?;
        let ply = i64s(&batch, "ply")?;
        let total = i64s(&batch, "total")?;
        let (w, d, b) = if args.kind == "outcome" {
            (i64s(&batch, "white_wins")?, i64s(&batch, "draws")?, i64s(&batch, "black_wins")?)
        } else {
            (total.clone(), vec![0; total.len()], vec![0; total.len()])
        };
        let (epd, child) = if args.check_every > 0 {
            (Some(strings(&batch, "parent_epd")?), Some(keys(&batch, "child_hash")?))
        } else {
            (None, None)
        };
        for i in 0..k.len() {
            ensure!(w[i] >= 0 && d[i] >= 0 && b[i] >= 0, "negative count at {:?}", k[i]);
            ensure!(total[i] >= 1 && total[i] == w[i] + d[i] + b[i], "total {} != w + d + b at {:?} {}", total[i], k[i], san[i]);
            ensure!((0..=255).contains(&ply[i]), "ply {} out of range", ply[i]);
            let chk = checked(args.check_every, k[i]);
            let r = EdgeRow {
                key: k[i],
                san: san[i].clone(),
                ply: ply[i],
                w: w[i],
                d: d[i],
                b: b[i],
                epd: if chk { epd.as_ref().map(|e| e[i].clone()) } else { None },
                child: if chk { child.as_ref().map(|c| c[i]) } else { None },
            };
            let bk = k[i].bucket() as usize;
            write_row(&mut writers[bk], &r)?;
            let s = &mut sums[bk];
            s.rows += 1;
            s.games[0] += w[i] as u64;
            s.games[1] += d[i] as u64;
            s.games[2] += b[i] as u64;
        }
        n += k.len() as u64;
        if n % 10_000_000 < k.len() as u64 {
            eprintln!("spill: {n} rows, {:.0} s", t0.elapsed().as_secs_f64());
        }
    }
    for w in writers.iter_mut() {
        w.flush()?;
    }
    drop(writers);
    let s = Spill { source: id.clone(), rows: n, buckets: sums };
    let tmp = dir.join("spill.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(&s)?)?;
    std::fs::rename(&tmp, dir.join("spill.json"))?;
    eprintln!("spill done: {n} rows in {:.0} s", t0.elapsed().as_secs_f64());
    Ok(s)
}

#[derive(Serialize)]
struct BucketReport {
    bucket: u32,
    seconds: f64,
    summary: BucketSummary,
    checks: Checks,
}

fn convert_bucket(args: &Args, b: u32, spill_file: &Path, want: Sums) -> Result<BucketReport> {
    let t0 = Instant::now();
    let mut rows = read_rows(spill_file)?;
    ensure!(rows.len() as u64 == want.rows, "bucket {b}: spill holds {} rows, pass 1 wrote {}", rows.len(), want.rows);
    rows.sort_unstable_by(|x, y| (x.key, &x.san).cmp(&(y.key, &y.san)));
    let path = args.out.join(format!("b{b:03}.kst"));
    let mut w = BucketWriter::with_block_bytes(&path, b, args.level, args.block_bytes)?;
    let mut rec = PosRec::empty();
    let mut checks = Checks::default();
    let mut npos = 0u64;
    let mut i = 0;
    while i < rows.len() {
        let mut j = i + 1;
        while j < rows.len() && rows[j].key == rows[i].key {
            j += 1;
        }
        let group = &rows[i..j];
        if group[0].epd.is_some() {
            check_position(group, &mut checks);
        }
        rec.key = group[0].key;
        rec.aux = None;
        push_moves(&mut w, group, &mut rec)?;
        w.push(&rec)?;
        npos += 1;
        i = j;
    }
    let summary = w.finish()?;
    let bucket = Bucket::open(&path)?;
    let (mut n, mut nrows, mut games) = (0u64, 0u64, [0u64; 3]);
    bucket.for_each(|r| {
        n += 1;
        nrows += r.moves.len() as u64;
        for m in &r.moves {
            games[0] += m.white_wins;
            games[1] += m.draws;
            games[2] += m.black_wins;
        }
        Ok(())
    })?;
    ensure!(n == npos && n == summary.positions, "bucket {b}: {n} positions read back, {npos} written");
    ensure!(nrows == want.rows && games == want.games, "bucket {b}: read back {nrows} rows {games:?}, source {} rows {:?}", want.rows, want.games);
    Ok(BucketReport { bucket: b, seconds: t0.elapsed().as_secs_f64(), summary, checks })
}

fn pack_outcomes(args: &Args) -> Result<()> {
    let Some(aux) = &args.aux else { return Ok(()) };
    let out = args.out.join("outcomes");
    if out.exists() {
        let m: serde_json::Value = serde_json::from_slice(&std::fs::read(out.join("manifest.json"))?)?;
        ensure!(m["schema"] == "terminal-wdb-v1"
            && m["store_sha256"] == file_sha256(&args.out.join("store.json"))?
            && m["source_sha256"] == file_sha256(aux)?
            && m["data_sha256"] == file_sha256(&out.join("outcomes.bin"))?,
            "existing outcomes pack does not match this store, auxiliary source or payload");
        return Ok(());
    }
    outcome_pack::write(outcome_pack::Pack {
        store: args.out.clone(), aux: aux.clone(), out,
    })
}

fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(args.kind == "outcome" || args.kind == "totals", "--kind outcome|totals");
    ensure!(args.aux.is_none() || args.kind == "outcome", "--aux requires --kind outcome");
    if let Some(aux) = &args.aux {
        ensure!(aux.is_file() && Path::new(&format!("{}.meta.json", aux.display())).is_file(),
            "need auxiliary source and metadata");
    }
    std::fs::create_dir_all(&args.out)?;
    std::fs::create_dir_all(&args.tmp)?;
    let output = args.out.canonicalize()?;
    let tmp = args.tmp.canonicalize()?;
    ensure!(!tmp.starts_with(&output), "temporary root overlaps the output");
    let t0 = Instant::now();
    let id = SourceId {
        path: args.source.display().to_string(),
        bytes: std::fs::metadata(&args.source)?.len(),
        sha256: file_sha256(&args.source)?,
        kind: args.kind.clone(),
        check_every: args.check_every,
    };
    eprintln!("source {} ({:.1} GB) hashed in {:.0} s", id.path, id.bytes as f64 / 1e9, t0.elapsed().as_secs_f64());
    let source_json = serde_json::to_value(&id)?;
    use sha2::{Sha256, Digest};
    let owner = format!("{:x}", Sha256::digest(serde_json::to_vec(&(&output,&source_json))?));
    let dir = tmp.join(format!("store-spill-{owner}"));
    ensure!(!output.starts_with(&dir), "output inside spill");
    let published = args.out.join("store.json");
    let partial = args.out.join("progress.json");
    let mpath = if published.exists() { &published } else { &partial };
    if !mpath.exists() {
        ensure!(std::fs::read_dir(&args.out)?.next().is_none(), "new conversion needs an empty output directory");
    }
    let mut done: Vec<BucketSummary> = Vec::new();
    if mpath.exists() {
        let m: StoreManifest = serde_json::from_slice(&std::fs::read(&mpath)?)?;
        ensure!(m.kind == args.kind && m.source == source_json, "{} was built from another source", mpath.display());
        ensure!(m.schema == STORE_SCHEMA, "incompatible store schema");
        let mut seen = std::collections::HashSet::new();
        for b in &m.buckets {
            ensure!(b.bucket < BUCKETS && seen.insert(b.bucket) && b.file == format!("b{:03}.kst", b.bucket), "invalid bucket in manifest");
            let p = args.out.join(&b.file);
            ensure!(std::fs::metadata(&p)?.len()==b.bytes && file_sha256(&p)?==b.sha256, "bucket {} failed resume verification", b.bucket);
        }
        if m.complete {
            ensure!(m.buckets.len()==BUCKETS as usize, "incomplete bucket list");
            eprintln!("edge store complete");
            return pack_outcomes(&args);
        }
        for b in m.buckets {
            if std::fs::metadata(args.out.join(&b.file)).map(|x| x.len() == b.bytes).unwrap_or(false) {
                done.push(b);
            }
        }
    }
    let spill_json = dir.join("spill.json");
    let sp: Spill = match std::fs::read(&spill_json).ok().and_then(|b| serde_json::from_slice::<Spill>(&b).ok()) {
        Some(s) if s.source == id && s.buckets.len() == BUCKETS as usize => {
            ensure!(!dir.symlink_metadata()?.file_type().is_symlink() && dir.canonicalize()? == dir, "spill path redirected");
            s
        },
        _ => {
            if !done.is_empty() {
                bail!("{} has converted buckets but no matching spill: use a new output directory", args.out.display());
            }
            spill(&args, &id, &dir)?
        }
    };
    let have: std::collections::HashSet<u32> = done.iter().map(|b| b.bucket).collect();
    let todo: Vec<u32> = (0..BUCKETS).filter(|b| !have.contains(b)).collect();
    eprintln!("{} buckets to convert ({} already done)", todo.len(), have.len());
    let done = Mutex::new(done);
    let log = Mutex::new(std::fs::OpenOptions::new().create(true).append(true).open(args.out.join("convert-reports.jsonl"))?);
    let pool = rayon::ThreadPoolBuilder::new().num_threads(args.jobs).build()?;
    let totals = Mutex::new(Checks::default());
    pool.install(|| {
        todo.par_iter().try_for_each(|&b| -> Result<()> {
            let r = convert_bucket(&args, b, &dir.join(format!("b{b:03}.spill")), sp.buckets[b as usize])
                .with_context(|| format!("bucket {b}"))?;
            {
                let mut t = totals.lock().unwrap();
                t.positions_checked += r.checks.positions_checked;
                t.moves_checked += r.checks.moves_checked;
                t.epd_key_mismatch += r.checks.epd_key_mismatch;
                t.epd_parse_fail += r.checks.epd_parse_fail;
                t.san_unresolved += r.checks.san_unresolved;
                t.child_key_mismatch += r.checks.child_key_mismatch;
                t.epd_differs_within_parent += r.checks.epd_differs_within_parent;
            }
            ensure!(r.checks.epd_key_mismatch == 0 && r.checks.epd_parse_fail == 0
                && r.checks.san_unresolved == 0 && r.checks.child_key_mismatch == 0,
                "bucket {b} failed semantic validation, staging files retained");
            writeln!(log.lock().unwrap(), "{}", serde_json::to_string(&r)?)?;
            let mut d = done.lock().unwrap();
            d.push(r.summary);
            let mut bs = d.clone();
            bs.sort_by_key(|x| x.bucket);
            let m = StoreManifest {
                schema: STORE_SCHEMA.into(),
                kind: args.kind.clone(),
                complete: bs.len() == BUCKETS as usize,
                source: source_json.clone(),
                buckets: bs,
            };
            let tmp = args.out.join("store.json.tmp");
            std::fs::write(&tmp, serde_json::to_vec_pretty(&m)?)?;
            std::fs::rename(&tmp, if m.complete { &published } else { &partial })?;
            Ok(())
        })
    })?;
    let t = totals.into_inner().unwrap();
    eprintln!(
        "converted in {:.0} s; checked {} positions / {} moves: key {} san {} child {} epd-fail {} epd-differs {}",
        t0.elapsed().as_secs_f64(),
        t.positions_checked,
        t.moves_checked,
        t.epd_key_mismatch,
        t.san_unresolved,
        t.child_key_mismatch,
        t.epd_parse_fail,
        t.epd_differs_within_parent
    );
    ensure!(published.exists(), "no complete store published");
    // Remove only our own named spill files. Never recursively remove a directory.
    for b in 0..BUCKETS {
        std::fs::remove_file(dir.join(format!("b{b:03}.spill")))?;
    }
    std::fs::remove_file(spill_json)?;
    std::fs::remove_dir(dir)?;
    pack_outcomes(&args)
}
