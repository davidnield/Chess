//! Fresh Stockfish searches as an eval-lookup overlay.
//!
//! The shared store (one row per
//! search) is published as a `fresh-stockfish-v1` overlay on a base lookup: wherever a search is
//! trusted over the eval DB's value, its score replaces it, for every consumer that opens the
//! overlay (the builder and the referee alike).
//!
//! **What a search values.** A free search at P values P and P's child after its best move; a search
//! restricted to a move values P's child after that move. Per position the deepest search wins
//! (most nodes, then the latest). Only one engine's searches are published (its sha256), so two
//! engines' scales never mix.
//!
//! **Inclusion rule** (`Rule`), by the source of the base value it would replace: never a terminal
//! (checkmate/stalemate) value; a Lichess cloud value only by a search of at least
//! `cloud_factor` times the cloud eval's own nodes (the eval DB's `cloud_knodes`), and never below
//! `min_nodes`; an auxiliary value (sources 4, 5: depth unknown, its own scale) only from
//! `auxiliary_min_nodes`; a fishnet value or no value from `min_nodes`.

use crate::eval::{EvalLookup, FRESH, FRESH_POLICY, TERMINAL};
use anyhow::{bail, ensure, Context, Result};
use arrow::array::{Array, AsArray};
use arrow::datatypes::{Float64Type, Int32Type, Int64Type};
use chess_core::{from_epd, key, play, shakmaty::uci::UciMove, shakmaty::Chess, Key, BUCKETS};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use rayon::prelude::*;
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};

pub const CLOUD: u8 = 1;
pub const FISHNET: u8 = 2;

#[derive(Clone, Debug)]
pub struct Search {
    pub key: Key,
    pub epd: String,
    pub mv: Option<String>,
    pub best: Option<String>,
    pub cp: f64,
    pub nodes: i64,
    pub depth: Option<i32>,
    pub engine_sha256: String,
    pub tool: String,
    pub created: String,
}

/// A position's best search: its value and how it was found.
#[derive(Clone, Debug, PartialEq)]
pub struct Value {
    pub cp: f64,
    pub nodes: i64,
    pub created: String,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Rule {
    pub min_nodes: i64,
    pub auxiliary_min_nodes: i64,
    pub cloud_factor: f64,
}

/// Every search in the store's shards (`<store>/searches/*.parquet`).
pub fn read_store(store: &Path) -> Result<(Vec<Search>, Vec<(String, u64)>)> {
    let dir = store.join("searches");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .with_context(|| format!("{}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
        .collect();
    files.sort();
    let mut out = Vec::new();
    let mut shards = Vec::new();
    for f in &files {
        shards.push((f.file_name().unwrap().to_string_lossy().into_owned(), std::fs::metadata(f)?.len()));
        let rd = ParquetRecordBatchReaderBuilder::try_new(File::open(f)?)?.build()?;
        for b in rd {
            let b = b?;
            let col = |n: &str| b.column_by_name(n).with_context(|| format!("{}: no column {n}", f.display()));
            let (lo, hi) = (col("key_lo")?.as_primitive::<Int64Type>(), col("key_hi")?.as_primitive::<Int64Type>());
            let (epd, mv, best) = (col("epd")?.as_string::<i32>(), col("move")?.as_string::<i32>(), col("best")?.as_string::<i32>());
            let (cp, nodes, depth) = (col("cp")?.as_primitive::<Float64Type>(), col("nodes")?.as_primitive::<Int64Type>(), col("depth")?.as_primitive::<Int32Type>());
            let (sha, tool, created) = (col("engine_sha256")?.as_string::<i32>(), col("tool")?.as_string::<i32>(), col("created")?.as_string::<i32>());
            for i in 0..b.num_rows() {
                let opt = |a: &arrow::array::StringArray| (!a.is_null(i)).then(|| a.value(i).to_owned());
                out.push(Search {
                    key: Key { lo: lo.value(i), hi: hi.value(i) },
                    epd: epd.value(i).to_owned(),
                    mv: opt(mv),
                    best: opt(best),
                    cp: cp.value(i),
                    nodes: nodes.value(i),
                    depth: (!depth.is_null(i)).then(|| depth.value(i)),
                    engine_sha256: sha.value(i).to_owned(),
                    tool: tool.value(i).to_owned(),
                    created: created.value(i).to_owned(),
                });
            }
        }
    }
    Ok((out, shards))
}

fn uci_move(b: &Chess, u: &str) -> Result<chess_core::shakmaty::Move> {
    let m = UciMove::from_ascii(u.as_bytes()).map_err(|e| anyhow::anyhow!("UCI {u}: {e}"))?;
    m.to_move(b).map_err(|e| anyhow::anyhow!("UCI {u} on {}: {e}", chess_core::maia_epd(b)))
}

#[derive(Default, Debug, Serialize)]
pub struct DeriveStats {
    pub searches: u64,
    pub other_engine: u64,
    pub key_mismatch: u64,
    pub positions: u64,
}

/// One engine's searches -> the value of every position they value (deepest, then latest).
pub fn derive(searches: &[Search], engine_sha: &str) -> Result<(HashMap<Key, Value>, DeriveStats)> {
    let mut st = DeriveStats::default();
    let mut out: HashMap<Key, Value> = HashMap::new();
    let mut put = |k: Key, v: Value| {
        let better = match out.get(&k) {
            None => true,
            Some(o) => (v.nodes, &v.created) > (o.nodes, &o.created),
        };
        if better {
            out.insert(k, v);
        }
    };
    for s in searches {
        st.searches += 1;
        if s.engine_sha256 != engine_sha {
            st.other_engine += 1;
            continue;
        }
        ensure!(s.cp.is_finite() && s.cp.abs() <= 2000., "score {} at {}", s.cp, s.epd);
        let b = from_epd(&s.epd).with_context(|| format!("bad EPD {}", s.epd))?;
        if key(&b) != s.key {
            // an EPD that dropped an en-passant square its key kept: the children are the same
            st.key_mismatch += 1;
        }
        let v = Value { cp: s.cp, nodes: s.nodes, created: s.created.clone() };
        match &s.mv {
            None => {
                put(s.key, v.clone());
                if let Some(u) = &s.best {
                    put(key(&play(&b, uci_move(&b, u)?)), v);
                }
            }
            Some(u) => put(key(&play(&b, uci_move(&b, u)?)), v),
        }
    }
    st.positions = out.len() as u64;
    Ok((out, st))
}

/// The eval DB's `cloud_knodes` for `keys` (by full key), reading only their buckets.
pub fn cloud_knodes(eval_db: &Path, keys: &[Key]) -> Result<HashMap<Key, i64>> {
    let mut by: HashMap<u32, HashSet<Key>> = HashMap::new();
    for k in keys {
        by.entry(k.bucket()).or_default().insert(*k);
    }
    let parts: Vec<Result<Vec<(Key, i64)>>> = by
        .into_par_iter()
        .map(|(b, want)| {
            let p = eval_db.join(format!("bkt{b:03}.parquet"));
            let f = File::open(&p).with_context(|| format!("{}", p.display()))?;
            let bld = ParquetRecordBatchReaderBuilder::try_new(f)?;
            let names = ["position_hash", "position_hash_hi", "source", "cloud_knodes"];
            let schema = bld.parquet_schema();
            let idx: Vec<usize> = names
                .iter()
                .map(|n| (0..schema.num_columns()).find(|&i| schema.column(i).name() == *n).with_context(|| format!("{}: no {n}", p.display())))
                .collect::<Result<_>>()?;
            let mask = ProjectionMask::leaves(schema, idx);
            let rd = bld.with_projection(mask).with_batch_size(1 << 16).build()?;
            let mut got = Vec::new();
            for batch in rd {
                let batch = batch?;
                let lo = batch.column_by_name("position_hash").unwrap().as_primitive::<Int64Type>();
                let hi = batch.column_by_name("position_hash_hi").unwrap().as_primitive::<Int64Type>();
                let src = batch.column_by_name("source").unwrap().as_string::<i32>();
                let kn = batch.column_by_name("cloud_knodes").unwrap().as_primitive::<Int64Type>();
                for i in 0..batch.num_rows() {
                    let k = Key { lo: lo.value(i), hi: hi.value(i) };
                    if want.contains(&k) && src.value(i) == "cloud" && !kn.is_null(i) {
                        got.push((k, kn.value(i)));
                    }
                }
            }
            Ok(got)
        })
        .collect();
    let mut out = HashMap::new();
    for p in parts {
        for (k, n) in p? {
            let e = out.entry(k).or_insert(n);
            *e = (*e).max(n);
        }
    }
    Ok(out)
}

#[derive(Default, Debug, Serialize)]
pub struct DecideStats {
    pub candidates: u64,
    pub published: u64,
    pub over_cloud: u64,
    pub over_fishnet: u64,
    pub over_auxiliary: u64,
    pub over_none: u64,
    pub skipped_terminal: u64,
    pub skipped_shallow: u64,
    pub skipped_cloud_deeper: u64,
    pub skipped_cloud_unknown: u64,
    pub skipped_auxiliary: u64,
}

/// Which values replace the base: `base` is each key's base source (None: no base value), `knodes`
/// the cloud evals' nodes in thousands.
pub fn decide(values: &HashMap<Key, Value>, base: &HashMap<Key, Option<u8>>, knodes: &HashMap<Key, i64>, r: Rule) -> (Vec<(Key, f64)>, DecideStats) {
    let mut st = DecideStats::default();
    let mut out = Vec::new();
    for (k, v) in values {
        st.candidates += 1;
        let src = base.get(k).copied().flatten();
        let ok = match src {
            Some(TERMINAL) => {
                st.skipped_terminal += 1;
                false
            }
            _ if v.nodes < r.min_nodes => {
                st.skipped_shallow += 1;
                false
            }
            Some(CLOUD) => match knodes.get(k) {
                None => {
                    st.skipped_cloud_unknown += 1;
                    false
                }
                Some(&kn) if (v.nodes as f64) < r.cloud_factor * kn as f64 * 1000. => {
                    st.skipped_cloud_deeper += 1;
                    false
                }
                Some(_) => {
                    st.over_cloud += 1;
                    true
                }
            },
            Some(4) | Some(5) => {
                if v.nodes >= r.auxiliary_min_nodes {
                    st.over_auxiliary += 1;
                    true
                } else {
                    st.skipped_auxiliary += 1;
                    false
                }
            }
            Some(_) => {
                st.over_fishnet += 1;
                true
            }
            None => {
                st.over_none += 1;
                true
            }
        };
        if ok {
            out.push((*k, v.cp));
        }
    }
    out.sort_by_key(|x| x.0);
    st.published = out.len() as u64;
    (out, st)
}

const OVERLAY_DESCR: &str = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<f8'), ('source', '|u1')]";

fn npy(rows: &[(Key, f64)]) -> Vec<u8> {
    let mut h = format!("{{'descr': {OVERLAY_DESCR}, 'fortran_order': False, 'shape': ({},), }}", rows.len());
    while (10 + h.len() + 1) % 64 != 0 {
        h.push(' ');
    }
    h.push('\n');
    let mut b = Vec::with_capacity(10 + h.len() + rows.len() * 25);
    b.extend_from_slice(b"\x93NUMPY\x01\x00");
    b.extend_from_slice(&(h.len() as u16).to_le_bytes());
    b.extend_from_slice(h.as_bytes());
    for (k, cp) in rows {
        b.extend_from_slice(&k.lo.to_le_bytes());
        b.extend_from_slice(&k.hi.to_le_bytes());
        b.extend_from_slice(&cp.to_le_bytes());
        b.push(FRESH);
    }
    b
}

/// Write the overlay to `out` (a new directory: written beside it, then renamed).
pub fn write_overlay(out: &Path, base_root: &Path, rows: &[(Key, f64)], meta: serde_json::Value) -> Result<()> {
    if out.exists() {
        bail!("{} exists: an overlay is published once, to a new directory", out.display());
    }
    let parent = out.parent().context("overlay parent")?;
    std::fs::create_dir_all(parent)?;
    let tmp = parent.join(format!(".{}.{}-{}.tmp", out.file_name().context("overlay name")?.to_string_lossy(),
        std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos()));
    std::fs::create_dir(&tmp)?;
    let mut per: Vec<Vec<(Key, f64)>> = vec![Vec::new(); BUCKETS as usize];
    for &(k, cp) in rows {
        per[k.bucket() as usize].push((k, cp));
    }
    let mut buckets = serde_json::Map::new();
    for (b, r) in per.iter().enumerate() {
        if r.is_empty() {
            continue;
        }
        let name = format!("bkt{b:03}.npy");
        std::fs::write(tmp.join(&name), npy(r))?;
        buckets.insert(name, serde_json::json!({"rows": r.len()}));
    }
    let mut m = serde_json::json!({
        "schema": "eval-lookup-128-score-overlay-v1",
        "policy": FRESH_POLICY,
        "complete": true,
        "base": {"root": base_root.canonicalize()?.display().to_string()},
        "rows": rows.len(),
        "buckets": buckets,
    });
    if let (Some(o), serde_json::Value::Object(x)) = (m.as_object_mut(), meta) {
        for (k, v) in x {
            o.insert(k, v);
        }
    }
    std::fs::write(tmp.join("lookup.json"), serde_json::to_vec_pretty(&m)?)?;
    std::fs::rename(&tmp, out)?;
    Ok(())
}

/// Base sources for `keys` (None where the base has no value).
pub fn base_sources(base: &EvalLookup, keys: &[Key]) -> Result<HashMap<Key, Option<u8>>> {
    let v = base.lookup(keys)?;
    Ok(keys.iter().copied().zip(v.into_iter().map(|e| e.map(|e| e.source))).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn val(cp: f64, nodes: i64, created: &str) -> Value {
        Value { cp, nodes, created: created.into() }
    }

    #[test]
    fn rule_by_base_source() {
        let r = Rule { min_nodes: 5_000_000, auxiliary_min_nodes: 20_000_000, cloud_factor: 1.0 };
        let k = |i: i64| Key { lo: i, hi: 0 };
        let mut values = HashMap::new();
        let mut base = HashMap::new();
        let mut kn = HashMap::new();
        // fishnet: 5M is enough, 1M is not
        values.insert(k(1), val(10., 5_000_000, "a"));
        base.insert(k(1), Some(FISHNET));
        values.insert(k(2), val(10., 1_000_000, "a"));
        base.insert(k(2), Some(FISHNET));
        // cloud at 10M nodes: 5M loses, 20M wins
        values.insert(k(3), val(10., 5_000_000, "a"));
        base.insert(k(3), Some(CLOUD));
        kn.insert(k(3), 10_000);
        values.insert(k(4), val(10., 20_000_000, "a"));
        base.insert(k(4), Some(CLOUD));
        kn.insert(k(4), 10_000);
        // terminal never; auxiliary from 20M; no base value from 5M
        values.insert(k(5), val(2000., 50_000_000, "a"));
        base.insert(k(5), Some(TERMINAL));
        values.insert(k(6), val(10., 5_000_000, "a"));
        base.insert(k(6), Some(4));
        values.insert(k(7), val(10., 20_000_000, "a"));
        base.insert(k(7), Some(5));
        values.insert(k(8), val(10., 5_000_000, "a"));
        base.insert(k(8), None);
        let (rows, st) = decide(&values, &base, &kn, r);
        let got: Vec<i64> = rows.iter().map(|x| x.0.lo).collect();
        assert_eq!(got, vec![1, 4, 7, 8]);
        assert_eq!((st.skipped_shallow, st.skipped_cloud_deeper, st.skipped_terminal, st.skipped_auxiliary), (1, 1, 1, 1));
    }

    #[test]
    fn deepest_search_wins_and_children_are_valued() {
        let start = Chess::default();
        let sk = key(&start);
        let epd = "rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq -".to_string();
        let s = |mv: Option<&str>, best: Option<&str>, cp: f64, nodes: i64, sha: &str| Search {
            key: sk, epd: epd.clone(), mv: mv.map(String::from), best: best.map(String::from), cp, nodes, depth: None,
            engine_sha256: sha.into(), tool: "t".into(), created: "2000-01-01".into(),
        };
        let searches = vec![
            s(None, Some("h2h3"), 30., 5_000_000, "A"),
            s(None, Some("a2a3"), 25., 20_000_000, "A"),
            s(Some("b2b3"), None, -80., 5_000_000, "A"),
            s(Some("h2h3"), None, 999., 50_000_000, "B"),
        ];
        let (v, st) = derive(&searches, "A").unwrap();
        assert_eq!(st.other_engine, 1);
        assert_eq!(v[&sk].cp, 25.);
        let child = |u: &str| key(&play(&start, uci_move(&start, u).unwrap()));
        assert_eq!(v[&child("a2a3")].cp, 25.);
        assert_eq!(v[&child("h2h3")].cp, 30.);
        assert_eq!(v[&child("b2b3")].cp, -80.);
    }

    #[test]
    fn written_overlay_reads_back_over_its_base() {
        let rows = vec![(Key { lo: 5, hi: 1 }, 12.5), (Key { lo: 5, hi: 2 }, -2000.)];
        let b = npy(&rows);
        assert_eq!(&b[..6], b"\x93NUMPY");
        let hlen = u16::from_le_bytes([b[8], b[9]]) as usize;
        assert_eq!((10 + hlen) % 64, 0);
        assert_eq!(b.len(), 10 + hlen + 2 * 25);
        let h = std::str::from_utf8(&b[10..10 + hlen]).unwrap();
        assert!(h.contains(&format!("'descr': {OVERLAY_DESCR}")) && h.contains("'shape': (2,)"));
    }

    /// A tiny base lookup (512 buckets), an overlay published on it, read back by `EvalLookup`:
    /// overlay values replace the base's, the base answers elsewhere.
    #[test]
    fn overlay_end_to_end() {
        let dir = std::env::temp_dir().join(format!("sf_overlay_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let base = dir.join("base");
        std::fs::create_dir_all(&base).unwrap();
        let ka = Key { lo: 512 * 3 + 7, hi: 11 };
        let kb = Key { lo: 512 * 3 + 7, hi: 12 };
        let mut buckets = serde_json::Map::new();
        for b in 0..BUCKETS as i64 {
            let rows: Vec<(Key, i16, u8)> = if b == 7 { vec![(ka, 100, FISHNET), (kb, -40, CLOUD)] } else { vec![] };
            let descr = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<i2'), ('source', '|u1')]";
            let mut h = format!("{{'descr': {descr}, 'fortran_order': False, 'shape': ({},), }}", rows.len());
            while (10 + h.len() + 1) % 64 != 0 {
                h.push(' ');
            }
            h.push('\n');
            let mut v = b"\x93NUMPY\x01\x00".to_vec();
            v.extend_from_slice(&(h.len() as u16).to_le_bytes());
            v.extend_from_slice(h.as_bytes());
            for (k, cp, s) in &rows {
                v.extend_from_slice(&k.lo.to_le_bytes());
                v.extend_from_slice(&k.hi.to_le_bytes());
                v.extend_from_slice(&cp.to_le_bytes());
                v.push(*s);
            }
            let name = format!("bkt{b:03}.npy");
            std::fs::write(base.join(&name), v).unwrap();
            buckets.insert(name, serde_json::json!({"rows": rows.len()}));
        }
        std::fs::write(base.join("lookup.json"), serde_json::to_vec(&serde_json::json!({"schema": "eval-lookup-128-v1", "buckets": buckets})).unwrap()).unwrap();
        let out = dir.join("overlay");
        write_overlay(&out, &base, &[(ka, -55.5)], serde_json::json!({"test": true})).unwrap();
        assert!(write_overlay(&out, &base, &[(ka, 1.)], serde_json::json!({})).is_err(), "never overwritten");
        let l = EvalLookup::open(&out).unwrap();
        let got = l.lookup(&[ka, kb, Key { lo: 1, hi: 1 }]).unwrap();
        assert_eq!(got[0].map(|e| (e.cp, e.source)), Some((-55.5, FRESH)));
        assert_eq!(got[1].map(|e| (e.cp, e.source)), Some((-40., CLOUD)));
        assert!(got[2].is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
