//! Reading the published Parquet pools, row by row in their stored order, for conversion.
//!
//! * Outcome pools (`partitioned-outcome-pool-128-v1`): `edges.json` and `aux.json`, one file per
//!   bucket. Edges: parent key, SAN, ply, white wins / draws / black wins (plus parent EPD and
//!   child key, read only to check them). Aux: the per-position sidecar.
//! * Count pools (`complete-policy-counts-v1`): `pool.json`, `parts` files per bucket covering
//!   consecutive `lo` ranges, so reading them in part order keeps the key order.
//!
//! Both are sorted by (lo, hi) within a bucket; the converter refuses any row out of order.

use crate::format::{Aux, AUX_COUNTS, AUX_COUNT_NAMES};
use anyhow::{bail, ensure, Context, Result};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Float64Type, Int16Type, Int32Type, Int64Type};
use chess_core::Key;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use std::collections::VecDeque;
use std::fs::File;
use std::path::{Path, PathBuf};

pub fn open_parquet(path: &Path, cols: &[&str], batch: usize) -> Result<ParquetRecordBatchReader> {
    let f = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let b = ParquetRecordBatchReaderBuilder::try_new(f)?;
    let schema = b.schema().clone();
    let mut idx = Vec::new();
    for c in cols {
        idx.push(schema.index_of(c).with_context(|| format!("{}: no column {c}", path.display()))?);
    }
    let mask = ProjectionMask::roots(b.parquet_schema(), idx);
    Ok(b.with_projection(mask).with_batch_size(batch).build()?)
}

pub fn keys(batch: &RecordBatch, col: &str) -> Result<Vec<Key>> {
    let s = batch.column_by_name(col).with_context(|| format!("no {col}"))?.as_struct();
    let lo = s.column_by_name("lo").context("no lo")?.as_primitive::<Int64Type>();
    let hi = s.column_by_name("hi").context("no hi")?.as_primitive::<Int64Type>();
    ensure!(s.null_count() == 0 && lo.null_count() == 0 && hi.null_count() == 0, "null key in {col}");
    Ok((0..s.len()).map(|i| Key { lo: lo.value(i), hi: hi.value(i) }).collect())
}

pub fn i64s(batch: &RecordBatch, col: &str) -> Result<Vec<i64>> {
    let a = batch.column_by_name(col).with_context(|| format!("no {col}"))?;
    ensure!(a.null_count() == 0, "null in {col}");
    Ok(match a.data_type() {
        DataType::Int64 => a.as_primitive::<Int64Type>().values().to_vec(),
        DataType::Int32 => a.as_primitive::<Int32Type>().values().iter().map(|&v| v as i64).collect(),
        DataType::Int16 => a.as_primitive::<Int16Type>().values().iter().map(|&v| v as i64).collect(),
        t => bail!("{col} has type {t}"),
    })
}

fn f64s(batch: &RecordBatch, col: &str) -> Result<Vec<f64>> {
    let a = batch.column_by_name(col).with_context(|| format!("no {col}"))?;
    let p = a.as_primitive::<Float64Type>();
    // a null float is stored as NaN (the pools write NaN, not null; this keeps either readable)
    Ok((0..p.len()).map(|i| if p.is_null(i) { f64::NAN } else { p.value(i) }).collect())
}

pub fn strings(batch: &RecordBatch, col: &str) -> Result<Vec<String>> {
    let a = batch.column_by_name(col).with_context(|| format!("no {col}"))?;
    ensure!(a.null_count() == 0, "null in {col}");
    Ok(match a.data_type() {
        DataType::Utf8 => a.as_string::<i32>().iter().map(|s| s.unwrap().to_owned()).collect(),
        DataType::LargeUtf8 => a.as_string::<i64>().iter().map(|s| s.unwrap().to_owned()).collect(),
        t => bail!("{col} has type {t}"),
    })
}

/// One move row of a pool.
#[derive(Clone, Debug)]
pub struct EdgeRow {
    pub key: Key,
    pub san: String,
    pub ply: i64,
    pub w: i64,
    pub d: i64,
    pub b: i64,
    /// Read only when checking against the stored data.
    pub epd: Option<String>,
    pub child: Option<Key>,
}

pub struct AuxRow {
    pub key: Key,
    pub aux: Aux,
}

/// Rows from a sequence of files, in order, with one row of look-ahead.
pub struct RowStream<T> {
    files: VecDeque<PathBuf>,
    cols: Vec<&'static str>,
    batch: usize,
    reader: Option<ParquetRecordBatchReader>,
    buf: VecDeque<T>,
    convert: fn(&RecordBatch) -> Result<Vec<T>>,
    last: Option<Key>,
    key_of: fn(&T) -> Key,
    pub rows: u64,
}

impl<T> RowStream<T> {
    pub fn new(
        files: Vec<PathBuf>,
        cols: Vec<&'static str>,
        batch: usize,
        convert: fn(&RecordBatch) -> Result<Vec<T>>,
        key_of: fn(&T) -> Key,
    ) -> Self {
        RowStream { files: files.into(), cols, batch, reader: None, buf: VecDeque::new(), convert, last: None, key_of, rows: 0 }
    }

    fn fill(&mut self) -> Result<()> {
        while self.buf.is_empty() {
            if self.reader.is_none() {
                let Some(f) = self.files.pop_front() else { return Ok(()) };
                self.reader = Some(open_parquet(&f, &self.cols, self.batch)?);
            }
            match self.reader.as_mut().unwrap().next() {
                Some(b) => {
                    let rows = (self.convert)(&b?)?;
                    self.buf.extend(rows);
                }
                None => self.reader = None,
            }
        }
        Ok(())
    }

    pub fn peek_key(&mut self) -> Result<Option<Key>> {
        self.fill()?;
        Ok(self.buf.front().map(self.key_of))
    }

    pub fn next(&mut self) -> Result<Option<T>> {
        self.fill()?;
        let r = self.buf.pop_front();
        if let Some(x) = &r {
            let k = (self.key_of)(x);
            if let Some(l) = self.last {
                ensure!(k >= l, "source rows out of key order: {k:?} after {l:?}");
            }
            self.last = Some(k);
            self.rows += 1;
        }
        Ok(r)
    }
}

pub const OUTCOME_EDGE_COLS: [&str; 7] = ["parent_hash", "move_san", "ply", "white_wins", "draws", "black_wins", "total"];
pub const OUTCOME_CHECK_COLS: [&str; 2] = ["parent_epd", "child_hash"];

fn edge_rows(b: &RecordBatch, check: bool) -> Result<Vec<EdgeRow>> {
    let k = keys(b, "parent_hash")?;
    let san = strings(b, "move_san")?;
    let ply = i64s(b, "ply")?;
    let (w, d, bl) = (i64s(b, "white_wins")?, i64s(b, "draws")?, i64s(b, "black_wins")?);
    let total = if b.column_by_name("total").is_some() { Some(i64s(b, "total")?) } else { None };
    let (epd, child) = if check {
        (Some(strings(b, "parent_epd")?), Some(keys(b, "child_hash")?))
    } else {
        (None, None)
    };
    let mut out = Vec::with_capacity(k.len());
    for (i, (key, san)) in k.into_iter().zip(san).enumerate() {
        ensure!(w[i] >= 0 && d[i] >= 0 && bl[i] >= 0, "negative count at {key:?}");
        if let Some(t) = &total {
            ensure!(t[i] == w[i] + d[i] + bl[i], "total != w + d + b at {key:?} {san}");
        }
        out.push(EdgeRow {
            key,
            san,
            ply: ply[i],
            w: w[i],
            d: d[i],
            b: bl[i],
            epd: epd.as_ref().map(|e| e[i].clone()),
            child: child.as_ref().map(|c| c[i]),
        });
    }
    Ok(out)
}

pub fn outcome_edge_rows(b: &RecordBatch) -> Result<Vec<EdgeRow>> {
    edge_rows(b, false)
}

pub fn outcome_edge_rows_checked(b: &RecordBatch) -> Result<Vec<EdgeRow>> {
    edge_rows(b, true)
}

pub const COUNT_COLS: [&str; 6] = ["parent_hash", "move_san", "ply", "white_wins", "draws", "black_wins"];

pub fn count_rows(b: &RecordBatch) -> Result<Vec<EdgeRow>> {
    edge_rows(b, false)
}

pub fn aux_cols() -> Vec<&'static str> {
    let mut c = vec!["position_hash"];
    c.extend(AUX_COUNT_NAMES);
    c.extend(["other_edges", "other_eval_mean", "other_eval_min", "other_eval_max", "other_eval_cov"]);
    c
}

pub fn aux_rows(b: &RecordBatch) -> Result<Vec<AuxRow>> {
    let k = keys(b, "position_hash")?;
    let counts: Vec<Vec<i64>> = AUX_COUNT_NAMES.iter().map(|c| i64s(b, c)).collect::<Result<_>>()?;
    let edges = i64s(b, "other_edges")?;
    let ev: Vec<Vec<f64>> = ["other_eval_mean", "other_eval_min", "other_eval_max", "other_eval_cov"]
        .iter()
        .map(|c| f64s(b, c))
        .collect::<Result<_>>()?;
    let mut out = Vec::with_capacity(k.len());
    for (i, key) in k.into_iter().enumerate() {
        let mut c = [0u64; AUX_COUNTS];
        for (j, col) in counts.iter().enumerate() {
            ensure!(col[i] >= 0, "negative sidecar count at {key:?}");
            c[j] = col[i] as u64;
        }
        ensure!(edges[i] >= 0 && edges[i] <= u32::MAX as i64, "other_edges out of range");
        out.push(AuxRow {
            key,
            aux: Aux { counts: c, other_edges: edges[i] as u32, other_eval: [ev[0][i], ev[1][i], ev[2][i], ev[3][i]] },
        });
    }
    Ok(out)
}

/// The per-bucket files a pool manifest lists.
pub fn manifest_files(manifest: &Path) -> Result<(String, Vec<(u32, u32, PathBuf)>)> {
    let m: serde_json::Value = serde_json::from_slice(&std::fs::read(manifest)?)?;
    let schema = m["schema"].as_str().unwrap_or_default().to_owned();
    ensure!(m["complete"] == true, "{} is not a complete publication", manifest.display());
    let root = manifest.parent().unwrap();
    let mut out = Vec::new();
    for f in m["files"].as_array().context("no files")? {
        let b = f["bucket"].as_u64().context("bucket")? as u32;
        let part = f["part"].as_u64().unwrap_or(0) as u32;
        let p = root.join(f["file"].as_str().context("file")?);
        if let Some(bytes) = f["bytes"].as_u64() {
            let len = std::fs::metadata(&p).with_context(|| format!("{}", p.display()))?.len();
            // a relayout copy rewrote the files with smaller row groups; its receipt binds them,
            // so only the original publication's byte counts are checked here
            if m.get("relayout").is_none() {
                ensure!(len == bytes, "{} is {len} bytes, manifest says {bytes}", p.display());
            }
        }
        out.push((b, part, p));
    }
    out.sort();
    Ok((schema, out))
}
