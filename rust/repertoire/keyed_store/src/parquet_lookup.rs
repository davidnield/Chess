//! Keyed lookup straight from the published Parquet pools, without conversion.
//!
//! The comparison arm for the keyed store: per bucket file, the footer's row-group statistics on
//! the key's `lo` half select the row groups that can hold the requested keys (the files are sorted
//! by (lo, hi)); only those groups are read, only the needed columns, and rows are kept when their
//! full key was asked for. Moves come back with their SAN text (`PqRec`).

use crate::format::Aux;
use crate::source::{aux_cols, aux_rows, count_rows, manifest_files, outcome_edge_rows, EdgeRow, COUNT_COLS, OUTCOME_EDGE_COLS};
use anyhow::{ensure, Context, Result};
use arrow::array::RecordBatch;
use chess_core::{Key, BUCKETS};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;
use parquet::file::statistics::Statistics;
use rayon::prelude::*;
use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

struct PqFile {
    path: PathBuf,
    meta: ArrowReaderMetadata,
    /// per row group: (min lo, max lo)
    ranges: Vec<(i64, i64)>,
}

impl PqFile {
    fn open(path: &Path, key_col: &str) -> Result<PqFile> {
        let f = File::open(path).with_context(|| format!("open {}", path.display()))?;
        let meta = ArrowReaderMetadata::load(&f, ArrowReaderOptions::new())?;
        let md = meta.metadata();
        let want = format!("{key_col}.lo");
        let col = md
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .position(|c| c.path().string() == want)
            .with_context(|| format!("{}: no {want}", path.display()))?;
        let mut ranges = Vec::with_capacity(md.num_row_groups());
        for rg in md.row_groups() {
            match rg.column(col).statistics() {
                Some(Statistics::Int64(s)) => {
                    let (lo, hi) = (s.min_opt().context("no min")?, s.max_opt().context("no max")?);
                    ranges.push((*lo, *hi));
                }
                _ => anyhow::bail!("{}: row group without {want} statistics", path.display()),
            }
        }
        for w in ranges.windows(2) {
            ensure!(w[0].1 <= w[1].0, "{}: row groups not in key order", path.display());
        }
        Ok(PqFile { path: path.to_path_buf(), meta, ranges })
    }

    /// Row groups that may hold any of `keys` (sorted).
    fn groups_for(&self, keys: &[Key]) -> Vec<usize> {
        let mut out: Vec<usize> = Vec::new();
        for k in keys {
            // first group whose max >= k.lo, then every group whose min <= k.lo
            let mut g = self.ranges.partition_point(|r| r.1 < k.lo);
            while g < self.ranges.len() && self.ranges[g].0 <= k.lo {
                if out.last() != Some(&g) {
                    out.push(g);
                }
                g += 1;
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Reads the groups batch by batch, handing every row to `sink` (memory stays at one batch);
    /// returns the number of rows read.
    fn read<T>(&self, groups: Vec<usize>, cols: &[&str], conv: fn(&RecordBatch) -> Result<Vec<T>>, mut sink: impl FnMut(T)) -> Result<u64> {
        if groups.is_empty() {
            return Ok(0);
        }
        let f = File::open(&self.path)?;
        let b = ParquetRecordBatchReaderBuilder::new_with_metadata(f, self.meta.clone());
        let schema = b.schema().clone();
        let idx: Vec<usize> = cols.iter().map(|c| schema.index_of(c)).collect::<std::result::Result<_, _>>()?;
        let mask = ProjectionMask::roots(b.parquet_schema(), idx);
        let r = b.with_projection(mask).with_row_groups(groups).with_batch_size(8192).build()?;
        let mut n = 0u64;
        for batch in r {
            for row in conv(&batch?)? {
                n += 1;
                sink(row);
            }
        }
        Ok(n)
    }
}

/// One position as the Parquet pool holds it: sidecar, and moves as (SAN, ply, w, d, b).
#[derive(Clone, Debug, PartialEq)]
pub struct PqRec {
    pub aux: Option<Aux>,
    pub moves: Vec<(String, u8, u64, u64, u64)>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PqStats {
    pub row_groups: u64,
    pub rows_read: u64,
}

pub struct ParquetPool {
    outcome: bool,
    edges: Vec<Vec<PathBuf>>,
    aux: Vec<Option<PathBuf>>,
    opened_edges: Vec<OnceLock<Arc<Vec<PqFile>>>>,
    opened_aux: Vec<OnceLock<Arc<Option<PqFile>>>>,
    /// Keep each file's parsed footer after first use. A footer of a 2,048-row-group file holds
    /// thousands of groups' statistics, so caching every bucket of a pool costs tens of GB:
    /// `open_uncached` re-reads footers per lookup instead.
    cache_footers: bool,
}

impl ParquetPool {
    /// `manifest`: an outcome pool's edges.json (its aux.json beside it) or a count pool's pool.json.
    pub fn open(manifest: &Path) -> Result<ParquetPool> {
        let (schema, files) = manifest_files(manifest)?;
        let outcome = schema == "partitioned-outcome-pool-128-v1";
        let mut edges = vec![Vec::new(); BUCKETS as usize];
        for (b, _, p) in files {
            edges[b as usize].push(p);
        }
        let mut aux = vec![None; BUCKETS as usize];
        if outcome {
            for (b, _, p) in manifest_files(&manifest.parent().unwrap().join("aux.json"))?.1 {
                aux[b as usize] = Some(p);
            }
        }
        Ok(ParquetPool {
            outcome,
            edges,
            aux,
            opened_edges: (0..BUCKETS).map(|_| OnceLock::new()).collect(),
            opened_aux: (0..BUCKETS).map(|_| OnceLock::new()).collect(),
            cache_footers: true,
        })
    }

    /// An outcome pool (results and sidecar), as opposed to a count pool.
    pub fn is_outcome(&self) -> bool {
        self.outcome
    }

    /// As `open`, but footers are read per lookup and not kept (bounded memory over all buckets).
    pub fn open_uncached(manifest: &Path) -> Result<ParquetPool> {
        let mut p = ParquetPool::open(manifest)?;
        p.cache_footers = false;
        Ok(p)
    }

    fn open_files(&self, b: u32) -> Result<(Vec<PqFile>, Option<PqFile>)> {
        let e = self.edges[b as usize].iter().map(|p| PqFile::open(p, "parent_hash")).collect::<Result<Vec<_>>>()?;
        let a = match &self.aux[b as usize] {
            Some(p) => Some(PqFile::open(p, "position_hash")?),
            None => None,
        };
        Ok((e, a))
    }

    fn files(&self, b: u32) -> Result<(Arc<Vec<PqFile>>, Arc<Option<PqFile>>)> {
        if !self.cache_footers {
            let (e, a) = self.open_files(b)?;
            return Ok((Arc::new(e), Arc::new(a)));
        }
        if self.opened_edges[b as usize].get().is_none() {
            let v = self.edges[b as usize].iter().map(|p| PqFile::open(p, "parent_hash")).collect::<Result<Vec<_>>>()?;
            let _ = self.opened_edges[b as usize].set(Arc::new(v));
        }
        if self.opened_aux[b as usize].get().is_none() {
            let a = match &self.aux[b as usize] {
                Some(p) => Some(PqFile::open(p, "position_hash")?),
                None => None,
            };
            let _ = self.opened_aux[b as usize].set(Arc::new(a));
        }
        Ok((self.opened_edges[b as usize].get().unwrap().clone(), self.opened_aux[b as usize].get().unwrap().clone()))
    }

    /// Open every bucket's footer now (so timing a lookup excludes it), returning the seconds.
    pub fn warm_footers(&self, buckets: &[u32]) -> Result<()> {
        buckets.par_iter().try_for_each(|&b| self.files(b).map(|_| ()))
    }

    pub fn lookup(&self, keys: &[Key]) -> Result<(Vec<Option<PqRec>>, PqStats)> {
        let mut order: Vec<u32> = (0..keys.len() as u32).collect();
        order.sort_unstable_by_key(|&i| (keys[i as usize].bucket(), keys[i as usize]));
        let mut groups: Vec<&[u32]> = Vec::new();
        let mut s = 0;
        while s < order.len() {
            let b = keys[order[s] as usize].bucket();
            let mut e = s + 1;
            while e < order.len() && keys[order[e] as usize].bucket() == b {
                e += 1;
            }
            groups.push(&order[s..e]);
            s = e;
        }
        let parts: Vec<Result<(Vec<(u32, PqRec)>, PqStats)>> = groups
            .par_iter()
            .map(|idx| {
                let b = keys[idx[0] as usize].bucket();
                let (efiles, afile) = self.files(b)?;
                let ks: Vec<Key> = idx.iter().map(|&i| keys[i as usize]).collect();
                let want: HashMap<Key, u32> = idx.iter().map(|&i| (keys[i as usize], i)).collect();
                let mut st = PqStats::default();
                let mut recs: HashMap<Key, PqRec> = HashMap::new();
                for f in efiles.iter() {
                    let g = f.groups_for(&ks);
                    st.row_groups += g.len() as u64;
                    let sink = |r: EdgeRow| {
                        if want.contains_key(&r.key) {
                            recs.entry(r.key)
                                .or_insert_with(|| PqRec { aux: None, moves: vec![] })
                                .moves
                                .push((r.san, r.ply as u8, r.w as u64, r.d as u64, r.b as u64));
                        }
                    };
                    st.rows_read += if self.outcome {
                        f.read(g, &OUTCOME_EDGE_COLS, outcome_edge_rows, sink)?
                    } else {
                        f.read(g, &COUNT_COLS, count_rows, sink)?
                    };
                }
                if let Some(f) = afile.as_ref() {
                    let g = f.groups_for(&ks);
                    st.row_groups += g.len() as u64;
                    st.rows_read += f.read(g, &aux_cols(), aux_rows, |r| {
                        if want.contains_key(&r.key) {
                            let a: Aux = r.aux;
                            recs.entry(r.key).or_insert_with(|| PqRec { aux: None, moves: vec![] }).aux = Some(a);
                        }
                    })?;
                }
                let mut out = Vec::new();
                for &i in idx.iter() {
                    if let Some(r) = recs.get(&keys[i as usize]) {
                        out.push((i, r.clone()));
                    }
                }
                Ok((out, st))
            })
            .collect();
        let mut out = vec![None; keys.len()];
        let mut st = PqStats::default();
        for p in parts {
            let (v, s) = p?;
            st.row_groups += s.row_groups;
            st.rows_read += s.rows_read;
            for (i, r) in v {
                out[i as usize] = Some(r);
            }
        }
        Ok((out, st))
    }
}
