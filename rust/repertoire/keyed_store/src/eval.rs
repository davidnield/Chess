//! The published eval lookups, memory-mapped as they are.
//!
//! * `eval-lookup-128-v1` (`lookup.json` + `bkt000.npy` .. `bkt511.npy`): per bucket, one packed
//!   numpy array of (lo i64, hi i64, cp i16, source u8) rows, 19 bytes each, sorted by (lo, hi).
//!   `cp` is White's point of view; checkmates are +-2000; -32768 means no value.
//! * `eval-lookup-128-score-overlay-v1`: the same keys with an f64 `cp` (25-byte rows) that
//!   replaces the bound base lookup's value where present. Its values must be finite, within
//!   +-2000, of source 6 or 7, and may not override a terminal (source 3) value. Two policies:
//!   `cloud-nnue-auxiliary-score-334-v1` (sources 6, 7) and `fresh-stockfish-v1` (source 8: fresh
//!   searches from the shared store, published by `sf-overlay`; see `fresh`).
//!
//! A lookup sorts its keys by bucket and searches each bucket in parallel: the bucket's fence index
//! (in memory) names the one segment of rows a key can be in, read with one positional read (`Arr`).

use anyhow::{bail, ensure, Context, Result};
use chess_core::{Key, BUCKETS};
use std::io::{Read, Seek};
use rayon::prelude::*;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

pub const MISSING: i16 = -32768;
pub const TERMINAL: u8 = 3;
const BASE_SCHEMA: &str = "eval-lookup-128-v1";
const OVERLAY_SCHEMA: &str = "eval-lookup-128-score-overlay-v1";
const OVERLAY_POLICY: &str = "cloud-nnue-auxiliary-score-334-v1";
pub const FRESH_POLICY: &str = "fresh-stockfish-v1";
/// the source code of a fresh-search overlay value
pub const FRESH: u8 = 8;
const BASE_DESCR: &str = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<i2'), ('source', '|u1')]";
const OVERLAY_DESCR: &str = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<f8'), ('source', '|u1')]";

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Eval {
    /// White's point of view, centipawns; checkmates +-2000.
    pub cp: f64,
    pub source: u8,
}

/// Rows between two fences: a lookup reads one segment of this many rows (9.7 KB of a base
/// lookup) with one positional read.
const FENCE_STEP: usize = 512;
const FENCE_MAGIC: &[u8; 8] = b"EVFENCE1";

/// One bucket's rows, read with positional reads through a fence index.
///
/// The lookups used to binary-search the memory-mapped rows. A full lookup (242 GB) does not fit
/// in RAM, so most searches faulted in several pages, each fault reading ~64 KB ahead: the builder's
/// expander spent nearly all its time waiting on D: (3.5 GB/s, queue full) for a few bytes per
/// key. Now the key of every `FENCE_STEP`-th row is held in memory (16 bytes per 512 rows, ~400 MB
/// for a full lookup), so a key's segment is found in memory and read with one positional read.
/// The fences are saved beside the lookup (`<root>.fences/`, or under `EVAL_FENCE_DIR`), keyed by
/// each file's length and modification time, and built from one sequential read of a bucket the
/// first time it is used.
struct Arr {
    file: File,
    /// offset of the first row
    data: u64,
    rows: usize,
    stride: usize,
    overlay: bool,
    /// the keys of rows 0, FENCE_STEP, 2 FENCE_STEP, ...
    fences: Vec<Key>,
}

#[cfg(windows)]
fn read_at(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    let mut done = 0;
    while done < buf.len() {
        let k = f.seek_read(&mut buf[done..], off + done as u64)?;
        if k == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "short read"));
        }
        done += k;
    }
    Ok(())
}

#[cfg(not(windows))]
fn read_at(f: &File, buf: &mut [u8], off: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    f.read_exact_at(buf, off)
}

#[inline]
fn key_in(buf: &[u8], i: usize, stride: usize) -> Key {
    let o = i * stride;
    let r = |p: usize| i64::from_le_bytes(buf[p..p + 8].try_into().unwrap());
    Key { lo: r(o), hi: r(o + 8) }
}

fn mtime_nanos(f: &File) -> u128 {
    f.metadata()
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos())
}

impl Arr {
    fn open(path: &Path, overlay: bool, rows: u64, fence_dir: &Path) -> Result<Arr> {
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        let len = file.metadata()?.len();
        ensure!(len >= 12, "{} is not a .npy file", path.display());
        let mut pre = [0u8; 12];
        read_at(&file, &mut pre, 0)?;
        ensure!(&pre[..6] == b"\x93NUMPY", "{} is not a .npy file", path.display());
        let (hlen, start) = match pre[6] {
            1 => (u16::from_le_bytes([pre[8], pre[9]]) as usize, 10),
            2 | 3 => (u32::from_le_bytes(pre[8..12].try_into().unwrap()) as usize, 12),
            v => bail!("{}: npy version {v}", path.display()),
        };
        ensure!((start + hlen) as u64 <= len, "{}: truncated header", path.display());
        let mut hb = vec![0u8; hlen];
        read_at(&file, &mut hb, start as u64)?;
        let header = std::str::from_utf8(&hb)?;
        let descr = if overlay { OVERLAY_DESCR } else { BASE_DESCR };
        ensure!(header.contains(&format!("'descr': {descr}")), "{}: unexpected dtype in {header}", path.display());
        ensure!(header.contains("'fortran_order': False"), "{}: fortran order", path.display());
        let shape = header.split("'shape': (").nth(1).and_then(|s| s.split(',').next()).context("no shape")?;
        let n: usize = shape.trim().parse()?;
        ensure!(n as u64 == rows, "{}: {n} rows, manifest says {rows}", path.display());
        let stride = if overlay { 25 } else { 19 };
        let data = (start + hlen) as u64;
        ensure!(len == data + (n * stride) as u64, "{}: size does not match its rows", path.display());
        let mut a = Arr { file, data, rows: n, stride, overlay, fences: Vec::new() };
        a.fences = a.load_or_build_fences(path, fence_dir, len)?;
        Ok(a)
    }

    /// The fence keys: from the saved index if it matches this file, else built and saved.
    fn load_or_build_fences(&self, path: &Path, dir: &Path, len: u64) -> Result<Vec<Key>> {
        let nf = self.rows.div_ceil(FENCE_STEP);
        let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let ipath = dir.join(format!("{name}.fences"));
        let mut head = Vec::with_capacity(48);
        head.extend_from_slice(FENCE_MAGIC);
        head.extend_from_slice(&(FENCE_STEP as u64).to_le_bytes());
        head.extend_from_slice(&(self.rows as u64).to_le_bytes());
        head.extend_from_slice(&len.to_le_bytes());
        head.extend_from_slice(&mtime_nanos(&self.file).to_le_bytes());
        if let Ok(b) = std::fs::read(&ipath) {
            if b.len() == head.len() + nf * 16 && b[..head.len()] == head[..] {
                let f: Vec<Key> = (0..nf).map(|i| key_in(&b[head.len()..], i, 16)).collect();
                if nf == 0 || f[0] == self.key_at(0)? {
                    return Ok(f);
                }
            }
        }
        // one sequential pass, a segment at a time
        let mut f = Vec::with_capacity(nf);
        let seg = FENCE_STEP * self.stride;
        let mut buf = vec![0u8; seg];
        let mut rd = std::io::BufReader::with_capacity(8 << 20, &self.file);
        rd.seek(std::io::SeekFrom::Start(self.data))?;
        for i in 0..nf {
            let rows = FENCE_STEP.min(self.rows - i * FENCE_STEP);
            rd.read_exact(&mut buf[..rows * self.stride])?;
            f.push(key_in(&buf, 0, self.stride));
        }
        let mut out = head;
        for k in &f {
            out.extend_from_slice(&k.lo.to_le_bytes());
            out.extend_from_slice(&k.hi.to_le_bytes());
        }
        let tmp = dir.join(format!("{name}.fences.{}.tmp", std::process::id()));
        let saved = std::fs::create_dir_all(dir).and_then(|_| std::fs::write(&tmp, &out)).and_then(|_| std::fs::rename(&tmp, &ipath));
        if let Err(e) = saved {
            let _ = std::fs::remove_file(&tmp);
            eprintln!("eval lookup: could not save the fence index {} ({e}); kept in memory", ipath.display());
        }
        Ok(f)
    }

    fn key_at(&self, i: usize) -> Result<Key> {
        let mut b = [0u8; 16];
        read_at(&self.file, &mut b, self.data + (i * self.stride) as u64)?;
        Ok(key_in(&b, 0, 16))
    }

    #[inline]
    fn value_in(&self, buf: &[u8], i: usize) -> (f64, u8) {
        let o = i * self.stride + 16;
        if self.overlay {
            (f64::from_le_bytes(buf[o..o + 8].try_into().unwrap()), buf[o + 8])
        } else {
            (i16::from_le_bytes([buf[o], buf[o + 1]]) as f64, buf[o + 2])
        }
    }

    /// The rows of `keys` (ascending), as (index into `keys`, value, source).
    fn find_sorted(&self, keys: &[Key]) -> Result<Vec<(usize, f64, u8)>> {
        let mut out = Vec::new();
        let mut buf = vec![0u8; FENCE_STEP * self.stride];
        let mut cur: Option<(usize, usize)> = None; // segment, rows in it
        for (j, &k) in keys.iter().enumerate() {
            let s = self.fences.partition_point(|f| *f <= k);
            if s == 0 {
                continue; // below the first key
            }
            let seg = s - 1;
            let n = match cur {
                Some((c, n)) if c == seg => n,
                _ => {
                    let n = FENCE_STEP.min(self.rows - seg * FENCE_STEP);
                    read_at(&self.file, &mut buf[..n * self.stride], self.data + (seg * FENCE_STEP * self.stride) as u64)?;
                    cur = Some((seg, n));
                    n
                }
            };
            let (mut lo, mut hi) = (0usize, n);
            while lo < hi {
                let mid = (lo + hi) / 2;
                if key_in(&buf, mid, self.stride) < k {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            if lo < n && key_in(&buf, lo, self.stride) == k {
                let (cp, src) = self.value_in(&buf, lo);
                out.push((j, cp, src));
            }
        }
        Ok(out)
    }
}

pub struct EvalLookup {
    pub root: PathBuf,
    pub schema: String,
    fence_dir: PathBuf,
    overlay: bool,
    /// the sources an overlay's rows may carry
    overlay_sources: &'static [u8],
    files: Vec<Option<(PathBuf, u64)>>,
    mapped: Vec<OnceLock<Arr>>,
    base: Option<Box<EvalLookup>>,
}

impl EvalLookup {
    pub fn open(root: &Path) -> Result<EvalLookup> {
        let m: serde_json::Value = serde_json::from_slice(&std::fs::read(root.join("lookup.json"))?)?;
        let schema = m["schema"].as_str().unwrap_or_default().to_owned();
        let (overlay, overlay_sources): (bool, &'static [u8]) = match schema.as_str() {
            BASE_SCHEMA => (false, &[]),
            OVERLAY_SCHEMA => {
                ensure!(m["complete"] == true, "unpublished overlay");
                if m["policy"] == OVERLAY_POLICY {
                    (true, &[6, 7])
                } else if m["policy"] == FRESH_POLICY {
                    (true, &[FRESH])
                } else {
                    bail!("{}: unknown overlay policy {}", root.display(), m["policy"]);
                }
            }
            s => bail!("{}: unknown lookup schema {s}", root.display()),
        };
        let mut files = vec![None; BUCKETS as usize];
        for (name, info) in m["buckets"].as_object().context("no buckets")? {
            let b: usize = name.strip_prefix("bkt").and_then(|s| s.strip_suffix(".npy")).context("bucket name")?.parse()?;
            ensure!(b < BUCKETS as usize, "bucket {b}");
            files[b] = Some((root.join(name), info["rows"].as_u64().context("rows")?));
        }
        let base = if overlay {
            let broot = PathBuf::from(m["base"]["root"].as_str().context("overlay has no base")?);
            ensure!(broot.canonicalize()? != root.canonicalize()?, "self-referential overlay");
            let b = EvalLookup::open(&broot)?;
            ensure!(!b.overlay, "an overlay must bind a base lookup, not another overlay");
            Some(Box::new(b))
        } else {
            ensure!(files.iter().all(|f| f.is_some()), "base lookup lacks buckets");
            None
        };
        let mapped = (0..BUCKETS).map(|_| OnceLock::new()).collect();
        let rname = root.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| "lookup".into());
        let fence_dir = match std::env::var_os("EVAL_FENCE_DIR") {
            Some(d) => PathBuf::from(d).join(format!("{rname}.fences")),
            None => root.with_file_name(format!("{rname}.fences")),
        };
        Ok(EvalLookup { root: root.to_path_buf(), schema, fence_dir, overlay, overlay_sources, files, mapped, base })
    }

    fn arr(&self, b: u32) -> Result<Option<&Arr>> {
        if let Some(a) = self.mapped[b as usize].get() {
            return Ok(Some(a));
        }
        let Some((p, rows)) = &self.files[b as usize] else { return Ok(None) };
        let a = Arr::open(p, self.overlay, *rows, &self.fence_dir)?;
        Ok(Some(self.mapped[b as usize].get_or_init(|| a)))
    }

    /// Evals for `keys` in the caller's order (`None` where neither layer has a value).
    pub fn lookup(&self, keys: &[Key]) -> Result<Vec<Option<Eval>>> {
        let mut out: Vec<Option<Eval>> = match &self.base {
            Some(b) => b.lookup(keys)?,
            None => vec![None; keys.len()],
        };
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
        let found: Vec<Result<Vec<(u32, Eval)>>> = groups
            .par_iter()
            .map(|idx| {
                let b = keys[idx[0] as usize].bucket();
                let Some(arr) = self.arr(b)? else { return Ok(Vec::new()) };
                let ks: Vec<Key> = idx.iter().map(|&i| keys[i as usize]).collect();
                Ok(arr.find_sorted(&ks)?.into_iter().map(|(j, cp, source)| (idx[j], Eval { cp, source })).collect())
            })
            .collect();
        for part in found {
            for (i, e) in part? {
                let slot = &mut out[i as usize];
                if self.overlay {
                    ensure!(e.cp.is_finite() && e.cp.abs() <= 2000.0, "overlay value {} out of range", e.cp);
                    ensure!(self.overlay_sources.contains(&e.source), "overlay source {}", e.source);
                    ensure!(slot.map(|s| s.source) != Some(TERMINAL), "overlay overrides a terminal value");
                    *slot = Some(e);
                } else if e.cp as i16 != MISSING {
                    *slot = Some(e);
                }
            }
        }
        Ok(out)
    }
}
