//! Reading a store: bucket files (header, dictionary and block index memory-mapped; blocks read with
//! positioned reads), block index search, batched lookups.
//!
//! Blocks are not read through the map: every first touch of a mapped page is a page
//! fault, and a Windows process's faults queue on one working-set lock. A sizing walk with 96
//! lookup threads kept 1.5 cores busy at ~280k soft faults/s and no disk reads; a positioned read
//! into a buffer takes no fault.

use crate::format::*;
use crate::writer::BucketSummary;
use anyhow::{bail, ensure, Context, Result};
use chess_core::{Key, BUCKETS};
use memmap2::Mmap;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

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

thread_local! {
    static DCTX: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { std::cell::RefCell::new(None) };
}

pub const STORE_SCHEMA: &str = "keyed-store-v1";

/// `store.json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoreManifest {
    pub schema: String,
    /// "outcome" (moves with results, plus the sidecar) or "counts" (moves only).
    pub kind: String,
    /// True only when all 512 buckets are present.
    pub complete: bool,
    pub source: serde_json::Value,
    pub buckets: Vec<BucketSummary>,
}

pub struct Bucket {
    pub id: u32,
    mmap: Mmap,
    file: File,
    pub header: Header,
    dict: Vec<Box<[u8]>>,
    /// The block index stays in the map: at 4 KB blocks it is ~4-12 MB per bucket.
    index_at: usize,
    nblocks: usize,
}

impl Bucket {
    pub fn open(path: &Path) -> Result<Bucket> {
        let f = File::open(path).with_context(|| format!("open {}", path.display()))?;
        // SAFETY: bucket files are written once (tmp + rename) and never modified in place.
        let mmap = unsafe { Mmap::map(&f)? };
        let header = Header::read(&mmap)?;
        let len = mmap.len() as u64;
        ensure!(header.dict_offset + header.dict_len <= len, "dictionary past end of file");
        ensure!(
            header.index_offset + header.blocks * INDEX_ENTRY_BYTES as u64 == len,
            "index does not end the file"
        );
        let d = &mmap[header.dict_offset as usize..(header.dict_offset + header.dict_len) as usize];
        ensure!(d.len() >= 4, "short dictionary");
        let n = u32::from_le_bytes(d[..4].try_into().unwrap()) as usize;
        let mut dict = Vec::with_capacity(n);
        let mut p = 4;
        for _ in 0..n {
            ensure!(p < d.len(), "truncated dictionary");
            let l = d[p] as usize;
            ensure!(p + 1 + l <= d.len(), "truncated dictionary");
            dict.push(d[p + 1..p + 1 + l].into());
            p += 1 + l;
        }
        let index_at = header.index_offset as usize;
        let nblocks = header.blocks as usize;
        Ok(Bucket { id: header.bucket, mmap, file: f, header, dict, index_at, nblocks })
    }

    pub fn san(&self, id: u16) -> &[u8] {
        &self.dict[id as usize]
    }

    pub fn blocks(&self) -> usize {
        self.nblocks
    }

    #[inline]
    fn entry(&self, b: usize) -> IndexEntry {
        let o = self.index_at + b * INDEX_ENTRY_BYTES;
        IndexEntry::read(&self.mmap[o..o + INDEX_ENTRY_BYTES])
    }

    #[inline]
    fn first_key(&self, b: usize) -> Key {
        let o = self.index_at + b * INDEX_ENTRY_BYTES;
        let i = |p: usize| i64::from_le_bytes(self.mmap[p..p + 8].try_into().unwrap());
        Key { lo: i(o), hi: i(o + 8) }
    }

    /// Check the block index is in key order and its blocks tile the data region.
    pub fn check_index(&self) -> Result<()> {
        let mut at = HEADER_BYTES as u64;
        for b in 0..self.nblocks {
            let e = self.entry(b);
            ensure!(e.offset == at, "block {b} does not follow its predecessor");
            at += e.clen as u64;
            if b > 0 {
                ensure!(self.first_key(b - 1) < e.first, "block index out of order at {b}");
            }
        }
        ensure!(at == self.header.dict_offset, "blocks do not end at the dictionary");
        Ok(())
    }

    fn block(&self, b: usize) -> Result<Vec<u8>> {
        let e = self.entry(b);
        let mut buf = vec![0u8; e.clen as usize];
        read_at(&self.file, &mut buf, e.offset).with_context(|| format!("bucket {} block {b}", self.id))?;
        ensure!(buf.len() >= 4, "block {b} shorter than its length prefix");
        let s = &buf[..];
        let raw = u32::from_le_bytes(s[..4].try_into().unwrap()) as usize;
        // one decompression context per thread: `zstd::bulk::decompress` builds and frees a ~100 KB
        // context per call, and those allocations queue on the Windows process heap's lock
        let out = DCTX.with(|d| -> std::io::Result<Vec<u8>> {
            let mut d = d.borrow_mut();
            if d.is_none() {
                *d = Some(zstd::bulk::Decompressor::new()?);
            }
            d.as_mut().unwrap().decompress(&s[4..], raw)
        })?;
        ensure!(out.len() == raw, "block {b} decompressed to {} bytes, expected {raw}", out.len());
        Ok(out)
    }

    /// The block that would hold `key`, if any.
    #[inline]
    fn block_of(&self, key: Key) -> Option<usize> {
        // first block whose first key is > key, minus one
        let (mut lo, mut hi) = (0usize, self.nblocks);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.first_key(mid) <= key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.checked_sub(1)
    }

    /// Records for `keys`, which must be sorted ascending (duplicates allowed). `stats` counts the
    /// blocks decompressed.
    pub fn lookup_sorted(&self, keys: &[Key], stats: &mut LookupStats) -> Result<Vec<Option<PosRec>>> {
        let mut out = Vec::with_capacity(keys.len());
        let mut i = 0;
        while i < keys.len() {
            let Some(b) = self.block_of(keys[i]) else {
                out.push(None);
                i += 1;
                continue;
            };
            let mut j = i + 1;
            while j < keys.len() && self.block_of(keys[j]) == Some(b) {
                j += 1;
            }
            let raw = self.block(b)?;
            stats.blocks += 1;
            stats.raw_bytes += raw.len() as u64;
            let entry = self.entry(b);
            stats.compressed_bytes += entry.clen as u64;
            // walk the block once, answering keys[i..j] in order
            let (mut p, mut prev, mut seen) = (0usize, None, 0u32);
            let npos = entry.npos;
            let mut cur: Option<(Key, usize, Option<u64>)> = None; // key, start, prev_lo
            for &k in &keys[i..j] {
                loop {
                    if let Some((ck, _, _)) = cur {
                        if ck >= k {
                            break;
                        }
                    }
                    if seen == npos {
                        cur = None;
                        break;
                    }
                    let start = p;
                    let before = prev;
                    let (ck, lo) = skip_pos(&raw, &mut p, prev)?;
                    prev = Some(lo);
                    seen += 1;
                    cur = Some((ck, start, before));
                }
                match cur {
                    Some((ck, start, before)) if ck == k => {
                        let mut rec = PosRec::empty();
                        let mut q = start;
                        decode_pos(&raw, &mut q, before, &mut rec)?;
                        stats.hits += 1;
                        stats.rows += rec.moves.len() as u64;
                        out.push(Some(rec));
                    }
                    _ => out.push(None),
                }
            }
            i = j;
        }
        Ok(out)
    }

    /// Every position in key order (for checks and conversions).
    pub fn for_each(&self, mut f: impl FnMut(&PosRec) -> Result<()>) -> Result<()> {
        let mut rec = PosRec::empty();
        let mut n = 0u64;
        self.check_index()?;
        for b in 0..self.nblocks {
            let raw = self.block(b)?;
            let entry = self.entry(b);
            let (mut p, mut prev) = (0usize, None);
            for k in 0..entry.npos {
                prev = Some(decode_pos(&raw, &mut p, prev, &mut rec)?);
                if k == 0 {
                    ensure!(rec.key == entry.first, "block {b} first key differs from its index");
                }
                f(&rec)?;
                n += 1;
            }
            ensure!(p == raw.len(), "block {b} has trailing bytes");
        }
        ensure!(n == self.header.positions, "bucket holds {n} positions, header says {}", self.header.positions);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LookupStats {
    pub blocks: u64,
    pub raw_bytes: u64,
    pub compressed_bytes: u64,
    pub hits: u64,
    pub rows: u64,
}

impl LookupStats {
    pub fn add(&mut self, o: &LookupStats) {
        self.blocks += o.blocks;
        self.raw_bytes += o.raw_bytes;
        self.compressed_bytes += o.compressed_bytes;
        self.hits += o.hits;
        self.rows += o.rows;
    }
}

/// A store directory. Buckets open on first use.
pub struct Store {
    pub dir: PathBuf,
    pub manifest: StoreManifest,
    files: Vec<Option<PathBuf>>,
    open: Vec<OnceLock<Bucket>>,
}

impl Store {
    pub fn open(dir: &Path) -> Result<Store> {
        let m: StoreManifest = serde_json::from_slice(&std::fs::read(dir.join("store.json"))?)?;
        ensure!(m.schema == STORE_SCHEMA, "store schema {}", m.schema);
        let mut files = vec![None; BUCKETS as usize];
        for b in &m.buckets {
            ensure!(b.bucket < BUCKETS && files[b.bucket as usize].is_none(), "bad bucket {}", b.bucket);
            let p = dir.join(&b.file);
            let len = std::fs::metadata(&p)?.len();
            ensure!(len == b.bytes, "{} is {} bytes, manifest says {}", p.display(), len, b.bytes);
            files[b.bucket as usize] = Some(p);
        }
        ensure!(!m.complete || files.iter().all(|f| f.is_some()), "store marked complete but buckets missing");
        let open = (0..BUCKETS).map(|_| OnceLock::new()).collect();
        Ok(Store { dir: dir.to_path_buf(), manifest: m, files, open })
    }

    /// Whether this store holds bucket `b` (an incomplete store, mid-conversion, may not).
    pub fn has_bucket(&self, b: u32) -> bool {
        self.files[b as usize].is_some()
    }

    pub fn bucket(&self, b: u32) -> Result<&Bucket> {
        if let Some(x) = self.open[b as usize].get() {
            return Ok(x);
        }
        let Some(p) = &self.files[b as usize] else { bail!("bucket {b} is not in this store") };
        let opened = Bucket::open(p)?;
        ensure!(opened.id == b, "{} holds bucket {}", p.display(), opened.id);
        Ok(self.open[b as usize].get_or_init(|| opened))
    }

    /// Records for `keys`, in the caller's order. Buckets are searched in parallel.
    pub fn lookup(&self, keys: &[Key]) -> Result<(Vec<Option<PosRec>>, LookupStats)> {
        let mut order: Vec<u32> = (0..keys.len() as u32).collect();
        order.sort_unstable_by_key(|&i| (keys[i as usize].bucket(), keys[i as usize]));
        let mut groups: Vec<(u32, &[u32])> = Vec::new();
        let mut s = 0;
        while s < order.len() {
            let b = keys[order[s] as usize].bucket();
            let mut e = s + 1;
            while e < order.len() && keys[order[e] as usize].bucket() == b {
                e += 1;
            }
            groups.push((b, &order[s..e]));
            s = e;
        }
        let parts: Vec<Result<(Vec<Option<PosRec>>, LookupStats)>> = groups
            .par_iter()
            .map(|&(b, idx)| {
                let bucket = self.bucket(b)?;
                let ks: Vec<Key> = idx.iter().map(|&i| keys[i as usize]).collect();
                let mut st = LookupStats::default();
                let r = bucket.lookup_sorted(&ks, &mut st)?;
                Ok((r, st))
            })
            .collect();
        let mut out: Vec<Option<PosRec>> = vec![None; keys.len()];
        let mut stats = LookupStats::default();
        for ((_, idx), part) in groups.iter().zip(parts) {
            let (recs, st) = part?;
            stats.add(&st);
            for (&i, r) in idx.iter().zip(recs) {
                out[i as usize] = r;
            }
        }
        Ok((out, stats))
    }
}
