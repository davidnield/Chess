//! A cache of the expander's lookups: per position, what the population holds
//! there and the evals of its children, so a rebuild on the same store reads them back instead of
//! looking them up again.
//!
//! **Identity.** What the lookups return depends only on the stores and the eval lookup, so a
//! cache file is named by them: the population's store manifest (`store.json`, whose buckets carry
//! their sha256) and the eval lookup's `lookup.json` (and its base's), by content. A recipe's
//! gates and prior are not part of it: arms on the same store share one cache. A store still
//! being converted (a Parquet fallback, an incomplete store) has no stable identity and gets no
//! cache.
//!
//! **Records.** One append-only file per identity: a header line naming the identity, then per
//! position its key, the population's rows (SAN as the source wrote it, ply, white wins / draws /
//! black wins, the sidecar bit-exact) and its children's evals in legal-move order (f64 bits, NaN
//! for none), and a checksum. On open the records are scanned until the first incomplete or
//! corrupt one and the file is cut back to there (a crash loses only the last write). Only an
//! index (key -> offset and length) is held in memory; records are read when asked for and their
//! checksums checked again.
//!
//! **One writer.** Opening takes the file's lock (`shared_cache`); a process that cannot is a
//! reader: it reads the records whole when opened and writes nothing.

use crate::shared_cache;
use crate::sources::{SourceSpec, SrcMove, SrcPos};
use anyhow::{ensure, Context, Result};
use chess_core::Key;
use keyed_store::{Aux, AUX_COUNTS};
use rayon::prelude::*;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const MAGIC: &str = "LOOKUP-CACHE-1";
const CONTRACT: &str = "population-rows-and-child-evals-sources-v2";

/// What the cached lookups depend on.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct Identity {
    /// per role (the population): sha256 of the store's `store.json`
    pub stores: Vec<(String, String)>,
    /// sha256 of the eval lookup's `lookup.json`, then its base's if it is an overlay
    pub evals: Vec<String>,
    pub contract: &'static str,
}

fn sha256_bytes(b: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(b);
    format!("{:x}", h.finalize())
}

impl Identity {
    /// The identity of a recipe's population store and eval lookup; `None` (no cache) if the
    /// population is not a complete store on its own.
    pub fn of(population: &SourceSpec, eval: &Path) -> Result<Option<Identity>> {
        let roles = [("population", population)];
        let mut stores = Vec::new();
        for (role, s) in roles {
            let (Some(dir), None) = (&s.store, &s.parquet) else { return Ok(None) };
            let bytes = std::fs::read(dir.join("store.json")).with_context(|| format!("{role} store.json"))?;
            let m: serde_json::Value = serde_json::from_slice(&bytes)?;
            if m["complete"] != true {
                return Ok(None);
            }
            stores.push((role.to_string(), sha256_bytes(&bytes)));
        }
        let mut evals = Vec::new();
        let lj = std::fs::read(eval.join("lookup.json")).context("eval lookup.json")?;
        evals.push(sha256_bytes(&lj));
        let m: serde_json::Value = serde_json::from_slice(&lj)?;
        if let Some(base) = m["base"]["root"].as_str() {
            evals.push(sha256_bytes(&std::fs::read(PathBuf::from(base).join("lookup.json")).context("base lookup.json")?));
        }
        Ok(Some(Identity { stores, evals, contract: CONTRACT }))
    }

    pub fn digest(&self) -> String {
        sha256_bytes(&serde_json::to_vec(self).unwrap())[..20].to_owned()
    }
}

/// One position's lookups: the population's rows and its children's evals in legal-move order.
#[derive(Clone, Debug)]
pub struct Entry {
    pub pop: Option<SrcPos>,
    pub child_cp: Vec<f64>,
    /// each child eval's source (`keyed_store::eval`: 1 cloud, 2 fishnet, 3 terminal, 4/5
    /// auxiliary, 8 fresh Stockfish; 0 none)
    pub child_src: Vec<u8>,
}

fn checksum(b: &[u8]) -> u32 {
    // FNV-1a: detects a torn or garbled record, not an adversary
    let mut h: u32 = 0x811c_9dc5;
    for &x in b {
        h ^= x as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

fn put_var(out: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        out.push((x as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

struct Rd<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> Rd<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let s = self.b.get(self.p..self.p + n)?;
        self.p += n;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|s| s[0])
    }
    fn var(&mut self) -> Option<u64> {
        let mut x = 0u64;
        for shift in (0..64).step_by(7) {
            let c = self.u8()?;
            x |= ((c & 0x7f) as u64) << shift;
            if c & 0x80 == 0 {
                return Some(x);
            }
        }
        None
    }
    fn u64(&mut self) -> Option<u64> {
        self.take(8).map(|s| u64::from_le_bytes(s.try_into().unwrap()))
    }
}

/// A record: key (16), payload length (u32), payload, checksum of all before it (u32).
pub fn encode(k: Key, e: &Entry) -> Vec<u8> {
    let mut p = Vec::with_capacity(256);
    for s in std::iter::once(&e.pop) {
        match s {
            None => p.push(0),
            Some(pos) => {
                p.push(1);
                match &pos.aux {
                    None => p.push(0),
                    Some(a) => {
                        p.push(1);
                        for c in a.counts {
                            put_var(&mut p, c);
                        }
                        put_var(&mut p, a.other_edges as u64);
                        for x in a.other_eval {
                            p.extend_from_slice(&x.to_bits().to_le_bytes());
                        }
                    }
                }
                put_var(&mut p, pos.moves.len() as u64);
                for m in &pos.moves {
                    put_var(&mut p, m.san.len() as u64);
                    p.extend_from_slice(&m.san);
                    p.push(m.ply);
                    for w in m.wdb {
                        put_var(&mut p, w);
                    }
                }
            }
        }
    }
    put_var(&mut p, e.child_cp.len() as u64);
    for x in &e.child_cp {
        p.extend_from_slice(&x.to_bits().to_le_bytes());
    }
    put_var(&mut p, e.child_src.len() as u64);
    p.extend_from_slice(&e.child_src);
    let mut rec = Vec::with_capacity(24 + p.len());
    rec.extend_from_slice(&k.lo.to_le_bytes());
    rec.extend_from_slice(&k.hi.to_le_bytes());
    rec.extend_from_slice(&(p.len() as u32).to_le_bytes());
    rec.extend_from_slice(&p);
    let c = checksum(&rec);
    rec.extend_from_slice(&c.to_le_bytes());
    rec
}

fn decode_payload(b: &[u8]) -> Option<Entry> {
    let mut r = Rd { b, p: 0 };
    let mut src: [Option<SrcPos>; 1] = Default::default();
    for s in src.iter_mut() {
        if r.u8()? == 0 {
            continue;
        }
        let aux = match r.u8()? {
            0 => None,
            _ => {
                let mut counts = [0u64; AUX_COUNTS];
                for c in counts.iter_mut() {
                    *c = r.var()?;
                }
                let other_edges = u32::try_from(r.var()?).ok()?;
                let mut other_eval = [0f64; 4];
                for x in other_eval.iter_mut() {
                    *x = f64::from_bits(r.u64()?);
                }
                Some(Aux { counts, other_edges, other_eval })
            }
        };
        let n = r.var()? as usize;
        let mut moves = Vec::with_capacity(n);
        for _ in 0..n {
            let l = r.var()? as usize;
            let san = r.take(l)?.to_vec();
            let ply = r.u8()?;
            let wdb = [r.var()?, r.var()?, r.var()?];
            moves.push(SrcMove { san, ply, wdb });
        }
        *s = Some(SrcPos { aux, moves });
    }
    let n = r.var()? as usize;
    let mut child_cp = Vec::with_capacity(n);
    for _ in 0..n {
        child_cp.push(f64::from_bits(r.u64()?));
    }
    let ns = r.var()? as usize;
    let child_src = r.take(ns)?.to_vec();
    let [pop] = src;
    (r.p == b.len()).then_some(Entry { pop, child_cp, child_src })
}

/// Parse one whole record: its key and entry, or None if it does not hold together.
pub fn decode(rec: &[u8]) -> Option<(Key, Entry)> {
    if rec.len() < 24 {
        return None;
    }
    let n = u32::from_le_bytes(rec[16..20].try_into().unwrap()) as usize;
    if rec.len() != 24 + n {
        return None;
    }
    let want = u32::from_le_bytes(rec[20 + n..].try_into().unwrap());
    if checksum(&rec[..20 + n]) != want {
        return None;
    }
    let lo = i64::from_le_bytes(rec[0..8].try_into().unwrap());
    let hi = i64::from_le_bytes(rec[8..16].try_into().unwrap());
    Some((Key { lo, hi }, decode_payload(&rec[20..20 + n])?))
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

/// The whole, valid records after the header: (key, offset, length) in file order, and the length
/// up to the last of them. `None` if the header is not `header`.
fn scan(f: &File, header: &str) -> Result<Option<(Vec<(Key, u64, u32)>, u64)>> {
    let len = f.metadata()?.len();
    if len < header.len() as u64 {
        return Ok(None);
    }
    let mut rd = BufReader::with_capacity(1 << 22, f);
    rd.seek(SeekFrom::Start(0))?;
    let mut head = vec![0u8; header.len()];
    rd.read_exact(&mut head)?;
    if head != header.as_bytes() {
        return Ok(None);
    }
    let mut out = Vec::new();
    let mut p = header.len() as u64;
    let mut rec = Vec::with_capacity(1 << 12);
    let good = loop {
        if p + 24 > len {
            break p;
        }
        rec.resize(20, 0);
        rd.read_exact(&mut rec)?;
        let n = u32::from_le_bytes(rec[16..20].try_into().unwrap()) as u64;
        let l = 24 + n;
        if p + l > len {
            break p;
        }
        rec.resize(l as usize, 0);
        rd.read_exact(&mut rec[20..])?;
        match decode(&rec) {
            Some((k, _)) => out.push((k, p, l as u32)),
            None => break p,
        }
        p += l;
    };
    Ok(Some((out, good)))
}

pub struct LookupCache {
    pub path: PathBuf,
    map: HashMap<Key, (u64, u32)>,
    read: File,
    /// the writer's appender (None: a reader)
    out: Option<BufWriter<File>>,
    end: u64,
    _lock: Option<File>,
    pub hits: u64,
    pub added: u64,
}

impl LookupCache {
    /// Open the cache for `id` in `dir`: as its writer if no other process holds it, else as a
    /// reader of the file as it stands.
    pub fn open(dir: &Path, id: &Identity) -> Result<LookupCache> {
        std::fs::create_dir_all(dir)?;
        let path = dir.join(format!("lookups-{}.cache", id.digest()));
        let header = format!("{MAGIC} {}\n", serde_json::to_string(id)?);
        let index = |recs: Vec<(Key, u64, u32)>| {
            let mut m = HashMap::with_capacity(recs.len());
            for (k, off, l) in recs {
                m.entry(k).or_insert((off, l));
            }
            m
        };
        match shared_cache::try_lock(&path)? {
            Some(lock) => {
                if !path.exists() {
                    let mut f = File::create(&path)?;
                    f.write_all(header.as_bytes())?;
                    f.sync_all()?;
                }
                let mut f = OpenOptions::new().read(true).write(true).open(&path)?;
                let len = f.metadata()?.len();
                let (recs, good) = scan(&f, &header)?.with_context(|| format!("{}: another identity", path.display()))?;
                if good < len {
                    eprintln!("lookup cache {}: cutting {} bytes of an incomplete record", path.display(), len - good);
                    f.set_len(good)?;
                }
                f.seek(SeekFrom::Start(good))?;
                let map = index(recs);
                eprintln!("lookup cache {}: {} positions (writer)", path.display(), map.len());
                Ok(LookupCache { read: File::open(&path)?, path, map, out: Some(BufWriter::with_capacity(1 << 22, f)), end: good, _lock: Some(lock), hits: 0, added: 0 })
            }
            None => {
                ensure!(path.exists(), "{} is locked but does not exist", path.display());
                let f = File::open(&path)?;
                let (recs, good) = scan(&f, &header)?.with_context(|| format!("{}: another identity", path.display()))?;
                let map = index(recs);
                eprintln!("lookup cache {}: in use by another process; reading its {} positions, adding none", path.display(), map.len());
                Ok(LookupCache { read: f, path, map, out: None, end: good, _lock: None, hits: 0, added: 0 })
            }
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn contains(&self, k: &Key) -> bool {
        self.map.contains_key(k)
    }

    /// The entries for `keys` (all of which must be cached), read in parallel and checked.
    pub fn get_many(&self, keys: &[Key]) -> Result<Vec<Entry>> {
        keys.par_iter()
            .map(|k| -> Result<Entry> {
                let &(off, l) = self.map.get(k).context("not cached")?;
                let mut buf = vec![0u8; l as usize];
                read_at(&self.read, &mut buf, off).with_context(|| format!("read {} at {off}", self.path.display()))?;
                let (key, e) = decode(&buf).with_context(|| format!("{}: the record at {off} is corrupt", self.path.display()))?;
                ensure!(key == *k, "{}: the record at {off} is for another position", self.path.display());
                Ok(e)
            })
            .collect()
    }

    /// (Writer) Append entries for positions not yet cached; a reader adds nothing. Written to
    /// disk (and visible to reads) at once.
    pub fn add(&mut self, items: &[(Key, &Entry)]) -> Result<()> {
        let Some(out) = self.out.as_mut() else { return Ok(()) };
        for (k, e) in items {
            if self.map.contains_key(k) {
                continue;
            }
            let rec = encode(*k, e);
            out.write_all(&rec)?;
            self.map.insert(*k, (self.end, rec.len() as u32));
            self.end += rec.len() as u64;
            self.added += 1;
        }
        out.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> Entry {
        let mut aux = Aux { counts: [0; AUX_COUNTS], other_edges: 7, other_eval: Aux::NO_EVAL };
        aux.counts[0] = 300;
        aux.counts[19] = u64::MAX;
        let pos = SrcPos {
            aux: Some(aux),
            moves: vec![
                SrcMove { san: b"h4".to_vec(), ply: 1, wdb: [5, 0, 1 << 40] },
                SrcMove { san: b"Rfe1".to_vec(), ply: 23, wdb: [0, 1, 0] },
            ],
        };
        Entry { pop: Some(pos), child_cp: vec![12.5, f64::NAN, -3.0], child_src: vec![1, 0, 2] }
    }

    fn same(a: &Entry, b: &Entry) -> bool {
        let bits = |e: &Entry| e.child_cp.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        let src = |e: &Entry| format!("{:?} {:?}", e.pop, e.child_src);
        bits(a) == bits(b) && src(a) == src(b)
    }

    #[test]
    fn records_round_trip_bit_exact_and_reject_damage() {
        let k = Key { lo: -5, hi: 99 };
        let e = entry();
        let rec = encode(k, &e);
        let (k2, e2) = decode(&rec).unwrap();
        assert_eq!(k2, k);
        assert!(same(&e, &e2));
        let mut bad = rec.clone();
        bad[30] ^= 1;
        assert!(decode(&bad).is_none());
        assert!(decode(&rec[..rec.len() - 1]).is_none());
    }

    #[test]
    fn a_torn_tail_is_cut_and_a_second_opener_only_reads() {
        let dir = std::env::temp_dir().join(format!("lookup-cache-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let id = Identity { stores: vec![("population".into(), "x".into())], evals: vec!["y".into()], contract: CONTRACT };
        let e = entry();
        let (k1, k2) = (Key { lo: 1, hi: 1 }, Key { lo: 2, hi: 2 });
        let path;
        {
            let mut c = LookupCache::open(&dir, &id).unwrap();
            path = c.path.clone();
            c.add(&[(k1, &e), (k2, &e)]).unwrap();
            assert_eq!(c.added, 2);
            assert!(same(&c.get_many(&[k2]).unwrap()[0], &e));
            // a second process (another handle) cannot write
            let mut r = LookupCache::open(&dir, &id).unwrap();
            assert_eq!(r.len(), 2);
            r.add(&[(Key { lo: 3, hi: 3 }, &e)]).unwrap();
            assert_eq!(r.added, 0);
        }
        // tear the last record: the next writer cuts it and keeps the first
        let len = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new().write(true).open(&path).unwrap().set_len(len - 3).unwrap();
        let c = LookupCache::open(&dir, &id).unwrap();
        assert_eq!(c.len(), 1);
        assert!(c.contains(&k1) && !c.contains(&k2));
        drop(c);
        // another identity is another file
        let id2 = Identity { evals: vec!["z".into()], ..id.clone() };
        assert!(LookupCache::open(&dir, &id2).unwrap().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
