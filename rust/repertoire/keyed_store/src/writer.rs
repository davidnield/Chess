//! Writing one bucket file. Positions arrive in strictly increasing key order; the file is written
//! to `<path>.tmp` and renamed only when complete.

use crate::format::*;
use anyhow::{ensure, Context, Result};
use chess_core::Key;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

/// What a finished bucket holds, recorded in `store.json`.
#[derive(Clone, Debug, Default, Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct BucketSummary {
    pub bucket: u32,
    pub file: String,
    pub bytes: u64,
    pub sha256: String,
    pub positions: u64,
    pub positions_with_aux: u64,
    pub rows: u64,
    pub blocks: u64,
    pub san_dictionary: u64,
    /// Sum over rows of white wins, draws, black wins.
    pub row_games: [u64; 3],
    /// Sum over positions of each sidecar count.
    pub aux_sums: Vec<u64>,
}

pub struct BucketWriter {
    path: PathBuf,
    tmp: PathBuf,
    out: BufWriter<File>,
    level: i32,
    block_bytes: usize,
    bucket: u32,
    dict: HashMap<Box<[u8]>, u16>,
    dict_list: Vec<Box<[u8]>>,
    raw: Vec<u8>,
    block_first: Option<Key>,
    block_npos: u32,
    prev_lo: Option<u64>,
    last: Option<Key>,
    offset: u64,
    index: Vec<u8>,
    summary: BucketSummary,
}

impl BucketWriter {
    pub fn create(path: &Path, bucket: u32, level: i32) -> Result<BucketWriter> {
        Self::with_block_bytes(path, bucket, level, TARGET_BLOCK_BYTES)
    }

    pub fn with_block_bytes(path: &Path, bucket: u32, level: i32, block_bytes: usize) -> Result<BucketWriter> {
        let tmp = PathBuf::from(format!("{}.tmp", path.display()));
        let f = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        let mut out = BufWriter::with_capacity(1 << 20, f);
        let placeholder = [0u8; HEADER_BYTES];
        out.write_all(&placeholder)?;
        Ok(BucketWriter {
            path: path.to_path_buf(),
            tmp,
            out,
            level,
            block_bytes,
            bucket,
            dict: HashMap::new(),
            dict_list: Vec::new(),
            raw: Vec::with_capacity(TARGET_BLOCK_BYTES + 4096),
            block_first: None,
            block_npos: 0,
            prev_lo: None,
            last: None,
            offset: HEADER_BYTES as u64,
            index: Vec::new(),
            summary: BucketSummary {
                bucket,
                file: path.file_name().unwrap().to_string_lossy().into_owned(),
                aux_sums: vec![0; AUX_COUNTS],
                ..Default::default()
            },
        })
    }

    /// The dictionary id of a SAN, adding it if new.
    pub fn san_id(&mut self, san: &[u8]) -> Result<u16> {
        if let Some(&i) = self.dict.get(san) {
            return Ok(i);
        }
        ensure!(self.dict_list.len() < u16::MAX as usize, "more than 65535 distinct SANs in one bucket");
        ensure!(!san.is_empty() && san.len() < 256, "SAN length {}", san.len());
        let i = self.dict_list.len() as u16;
        let b: Box<[u8]> = san.into();
        self.dict.insert(b.clone(), i);
        self.dict_list.push(b);
        Ok(i)
    }

    pub fn push(&mut self, rec: &PosRec) -> Result<()> {
        ensure!(rec.key.bucket() == self.bucket, "key {:?} is not in bucket {}", rec.key, self.bucket);
        if let Some(l) = self.last {
            ensure!(rec.key > l, "keys out of order: {:?} after {:?}", rec.key, l);
        }
        self.last = Some(rec.key);
        if self.block_first.is_none() {
            self.block_first = Some(rec.key);
        }
        encode_pos(&mut self.raw, rec, self.prev_lo);
        self.prev_lo = Some(lo_ord(rec.key.lo));
        self.block_npos += 1;
        let s = &mut self.summary;
        s.positions += 1;
        s.rows += rec.moves.len() as u64;
        for m in &rec.moves {
            s.row_games[0] += m.white_wins;
            s.row_games[1] += m.draws;
            s.row_games[2] += m.black_wins;
        }
        if let Some(a) = &rec.aux {
            s.positions_with_aux += 1;
            for (t, c) in s.aux_sums.iter_mut().zip(a.counts.iter()) {
                *t += c;
            }
        }
        if self.raw.len() >= self.block_bytes {
            self.flush_block()?;
        }
        Ok(())
    }

    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.out.write_all(bytes)?;
        self.offset += bytes.len() as u64;
        Ok(())
    }

    fn flush_block(&mut self) -> Result<()> {
        let Some(first) = self.block_first.take() else { return Ok(()) };
        let comp = zstd::bulk::compress(&self.raw, self.level)?;
        let entry = IndexEntry {
            first,
            offset: self.offset,
            clen: (comp.len() + 4) as u32,
            npos: self.block_npos,
        };
        let rawlen = (self.raw.len() as u32).to_le_bytes();
        self.put(&rawlen)?;
        self.put(&comp)?;
        entry.write(&mut self.index);
        self.summary.blocks += 1;
        self.raw.clear();
        self.block_npos = 0;
        self.prev_lo = None;
        Ok(())
    }

    pub fn finish(mut self) -> Result<BucketSummary> {
        self.flush_block()?;
        let mut dict = Vec::new();
        dict.extend_from_slice(&(self.dict_list.len() as u32).to_le_bytes());
        for s in &self.dict_list {
            dict.push(s.len() as u8);
            dict.extend_from_slice(s);
        }
        let dict_offset = self.offset;
        self.put(&dict.clone())?;
        let pad = (8 - (self.offset % 8) as usize) % 8;
        self.put(&vec![0u8; pad])?;
        let index_offset = self.offset;
        let index = std::mem::take(&mut self.index);
        self.put(&index)?;
        let header = Header {
            positions: self.summary.positions,
            rows: self.summary.rows,
            blocks: self.summary.blocks,
            dict_offset,
            dict_len: dict.len() as u64,
            index_offset,
            bucket: self.bucket,
        };
        self.out.flush()?;
        let mut f = self.out.into_inner().map_err(|e| e.into_error())?;
        use std::io::{Seek, SeekFrom};
        f.seek(SeekFrom::Start(0))?;
        let h = header.write();
        f.write_all(&h)?;
        f.sync_all()?;
        drop(f);
        self.summary.sha256 = file_sha256(&self.tmp)?;
        self.summary.bytes = self.offset;
        self.summary.san_dictionary = self.dict_list.len() as u64;
        std::fs::rename(&self.tmp, &self.path)?;
        Ok(self.summary)
    }
}

/// sha256 of a whole file, hex.
pub fn file_sha256(path: &Path) -> Result<String> {
    use std::io::Read;
    let mut f = File::open(path)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 22];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(format!("{:x}", h.finalize()))
}
