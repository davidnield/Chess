//! The bucket file format: constants, records and their encoding.

use anyhow::{bail, ensure, Result};
use chess_core::Key;

/// Version 2: key gaps stored divided by 512 (v1 stored them whole).
pub const MAGIC: &[u8; 8] = b"KSTORE\x02\x00";
pub const HEADER_BYTES: usize = 64;
pub const INDEX_ENTRY_BYTES: usize = 32;
/// Raw (uncompressed) bytes per block before it is closed. Measured on bucket 0 of the 1800+ pool
/// (30 Nov): 4 KB costs 8% more disk than 64 KB (409 vs 378 MB) and makes a sparse lookup (one key
/// per block, the builder's pattern) 10x cheaper (4-5 vs 40 us warm).
pub const TARGET_BLOCK_BYTES: usize = 4 * 1024;

/// Sidecar counts in stored order: term_normal, term_flag, term_other, horizon, other; each as
/// total, white wins, draws, black wins.
pub const AUX_COUNTS: usize = 20;
pub const AUX_COUNT_NAMES: [&str; AUX_COUNTS] = [
    "term_normal_total", "term_normal_white_wins", "term_normal_draws", "term_normal_black_wins",
    "term_flag_total", "term_flag_white_wins", "term_flag_draws", "term_flag_black_wins",
    "term_other_total", "term_other_white_wins", "term_other_draws", "term_other_black_wins",
    "horizon_total", "horizon_white_wins", "horizon_draws", "horizon_black_wins",
    "other_total", "other_white_wins", "other_draws", "other_black_wins",
];

/// The per-position sidecar of an outcome pool.
#[derive(Clone, Debug)]
pub struct Aux {
    pub counts: [u64; AUX_COUNTS],
    pub other_edges: u32,
    /// other_eval_mean, other_eval_min, other_eval_max, other_eval_cov, bit-exact (NaN = none).
    pub other_eval: [f64; 4],
}

impl Aux {
    pub const NO_EVAL: [f64; 4] = [f64::NAN, f64::NAN, f64::NAN, 0.0];
    fn eval_is_default(&self) -> bool {
        self.other_eval.iter().zip(Self::NO_EVAL.iter()).all(|(a, b)| a.to_bits() == b.to_bits())
    }
}

/// Bit-exact equality (NaN equals NaN with the same bits).
impl PartialEq for Aux {
    fn eq(&self, o: &Aux) -> bool {
        self.counts == o.counts
            && self.other_edges == o.other_edges
            && self.other_eval.iter().zip(o.other_eval.iter()).all(|(a, b)| a.to_bits() == b.to_bits())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MoveRow {
    /// Index into the bucket's SAN dictionary.
    pub san: u16,
    pub ply: u8,
    pub white_wins: u64,
    pub draws: u64,
    pub black_wins: u64,
}

impl MoveRow {
    #[inline]
    pub fn total(&self) -> u64 {
        self.white_wins + self.draws + self.black_wins
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PosRec {
    pub key: Key,
    pub aux: Option<Aux>,
    pub moves: Vec<MoveRow>,
}

impl PosRec {
    pub fn empty() -> PosRec {
        PosRec { key: Key::default(), aux: None, moves: Vec::new() }
    }
}

// ---- varints (LEB128) ----

#[inline]
pub fn put_var(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
pub fn get_var(buf: &[u8], pos: &mut usize) -> Result<u64> {
    let mut v: u64 = 0;
    let mut shift = 0u32;
    loop {
        ensure!(*pos < buf.len(), "truncated varint");
        let b = buf[*pos];
        *pos += 1;
        ensure!(shift < 64, "varint too long");
        v |= ((b & 0x7f) as u64) << shift;
        if b < 0x80 {
            return Ok(v);
        }
        shift += 7;
    }
}

#[inline]
fn get_u64(buf: &[u8], pos: &mut usize) -> Result<u64> {
    ensure!(*pos + 8 <= buf.len(), "truncated u64");
    let v = u64::from_le_bytes(buf[*pos..*pos + 8].try_into().unwrap());
    *pos += 8;
    Ok(v)
}

/// `lo` mapped so that unsigned order equals signed order.
#[inline]
pub fn lo_ord(lo: i64) -> u64 {
    (lo as u64) ^ (1u64 << 63)
}

#[inline]
fn gap(prev: u64, v: u64) -> Result<u64> {
    ensure!(v < 1 << 55, "key gap out of range");
    prev.checked_add(v << 9).ok_or_else(|| anyhow::anyhow!("key overflow"))
}

#[inline]
fn lo_from_ord(u: u64) -> i64 {
    (u ^ (1u64 << 63)) as i64
}

const F_AUX: u8 = 1;
const F_EVAL: u8 = 2;

/// Encode one position. `prev_lo` is the previous position's `lo_ord` in this block (None for the
/// first, whose key is written in full). Keys in one block share a bucket, so their low 9 bits are
/// equal and the gap is stored divided by 512.
pub fn encode_pos(out: &mut Vec<u8>, rec: &PosRec, prev_lo: Option<u64>) {
    let lo = lo_ord(rec.key.lo);
    match prev_lo {
        None => out.extend_from_slice(&lo.to_le_bytes()),
        Some(p) => {
            debug_assert!((lo - p) % 512 == 0, "keys of one block must share a bucket");
            put_var(out, (lo - p) >> 9)
        }
    }
    out.extend_from_slice(&(rec.key.hi as u64).to_le_bytes());
    let mut flags = 0u8;
    if let Some(a) = &rec.aux {
        flags |= F_AUX;
        if !a.eval_is_default() {
            flags |= F_EVAL;
        }
    }
    out.push(flags);
    if let Some(a) = &rec.aux {
        for c in a.counts {
            put_var(out, c);
        }
        put_var(out, a.other_edges as u64);
        if flags & F_EVAL != 0 {
            for f in a.other_eval {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
    }
    put_var(out, rec.moves.len() as u64);
    for m in &rec.moves {
        put_var(out, m.san as u64);
        out.push(m.ply);
        put_var(out, m.white_wins);
        put_var(out, m.draws);
        put_var(out, m.black_wins);
    }
}

/// Decode the position at `pos` into `rec`. `prev_lo` as for `encode_pos`. Returns its `lo_ord`.
pub fn decode_pos(buf: &[u8], pos: &mut usize, prev_lo: Option<u64>, rec: &mut PosRec) -> Result<u64> {
    let lo = match prev_lo {
        None => get_u64(buf, pos)?,
        Some(p) => gap(p, get_var(buf, pos)?)?,
    };
    let hi = get_u64(buf, pos)? as i64;
    rec.key = Key { lo: lo_from_ord(lo), hi };
    ensure!(*pos < buf.len(), "truncated flags");
    let flags = buf[*pos];
    *pos += 1;
    if flags & !(F_AUX | F_EVAL) != 0 {
        bail!("unknown position flags {flags:#x}");
    }
    rec.aux = if flags & F_AUX != 0 {
        let mut counts = [0u64; AUX_COUNTS];
        for c in counts.iter_mut() {
            *c = get_var(buf, pos)?;
        }
        let other_edges = get_var(buf, pos)? as u32;
        let mut other_eval = Aux::NO_EVAL;
        if flags & F_EVAL != 0 {
            for f in other_eval.iter_mut() {
                *f = f64::from_bits(get_u64(buf, pos)?);
            }
        }
        Some(Aux { counts, other_edges, other_eval })
    } else {
        None
    };
    let n = get_var(buf, pos)? as usize;
    rec.moves.clear();
    rec.moves.reserve(n);
    for _ in 0..n {
        let san = get_var(buf, pos)?;
        ensure!(san <= u16::MAX as u64, "SAN id out of range");
        ensure!(*pos < buf.len(), "truncated ply");
        let ply = buf[*pos];
        *pos += 1;
        let white_wins = get_var(buf, pos)?;
        let draws = get_var(buf, pos)?;
        let black_wins = get_var(buf, pos)?;
        rec.moves.push(MoveRow { san: san as u16, ply, white_wins, draws, black_wins });
    }
    Ok(lo)
}

/// Skip a position without materialising it, returning its key and `lo_ord`. Used to locate a key
/// inside a block.
pub fn skip_pos(buf: &[u8], pos: &mut usize, prev_lo: Option<u64>) -> Result<(Key, u64)> {
    let lo = match prev_lo {
        None => get_u64(buf, pos)?,
        Some(p) => gap(p, get_var(buf, pos)?)?,
    };
    let hi = get_u64(buf, pos)? as i64;
    ensure!(*pos < buf.len(), "truncated flags");
    let flags = buf[*pos];
    *pos += 1;
    if flags & F_AUX != 0 {
        for _ in 0..AUX_COUNTS + 1 {
            get_var(buf, pos)?;
        }
        if flags & F_EVAL != 0 {
            *pos += 32;
        }
    }
    let n = get_var(buf, pos)?;
    for _ in 0..n {
        get_var(buf, pos)?;
        *pos += 1;
        get_var(buf, pos)?;
        get_var(buf, pos)?;
        get_var(buf, pos)?;
    }
    ensure!(*pos <= buf.len(), "truncated position");
    Ok((Key { lo: lo_from_ord(lo), hi }, lo))
}

/// One block's index entry: its first key, where it is and how many positions it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexEntry {
    pub first: Key,
    pub offset: u64,
    pub clen: u32,
    pub npos: u32,
}

impl IndexEntry {
    pub fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.first.lo.to_le_bytes());
        out.extend_from_slice(&self.first.hi.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.clen.to_le_bytes());
        out.extend_from_slice(&self.npos.to_le_bytes());
    }
    pub fn read(b: &[u8]) -> IndexEntry {
        let i = |o: usize| i64::from_le_bytes(b[o..o + 8].try_into().unwrap());
        let u = |o: usize| u32::from_le_bytes(b[o..o + 4].try_into().unwrap());
        IndexEntry { first: Key { lo: i(0), hi: i(8) }, offset: i(16) as u64, clen: u(24), npos: u(28) }
    }
}

/// The fixed header.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Header {
    pub positions: u64,
    pub rows: u64,
    pub blocks: u64,
    pub dict_offset: u64,
    pub dict_len: u64,
    pub index_offset: u64,
    pub bucket: u32,
}

impl Header {
    pub fn write(&self) -> [u8; HEADER_BYTES] {
        let mut h = [0u8; HEADER_BYTES];
        h[..8].copy_from_slice(MAGIC);
        let vals = [self.positions, self.rows, self.blocks, self.dict_offset, self.dict_len, self.index_offset];
        for (i, v) in vals.iter().enumerate() {
            h[8 + 8 * i..16 + 8 * i].copy_from_slice(&v.to_le_bytes());
        }
        h[56..60].copy_from_slice(&self.bucket.to_le_bytes());
        h
    }
    pub fn read(b: &[u8]) -> Result<Header> {
        ensure!(b.len() >= HEADER_BYTES && &b[..8] == MAGIC, "not a keyed-store bucket (magic)");
        let u = |o: usize| u64::from_le_bytes(b[o..o + 8].try_into().unwrap());
        Ok(Header {
            positions: u(8),
            rows: u(16),
            blocks: u(24),
            dict_offset: u(32),
            dict_len: u(40),
            index_offset: u(48),
            bucket: u32::from_le_bytes(b[56..60].try_into().unwrap()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(crate) fn sample(lo: i64, hi: i64, aux: bool, eval: bool, nmoves: usize) -> PosRec {
        PosRec {
            key: Key { lo, hi },
            aux: aux.then(|| Aux {
                counts: core::array::from_fn(|i| (i as u64) * 1_000_003),
                other_edges: 7,
                other_eval: if eval { [0.25, -1.5, f64::INFINITY, 0.75] } else { Aux::NO_EVAL },
            }),
            moves: (0..nmoves)
                .map(|i| MoveRow {
                    san: i as u16 * 300,
                    ply: i as u8,
                    white_wins: u64::MAX >> i,
                    draws: 0,
                    black_wins: 1,
                })
                .collect(),
        }
    }

    #[test]
    fn positions_round_trip() {
        let recs = vec![
            sample(i64::MIN + 512, -5, false, false, 0),
            sample(i64::MIN + 512, 9, true, false, 3),
            sample(-512, i64::MAX, true, true, 1),
            sample(i64::MAX - 511, i64::MIN, false, false, 40),
        ];
        let mut buf = Vec::new();
        let mut prev = None;
        for r in &recs {
            encode_pos(&mut buf, r, prev);
            prev = Some(lo_ord(r.key.lo));
        }
        let (mut p, mut q, mut prev, mut prev2) = (0, 0, None, None);
        let mut got = PosRec::empty();
        for r in &recs {
            prev = Some(decode_pos(&buf, &mut p, prev, &mut got).unwrap());
            let (k, lo) = skip_pos(&buf, &mut q, prev2).unwrap();
            prev2 = Some(lo);
            assert_eq!(k, r.key);
            assert_eq!(&got, r);
        }
        assert_eq!(p, buf.len());
        assert_eq!(q, buf.len());
    }

    #[test]
    fn lo_ord_preserves_order() {
        let v = [i64::MIN, -2, -1, 0, 1, i64::MAX];
        for w in v.windows(2) {
            assert!(lo_ord(w[0]) < lo_ord(w[1]));
        }
    }
}
