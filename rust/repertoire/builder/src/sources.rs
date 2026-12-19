//! The builder's data: the population's games (an outcome store: per-move results and the
//! per-position sidecar), read by full key.
//!
//! A source is a keyed store (`keyed_store::Store`) and, while a conversion is still running,
//! optionally the Parquet publication it is being converted from: a key whose bucket the store
//! does not hold yet is read from the Parquet (slowly). Moves come back as SAN as the source
//! wrote it; `vectors` resolves them against the board and adds rows naming one legal move twice
//! (`Re1` and an over-disambiguated `Rfe1`).

use anyhow::{bail, ensure, Context, Result};
use chess_core::{move_code, parse_san, shakmaty::{Chess, Move}, Key};
use keyed_store::parquet_lookup::ParquetPool;
use keyed_store::{Aux, Store};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Kind {
    /// white wins / draws / black wins per move
    Outcome,
    /// count-pool rows: w/d/b columns whose sum is the move's games
    Counts,
    /// a game count only (stored as white_wins)
    Totals,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SourceSpec {
    pub store: Option<PathBuf>,
    /// edges.json / pool.json: read for buckets the store does not hold
    pub parquet: Option<PathBuf>,
}

#[derive(Clone, Debug)]
pub struct SrcMove {
    pub san: Vec<u8>,
    pub ply: u8,
    pub wdb: [u64; 3],
}

#[derive(Clone, Debug, Default)]
pub struct SrcPos {
    pub aux: Option<Aux>,
    pub moves: Vec<SrcMove>,
}

pub struct Source {
    pub role: &'static str,
    pub kind: Kind,
    store: Option<Store>,
    parquet: Option<ParquetPool>,
    pub from_parquet: std::sync::atomic::AtomicU64,
}

impl Source {
    pub fn edge_only_outcome(&self) -> bool {
        self.kind == Kind::Outcome && self.store.as_ref().is_some_and(|s|
            s.manifest.complete && s.manifest.buckets.iter().all(|b| b.positions_with_aux == 0))
    }

    pub fn open(role: &'static str, spec: &SourceSpec) -> Result<Source> {
        let store = spec.store.as_ref().map(|p| Store::open(p)).transpose().with_context(|| format!("{role} store"))?;
        let parquet = spec.parquet.as_ref().map(|p| ParquetPool::open_uncached(p)).transpose().with_context(|| format!("{role} parquet"))?;
        let kind = match (&store, &parquet) {
            (Some(s), _) => match s.manifest.kind.as_str() {
                "outcome" => Kind::Outcome,
                "counts" => Kind::Counts,
                "totals" => Kind::Totals,
                k => bail!("{role}: store kind {k}"),
            },
            (None, Some(p)) => if p.is_outcome() { Kind::Outcome } else { Kind::Counts },
            (None, None) => bail!("{role}: neither store nor parquet"),
        };
        if let (Some(s), Some(p)) = (&store, &parquet) {
            let pk = if p.is_outcome() { Kind::Outcome } else { Kind::Counts };
            ensure!(pk == kind, "{role}: store is {:?}, parquet {:?}", s.manifest.kind, pk);
        }
        Ok(Source { role, kind, store, parquet, from_parquet: 0.into() })
    }

    pub fn games(&self, m: &SrcMove) -> u64 {
        match self.kind {
            Kind::Totals => m.wdb[0],
            _ => m.wdb.iter().sum(),
        }
    }

    fn in_store(&self, k: &Key) -> bool {
        self.store.as_ref().is_some_and(|s| s.has_bucket(k.bucket()))
    }

    /// Rows for `keys`, in order; `None` where the source has no row for the key.
    pub fn lookup(&self, keys: &[Key]) -> Result<Vec<Option<SrcPos>>> {
        let mut out: Vec<Option<SrcPos>> = vec![None; keys.len()];
        let (si, pi): (Vec<usize>, Vec<usize>) = (0..keys.len()).partition(|&i| self.in_store(&keys[i]));
        if !si.is_empty() {
            let s = self.store.as_ref().unwrap();
            let ks: Vec<Key> = si.iter().map(|&i| keys[i]).collect();
            let (recs, _) = s.lookup(&ks)?;
            for (&i, r) in si.iter().zip(recs) {
                if let Some(r) = r {
                    let b = s.bucket(keys[i].bucket())?;
                    out[i] = Some(SrcPos {
                        aux: r.aux,
                        moves: r.moves.iter().map(|m| SrcMove {
                            san: b.san(m.san).to_vec(),
                            ply: m.ply,
                            wdb: [m.white_wins, m.draws, m.black_wins],
                        }).collect(),
                    });
                }
            }
        }
        if !pi.is_empty() {
            let Some(p) = &self.parquet else {
                bail!("{}: {} keys in buckets the store does not hold, and no parquet", self.role, pi.len())
            };
            self.from_parquet.fetch_add(pi.len() as u64, std::sync::atomic::Ordering::Relaxed);
            let ks: Vec<Key> = pi.iter().map(|&i| keys[i]).collect();
            let (recs, _) = p.lookup(&ks)?;
            for (&i, r) in pi.iter().zip(recs) {
                if let Some(r) = r {
                    out[i] = Some(SrcPos {
                        aux: r.aux,
                        moves: r.moves.into_iter().map(|(san, ply, w, d, b)| SrcMove { san: san.into_bytes(), ply, wdb: [w, d, b] }).collect(),
                    });
                }
            }
        }
        Ok(out)
    }
}

/// Counts of one source over a board's legal moves (ordered as `legal`), and, for an outcome
/// source, the moves' results.
pub struct Vectors {
    pub games: Vec<f64>,
    pub wdb: Vec<[u64; 3]>,
}

/// Resolve a source's rows on `board`. A SAN naming no legal move is an error: the stored data and
/// the board disagree, and guessing would corrupt every count downstream.
pub fn vectors(src: &Source, board: &Chess, legal: &[Move], pos: Option<&SrcPos>) -> Result<Vectors> {
    let mut v = Vectors { games: vec![0.; legal.len()], wdb: vec![[0; 3]; legal.len()] };
    let Some(pos) = pos else { return Ok(v) };
    for m in &pos.moves {
        let mv = parse_san(board, &m.san)
            .with_context(|| format!("{}: SAN {} is not legal here", src.role, String::from_utf8_lossy(&m.san)))?;
        let code = move_code(mv);
        let i = legal.binary_search_by_key(&code, |x| move_code(*x)).map_err(|_| anyhow::anyhow!("legal list order"))?;
        let g = src.games(m);
        ensure!(g >= 1, "{}: a move row with no games", src.role);
        v.games[i] += g as f64;
        for j in 0..3 {
            v.wdb[i][j] += m.wdb[j];
        }
    }
    Ok(v)
}
