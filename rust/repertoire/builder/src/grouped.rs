//! Immutable full-game partitions for nested policy validation. Rows are sorted
//! by the 128-bit board key, move, assigned group and result. Every terminal
//! outcome has a reserved move code. Only selected groups enter a menu.
use crate::sources::Vectors;
use anyhow::{ensure, Result};
use chess_core::{move_code, shakmaty::Move, Key};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{fs, path::Path, sync::Arc};
type Counts = [u64; 3];
pub type First = Vec<(u16, Counts)>;
#[derive(Deserialize)]
struct Manifest {
    format: String,
    folds: u8,
    games: u64,
    horizon: u8,
    counts: Vec<Counts>,
    mass: Vec<u64>,
    shards: Vec<(u64, u64, String)>,
}
pub struct Games {
    shards: Vec<Vec<u8>>,
    pub folds: u8,
    pub horizon: u8,
    pub counts: Vec<Counts>,
    pub digest: String,
}
#[derive(Clone)]
pub struct View {
    games: Arc<Games>,
    include: u32,
    first: u32,
}
impl Games {
    pub fn open(dir: &Path) -> Result<Arc<Self>> {
        let raw = fs::read(dir.join("manifest.json"))?;
        let m: Manifest = serde_json::from_slice(&raw)?;
        let n = m.folds as usize;
        ensure!(
            m.format == "game-fold-v1"
                && (3..=32).contains(&n)
                && m.shards.len() == 128
                && m.mass.len() == n
                && m.counts.len() == n
                && m.horizon > 0,
            "bad grouped game manifest"
        );
        let mut shards = vec![];
        let mut mass = vec![0u64; n];
        let mut tails = vec![[0u64; 3]; n];
        for (i, (total, records, digest)) in m.shards.iter().enumerate() {
            let data = fs::read(dir.join(format!("{i}.bin")))?;
            ensure!(
                data.len() as u64 == records * 24
                    && format!("{:x}", Sha256::digest(&data)) == *digest,
                "invalid group shard {i}"
            );
            let mut prev = None;
            let mut observed = 0u64;
            for r in data.as_chunks::<24>().0 {
                ensure!(
                    r[0] as usize % 128 == i
                        && (r[18] as usize) < n
                        && r[19] < 3
                        && prev.is_none_or(|q: &[u8]| q < &r[..20]),
                    "invalid grouped row"
                );
                prev = Some(&r[..20]);
                let v = count(r);
                ensure!(v > 0);
                mass[r[18] as usize] += v;
                observed += v;
                if code(r) == u16::MAX {
                    tails[r[18] as usize][r[19] as usize] += v;
                }
            }
            ensure!(observed == *total);
            shards.push(data);
        }
        ensure!(
            mass == m.mass && tails == m.counts && tails.iter().flatten().sum::<u64>() == m.games,
            "terminal or visit counts disagree"
        );
        ensure!(tails.iter().all(|x| x.iter().sum::<u64>() > 0));
        Ok(Arc::new(Self {
            shards,
            folds: m.folds,
            horizon: m.horizon,
            counts: m.counts,
            digest: format!("{:x}", Sha256::digest(&raw)),
        }))
    }
    fn rows(&self, k: Key) -> &[[u8; 24]] {
        let mut prefix = [0u8; 16];
        prefix[..8].copy_from_slice(&k.lo.to_le_bytes());
        prefix[8..].copy_from_slice(&k.hi.to_le_bytes());
        let a = self.shards[prefix[0] as usize % 128].as_chunks::<24>().0;
        let i = a.partition_point(|r| r[..16] < prefix[..]);
        let end = a[i..].partition_point(|r| r[..16] == prefix[..]);
        &a[i..i + end]
    }
    /// Train on K-1 groups. The fitting halves alternate over those remaining.
    /// The omitted group is only scored after exporting the frozen decisions.
    pub fn split(self: &Arc<Self>, held: u8) -> Result<(View, View)> {
        ensure!(
            held < self.folds && self.folds % 2 == 1,
            "use an odd number of groups for balanced inner halves"
        );
        let val = 1u32 << held;
        let mut include = 0;
        let mut first = 0;
        for (j, f) in (0..self.folds).filter(|&f| f != held).enumerate() {
            include |= 1u32 << f;
            if j % 2 == 0 {
                first |= 1u32 << f;
            }
        }
        ensure!(
            include & val == 0
                && (include | val).count_ones() == self.folds as u32
                && first & !include == 0
        );
        Ok((
            View {
                games: self.clone(),
                include,
                first,
            },
            View {
                games: self.clone(),
                include: val,
                first: 0,
            },
        ))
    }
}
fn count(r: &[u8; 24]) -> u64 {
    u32::from_le_bytes(r[20..24].try_into().unwrap()) as u64
}
fn code(r: &[u8; 24]) -> u16 {
    u16::from_le_bytes([r[16], r[17]])
}
impl View {
    pub fn masks(&self) -> (u32, u32) {
        (self.include, self.first)
    }
    fn totals(&self, k: Key, mask: u32) -> First {
        let mut answers: First = vec![];
        for r in self.games.rows(k) {
            if mask & (1u32 << r[18]) == 0 {
                continue;
            }
            let a = code(r);
            if answers.last().is_none_or(|t| t.0 != a) {
                answers.push((a, [0; 3]));
            }
            answers.last_mut().unwrap().1[r[19] as usize] += count(r);
        }
        answers
    }
    pub fn half(&self, k: Key) -> Option<First> {
        (self.first != 0).then(|| self.totals(k, self.first))
    }
    pub fn vectors(&self, k: Key, legal: &[Move]) -> Result<(Vectors, Counts)> {
        let mut v = Vectors {
            games: vec![0.; legal.len()],
            wdb: vec![[0; 3]; legal.len()],
        };
        let mut extra = [0u64; 3];
        for (m, w) in self.totals(k, self.include) {
            if m == u16::MAX {
                extra = w;
                continue;
            }
            let Some(i) = legal.iter().position(|&a| move_code(a) == m) else {
                anyhow::bail!("illegal grouped move at {k:?}");
            };
            v.wdb[i] = w;
            v.games[i] = w.iter().sum::<u64>() as f64;
        }
        Ok((v, extra))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn held_out_results_never_enter_training() {
        let mut shards = vec![vec![]; 128];
        let key = Key { lo: 0, hi: 17 };
        for f in 0u8..5 {
            let mut r = [0u8; 24];
            r[8] = 17;
            r[16] = 5;
            r[18] = f;
            r[19] = f % 3;
            r[20] = 1 << f;
            shards[0].extend(r);
        }
        let g = Arc::new(Games {
            shards,
            folds: 5,
            counts: vec![],
            horizon: 30,
            digest: String::new(),
        });
        for f in 0u8..5 {
            let (a, b) = g.split(f).unwrap();
            let sum = |v: &View| v.totals(key, v.include)[0].1.iter().sum::<u64>();
            assert_eq!(sum(&a), 31 - (1 << f));
            assert_eq!(sum(&b), 1 << f);
            assert!(b.half(key).is_none());
            assert_eq!(a.first.count_ones(), 2);
            assert_eq!(a.include & b.include, 0);
            assert!(a.totals(Key { lo: 0, hi: 18 }, a.include).is_empty());
        }
        assert!(g.split(5).is_err());
    }
}
