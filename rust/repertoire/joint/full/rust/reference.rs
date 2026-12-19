use anyhow::{ensure, Result};
use chess_core::{move_code, shakmaty::Move, Key, START_KEY};
use std::{collections::HashMap, fs, path::Path, sync::OnceLock};
pub struct Month {
    idx: Vec<u64>,
    data: memmap2::Mmap,
    pub month: u32,
    pub games: u64,
}
impl Month {
    pub fn open(p: &Path) -> Result<Self> {
        let r: serde_json::Value = serde_json::from_slice(&fs::read(p.with_extension("json"))?)?;
        let idx: Vec<_> = fs::read(p.with_extension("idx"))?
            .chunks_exact(8)
            .map(|a| u64::from_le_bytes(a.try_into().unwrap()))
            .collect();
        let data = unsafe { memmap2::Mmap::map(&fs::File::open(p.with_extension("bin"))?)? };
        ensure!(
            idx.len() == 1048577
                && idx[0] == 0
                && idx[1048576] == data.len() as u64
                && r["bytes"] == data.len() as u64
        );
        let month = r["month"].as_u64().unwrap() as u32;
        let games = r["games"].as_u64().unwrap();
        let m = Self {
            idx,
            data,
            month,
            games,
        };
        let mut root = [0u64; 3];
        m.visit(START_KEY, |_, h| {
            for i in 0..48 {
                root[i % 3] += h[i] as u64
            }
        });
        for i in 0..3 {
            ensure!(root[i] >= r["scores"][i].as_u64().unwrap());
        }
        eprintln!("loaded {month} {games} root {root:?}");
        Ok(m)
    }
    #[inline]
    pub fn visit(&self, k: Key, mut f: impl FnMut(u16, &[u32; 48])) {
        let low = k.lo as usize & 1048575;
        let b = ((low & 4095) << 8) | (low >> 12);
        let mut a = &self.data[self.idx[b] as usize..self.idx[b + 1] as usize];
        while !a.is_empty() {
            let lo = ((u64::from_le_bytes(a[..8].try_into().unwrap()) << 20) | low as u64) as i64;
            let hi = i64::from_le_bytes(a[6..14].try_into().unwrap());
            a = &a[14..];
            if (lo, hi) > (k.lo, k.hi) {
                return;
            }
            let same = lo == k.lo && hi == k.hi;
            loop {
                let mv = u16::from_le_bytes([a[0], a[1]]);
                let fl = a[2];
                a = &a[3..];
                let l = fl & 127;
                if same {
                    let mut counts = [0; 48];
                    if l < 48 {
                        counts[l as usize] = 1;
                    } else if l < 127 {
                        let step = (l - 48) as usize;
                        for &g in &a[..step] {
                            counts[g as usize] += 1;
                        }
                        a = &a[step..];
                    } else {
                        for x in &mut counts {
                            let mut shift = 0;
                            loop {
                                let c = a[0];
                                a = &a[1..];
                                *x |= ((c & 127) as u32) << shift;
                                if c < 128 {
                                    break;
                                }
                                shift += 7;
                            }
                        }
                    }
                    f(mv, &counts);
                } else if l == 127 {
                    for _ in 0..48 {
                        while a[0] >= 128 {
                            a = &a[1..];
                        }
                        a = &a[1..];
                    }
                } else if l >= 48 {
                    a = &a[(l - 48) as usize..];
                }
                if fl < 128 {
                    break;
                }
            }
            if same {
                return;
            }
        }
    }
}
