use super::*;
use std::sync::OnceLock;
struct Data {
    idx: Vec<u64>,
    buf: memmap2::Mmap,
    jump: Vec<u16>,
}
static MONTHS: OnceLock<Vec<Data>> = OnceLock::new();
#[inline]
fn skip(a: &[u8], i: &mut usize) {
    loop {
        let f = a[*i + 2];
        *i += 3;
        let n = f & 127;
        if n == 127 {
            for _ in 0..48 {
                while a[*i] >= 128 {
                    *i += 1;
                }
                *i += 1;
            }
        } else if n >= 48 {
            *i += n as usize - 48
        }
        if f < 128 {
            break;
        }
    }
}
const B: usize = 128;
impl Data {
    fn open(file: &str) -> Result<Self> {
        let p = Path::new(file);
        let h = readjson(p.with_extension("json"))?;
        let idx: Vec<u64> = fs::read(p.with_extension("idx"))?
            .chunks_exact(8)
            .map(|z| u64::from_le_bytes(z.try_into().unwrap()))
            .collect();
        let buf = unsafe { memmap2::Mmap::map(&fs::File::open(p.with_extension("bin"))?)? };
        ensure!(
            buf.len() == h["bytes"].as_u64().unwrap() as usize
                && idx.len() == 1048577
                && idx[0] == 0
                && idx[1048576] == buf.len() as u64
        );
        let mut jump = vec![0u16; 1048576 * B];
        let mut positions = 0u64;
        for (k, v) in jump.chunks_exact_mut(B).enumerate() {
            let a = &buf[idx[k] as usize..idx[k + 1] as usize];
            let mut i = 0;
            let mut j = 0;
            assert!(a.len() < 65536);
            while i < a.len() {
                let t = ((a[i + 5] as usize & 15) ^ 8) * 8 + (a[i + 4] as usize >> 5);
                assert!(j <= t + 1);
                while j <= t {
                    v[j] = i as u16;
                    j += 1;
                }
                i += 14;
                skip(a, &mut i);
                positions += 1;
            }
            assert_eq!(i, a.len());
            v[j..].fill(i as u16);
        }
        assert_eq!(positions, h["positions"].as_u64().unwrap());
        eprintln!(
            "loaded {} positions {} games {}",
            file, positions, h["games"]
        );
        Ok(Self { idx, buf, jump })
    }
    #[inline]
    fn visit(&self, k: Key, mut f: impl FnMut(u16, u32, u32)) {
        let lo = k.lo as u64;
        let b = ((lo as usize & 4095) << 8) | (lo as usize >> 12 & 255);
        let ix = (b * B) + ((lo >> 57) as usize ^ 64);
        let a = &self.buf[self.idx[b] as usize..self.idx[b + 1] as usize];
        let mut i = self.jump[ix] as usize;
        while i < a.len() {
            let x = u64::from_le_bytes(a[i..i + 8].try_into().unwrap()) << 20;
            let y = i64::from_le_bytes(a[i + 6..i + 14].try_into().unwrap());
            i += 14;
            match (x as i64, y).cmp(&((lo & !1048575) as i64, k.hi)) {
                std::cmp::Ordering::Greater => return,
                std::cmp::Ordering::Less => {
                    skip(a, &mut i);
                    continue;
                }
                _ => {}
            }
            loop {
                let mv = u16::from_le_bytes(a[i..i + 2].try_into().unwrap());
                let fl = a[i + 2];
                i += 3;
                let n = fl & 127;
                let mut hist = [0u32; 3];
                if n < 48 {
                    hist[n as usize % 3] = 1;
                } else if n < 127 {
                    for _ in 0..n - 48 {
                        hist[a[i] as usize % 3] += 1;
                        i += 1;
                    }
                } else {
                    for j in 0..48 {
                        let mut d = 0;
                        let mut z = 0;
                        loop {
                            let c = a[i];
                            i += 1;
                            z |= ((c & 127) as u32) << d;
                            if c < 128 {
                                break;
                            }
                            d += 7;
                        }
                        hist[j % 3] += z;
                    }
                }
                f(mv, hist.iter().sum(), 2 * hist[0] + hist[1]);
                if fl < 128 {
                    break;
                }
            }
            return;
        }
    }
}
pub fn load() -> Result<()> {
    let paths: Vec<String> = serde_json::from_value(readjson("remove.json")?)?;
    assert_eq!(paths.len(), 4);
    for (i, m) in paths.iter().enumerate() {
        assert!(m.ends_with(&(202608 + i).to_string()));
    }
    let ms = paths
        .par_iter()
        .map(|s| Data::open(s))
        .collect::<Result<Vec<_>>>()?;
    assert!(MONTHS.set(ms).is_ok());
    Ok(())
}
#[inline]
fn visit(k: Key, mut f: impl FnMut(u16, u32, u32)) {
    for m in MONTHS.get().unwrap() {
        m.visit(k, &mut f);
    }
}
// For a key absent from the >=5 index, any move that could become
// eligible must have at least 6 additional observations.
pub fn need(k: Key) -> bool {
    let mut n = 0;
    visit(k, |mv, g, _| {
        if mv != 65535 {
            n += g
        }
    });
    n >= 6
}
pub fn reduce(k: Key, x: &mut Node, mvs: &mut Vec<(u16, u32, u32, u32)>) {
    visit(k, |mv, n, s| {
        x.n += n;
        x.white2 += s;
        if mv == 65535 {
            x.extra += n;
            x.ext2 += s;
        } else if let Some(t) = mvs.iter_mut().find(|t| t.0 == mv) {
            t.1 += n;
            t.2 += s
        } else {
            mvs.push((mv, n, s, 0))
        }
    });
    assert_eq!(x.n, x.extra + mvs.iter().map(|v| v.1).sum::<u32>());
    assert_eq!(x.white2, x.ext2 + mvs.iter().map(|v| v.2).sum::<u32>());
    if mvs.is_empty() {
        x.n = 0;
        x.white2 = 0;
        x.extra = 0;
        x.ext2 = 0
    }
}
pub fn leaf(k: Key, mut n: u32, mut s: u32, mut moves: u32) -> (u32, u32) {
    visit(k, |mv, g, y| {
        n += g;
        s += y;
        if mv != 65535 {
            moves += g
        }
    });
    if moves == 0 {
        (0, 0)
    } else {
        (n, s)
    }
}
