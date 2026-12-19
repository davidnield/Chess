include!("io.rs");
mod reference;
#[path = "mapped.rs"]
mod subtract;
use keyed_store::{
    eval::EvalLookup,
    format::{decode_pos, skip_pos, Header, IndexEntry},
    PosRec,
};
#[derive(Default, Clone, Copy)]
struct Leaf {
    n: u32,
    s: u32,
    cp: f64,
    m: u32,
}
fn score(r: &PosRec) -> (u32, u32) {
    let mut t = [0; 3];
    if let Some(a) = &r.aux {
        for b in a.counts.chunks_exact(4) {
            for i in 0..3 {
                t[i] += b[i + 1]
            }
        }
    }
    for m in &r.moves {
        t[0] += m.white_wins;
        t[1] += m.draws;
        t[2] += m.black_wins;
    }
    (
        t.iter().sum::<u64>().try_into().unwrap(),
        (t[0] * 2 + t[1]).try_into().unwrap(),
    )
}
fn pop(file: &Path, j: usize, keys: &[(Key, u32)], dst: &mut [Leaf]) -> Result<()> {
    let a = fs::read(file.join(format!("b{j:03}.kst")))?;
    let h = Header::read(&a)?;
    let entry = |b: usize| IndexEntry::read(&a[h.index_offset as usize + 32 * b..]);
    let mut dec = zstd::bulk::Decompressor::new()?;
    let mut raw = vec![];
    let mut rec = PosRec::empty();
    let mut ix = 0;
    let mut b = 0usize;
    let n = h.blocks as usize;
    while ix < keys.len() {
        while b + 1 < n && entry(b + 1).first <= keys[ix].0 {
            b += 1
        }
        let e = entry(b);
        let pos = e.offset as usize;
        let z = &a[pos..pos + e.clen as usize];
        let len = u32::from_le_bytes(z[..4].try_into().unwrap()) as usize;
        raw.resize(len, 0);
        assert_eq!(dec.decompress_to_buffer(&z[4..], &mut raw[..])?, len);
        let mut off = 0;
        let mut last = None;
        let next = if b + 1 < n {
            Some(entry(b + 1).first)
        } else {
            None
        };
        let mut prev = 0;
        while off < len && ix < keys.len() {
            let saved = off;
            let before = last;
            let (key, lo) = skip_pos(&raw, &mut off, last)?;
            last = Some(lo);
            while ix < keys.len() && keys[ix].0 < key {
                ix += 1
            }
            if ix == keys.len() {
                break;
            }
            if keys[ix].0 == key {
                let mut p = saved;
                decode_pos(&raw, &mut p, before, &mut rec)?;
                assert_eq!(rec.key, key);
                let (g, s) = score(&rec);
                let m: u32 = rec.moves.iter().map(|v| v.total() as u32).sum();
                while ix < keys.len() && keys[ix].0 == key {
                    dst[ix].n = g;
                    dst[ix].s = s;
                    dst[ix].m = m;
                    ix += 1
                }
            }
            if ix == keys.len() || next.is_some_and(|k| keys[ix].0 >= k) {
                break;
            }
        }
        b += 1;
        if b == n {
            break;
        }
        if let Some(k) = next {
            while ix < keys.len() && keys[ix].0 < k {
                ix += 1
            }
        }
    }
    Ok(())
}
fn keyarr(x: &[u8]) -> Key {
    Key {
        lo: i64::from_le_bytes(x[..8].try_into().unwrap()),
        hi: i64::from_le_bytes(x[8..16].try_into().unwrap()),
    }
}
fn off(a: &[u8]) -> usize {
    if a[6] == 1 {
        10 + u16::from_le_bytes(a[8..10].try_into().unwrap()) as usize
    } else {
        12 + u32::from_le_bytes(a[8..12].try_into().unwrap()) as usize
    }
}
fn cp(ov: &Path, base: &Path, j: usize, keys: &[(Key, u32)], dst: &mut [Leaf]) -> Result<()> {
    let name = format!("bkt{j:03}.npy");
    let a = fs::read(base.join(&name))?;
    let b = fs::read(ov.join(&name))?;
    let mut r = off(&a);
    let mut s = off(&b);
    for (i, &(k, _)) in keys.iter().enumerate() {
        while r < a.len() && keyarr(&a[r..]) < k {
            r += 19
        }
        while s < b.len() && keyarr(&b[s..]) < k {
            s += 25
        }
        dst[i].cp = if s < b.len() && keyarr(&b[s..]) == k {
            f64::from_le_bytes(b[s + 16..s + 24].try_into().unwrap())
        } else if r < a.len() && keyarr(&a[r..]) == k {
            let v = i16::from_le_bytes(a[r + 16..r + 18].try_into().unwrap());
            if v == i16::MIN {
                f64::NAN
            } else {
                v as f64
            }
        } else {
            f64::NAN
        };
    }
    Ok(())
}
fn main() -> Result<()> {
    let r = recipes("w")?;
    let src = r.population.store.as_ref().unwrap();
    let ov = &r.eval;
    let om = readjson(ov.join("lookup.json"))?;
    let base = Path::new(om["base"]["root"].as_str().unwrap());
    let store = keyed_store::Store::open(src)?;
    let ms: Vec<_> = serde_json::from_value::<Vec<String>>(readjson("remove.json")?)?
        .into_iter()
        .map(|x| reference::Month::open(Path::new(&x)).unwrap())
        .collect();
    let eval = EvalLookup::open(ov)?;
    let t = Instant::now();
    fs::create_dir_all("leaf")?;
    let mut shards: Vec<Vec<(Key, u32)>> = (0..512).map(|_| Vec::with_capacity(430000)).collect();
    for (color, c) in ["w", "b"].into_iter().enumerate() {
        let g = Base::open(c)?;
        ensure!(g.nodes.len() < 1 << 30 && g.edges.len() < 1 << 30);
        let id = (color as u32) << 31;
        let mut n = 0;
        let mut tiny = 0;
        // Only our decision boards lacking results, plus moves omitted by the reply-share rule.
        for (i, x) in g.nodes.iter().enumerate() {
            let p = x.all.trailing_zeros() as usize;
            if ours(g.w, p) {
                if x.n == 0 && x.result.is_nan() {
                    shards[x.key.bucket() as usize].push((x.key, i as u32 | id));
                    n += 1;
                }
            } else {
                if x.range().any(|j| g.edges[j].child == NIL) {
                    let b = g.board(i);
                    assert_eq!(key(&b), x.key);
                    for j in x.range() {
                        let e = g.edges[j];
                        if e.child != NIL {
                            continue;
                        }
                        let k = key(&play(&b, move_from_code(&b, e.code).unwrap()));
                        shards[k.bucket() as usize].push((k, j as u32 | id | 1 << 30));
                        tiny += 1;
                    }
                }
            }
        }
        eprintln!(
            "{c} leaves {n} tiny {tiny} {:.1}s",
            t.elapsed().as_secs_f64()
        );
    }
    subtract::load()?;
    let dir = Path::new("leaf");
    shards
        .into_par_iter()
        .enumerate()
        .with_max_len(1)
        .try_for_each(|(j, mut keys)| -> Result<()> {
            let f = dir.join(format!("{j:03}.bin"));
            if f.exists() {
                return Ok(());
            }
            keys.sort_unstable();
            let mut dst = vec![Leaf::default(); keys.len()];
            pop(src, j, &keys, &mut dst)?;
            for ((k, _), v) in keys.iter().zip(&mut dst) {
                (v.n, v.s) = subtract::leaf(*k, v.n, v.s, v.m);
            }
            cp(ov, base, j, &keys, &mut dst)?;
            let sample: Vec<_> = keys.iter().step_by(48000).map(|x| x.0).collect();
            let vals = eval.lookup(&sample)?;
            let rs = store.lookup(&sample)?.0;
            for (check_ix, ((z, v), r)) in dst.iter().step_by(48000).zip(vals).zip(rs).enumerate() {
                let expected = {
                    let empty = PosRec::empty();
                    let r = r.as_ref().unwrap_or(&empty);
                    let (mut n, mut s) = score(r);
                    let mut moved: u32 = r.moves.iter().map(|m| m.total() as u32).sum();
                    for m in &ms {
                        m.visit(sample[check_ix], |code, h| {
                            for (i, &v) in h.iter().enumerate() {
                                n = n.checked_add(v).unwrap();
                                s = s.checked_add((2 - i as u32 % 3) * v).unwrap();
                                if code != 65535 {
                                    moved = moved.checked_add(v).unwrap()
                                }
                            }
                        });
                    }
                    if moved == 0 {
                        (0, 0)
                    } else {
                        (n, s)
                    }
                };
                assert_eq!((z.n, z.s), expected);
                assert_eq!(z.cp.is_finite().then_some(z.cp), v.map(|x| x.cp));
            }
            for ((k, _), v) in keys.iter().zip(&mut dst) {
                v.cp = patched(*k, v.cp);
            }
            let mut out = Vec::with_capacity(20 * keys.len());
            let mut absent = 0;
            let mut miss = 0;
            for ((k, i), v) in keys.into_iter().zip(dst) {
                absent += (v.n == 0) as usize;
                miss += v.cp.is_nan() as usize;
                put!(out, i, v.n, v.s, v.cp);
            }
            let bytes = zstd::bulk::compress(&out, 1)?;
            let mut a = fs::File::create(f.with_extension("part"))?;
            put!(a, out.len());
            a.write_all(&bytes)?;
            drop(a);
            fs::rename(f.with_extension("part"), &f)?;
            eprintln!(
                "bucket {j} count {} no_rows {absent} missing {miss} checks {} {:.2}s",
                out.len() / 20,
                sample.len(),
                t.elapsed().as_secs_f64()
            );
            Ok(())
        })?;
    Ok(())
}
