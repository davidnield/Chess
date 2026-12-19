include!("io.rs");
use std::io::BufRead;
use std::path::PathBuf;
// Produce slow counts indexed by the unmodified base graph's reply edge.
fn main() -> Result<()> {
    let root = PathBuf::from(std::env::args().nth(1).unwrap());
    let t = Instant::now();
    for (side, tag) in [("w", 0), ("b", 1)] {
        let dest = root.join(format!("{side}.slow"));
        if dest.is_file() {
            continue;
        }
        std::env::set_var(
            "INPUT_GRAPH",
            std::path::PathBuf::from(std::env::var("CLOCK_BASE")?).join(side),
        );
        let b = Base::open(side)?;
        let mut slow = vec![0u32; b.edges.len()];
        let mut groups = vec![vec![]; 1048576];
        for (i, x) in b.nodes.iter().enumerate() {
            if ours(b.w, x.all.trailing_zeros() as usize)
                || x.len < 2
                || x.result.is_finite()
                || b.edges[x.range()]
                    .iter()
                    .filter(|e| e.n > 0)
                    .take(2)
                    .count()
                    < 2
            {
                continue;
            }
            let l = x.key.lo as usize;
            groups[((l & 4095) << 8) | ((l >> 12) & 255)].push((x.key, i as u32));
        }
        for v in groups.iter_mut() {
            v.sort_unstable();
        }
        for m in 202608..=202611 {
            let p = PathBuf::from(std::env::var("CHESS_CLOCK_INDEX")?).join(m.to_string());
            let load = |name| fs::read(p.with_extension(name));
            let offsets = |s| -> Result<Vec<usize>> {
                Ok(load(s)?
                    .chunks_exact(8)
                    .map(|x| u64::from_le_bytes(x.try_into().unwrap()) as usize)
                    .collect())
            };
            let idx = offsets("idx")?;
            let map = offsets("map")?;
            let data = load("bin")?;
            let sub = load("sub")?;
            ensure!(idx[1048576] == data.len() && map[1048576] == sub.len());
            for (g, v) in groups.iter().enumerate() {
                let a = &data[idx[g]..idx[g + 1]];
                let s = &sub[map[g]..map[g + 1]];
                let (mut i, mut j, mut z) = (0, 0, 0);
                while i < a.len() {
                    let lo = (u64::from_le_bytes(a[i..i + 8].try_into().unwrap()) << 20) as i64
                        | (((g & 255) << 12) | (g >> 8)) as i64;
                    let hi = i64::from_le_bytes(a[i + 6..i + 14].try_into().unwrap());
                    i += 14;
                    let k = Key { lo, hi };
                    while z < v.len() && v[z].0 < k {
                        z += 1
                    }
                    loop {
                        let code = u16::from_le_bytes(a[i..i + 2].try_into().unwrap());
                        let flag = a[i + 2];
                        i += 3;
                        let l = match flag & 127 {
                            0..=47 => 1,
                            127 => {
                                let n =
                                    u32::from_le_bytes(s[j..j + 4].try_into().unwrap()) as usize;
                                j += 4;
                                for _ in 0..48 {
                                    while a[i] >= 128 {
                                        i += 1
                                    }
                                    i += 1
                                }
                                n
                            }
                            n => {
                                let n = n as usize - 48;
                                i += n;
                                n
                            }
                        };
                        if z < v.len() && v[z].0 == k && code != 65535 {
                            let x = b.nodes[v[z].1 as usize];
                            let e = x.range().find(|&e| b.edges[e].code == code).unwrap();
                            slow[e] += s[j..j + l].iter().filter(|&&n| n & 3 != 1).count() as u32;
                        }
                        j += l;
                        if flag < 128 {
                            break;
                        }
                    }
                }
                assert_eq!(i, a.len());
                assert_eq!(j, s.len());
            }
            eprintln!("{side} {m} {:.2}", t.elapsed().as_secs_f64());
        }
        drop(groups);
        let mut seq = Vec::<(u32, [u8; 8], u32)>::new();
        for part in 0..512 {
            let path = root.join(format!("clocks/{part:03}.tsv"));
            while !path.exists() {
                if root.join("pause").is_file() {
                    anyhow::bail!("paused")
                }
                std::thread::sleep(std::time::Duration::from_secs(2));
            }
            seq.clear();
            let z = fs::read_to_string(path)?;
            for line in z.lines() {
                let mut v = line.split('\t');
                let id = v.next().unwrap().parse::<u32>()?;
                if id >> 30 != tag {
                    continue;
                }
                let mut san = [0u8; 8];
                let text = v.next().unwrap().as_bytes();
                san[..text.len()].copy_from_slice(text);
                seq.push((id & 0x3fffffff, san, v.next().unwrap().parse()?));
            }
            seq.sort_unstable_by_key(|e| e.0);
            let mut prev = u32::MAX;
            let mut board = Chess::default();
            for &(i, san, n) in &seq {
                let x = b.nodes[i as usize];
                if i != prev {
                    board = b.board(i as usize);
                    prev = i;
                    assert_eq!(x.key, key(&board));
                    assert_eq!(x.key.bucket(), part);
                }
                let code =
                    move_code(parse_san(&board, san.split(|&z| z == 0).next().unwrap()).unwrap());
                let j = x.range().find(|&j| b.edges[j].code == code).unwrap();
                slow[j] += n;
                ensure!(
                    slow[j] <= b.edges[j].n,
                    "{side} {part} {i} {code} {} > {}",
                    slow[j],
                    b.edges[j].n
                );
            }
            if part % 32 == 0 {
                eprintln!("{side} {part} {:.1}", t.elapsed().as_secs_f64());
            }
        }
        let mut out = BufWriter::new(fs::File::create(dest.with_extension("part"))?);
        let mut sum = 0u64;
        for (j, &x) in slow.iter().enumerate() {
            ensure!(x <= b.edges[j].n);
            sum += x as u64;
            put!(out, x);
        }
        out.flush()?;
        drop(out);
        fs::rename(dest.with_extension("part"), &dest)?;
        eprintln!("{side} ready {sum} {:.1}", t.elapsed().as_secs_f64());
    }
    Ok(())
}
