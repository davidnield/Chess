//! Write a bucket spanning many blocks, read it back in full and by key, present and absent.

use chess_core::Key;
use keyed_store::format::{Aux, MoveRow, PosRec, AUX_COUNTS};
use keyed_store::reader::{Bucket, LookupStats, Store};
use keyed_store::writer::BucketWriter;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn records(bucket: u32, n: usize, rng: &mut Rng) -> Vec<PosRec> {
    let mut keys: Vec<Key> = (0..n)
        .map(|_| {
            let lo = ((rng.next() as i64) & !511) | bucket as i64;
            Key { lo, hi: rng.next() as i64 }
        })
        .collect();
    // a few same-lo twins split by hi, as 64-bit collisions are
    for i in 0..n / 100 {
        keys.push(Key { lo: keys[i].lo, hi: rng.next() as i64 });
    }
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .map(|key| {
            let nm = (rng.next() % 6) as usize;
            let aux = (rng.next() % 3 == 0).then(|| Aux {
                counts: core::array::from_fn(|i| if i % 4 == 0 { rng.next() % 1000 } else { 0 }),
                other_edges: (rng.next() % 9) as u32,
                other_eval: if rng.next() % 2 == 0 { Aux::NO_EVAL } else { [0.1, -3.0, 2.5, 0.4] },
            });
            let moves = (0..nm)
                .map(|j| MoveRow {
                    san: j as u16,
                    ply: (rng.next() % 31) as u8,
                    white_wins: rng.next() % 5,
                    draws: rng.next() % 3,
                    black_wins: if j == 0 { rng.next() >> 24 } else { rng.next() % 7 },
                })
                .collect();
            PosRec { key, aux, moves }
        })
        .collect()
}

#[test]
fn bucket_round_trip_and_lookup() {
    let dir = std::env::temp_dir().join(format!("kst-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut rng = Rng(0x1234_5678_9abc_def1);
    let mut summaries = Vec::new();
    let mut all = Vec::new();
    for bucket in [3u32, 511] {
        let recs = records(bucket, 60_000, &mut rng);
        let path = dir.join(format!("b{bucket:03}.kst"));
        let mut w = BucketWriter::create(&path, bucket, 3).unwrap();
        for s in ["h4", "Na3", "exd8=Q+", "O-O", "Rfe1", "Qh4#"] {
            w.san_id(s.as_bytes()).unwrap();
        }
        for r in &recs {
            w.push(r).unwrap();
        }
        let s = w.finish().unwrap();
        assert!(s.blocks > 10, "test must span many blocks, got {}", s.blocks);
        assert_eq!(s.positions as usize, recs.len());
        // full read-back
        let b = Bucket::open(&path).unwrap();
        let mut i = 0;
        b.for_each(|r| {
            assert_eq!(r, &recs[i]);
            i += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(i, recs.len());
        assert_eq!(b.san(4), b"Rfe1");
        // aux sums
        let mut sums = vec![0u64; AUX_COUNTS];
        for r in &recs {
            if let Some(a) = &r.aux {
                for (t, c) in sums.iter_mut().zip(a.counts.iter()) {
                    *t += c;
                }
            }
        }
        assert_eq!(s.aux_sums, sums);
        // keys out of order and in the wrong bucket are refused
        let mut w = BucketWriter::create(&dir.join("bad.kst"), bucket, 3).unwrap();
        w.push(&recs[5]).unwrap();
        assert!(w.push(&recs[4]).is_err());
        let wrong = PosRec { key: Key { lo: (bucket as i64 + 1) % 512, hi: 0 }, aux: None, moves: vec![] };
        assert!(w.push(&wrong).is_err());
        summaries.push(s);
        all.extend(recs);
    }
    std::fs::write(
        dir.join("store.json"),
        serde_json::to_vec(&serde_json::json!({
            "schema": "keyed-store-v1", "kind": "outcome", "complete": false,
            "source": {}, "buckets": summaries,
        }))
        .unwrap(),
    )
    .unwrap();
    all.sort_by_key(|r| r.key);
    let store = Store::open(&dir).unwrap();
    // every third record, a modified-hi miss beside each, a miss below the first key, a key
    // above the last, duplicates, all shuffled
    let mut want: Vec<(Key, Option<&PosRec>)> = Vec::new();
    for r in all.iter().step_by(3) {
        want.push((r.key, Some(r)));
        let miss = Key { lo: r.key.lo, hi: r.key.hi.wrapping_add(1) };
        let present = all.binary_search_by(|x| x.key.cmp(&miss)).ok().map(|i| &all[i]);
        want.push((miss, present));
    }
    want.push((Key { lo: 3 - 512 * (1 << 40), hi: 0 }, None));
    want.push((Key { lo: i64::MIN + 3, hi: i64::MIN }, None));
    want.push((Key { lo: i64::MAX - 0, hi: i64::MAX }, None));
    want.push((all[10].key, Some(&all[10])));
    let mut x = Rng(99);
    for i in (1..want.len()).rev() {
        want.swap(i, (x.next() % (i as u64 + 1)) as usize);
    }
    let keys: Vec<Key> = want.iter().map(|w| w.0).collect();
    let pool = rayon::ThreadPoolBuilder::new().num_threads(4).build().unwrap();
    let (got, st) = pool.install(|| store.lookup(&keys)).unwrap();
    for ((k, exp), g) in want.iter().zip(got.iter()) {
        assert_eq!(g.as_ref(), *exp, "key {k:?}");
    }
    let present = want.iter().filter(|w| w.1.is_some()).count() as u64;
    assert_eq!(st.hits, present);
    // a key in a bucket this store does not hold is an error, not a miss
    assert!(store.lookup(&[Key { lo: 4, hi: 0 }]).is_err());
    // single-bucket sorted lookup agrees
    let b = store.bucket(3).unwrap();
    let mut ks: Vec<Key> = keys.iter().copied().filter(|k| k.bucket() == 3).collect();
    ks.sort();
    let mut s2 = LookupStats::default();
    let r2 = b.lookup_sorted(&ks, &mut s2).unwrap();
    for (k, r) in ks.iter().zip(r2.iter()) {
        let exp = all.binary_search_by(|x| x.key.cmp(k)).ok().map(|i| &all[i]);
        assert_eq!(r.as_ref(), exp);
    }
    std::fs::remove_dir_all(&dir).ok();
}
