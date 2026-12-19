//! The eval reader on synthetic lookups: a base of 512 buckets and an overlay over it.

use chess_core::Key;
use keyed_store::eval::{EvalLookup, MISSING};
use std::path::Path;

fn npy(path: &Path, descr: &str, rows: &[(Key, Vec<u8>)]) {
    let mut h = format!("{{'descr': {descr}, 'fortran_order': False, 'shape': ({},), }}", rows.len());
    while (10 + h.len() + 1) % 64 != 0 {
        h.push(' ');
    }
    h.push('\n');
    let mut b = b"\x93NUMPY\x01\x00".to_vec();
    b.extend_from_slice(&(h.len() as u16).to_le_bytes());
    b.extend_from_slice(h.as_bytes());
    for (k, v) in rows {
        b.extend_from_slice(&k.lo.to_le_bytes());
        b.extend_from_slice(&k.hi.to_le_bytes());
        b.extend_from_slice(v);
    }
    std::fs::write(path, b).unwrap();
}

fn base_row(cp: i16, src: u8) -> Vec<u8> {
    let mut v = cp.to_le_bytes().to_vec();
    v.push(src);
    v
}

fn over_row(cp: f64, src: u8) -> Vec<u8> {
    let mut v = cp.to_le_bytes().to_vec();
    v.push(src);
    v
}

#[test]
fn base_and_overlay() {
    let root = std::env::temp_dir().join(format!("evl-test-{}", std::process::id()));
    let (base, over) = (root.join("base"), root.join("over"));
    std::fs::create_dir_all(&base).unwrap();
    std::fs::create_dir_all(&over).unwrap();
    let k = |lo: i64, hi: i64| Key { lo, hi };
    // bucket 7: three keys, two sharing lo; one row with no value
    let b7 = vec![
        (k(-1024 * 512 + 7, 5), base_row(-55, 2)),
        (k(7, -3), base_row(MISSING, 2)),
        (k(7, 9), base_row(120, 1)),
        (k(512 * 1000 + 7, 0), base_row(2000, 3)),
    ];
    let base_descr = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<i2'), ('source', '|u1')]";
    let mut buckets = serde_json::Map::new();
    for b in 0..512 {
        let rows: Vec<(Key, Vec<u8>)> = if b == 7 { b7.clone() } else { vec![] };
        let name = format!("bkt{b:03}.npy");
        npy(&base.join(&name), base_descr, &rows);
        buckets.insert(name, serde_json::json!({"rows": rows.len()}));
    }
    std::fs::write(base.join("lookup.json"), serde_json::to_vec(&serde_json::json!({
        "schema": "eval-lookup-128-v1", "buckets": buckets})).unwrap()).unwrap();
    let lk = EvalLookup::open(&base).unwrap();
    let q = vec![k(7, 9), k(7, 10), k(7, -3), k(-1024 * 512 + 7, 5), k(8, 0), k(512 * 1000 + 7, 0)];
    let r = lk.lookup(&q).unwrap();
    assert_eq!(r[0].map(|e| (e.cp, e.source)), Some((120.0, 1)));
    assert_eq!(r[1], None);
    assert_eq!(r[2], None, "a stored -32768 is no value");
    assert_eq!(r[3].map(|e| e.cp), Some(-55.0));
    assert_eq!(r[4], None);
    assert_eq!(r[5].map(|e| e.source), Some(3));

    // overlay: replaces bucket 7's (7, 9) and adds (7, 10); refuses to touch a terminal
    let over_descr = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<f8'), ('source', '|u1')]";
    npy(&over.join("bkt007.npy"), over_descr, &[(k(7, 9), over_row(33.5, 6)), (k(7, 10), over_row(-7.25, 7))]);
    let write_over = |rows: usize| {
        std::fs::write(over.join("lookup.json"), serde_json::to_vec(&serde_json::json!({
            "schema": "eval-lookup-128-score-overlay-v1", "policy": "cloud-nnue-auxiliary-score-334-v1",
            "complete": true, "base": {"root": base.display().to_string()},
            "buckets": {"bkt007.npy": {"rows": rows}}})).unwrap()).unwrap();
    };
    write_over(2);
    let ov = EvalLookup::open(&over).unwrap();
    let r = ov.lookup(&q).unwrap();
    assert_eq!(r[0].map(|e| (e.cp, e.source)), Some((33.5, 6)));
    assert_eq!(r[1].map(|e| e.cp), Some(-7.25));
    assert_eq!(r[3].map(|e| e.cp), Some(-55.0), "base values stay where the overlay has none");
    assert_eq!(r[5].map(|e| e.source), Some(3));
    // a terminal override is refused (Windows cannot rewrite a mapped file: drop the lookup first)
    drop(ov);
    npy(&over.join("bkt007.npy"), over_descr, &[(k(512 * 1000 + 7, 0), over_row(1.0, 6))]);
    write_over(1);
    let bad = EvalLookup::open(&over).unwrap();
    assert!(bad.lookup(&q).is_err());
    drop(bad);
    // a row count that disagrees with the manifest is refused
    write_over(2);
    let bad = EvalLookup::open(&over).unwrap();
    assert!(bad.lookup(&q).is_err());
    std::fs::remove_dir_all(&root).ok();
}

/// Many rows per bucket: keys in every segment, at and around the fences, and misses between
/// them; the fence index is saved, reused, and rebuilt when its bucket file changes.
#[test]
fn segments_and_the_saved_fence_index() {
    let root = std::env::temp_dir().join(format!("evl-fence-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let base = root.join("lk");
    std::fs::create_dir_all(&base).unwrap();
    let base_descr = "[('lo', '<i8'), ('hi', '<i8'), ('cp', '<i2'), ('source', '|u1')]";
    // bucket 3: 5,000 keys lo = 3 + 512 * 2i (hi alternating), so lo + 512 is always missing
    let n = 5000i64;
    let rows: Vec<(Key, Vec<u8>)> = (0..n).map(|i| (Key { lo: 3 + 512 * 2 * i, hi: i % 2 }, base_row((i % 1000) as i16, 1))).collect();
    let write = |rows: &[(Key, Vec<u8>)]| {
        let mut buckets = serde_json::Map::new();
        for b in 0..512 {
            let name = format!("bkt{b:03}.npy");
            let r: &[(Key, Vec<u8>)] = if b == 3 { rows } else { &[] };
            npy(&base.join(&name), base_descr, r);
            buckets.insert(name, serde_json::json!({"rows": r.len()}));
        }
        std::fs::write(base.join("lookup.json"), serde_json::to_vec(&serde_json::json!({
            "schema": "eval-lookup-128-v1", "buckets": buckets})).unwrap()).unwrap();
    };
    write(&rows);
    let check = |rows: &[(Key, Vec<u8>)]| {
        let lk = EvalLookup::open(&base).unwrap();
        let mut q: Vec<Key> = rows.iter().map(|r| r.0).collect();
        q.extend((0..n).map(|i| Key { lo: 3 + 512 * (2 * i + 1), hi: 0 })); // between rows
        q.push(Key { lo: rows[0].0.lo - 512, hi: 0 }); // below the first key
        q.push(Key { lo: rows[0].0.lo, hi: 7 }); // right lo, wrong hi
        q.reverse(); // the caller's order is kept whatever it is
        let r = lk.lookup(&q).unwrap();
        let want: std::collections::HashMap<Key, i16> = rows.iter().map(|(k, v)| (*k, i16::from_le_bytes([v[0], v[1]]))).collect();
        for (k, e) in q.iter().zip(&r) {
            assert_eq!(e.map(|e| e.cp as i16), want.get(k).copied(), "key {k:?}");
        }
    };
    check(&rows);
    let fences = root.join("lk.fences").join("bkt003.npy.fences");
    assert!(fences.exists(), "the fence index is saved beside the lookup");
    let saved = std::fs::metadata(&fences).unwrap().modified().unwrap();
    check(&rows); // reused
    assert_eq!(std::fs::metadata(&fences).unwrap().modified().unwrap(), saved);
    // the same number of rows with other keys: the saved index no longer matches and is rebuilt
    std::thread::sleep(std::time::Duration::from_millis(20));
    let rows2: Vec<(Key, Vec<u8>)> = (0..n).map(|i| (Key { lo: 3 + 512 * (2 * i + 1), hi: 5 }, base_row(7, 2))).collect();
    write(&rows2);
    check(&rows2);
    std::fs::remove_dir_all(&root).ok();
}
