//! Validate and pack outcomes omitted by the edge-only single-file converter.
//! Only positive rows are kept, and matching the full set of keys is mandatory.
use anyhow::{ensure, Context, Result};
use arrow::array::{Array, Int64Array};
use chess_core::{Key, BUCKETS};
use keyed_store::{
    format::AUX_COUNT_NAMES,
    reader::{Store, StoreManifest},
    source::{keys, open_parquet},
    writer::file_sha256,
};
use rayon::prelude::*;
use std::{
    fs,
    io::{BufWriter, Write},
    path::PathBuf,
};
pub struct Pack {
    pub store: PathBuf,
    pub aux: PathBuf,
    pub out: PathBuf,
}
fn check_counts(sums: &[u64; 20], c: &serde_json::Value) -> Result<()> {
    for b in sums.chunks_exact(4) {
        ensure!(b[0] == b[1..].iter().sum::<u64>(), "W/D/L mismatch");
    }
    for (key, v) in [
        ("aux_term_mass", sums[0] + sums[4] + sums[8]),
        ("aux_horizon_mass", sums[12]),
        ("aux_other_mass", sums[16]),
    ] {
        ensure!(c[key].as_u64() == Some(v), "metadata mismatch {key}: {v}");
    }
    Ok(())
}
pub fn write(a: Pack) -> Result<()> {
    ensure!(!a.out.exists(), "output already exists");
    let path = a.store.join("store.json");
    let m: StoreManifest = serde_json::from_slice(&fs::read(&path)?)?;
    ensure!(
        m.complete
            && m.kind == "outcome"
            && m.buckets.len() == BUCKETS as usize
            && m.buckets.iter().all(|b| b.positions_with_aux == 0),
        "requires a complete edge-only outcome store"
    );
    let meta: serde_json::Value =
        serde_json::from_slice(&fs::read(format!("{}.meta.json", a.aux.display()))?)?;
    let parent = a.aux.parent().context("aux parent")?;
    let edge = parent.join(meta["pool_file"].as_str().context("pool_file")?);
    ensure!(
        edge.canonicalize()?
            == PathBuf::from(m.source["path"].as_str().context("source")?).canonicalize()?
            && meta["file"].as_str() == a.aux.file_name().and_then(|f| f.to_str()),
        "wrong auxiliary source for store"
    );
    let store = Store::open(&a.store)?;
    let mut buckets = vec![Vec::<Key>::new(); BUCKETS as usize];
    for b in &m.buckets {
        buckets[b.bucket as usize].reserve_exact(b.positions as usize);
    }
    let mut records = Vec::new();
    let mut sums = [0u64; 20];
    let mut cols = vec!["position_hash"];
    cols.extend(AUX_COUNT_NAMES);
    let mut n = 0u64;
    for batch in open_parquet(&a.aux, &cols, 65536)? {
        let batch = batch?;
        let keys = keys(&batch, "position_hash")?;
        let data = AUX_COUNT_NAMES
            .iter()
            .map(|name| -> Result<_> {
                let col = batch
                    .column_by_name(name)
                    .context("missing count")?
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .context("expected int64")?;
                ensure!(col.null_count() == 0, "null count");
                Ok(col.values())
            })
            .collect::<Result<Vec<_>>>()?;
        for (i, k) in keys.into_iter().enumerate() {
            buckets[k.bucket() as usize].push(k);
            let mut wdb = [0u64; 3];
            for j in (0..20).step_by(4) {
                let row = [data[j][i], data[j + 1][i], data[j + 2][i], data[j + 3][i]];
                if row == [0; 4] {
                    continue;
                }
                ensure!(
                    row.iter().all(|v| *v >= 0)
                        && row[0] as i128 == row[1] as i128 + row[2] as i128 + row[3] as i128,
                    "bad counts at {k:?}"
                );
                for t in 0..4 {
                    sums[j + t] += row[t] as u64;
                }
                for t in 0..3 {
                    wdb[t] += row[t + 1] as u64;
                }
            }
            if wdb != [0; 3] {
                records.push((k, wdb));
            }
            n += 1;
        }
    }
    let c = &meta["counts"];
    ensure!(c["aux_rows"].as_u64() == Some(n), "row count");
    check_counts(&sums, c)?;
    eprintln!(
        "Read {n} keys and {} positive rows. Checking every key against the store.",
        records.len()
    );
    buckets
        .par_iter_mut()
        .enumerate()
        .try_for_each(|(b, rows)| -> Result<()> {
            rows.sort_unstable();
            let mut i = 0;
            store.bucket(b as u32)?.for_each(|r| {
                ensure!(
                    rows.get(i) == Some(&r.key)
                        && r.aux.is_none()
                        && (i == 0 || rows[i - 1] != r.key),
                    "bucket {b} row {i}: unmatched or duplicate key"
                );
                i += 1;
                Ok(())
            })?;
            ensure!(i == rows.len(), "bucket {b}: extra keys");
            Ok(())
        })?;
    let name = a.out.file_name().context("output directory name")?.to_string_lossy();
    let tmp = a.out.with_file_name(format!("{name}.{}.partial", std::process::id()));
    fs::create_dir(&tmp)?;
    let packed = tmp.join("outcomes.bin");
    let mut f = BufWriter::new(fs::File::create(&packed)?);
    for (k, v) in &records {
        for x in [k.lo as u64, k.hi as u64, v[0], v[1], v[2]] {
            f.write_all(&x.to_le_bytes())?;
        }
    }
    f.flush()?;
    drop(f);
    let info = serde_json::json!({"schema":"terminal-wdb-v1","store_sha256":file_sha256(&path)?,"source_sha256":file_sha256(&a.aux)?,"data_sha256":file_sha256(&packed)?,"verified_keys":n,"records":records.len(),"counts":sums});
    fs::write(tmp.join("manifest.json"), serde_json::to_vec_pretty(&info)?)?;
    fs::rename(&tmp, &a.out)?;
    eprintln!("{info}");
    Ok(())
}
#[test]
fn rejects_mismatched_wdb_or_meta() {
    let mut sums = [0u64; 20];
    let c = serde_json::json!({"aux_term_mass":1,"aux_horizon_mass":0,"aux_other_mass":0});
    assert!(check_counts(&sums, &c).is_err());
    sums[0] = 1;
    assert!(check_counts(&sums, &c).is_err());
    sums[2] = 1;
    check_counts(&sums, &c).unwrap();
}
