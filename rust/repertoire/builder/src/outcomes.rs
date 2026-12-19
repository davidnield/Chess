//! Sparse W/D/L from validated edge-only stores. Always applied AFTER the raw
//! lookup cache, for hits and misses alike. Merged records are never cached.
use anyhow::{ensure, Context, Result};
use chess_core::Key;
use keyed_store::writer::file_sha256;
use std::{collections::HashMap, path::Path};
pub struct Outcomes {
    pub counts: HashMap<Key, [u64; 3]>,
    pub digest: String,
}
impl Outcomes {
    pub fn open(dir: &Path, store: &Path) -> Result<Self> {
        let m: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("manifest.json"))?)?;
        let path = dir.join("outcomes.bin");
        let digest = file_sha256(&path)?;
        ensure!(
            m["schema"] == "terminal-wdb-v1"
                && m["store_sha256"] == file_sha256(&store.join("store.json"))?
                && m["data_sha256"] == digest,
            "wrong or corrupted outcome pack"
        );
        let n = m["records"].as_u64().context("records")? as usize;
        let data = std::fs::read(path)?;
        ensure!(
            n.checked_mul(40) == Some(data.len()),
            "truncated outcome pack"
        );
        let mut counts = HashMap::with_capacity(n);
        for row in data.chunks_exact(40) {
            let mut it = row
                .chunks_exact(8)
                .map(|v| u64::from_le_bytes(v.try_into().unwrap()));
            let key = Key {
                lo: it.next().unwrap() as i64,
                hi: it.next().unwrap() as i64,
            };
            let wdb = std::array::from_fn(|_| it.next().unwrap());
            ensure!(counts.insert(key, wdb).is_none(), "duplicate outcome key");
        }
        Ok(Self { counts, digest })
    }
}
