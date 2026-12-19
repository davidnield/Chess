//! Pools stored for keyed lookup.
//!
//! One question only: *give me every row for these position keys*. Parquet row groups answer it
//! badly (large groups read most of a bucket per lookup, small ones make thousands of tiny reads
//! that contend inside one process), so a pool is converted once into this format.
//!
//! **Layout.** A store is a directory: `store.json` (kind, source identity, per-bucket counts and
//! sha256) and one file per bucket, `bNNN.kst`, holding that bucket's positions in key order
//! ((lo, hi), as `chess_core::Key` orders them):
//!
//! ```text
//! header (64 B) | block 0 | block 1 | ... | SAN dictionary | block index (32 B per block)
//! ```
//!
//! A **block** is about `TARGET_BLOCK_BYTES` of encoded positions, zstd-compressed, prefixed by
//! its raw length. Each position carries its key, an optional per-position sidecar (`Aux`: the
//! games its moves cannot see) and its moves: SAN (an id into the bucket's dictionary), the ply
//! the pool recorded, and white wins / draws / black wins. Child keys and EPD strings are not
//! stored: the builder holds the parent board, plays the move and hashes the child itself.
//!
//! **Lookup.** The block index (first key, offset, length, positions) is memory-mapped; a key's
//! block is found by binary search, each needed block is decompressed once per call, and keys are
//! answered in the caller's order. `Store::lookup` spreads buckets over a rayon pool.

pub mod convert;
pub mod eval;
pub mod fresh;
pub mod format;
pub mod parquet_lookup;
pub mod reader;
pub mod sum;
pub mod source;
pub mod writer;

pub use format::{Aux, MoveRow, PosRec, AUX_COUNTS};
pub use reader::{Bucket, Store};
pub use writer::{BucketSummary, BucketWriter};
