//! Pieces shared by the converters: checking positions against the stored data, and turning a
//! position's source rows into store moves.

use crate::format::{MoveRow, PosRec};
use crate::source::EdgeRow;
use crate::writer::BucketWriter;
use anyhow::{ensure, Result};
use chess_core::{from_epd, key, parse_san, play};
use serde::Serialize;

#[derive(Default, Debug, Serialize, Clone)]
pub struct Checks {
    pub positions_checked: u64,
    pub moves_checked: u64,
    pub epd_key_mismatch: u64,
    pub epd_parse_fail: u64,
    pub epd_differs_within_parent: u64,
    pub san_unresolved: u64,
    pub child_key_mismatch: u64,
    pub examples: Vec<String>,
}

/// Every row of one position (all carrying EPD and child key): the EPD hashes to the key, every SAN
/// names a legal move, and that move's child hashes to the stored child.
pub fn check_position(rows: &[EdgeRow], c: &mut Checks) {
    let epd = rows[0].epd.as_deref().unwrap();
    if rows.iter().any(|r| r.epd.as_deref() != Some(epd)) {
        c.epd_differs_within_parent += 1;
    }
    c.positions_checked += 1;
    let Some(pos) = from_epd(epd) else {
        c.epd_parse_fail += 1;
        if c.examples.len() < 20 {
            c.examples.push(format!("unparsable EPD {epd}"));
        }
        return;
    };
    if key(&pos) != rows[0].key {
        c.epd_key_mismatch += 1;
        if c.examples.len() < 20 {
            c.examples.push(format!("EPD {epd} hashes to {:?}, stored {:?}", key(&pos), rows[0].key));
        }
    }
    for r in rows {
        c.moves_checked += 1;
        match parse_san(&pos, r.san.as_bytes()) {
            None => {
                c.san_unresolved += 1;
                if c.examples.len() < 20 {
                    c.examples.push(format!("SAN {} unresolved on {epd}", r.san));
                }
            }
            Some(m) => {
                if Some(key(&play(&pos, m))) != r.child {
                    c.child_key_mismatch += 1;
                    if c.examples.len() < 20 {
                        c.examples.push(format!("{epd} {}: child {:?}, stored {:?}", r.san, key(&play(&pos, m)), r.child));
                    }
                }
            }
        }
    }
}

/// The position's rows as store moves (SAN through the bucket dictionary); a repeated SAN is an error.
pub fn push_moves(w: &mut BucketWriter, rows: &[EdgeRow], rec: &mut PosRec) -> Result<()> {
    rec.moves.clear();
    for r in rows {
        ensure!((0..=255).contains(&r.ply), "ply {} out of range", r.ply);
        rec.moves.push(MoveRow {
            san: w.san_id(r.san.as_bytes())?,
            ply: r.ply as u8,
            white_wins: r.w as u64,
            draws: r.d as u64,
            black_wins: r.b as u64,
        });
    }
    let mut sans: Vec<u16> = rec.moves.iter().map(|m| m.san).collect();
    sans.sort_unstable();
    ensure!(sans.windows(2).all(|x| x[0] != x[1]), "duplicate move at {:?}", rec.key);
    Ok(())
}
