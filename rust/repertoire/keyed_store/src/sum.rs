//! Merge stores that cover disjoint sets of games.
//!
//! A pool with no game floor (min_games 1) is a set of counts per position and move, and each game
//! belongs to one source, so the pool of several sources is their cell-by-cell sum. Per bucket the
//! inputs are merged in key order: a position's moves are matched by SAN as the sources wrote it
//! (white wins / draws / black wins added; the first-reach ply is the minimum, as the explorer merge
//! takes it); its sidecar counts are added. A sidecar's below-floor ("other") evaluation summary
//! cannot be summed, so two inputs carrying one at the same position are refused (min_games-1 pools
//! have none). Only inputs of one kind are summed, and never two OTB "totals" stores of one split.

use crate::format::{Aux, MoveRow, PosRec};
use crate::reader::Bucket;
use crate::writer::{BucketSummary, BucketWriter};
use anyhow::{bail, ensure, Result};
use chess_core::Key;
use std::collections::BTreeMap;
use std::path::Path;

/// One input position, SAN as bytes.
struct Pos {
    aux: Option<Aux>,
    moves: Vec<(Box<[u8]>, u8, [u64; 3])>,
}

#[derive(Default, Debug, Clone, serde::Serialize)]
pub struct SumStats {
    pub positions_in: u64,
    pub positions_out: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub rows_matched: u64,
    pub duplicate_san_in_input: u64,
}

fn add_aux(a: &mut Aux, b: &Aux) -> Result<()> {
    for (x, y) in a.counts.iter_mut().zip(b.counts.iter()) {
        *x += y;
    }
    a.other_edges += b.other_edges;
    let default = |e: &[f64; 4]| e.iter().zip(Aux::NO_EVAL.iter()).all(|(p, q)| p.to_bits() == q.to_bits());
    match (default(&a.other_eval), default(&b.other_eval)) {
        (_, true) => {}
        (true, false) => a.other_eval = b.other_eval,
        (false, false) => bail!("two inputs carry a below-floor eval summary at one position: they cannot be summed"),
    }
    Ok(())
}

/// Sum one bucket of every input into `out` (written to `<out>.tmp`, renamed when complete).
pub fn sum_bucket(inputs: &[&Bucket], out: &Path, bucket: u32, level: i32) -> Result<(BucketSummary, SumStats)> {
    let mut st = SumStats::default();
    let mut all: BTreeMap<Key, Pos> = BTreeMap::new();
    let mut in_games = [0u64; 3];
    let mut in_aux = vec![0u64; crate::format::AUX_COUNTS];
    for b in inputs {
        ensure!(b.id == bucket, "input bucket {} where {bucket} was expected", b.id);
        b.for_each(|r| {
            st.positions_in += 1;
            st.rows_in += r.moves.len() as u64;
            let p = all.entry(r.key).or_insert_with(|| Pos { aux: None, moves: Vec::new() });
            if let Some(x) = &r.aux {
                for (t, c) in in_aux.iter_mut().zip(x.counts.iter()) {
                    *t += c;
                }
            }
            match (&mut p.aux, &r.aux) {
                (Some(a), Some(x)) => add_aux(a, x)?,
                (None, Some(x)) => p.aux = Some(x.clone()),
                _ => {}
            }
            let mut seen: Vec<&[u8]> = Vec::new();
            for m in &r.moves {
                let san = b.san(m.san);
                if seen.contains(&san) {
                    st.duplicate_san_in_input += 1;
                }
                seen.push(san);
                in_games[0] += m.white_wins;
                in_games[1] += m.draws;
                in_games[2] += m.black_wins;
                if let Some(e) = p.moves.iter_mut().find(|e| &*e.0 == san) {
                    e.1 = e.1.min(m.ply);
                    e.2[0] += m.white_wins;
                    e.2[1] += m.draws;
                    e.2[2] += m.black_wins;
                    st.rows_matched += 1;
                } else {
                    p.moves.push((san.into(), m.ply, [m.white_wins, m.draws, m.black_wins]));
                }
            }
            Ok(())
        })?;
    }
    let mut w = BucketWriter::create(out, bucket, level)?;
    let mut rec = PosRec::empty();
    for (k, p) in all {
        rec.key = k;
        rec.aux = p.aux;
        rec.moves.clear();
        for (san, ply, g) in &p.moves {
            let id = w.san_id(san)?;
            rec.moves.push(MoveRow { san: id, ply: *ply, white_wins: g[0], draws: g[1], black_wins: g[2] });
        }
        st.positions_out += 1;
        st.rows_out += rec.moves.len() as u64;
        w.push(&rec)?;
    }
    let s = w.finish()?;
    ensure!(s.row_games == in_games, "bucket {bucket}: {:?} games written, {:?} read", s.row_games, in_games);
    ensure!(s.aux_sums == in_aux,
            "bucket {bucket}: sidecar sums {:?} written, {:?} read", s.aux_sums, in_aux);
    Ok((s, st))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::AUX_COUNTS;

    fn write(path: &Path, recs: &[(Key, Option<[u64; AUX_COUNTS]>, Vec<(&str, u8, [u64; 3])>)]) {
        let mut w = BucketWriter::create(path, 5, 3).unwrap();
        for (k, aux, mv) in recs {
            let moves = mv.iter().map(|(s, ply, g)| MoveRow { san: w.san_id(s.as_bytes()).unwrap(), ply: *ply, white_wins: g[0], draws: g[1], black_wins: g[2] }).collect();
            let aux = aux.map(|c| Aux { counts: c, other_edges: 0, other_eval: Aux::NO_EVAL });
            w.push(&PosRec { key: *k, aux, moves }).unwrap();
        }
        w.finish().unwrap();
    }

    #[test]
    fn sums_disjoint_game_sets() {
        let d = std::env::temp_dir().join(format!("store_sum_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let k = |lo: i64, hi: i64| Key { lo: lo * 512 + 5, hi };
        let mut aux1 = [0u64; AUX_COUNTS];
        aux1[0] = 3;
        aux1[1] = 2;
        aux1[3] = 1;
        write(&d.join("a.kst"), &[
            (k(1, 1), None, vec![("h4", 1, [5, 2, 3]), ("a4", 1, [1, 0, 0])]),
            (k(2, 1), Some(aux1), vec![("Na3", 3, [1, 1, 1])]),
        ]);
        write(&d.join("b.kst"), &[
            (k(1, 1), None, vec![("h4", 1, [1, 1, 1]), ("b4", 1, [0, 0, 2])]),
            (k(2, 1), Some(aux1), vec![("Na3", 2, [0, 1, 0])]),
            (k(3, 0), None, vec![("Rfe1", 9, [1, 0, 0])]),
        ]);
        let (a, b) = (Bucket::open(&d.join("a.kst")).unwrap(), Bucket::open(&d.join("b.kst")).unwrap());
        let (s, st) = sum_bucket(&[&a, &b], &d.join("sum.kst"), 5, 3).unwrap();
        assert_eq!((st.positions_in, st.positions_out, st.rows_matched), (5, 3, 2));
        assert_eq!(s.row_games, [9, 5, 7]);
        let out = Bucket::open(&d.join("sum.kst")).unwrap();
        let mut got = Vec::new();
        out.for_each(|r| {
            let mv: Vec<(String, u8, u64, u64, u64)> = r.moves.iter().map(|m| (String::from_utf8(out.san(m.san).to_vec()).unwrap(), m.ply, m.white_wins, m.draws, m.black_wins)).collect();
            got.push((r.key, r.aux.as_ref().map(|a| a.counts[..4].to_vec()), mv));
            Ok(())
        }).unwrap();
        assert_eq!(got[0].2, vec![("h4".into(), 1, 6, 3, 4), ("a4".into(), 1, 1, 0, 0), ("b4".into(), 1, 0, 0, 2)]);
        assert_eq!(got[1].1, Some(vec![6, 4, 0, 2]));
        assert_eq!(got[1].2, vec![("Na3".into(), 2, 1, 2, 1)]);
        assert_eq!(got[2].2, vec![("Rfe1".into(), 9, 1, 0, 0)]);
        let _ = std::fs::remove_dir_all(&d);
    }
}
