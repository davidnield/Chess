//! Input format per line: eight-character Lichess ID, W/D/B as 0/1/2, SAN movetext.
//! Shard by full position key only after assigning the entire game to one fold.
use anyhow::{ensure, Context, Result};
use chess_core::{key, move_code, parse_san, play, shakmaty::Chess, Key};
use rayon::prelude::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, BufRead, BufWriter, Write},
    path::Path,
    time::Instant,
};
const SHARDS: usize = 128;
const BATCH: usize = 16384;
type Cell = [u8; 20];

fn group(id: &[u8], n: u8, seed: u64) -> u8 {
    let mut sha = Sha256::new();
    sha.update(b"chess-game-fold-v1");
    sha.update(seed.to_le_bytes());
    sha.update(id);
    (u64::from_le_bytes(sha.finalize()[..8].try_into().unwrap()) % u64::from(n)) as u8
}
fn cell(k: Key, code: u16, fold: u8, outcome: u8) -> Cell {
    let mut r = [0; 20];
    r[..8].copy_from_slice(&k.lo.to_le_bytes());
    r[8..16].copy_from_slice(&k.hi.to_le_bytes());
    r[16..18].copy_from_slice(&code.to_le_bytes());
    r[18] = fold;
    r[19] = outcome;
    r
}
fn parse(text: &str, n: u8, seed: u64, horizon: usize) -> Result<([u8; 8], Vec<Cell>)> {
    let mut fields = text.split_whitespace();
    let id: [u8; 8] = fields.next().context("missing ID")?.as_bytes().try_into()?;
    ensure!(id.iter().all(u8::is_ascii_alphanumeric), "invalid game ID");
    let f = group(&id, n, seed);
    let result: u8 = fields.next().context("missing result")?.parse()?;
    ensure!(result < 3, "invalid result");
    let mut pos = Chess::default();
    let mut route = Vec::with_capacity(horizon + 1);
    for token in fields {
        if route.len() == horizon || matches!(token, "1-0" | "0-1" | "1/2-1/2" | "*") {
            break;
        }
        if token.ends_with('.') {
            continue;
        }
        let m = parse_san(&pos, token.trim_end_matches(['!', '?']).as_bytes())
            .context("malformed SAN")?;
        route.push(cell(key(&pos), move_code(m), f, result));
        pos = play(&pos, m);
    }
    ensure!(!route.is_empty(), "game has no opening moves");
    route.push(cell(key(&pos), u16::MAX, f, result));
    Ok((id, route))
}
fn finish(folder: &Path, i: usize) -> Result<(usize, usize, String)> {
    let temp = folder.join(format!("{i}.part"));
    let mut data = fs::read(&temp)?;
    let (r, remainder) = data.as_chunks_mut::<20>();
    ensure!(remainder.is_empty(), "partial input row");
    r.sort_unstable();
    let mut dst = BufWriter::with_capacity(
        1024 * 1024,
        File::create_new(folder.join(format!("{i}.bin")))?,
    );
    let mut h = Sha256::new();
    let mut records = 0;
    for pile in r.chunk_by(|a, b| a == b) {
        let mut item = [0u8; 24];
        item[..20].copy_from_slice(&pile[0]);
        item[20..].copy_from_slice(&u32::try_from(pile.len())?.to_le_bytes());
        dst.write_all(&item)?;
        h.update(item);
        records += 1;
    }
    dst.flush()?;
    dst.get_ref().sync_all()?;
    fs::remove_file(temp)?;
    Ok((r.len(), records, format!("{:x}", h.finalize())))
}
fn main() -> Result<()> {
    let a: Vec<_> = std::env::args().collect();
    ensure!(a.len() == 5, "game_folds NEW_DIRECTORY FOLDS SEED HORIZON");
    let n: u8 = a[2].parse()?;
    let seed: u64 = a[3].parse()?;
    let horizon: usize = a[4].parse()?;
    ensure!(
        (3..=32).contains(&n) && (1..=255).contains(&horizon),
        "fold or horizon count"
    );
    let folder = Path::new(&a[1]);
    fs::create_dir(folder)?;
    let mut outs = (0..SHARDS)
        .map(|i| {
            Ok(BufWriter::with_capacity(
                512 * 1024,
                File::create_new(folder.join(format!("{i}.part")))?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut seen = HashSet::new();
    let mut counts = vec![[0u64; 3]; n as usize];
    let mut mass = vec![0u64; n as usize];
    let mut fingerprint = Sha256::new();
    let mut input = io::stdin().lock().lines();
    let start = Instant::now();
    loop {
        let batch = input.by_ref().take(BATCH).collect::<io::Result<Vec<_>>>()?;
        if batch.is_empty() {
            break;
        }
        let rows = batch
            .par_iter()
            .map(|s| parse(s, n, seed, horizon))
            .collect::<Result<Vec<_>>>()?;
        for (id, route) in rows {
            ensure!(seen.insert(u64::from_le_bytes(id)), "duplicate game ID");
            let f = route[0][18] as usize;
            counts[f][route[0][19] as usize] += 1;
            mass[f] += route.len() as u64;
            fingerprint.update(id);
            for e in route {
                outs[(e[0] as usize) % SHARDS].write_all(&e)?;
            }
        }
        if seen.len() % (32 * BATCH) == 0 {
            eprintln!("games {} {:.1}s", seen.len(), start.elapsed().as_secs_f64());
        }
    }
    ensure!(
        counts.iter().all(|f| f.iter().sum::<u64>() > 0),
        "empty fold"
    );
    let games = seen.len();
    drop(seen);
    for f in &mut outs {
        f.flush()?;
    }
    drop(outs);
    eprintln!("sorting {games} games");
    let runs = (0..SHARDS)
        .into_par_iter()
        .map(|i| finish(folder, i))
        .collect::<Result<Vec<_>>>()?;
    ensure!(runs.iter().map(|v| v.0 as u64).sum::<u64>() == mass.iter().sum::<u64>());
    let summary = json!({"format":"game-fold-v1","seed":seed,"folds":n,"horizon":horizon,"games":games,
        "id_stream_sha256":format!("{:x}",fingerprint.finalize()),"counts":counts,"mass":mass,"shards":runs});
    let path = folder.join("manifest.writing");
    fs::write(&path, serde_json::to_vec_pretty(&summary)?)?;
    fs::rename(path, folder.join("manifest.json"))?;
    eprintln!(
        "published {games} games {:.1}s",
        start.elapsed().as_secs_f64()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn result_and_moves_cannot_change_fold() {
        let (_, a) = parse("AbCd1234 0 1. h3 a6 2. a3 h6", 5, 99, 3).unwrap();
        let (_, b) = parse("AbCd1234 2 1. h4 a5", 5, 99, 3).unwrap();
        assert_eq!(a.len(), 4);
        assert!(a.iter().chain(&b).all(|x| x[18] == a[0][18]));
        assert_eq!(a[3][16..18], [255, 255]);
        assert!(parse("AbCd1234 1 1. h5", 5, 99, 30).is_err());
    }
}
