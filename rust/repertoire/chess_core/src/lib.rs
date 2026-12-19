//! Boards, 128-bit position keys and SAN as the stored data spells it.
//!
//! * **Key.** shakmaty's `Zobrist128` under `EnPassantMode::PseudoLegal`, split into two signed
//!   halves as every pool stores them: `lo` is the polyglot hash (so it buckets and joins exactly
//!   like the 64-bit tables), `hi` the other half. Ordered by (lo, hi), the pools' sort order.
//! * **Bucket.** `lo` mod 512 (Euclidean), the pools' partitioning.
//! * **SAN.** Moves are stored as python-chess printed them (`Nbd7`, `exd8=Q+`, `O-O`). They are
//!   resolved against the board the builder already holds; a SAN that does not name exactly one
//!   legal move is an error, never a guess.
//! * **EPD.** Four fields, ep printed only when the capture is legal (python-chess `board.epd()`).
//!   Parsed for checks against the stored data only: the builder never needs EPD strings.

use shakmaty::{
    fen::{Epd, Fen}, san::SanPlus, uci::UciMove, zobrist::Zobrist128, CastlingMode, Chess,
    EnPassantMode, Move, Position, Role, Square,
};

pub use shakmaty;

pub const BUCKETS: u32 = 512;

/// A 128-bit position key. `Ord` is (lo, hi): the order every pool is sorted in.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Key {
    pub lo: i64,
    pub hi: i64,
}

impl Key {
    #[inline]
    pub fn bucket(self) -> u32 {
        self.lo.rem_euclid(BUCKETS as i64) as u32
    }
}

/// The start position's key (the same constants as rust/explorer_extract).
pub const START_KEY: Key = Key { lo: 5_060_803_636_482_931_868, hi: 4_427_599_749_834_255_219 };

#[inline]
pub fn key(pos: &Chess) -> Key {
    let z: Zobrist128 = pos.zobrist_hash(EnPassantMode::PseudoLegal);
    Key { lo: z.0 as u64 as i64, hi: (z.0 >> 64) as u64 as i64 }
}

/// Resolve a stored SAN on `pos`. `None` if it names no legal move (or is malformed).
#[inline]
pub fn parse_san(pos: &Chess, san: &[u8]) -> Option<Move> {
    let s = SanPlus::from_ascii(san).ok()?;
    s.san.to_move(pos).ok()
}

/// The child position after `m` (which must be legal on `pos`).
#[inline]
pub fn play(pos: &Chess, m: Move) -> Chess {
    let mut c = pos.clone();
    c.play_unchecked(m);
    c
}

/// A position from a stored EPD (python-chess `board.epd()`, four fields).
pub fn from_epd(epd: &str) -> Option<Chess> {
    let e = Epd::from_ascii(epd.as_bytes()).ok()?;
    e.into_position(CastlingMode::Standard).ok()
}

/// The four FEN fields Maia is given: the ep square whenever the last move was a double push
/// (python-chess `fen(en_passant="fen")`).
pub fn maia_epd(pos: &Chess) -> String {
    let fen = Fen::from_position(pos, EnPassantMode::Always).to_string();
    fen.split(' ').take(4).collect::<Vec<_>>().join(" ")
}

/// A legal move as 16 bits: from (6) | to (6) | promotion role (3, 0 = none), castling as the king's
/// standard two-square move. Stable across runs; used as a cache and vector key.
pub fn move_code(m: Move) -> u16 {
    match m.to_uci(CastlingMode::Standard) {
        UciMove::Normal { from, to, promotion } => {
            (u16::from(from) << 9) | (u16::from(to) << 3) | promotion.map_or(0, |r| r as u16)
        }
        _ => unreachable!("a legal chess move is a normal UCI move"),
    }
}

/// Inverse of `move_code` on `pos`: the legal move it names, if any.
pub fn move_from_code(pos: &Chess, code: u16) -> Option<Move> {
    let from = Square::new(u32::from(code >> 9));
    let to = Square::new(u32::from((code >> 3) & 63));
    let promotion = match code & 7 {
        0 => None,
        r => Some(Role::try_from(r as u8).ok()?),
    };
    UciMove::Normal { from, to, promotion }.to_move(pos).ok()
}

/// Every legal move of `pos`, ordered by `move_code` (the order policy vectors use).
pub fn legal_sorted(pos: &Chess) -> Vec<Move> {
    let mut v: Vec<Move> = pos.legal_moves().into_iter().collect();
    v.sort_by_key(|m| move_code(*m));
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_key_and_bucket() {
        let k = key(&Chess::default());
        assert_eq!(k, START_KEY);
        assert_eq!(k.bucket(), (START_KEY.lo.rem_euclid(512)) as u32);
    }

    #[test]
    fn san_as_stored() {
        let pos = Chess::default();
        let m = parse_san(&pos, b"h4").unwrap();
        let after = play(&pos, m);
        assert!(parse_san(&after, b"h5").is_some());
        assert!(parse_san(&after, b"Na3").is_none(), "white move on black's turn");
        // check and mate suffixes are accepted as the data writes them
        let p = from_epd("8/8/8/8/8/5k2/q7/7K b - -").unwrap();
        assert!(parse_san(&p, b"Qg2#").is_some());
        assert!(parse_san(&p, b"Qg2").is_some());
        // ambiguous without disambiguation is refused
        let p = from_epd("4k3/8/8/8/8/8/4K3/R6R w - -").unwrap();
        assert!(parse_san(&p, b"Rd1").is_none());
        assert!(parse_san(&p, b"Rad1").is_some());
    }

    #[test]
    fn maia_epd_and_move_codes() {
        let pos = Chess::default();
        let h4 = parse_san(&pos, b"h4").unwrap();
        let after = play(&pos, h4);
        // the ep square is printed after a double push even when no capture is possible
        assert_eq!(maia_epd(&after), "rnbqkbnr/pppppppp/8/8/7P/8/PPPPPPP1/RNBQKBNR b KQkq h3");
        for p in [pos.clone(), after, from_epd("r3k2r/1P6/8/8/8/8/8/R3K2R w KQkq -").unwrap()] {
            let legal = legal_sorted(&p);
            let mut codes: Vec<u16> = legal.iter().map(|m| move_code(*m)).collect();
            codes.dedup();
            assert_eq!(codes.len(), legal.len(), "codes are distinct");
            for m in &legal {
                assert_eq!(move_from_code(&p, move_code(*m)), Some(*m));
            }
        }
        let p = from_epd("r3k2r/1P6/8/8/8/8/8/R3K2R w KQkq -").unwrap();
        let oo = parse_san(&p, b"O-O").unwrap();
        assert_eq!(move_code(oo), (4 << 9) | (6 << 3), "castling is e1g1");
        assert!(move_from_code(&p, move_code(parse_san(&p, b"bxa8=N").unwrap())).is_some());
    }

    #[test]
    fn epd_round_trip_key() {
        let pos = Chess::default();
        let p = from_epd("rnbqkbnr/pppppppp/8/8/8/8/PPPPPPPP/RNBQKBNR w KQkq -").unwrap();
        assert_eq!(key(&p), key(&pos));
    }
}
