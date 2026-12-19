//! A standard-chess position in 32 bytes, for the graph's per-node boards (shakmaty's `Chess` is
//! 136): the occupied squares, one nibble per piece in square order, the side to move, the
//! castling rights (standard rook squares only), the en-passant square as the last double step
//! left it (`EnPassantMode::Always`, so the unpacked position is the packed one exactly) and the
//! move clocks. Unpacking rebuilds the `Chess` through `from_setup`.

use anyhow::{ensure, Result};
use chess_core::shakmaty::{
    Bitboard, Board, CastlingMode, Chess, Color, EnPassantMode, FromSetup, Piece, Position, PositionError, Role, Setup,
    Square,
};
use std::num::NonZeroU32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Packed {
    occupied: u64,
    /// one nibble per occupied square, ascending: bit 3 white, bits 0-2 the role (1 pawn .. 6 king)
    pieces: [u8; 16],
    /// bit 0 white to move; bits 1-4 castling rights on a1, h1, a8, h8
    flags: u8,
    /// the en-passant square, 64 for none
    ep: u8,
    halfmoves: u16,
    fullmoves: u16,
}

const ROOKS: [Square; 4] = [Square::A1, Square::H1, Square::A8, Square::H8];

impl Packed {
    pub fn pack(pos: &Chess) -> Result<Packed> {
        let s = pos.to_setup(EnPassantMode::Always);
        let occ = s.board.occupied();
        ensure!(occ.count() <= 32, "more than 32 pieces");
        let mut pieces = [0u8; 16];
        for (j, sq) in occ.into_iter().enumerate() {
            let p = s.board.piece_at(sq).expect("occupied");
            let nib = (p.role as u8) | if p.color == Color::White { 8 } else { 0 };
            pieces[j / 2] |= nib << (4 * (j % 2));
        }
        let mut flags = (s.turn == Color::White) as u8;
        let mut rest = s.castling_rights;
        for (j, sq) in ROOKS.iter().enumerate() {
            if s.castling_rights.contains(*sq) {
                flags |= 2 << j;
                rest.discard(*sq);
            }
        }
        ensure!(rest.is_empty(), "castling rights off the standard rook squares");
        Ok(Packed {
            occupied: u64::from(occ),
            pieces,
            flags,
            ep: s.ep_square.map_or(64, |q| q as u8),
            halfmoves: s.halfmoves.min(u16::MAX as u32) as u16,
            fullmoves: s.fullmoves.get().min(u16::MAX as u32) as u16,
        })
    }

    pub fn unpack(&self) -> Chess {
        let mut board = Board::empty();
        for (j, sq) in Bitboard(self.occupied).into_iter().enumerate() {
            let nib = (self.pieces[j / 2] >> (4 * (j % 2))) & 15;
            let role = Role::try_from(nib & 7).expect("packed role");
            let color = if nib & 8 != 0 { Color::White } else { Color::Black };
            board.set_piece_at(sq, Piece { color, role });
        }
        let mut castling = Bitboard::EMPTY;
        for (j, sq) in ROOKS.iter().enumerate() {
            if self.flags & (2 << j) != 0 {
                castling.add(*sq);
            }
        }
        let setup = Setup {
            board,
            promoted: Bitboard::EMPTY,
            pockets: None,
            turn: if self.flags & 1 != 0 { Color::White } else { Color::Black },
            castling_rights: castling,
            ep_square: (self.ep < 64).then(|| Square::new(self.ep as u32)),
            remaining_checks: None,
            halfmoves: self.halfmoves as u32,
            fullmoves: NonZeroU32::new(self.fullmoves.max(1) as u32).unwrap(),
        };
        // positions reached by legal play; the two checks that can refuse an odd legal one are waived
        Chess::from_setup(setup, CastlingMode::Standard)
            .or_else(PositionError::ignore_impossible_check)
            .or_else(PositionError::ignore_too_much_material)
            .expect("a packed position unpacks")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chess_core::{key, legal_sorted, play};

    #[test]
    fn positions_round_trip() {
        // pseudo-random games from the start: every position (castling, en passant,
        // promotions, captures) packs and unpacks to the same setup and key
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut n = 0;
        for _ in 0..200 {
            let mut b = Chess::default();
            for _ in 0..120 {
                let p = Packed::pack(&b).unwrap();
                let u = p.unpack();
                assert_eq!(u.to_setup(EnPassantMode::Always), b.to_setup(EnPassantMode::Always));
                assert_eq!(key(&u), key(&b));
                n += 1;
                let moves = legal_sorted(&b);
                if moves.is_empty() {
                    break;
                }
                b = play(&b, moves[(next() % moves.len() as u64) as usize]);
            }
        }
        assert!(n > 10_000);
        assert_eq!(std::mem::size_of::<Packed>(), 32);
    }
}
