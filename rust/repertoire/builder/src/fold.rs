//! Two halves of the games (the honest build): every count of results (a move's white
//! wins / draws / black wins, a position's games with no next move) is split into halves A and B
//! as if each game had been assigned to one by a fair coin, deterministically from a salt that
//! names the counts (the position's key and the move). The same counts always split the same way,
//! however the graph reaches them. Splitting aggregate counts reduces direct reuse
//! at a decision. It cannot group observations of a game across positions, and
//! recursively selected continuation values can be correlated across halves.
//! Use independent games to assess the final, frozen policy.

use chess_core::Key;
use std::sync::atomic::{AtomicU64, Ordering};

/// The salt every split mixes in (`Recipe::fold_seed`): another seed deals the games
/// into new halves, so a recipe's choices can be checked on folds that did not pick it. A graph
/// records its seed (`Graph::fold_seed`) and loading it sets this again.
pub const DEFAULT_SEED: u64 = 0x5EED_F01D;
static SEED: AtomicU64 = AtomicU64::new(DEFAULT_SEED);

pub fn set_seed(seed: Option<u64>) {
    SEED.store(seed.unwrap_or(DEFAULT_SEED), Ordering::Relaxed);
}

pub fn seed() -> u64 {
    SEED.load(Ordering::Relaxed)
}

/// Which games a value is computed from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fold {
    All,
    A,
    B,
}

fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The salt of a move's counts at a position (`code` 0xFFFF: the position's games with no next
/// move).
pub fn salt(k: Key, code: u16) -> u64 {
    salt_seeded(seed(), k, code)
}

/// `salt` under a given fold seed.
pub fn salt_seeded(seed: u64, k: Key, code: u16) -> u64 {
    splitmix(splitmix(k.lo as u64 ^ seed) ^ (k.hi as u64).rotate_left(17) ^ ((code as u64) << 48))
}

/// The salt of a position's games with no next move.
pub fn extra_salt(k: Key) -> u64 {
    salt(k, 0xFFFF)
}

/// Binomial(n, 1/2) from a stream of random bits seeded by `seed`: exact (counting coin flips) up
/// to 4096, a rounded normal beyond.
fn half(n: u64, seed: u64) -> u64 {
    if n == 0 {
        return 0;
    }
    if n <= 4096 {
        let mut s = seed;
        let mut left = n;
        let mut a = 0u64;
        while left > 0 {
            s = splitmix(s);
            let take = left.min(64);
            let bits = if take == 64 { s } else { s & ((1u64 << take) - 1) };
            a += bits.count_ones() as u64;
            left -= take;
        }
        return a;
    }
    // Box-Muller from two uniforms
    let u1 = ((splitmix(seed) >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
    let u2 = ((splitmix(seed ^ 0xA5A5) >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
    let z = (-2. * u1.ln()).sqrt() * (2. * std::f64::consts::PI * u2).cos();
    let a = (n as f64 / 2. + z * (n as f64).sqrt() / 2.).round();
    a.clamp(0., n as f64) as u64
}

/// Counts (white wins, draws, black wins) restricted to a fold.
pub fn part(wdb: [u64; 3], salt: u64, f: Fold) -> [u64; 3] {
    if f == Fold::All {
        return wdb;
    }
    let mut a = [0u64; 3];
    for j in 0..3 {
        a[j] = half(wdb[j], splitmix(salt ^ (j as u64 + 1).wrapping_mul(0x9E37_79B9)));
    }
    match f {
        Fold::A => a,
        _ => [wdb[0] - a[0], wdb[1] - a[1], wdb[2] - a[2]],
    }
}

/// Games and our score in counts (NaN with none).
pub fn games_score_our(wdb: [u64; 3], our_white: bool) -> (f64, f64) {
    let n = (wdb[0] + wdb[1] + wdb[2]) as f64;
    if n == 0. {
        return (0., f64::NAN);
    }
    let w = (wdb[0] as f64 + 0.5 * wdb[1] as f64) / n;
    (n, if our_white { w } else { 1. - w })
}

/// Use the pre-aggregation partition for both followed and unfollowed
/// moves. Terminal outcomes use the reserved move code 0xffff.
pub fn at(node: &crate::collect::Node, code: u16, all: [u64; 3], f: Fold) -> [u64; 3] {
    if f == Fold::All { return all; }
    let Some(rows) = node.game_a.as_ref() else {
        return part(all, salt(node.key, code), f)
    };
    let a = rows.iter().find(|x| x.0 == code).map_or([0; 3], |x|x.1);
    let b = std::array::from_fn(|i| all[i].checked_sub(a[i]).expect("invalid assigned counts"));
    if f == Fold::A { a } else { b }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assigned_counts_cover_moves_and_terminal_results() {
        use crate::collect::{Node,State};
        let mut n = Node::new(Key{lo:1,hi:2},0,true,0.,State::Expanded,f64::NAN);
        n.game_a = Some(vec![(7,[0,2,3]), (u16::MAX,[1,1,1])]);
        let total = [3,5,6];
        assert_eq!(at(&n,7,total,Fold::A),[0,2,3]);
        assert_eq!(at(&n,7,total,Fold::B),[3,3,3]);
        assert_eq!(at(&n,99,total,Fold::A),[0;3]);
        assert_eq!(at(&n,u16::MAX,total,Fold::B),[2,4,5]);
        assert_eq!(at(&n,7,total,Fold::All),total);
    }

    #[test]
    fn halves_add_up_are_deterministic_and_fair() {
        let k = Key { lo: 12345, hi: -678 };
        let w = [1000u64, 37, 5_000_000];
        let (a, b) = (part(w, salt(k, 7), Fold::A), part(w, salt(k, 7), Fold::B));
        for j in 0..3 {
            assert_eq!(a[j] + b[j], w[j]);
        }
        assert_eq!(a, part(w, salt(k, 7), Fold::A));
        assert_ne!(salt(k, 7), salt(k, 8));
        // fairness: over many salts a 100-game count splits 50 on average with sd 5
        let xs: Vec<f64> = (0..4000u64).map(|i| part([100, 0, 0], splitmix(i), Fold::A)[0] as f64).collect();
        let m = xs.iter().sum::<f64>() / xs.len() as f64;
        let sd = (xs.iter().map(|x| (x - m).powi(2)).sum::<f64>() / xs.len() as f64).sqrt();
        assert!((m - 50.).abs() < 0.3 && (sd - 5.).abs() < 0.3, "mean {m} sd {sd}");
        // the normal branch too
        let ys: Vec<f64> = (0..4000u64).map(|i| part([1_000_000, 0, 0], splitmix(i), Fold::A)[0] as f64).collect();
        let m = ys.iter().sum::<f64>() / ys.len() as f64;
        let sd = (ys.iter().map(|x| (x - m).powi(2)).sum::<f64>() / ys.len() as f64).sqrt();
        assert!((m - 500_000.).abs() < 30. && (sd - 500.).abs() < 30., "mean {m} sd {sd}");
    }
}
