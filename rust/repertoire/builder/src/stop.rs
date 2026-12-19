//! How to value leaving preparation at a decision with observed results.
use crate::collect::Node;
use crate::fold::{at, Fold};
use crate::values::score_var;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StopModel {
    /// Historical behavior for existing recipes and saved graphs.
    #[default]
    Recursive,
    /// Board outcomes across all move orders, including moves we would not book.
    Board,
}

/// Apply no prior here. The existing key calculation does that once per comparison.
/// Never drop moves because they were filtered, pending, or not expanded.
pub(crate) fn observed(n: &Node, white: bool, f: Fold, fallback: f64) -> (f64, f64) {
    let mut wdb = at(n, u16::MAX, n.extra_wdb, f);
    let mut add = |code, w| {
        let split = at(n, code, w, f);
        for j in 0..3 {
            wdb[j] += split[j];
        }
    };
    for m in &n.edges {
        add(m.code, m.wdb.map(u64::from));
    }
    for m in &n.pending {
        add(m.code, m.wdb.map(u64::from));
    }
    let count = wdb.iter().sum::<u64>();
    debug_assert!(f != Fold::All || count == n.games);
    let points = wdb[if white { 0 } else { 2 }] as f64 + 0.5 * wdb[1] as f64;
    let value = if count == 0 {
        fallback
    } else {
        points / count as f64
    };
    (value, score_var(count as f64))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collect::{Edge, Pending, State};
    use chess_core::Key;
    #[test]
    fn all_moves_terminals_folds_and_color() {
        let mut n = Node::new(Key { lo: 1, hi: 2 }, 4, true, 0., State::Expanded, f64::NAN);
        n.games = 10;
        n.extra_wdb = [1, 1, 0];
        n.edges.push(Edge {
            child: 3,
            code: 1,
            p: 0.3,
            games: 3,
            wdb: [1, 0, 2],
            score: 1. / 3.,
            q: 1.,
            flags: 0,
        });
        n.pending.push(Pending {
            code: 2,
            p: 0.5,
            games: 5,
            wdb: [0, 4, 1],
            score: 0.4,
            flags: 0,
            cp: -900.,
        });
        assert_eq!(observed(&n, true, Fold::All, 0.9), (0.45, score_var(10.)));
        assert_eq!(observed(&n, false, Fold::All, 0.9).0, 0.55);
        n.game_a = Some(vec![(1, [1, 0, 0]), (2, [0, 0, 1]), (u16::MAX, [1, 0, 0])]);
        assert_eq!(observed(&n, true, Fold::A, 0.5).0, 2. / 3.);
        assert_eq!(observed(&n, true, Fold::B, 0.5).0, 2.5 / 7.);
        n.game_a = Some(vec![]);
        assert_eq!(observed(&n, true, Fold::A, 0.61), (0.61, score_var(0.)));
    }
}
