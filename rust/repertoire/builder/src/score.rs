//! The referee's valuation of one book.
//!
//! A book is collected on its own graph: from the start, at our positions only the book's move is
//! opened (whatever the gates say, however few games it has); at the opponent's, every reply with
//! share >= `share_floor` and reach * share >= `epsilon` is followed. It is then valued as the
//! builder values books. Books are never collected together: on a shared graph a reply was followed
//! where the reach of every book playing into it cleared epsilon, and a book's stop values changed
//! where another book carried on, so its score depended on the other books in the run.

use crate::collect::{BookMoves, Expander, Graph, State, FULL};
use anyhow::Result;

/// How a graph is collected for scoring (a recipe's population settings).
#[derive(Clone, Copy, Debug)]
pub struct ScoreParams {
    pub our_white: bool,
    pub horizon: u8,
    pub epsilon: f64,
    pub share_floor: f64,
    pub prior_games: f64,
    pub prior_k: f64,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct BookScore {
    pub value: f64,
    /// book moves played at collected positions
    pub played: usize,
    pub outside_core: usize,
    pub nodes: usize,
    pub expanded: u64,
    pub root_off: f64,
    pub seconds: f64,
    /// Sensitivity to missing the next decision and then leaving preparation.
    pub recall: Vec<(f64, f64)>,
    pub first_dropped_reach: f64,
    pub first_unresolved_reply_reach: f64,
    pub first_engine_leaf_reach: f64,
    pub distinct_played: usize,
}

/// A book's value on a graph: its move at every collected position of ours where it has one.
pub fn value_on(
    g: &Graph,
    v: &crate::values::Values,
    by: &BookMoves,
) -> Result<(f64, usize, usize)> {
    let mut moves = Vec::new();
    for (i, n) in g.nodes.iter().enumerate() {
        if n.ours && n.state == State::Expanded {
            if let Some(c) = by.first_at(n.key, n.ply) {
                if n.edges.iter().any(|e| e.code == c && e.flags & FULL != 0) {
                    moves.push((i as u32, c));
                }
            }
        }
    }
    let (value, outside) = crate::optimise::book_value(g, v, &moves)?;
    Ok((value, moves.len() - outside, outside))
}

/// One book collected and valued on its own graph.
pub fn score_book(x: &mut dyn Expander, p: &ScoreParams, by: &BookMoves) -> Result<BookScore> {
    score_with_model(x, p, by, Default::default())
}

/// Explicit variant for recipe-based scoring. Keep the legacy library API stable.
pub fn score_with_model(x: &mut dyn Expander, p: &ScoreParams, by: &BookMoves, model: crate::stop::StopModel) -> Result<BookScore> {
    let mut g = Graph::new(
        x,
        p.our_white,
        p.horizon,
        p.epsilon,
        p.share_floor,
        p.prior_games,
    )?;
    g.stop_model = model;
    g.prior_k = p.prior_k;
    g.scoring = Some(by.clone());
    let sw = g.sweep(x)?;
    let v = crate::values::values(&g);
    let (value, played, outside_core) = value_on(&g, &v, by)?;
    let a = audit(&g, &v, by);
    anyhow::ensure!(
        (a.recall.last().unwrap().1 - value).abs() < 1e-8,
        "direct evaluator disagrees with optimizer"
    );
    Ok(BookScore {
        value,
        played,
        outside_core,
        recall: a.recall,
        first_dropped_reach: a.first_dropped_reach,
        first_unresolved_reply_reach: a.first_unresolved_reply_reach,
        first_engine_leaf_reach: a.first_engine_leaf_reach,
        distinct_played: a.distinct_played,
        nodes: g.nodes.len(),
        expanded: sw.expanded as u64,
        root_off: v.stats.root_off,
        seconds: sw.seconds,
    })
}

#[derive(Default)]
pub struct Audit {
    pub recall: Vec<(f64, f64)>,
    pub first_dropped_reach: f64,
    pub first_unresolved_reply_reach: f64,
    pub first_engine_leaf_reach: f64,
    pub distinct_played: usize,
}

/// Evaluate a fixed book directly in ply order, independently of the DP core.
/// No rerouting of preparation after a miss. Rates are scenarios, not fitted probabilities.
/// The three exposure counters use unnormalized physical path probability.
pub fn audit(g: &Graph, v: &crate::values::Values, by: &BookMoves) -> Audit {
    const R: [f64; 8] = [0., 0.70, 0.80, 0.90, 0.95, 0.98, 0.99, 1.];
    let mut report = Audit::default();
    let mut val = vec![[0.0_f64; R.len()]; g.nodes.len()];
    let mut known = vec![false; g.nodes.len()];
    let mut child = vec![None; g.nodes.len()];
    let mut reach = vec![0.; g.nodes.len()];
    reach[0] = 1.;
    let mut used = std::collections::HashSet::new();
    for layer in &g.by_ply {
        for &id in layer {
            let i = id as usize;
            let x = &g.nodes[i];
            let w = reach[i];
            if x.state == State::Horizon || x.state == State::Open {
                if !known[i] && v.util[i].is_finite() {
                    report.first_engine_leaf_reach += w;
                }
                continue;
            }
            if x.state != State::Expanded {
                continue;
            }
            if x.ours {
                let Some(code) = by.first_at(x.key, x.ply) else {
                    continue;
                };
                let Some(e) = x.edges.iter().find(|e| {
                    e.code == code && e.flags & FULL != 0 && x.games > 0 && v.off[i].is_finite()
                }) else {
                    report.first_dropped_reach += w;
                    continue;
                };
                if w > 0. {
                    used.insert(x.key);
                }
                let c = e.child as usize;
                child[i] = Some(c);
                if !v.off[c].is_finite() {
                    report.first_dropped_reach += w;
                    continue;
                }
                known[c] |= e.games > 0;
                reach[c] += w;
            } else {
                let known_mass = v.unfollowed_known[i]
                    + x.edges
                        .iter()
                        .filter(|e| v.off[e.child as usize].is_finite())
                        .map(|e| e.p)
                        .sum::<f64>();
                if x.has_evidence() {
                    report.first_unresolved_reply_reach += w * (1. - known_mass).max(0.);
                }
                if !x.has_evidence() && !known[i] && v.util[i].is_finite() {
                    report.first_engine_leaf_reach += w;
                }
                for e in &x.edges {
                    let c = e.child as usize;
                    if v.off[c].is_finite() {
                        known[c] |= e.games > 0;
                        reach[c] += w * e.p;
                    }
                }
            }
        }
    }
    report.distinct_played = used.len();
    for layer in g.by_ply.iter().rev() {
        for &id in layer {
            let i = id as usize;
            let x = &g.nodes[i];
            let mut row = [v.off[i]; R.len()];
            if let Some(c) = child[i] {
                for j in 0..R.len() {
                    let next = if val[c][j].is_finite() {
                        val[c][j]
                    } else if v.util[i].is_finite() {
                        v.util[i]
                    } else {
                        v.off[i]
                    };
                    row[j] += R[j] * (next - row[j]);
                }
            } else if !x.ours && x.state == State::Expanded && x.has_evidence() {
                let mut den = v.unfollowed_known[i];
                let mut numer = [v.unfollowed_off[i]; R.len()];
                for e in &x.edges {
                    let c = e.child as usize;
                    if !v.off[c].is_finite() {
                        continue;
                    }
                    den += e.p;
                    for j in 0..R.len() {
                        numer[j] += e.p * val[c][j];
                    }
                }
                if den > 0. {
                    for j in 0..R.len() {
                        row[j] = numer[j] / den;
                    }
                }
            }
            val[i] = row;
        }
    }
    report.recall = R.into_iter().zip(val[0]).collect();
    report
}
