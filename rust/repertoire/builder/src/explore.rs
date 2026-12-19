//! Paired exploration during refinement. Replaying books only supplies data;
//! their moves do not restrict the optimizer. All scores use one study price.
use crate::collect::{BookMoves, Expander, Graph, State, CAND, POLICY};
use crate::values::{book_reach, conditional_reach, cross_base, cross_options, priced_pass};
use anyhow::{ensure, Result};
use chess_core::{move_from_code, shakmaty::san::San, Key};
use serde::Serialize;
use std::collections::{BTreeMap, HashSet};

type Frontier = BTreeMap<u32, f64>;
fn offer(dst: &mut Frontier, i: u32, p: f64) {
    if p > 0. {
        dst.entry(i).and_modify(|r| *r = r.max(p)).or_insert(p);
    }
}
fn eligible(g: &Graph, i: usize, flags: u8, code: u16) -> bool {
    let n = &g.nodes[i];
    flags & CAND != 0
        && n.games >= g.book_min_games
        && g.forced.get(&n.key).is_none_or(|&k| k == code)
}

pub fn exclude(g: &mut Graph, from: usize, blocked: &HashSet<(Key, u16)>) {
    if blocked.is_empty() {
        return;
    }
    for n in &mut g.nodes[from..] {
        if n.ours {
            for e in &mut n.edges {
                if blocked.contains(&(n.key, e.code)) {
                    e.flags &= !CAND;
                }
            }
        }
    }
}

#[derive(Serialize, Clone, Debug)]
pub struct OptionScore {
    pub san: String,
    pub net: f64,
    pub games: u32,
    pub expanded: bool,
    pub followed: f64,
    pub unresolved: usize,
}
#[derive(Serialize, Clone, Debug)]
pub struct Rank {
    pub best: Option<String>,
    pub stop: Option<f64>,
    pub options: Vec<OptionScore>,
}
#[derive(Serialize)]
pub struct Comparison {
    pub epd: String,
    pub ply: u8,
    pub reach: f64,
    pub fresh: Option<Rank>,
    pub replay: Option<Rank>,
    pub first: Option<Rank>,
    pub balanced: Rank,
    pub reversed: bool,
    pub late_reversal: bool,
}
#[derive(Serialize)]
pub struct Report {
    pub min_reach: f64,
    pub price: f64,
    pub reference_books: usize,
    pub original_nodes: usize,
    pub replay_nodes: usize,
    pub first_nodes: usize,
    pub final_nodes: usize,
    pub passes: usize,
    pub positions: Vec<Comparison>,
}

#[derive(Serialize, Debug)]
pub struct ExportReview {
    pub epd: String,
    pub ply: u8,
    pub reach: f64,
    pub played: String,
    pub leader: Option<String>,
    pub needs_comparison: bool,
}

impl Report {
    /// A new price or a cumulative restriction can open a new branch. Check
    /// the exported position policy, including transpositions at other plies.
    /// This is a graph diagnostic. It does not replace a legal path audit.
    pub fn review(&self, g: &Graph, book: &BookMoves) -> Vec<ExportReview> {
        let mut out = Vec::new();
        let mut reach = vec![0.; g.nodes.len()];
        reach[0] = 1.;
        for &ix in g.by_ply.iter().flatten() {
            let i = ix as usize;
            let n = &g.nodes[i];
            let r = reach[i];
            if r <= 0. {
                continue;
            }
            if !n.ours {
                for e in &n.edges {
                    if e.flags & POLICY != 0 {
                        reach[e.child as usize] += r * e.p;
                    }
                }
                continue;
            }
            let Some(m) = book.first_at(n.key, n.ply) else {
                continue;
            };
            if let Some(e) = n.edges.iter().find(|e| e.code == m) {
                reach[e.child as usize] += r;
            }
            if r < self.min_reach
                || (n.state != State::Open
                    && n.edges
                        .iter()
                        .filter(|e| eligible(g, i, e.flags, e.code))
                        .take(2)
                        .count()
                        < 2)
            {
                continue;
            }
            let epd = chess_core::maia_epd(&g.board(ix));
            let played = san(g, i, m);
            let comparison = self
                .positions
                .iter()
                .find(|c| c.ply == n.ply && c.epd == epd);
            let missing = comparison.is_none_or(|c| {
                !c.balanced.options.iter().any(|o| o.san == played)
                    || n.edges.iter().any(|e| {
                        eligible(g, i, e.flags, e.code) && coverage(g, e.child as usize, r).2 > 0
                    })
            });
            let leader = comparison.and_then(|c| c.balanced.best.clone());
            if missing || leader.as_deref() != Some(&played) {
                out.push(ExportReview {
                    epd,
                    ply: n.ply,
                    reach: r,
                    played,
                    leader,
                    needs_comparison: missing,
                });
            }
        }
        out
    }
}

fn note_targets(g: &Graph, targets: &mut Frontier, min: f64, reach: impl Fn(usize) -> f64) {
    for (i, n) in g.nodes.iter().enumerate() {
        if n.ours
            && n.state == State::Expanded
            && n.games >= g.book_min_games
            && reach(i) >= min
            && n.edges
                .iter()
                .filter(|e| eligible(g, i, e.flags, e.code))
                .take(2)
                .count()
                == 2
        {
            offer(targets, i as u32, reach(i).min(1.));
        }
    }
}
fn san(g: &Graph, i: usize, code: u16) -> String {
    let b = g.board(i as u32);
    San::from_move(&b, move_from_code(&b, code).unwrap()).to_string()
}

// An opponent reply is material if it meets exactly the graph's two collection floors.
fn material(g: &Graph, r: f64, p: f64) -> bool {
    p > 0. && g.follows(r, p)
}
fn coverage(g: &Graph, c: usize, r: f64) -> (bool, f64, usize) {
    let child = &g.nodes[c];
    if child.state != State::Expanded {
        return (
            child.state != State::Open,
            0.,
            usize::from(child.state == State::Open),
        );
    }
    let mut mass = 0.;
    let mut gaps = child.pending.iter().filter(|p| material(g, r, p.p)).count();
    for e in &child.edges {
        if e.flags & POLICY != 0 && g.nodes[e.child as usize].state != State::Open {
            mass += e.p;
        } else if material(g, r, e.p) {
            gaps += 1;
        }
    }
    (true, mass, gaps)
}
type Ranks = BTreeMap<u32, Rank>;
struct Snapshot {
    ranks: Ranks,
    plan: Vec<i32>,
}

// Use conditional reach throughout this diagnostic. The final optimizer still
// recomputes its own marginal price and reach corrections on the enriched graph.
fn snapshot(g: &Graph, targets: &mut Frontier, min: f64, price: f64) -> Result<Snapshot> {
    let reach = conditional_reach(g);
    let base = cross_base(g);
    let (pass, ca, cb) = priced_pass(g, &base, price, &reach);
    let played = book_reach(g, &pass);
    note_targets(g, targets, min, |i| played[i]);
    let mut ranks = Ranks::new();
    for (&ix, &r) in targets.iter() {
        let i = ix as usize;
        let n = &g.nodes[i];
        let mut options = vec![];
        let mut stop = None;
        let charge = if reach[i] > 0. { price / reach[i] } else { 0. };
        for o in cross_options(g, i, &base.va, &base.vb, &base.v.util, &pass.qa, &pass.qb) {
            if o.id < 0 {
                let k = o.keys(&base.va, &base.vb, &base.v).2;
                if k.is_finite() {
                    stop = Some(k);
                }
                continue;
            }
            let e = &n.edges[o.id as usize];
            let c = e.child as usize;
            let a = ca.get(c).copied().unwrap_or(0.);
            let b = cb.get(c).copied().unwrap_or(0.);
            let net = o.priced_keys(&base.va, &base.vb, &base.v, a, b).2 - charge;
            if !net.is_finite() {
                continue;
            }
            let (expanded, followed, unresolved) = coverage(g, c, r);
            options.push(OptionScore {
                san: san(g, i, e.code),
                net,
                games: e.games,
                expanded,
                followed,
                unresolved,
            });
        }
        options.sort_by(|a, b| b.net.total_cmp(&a.net));
        let best = options.first().map(|x| x.san.clone());
        ranks.insert(
            ix,
            Rank {
                best,
                stop,
                options,
            },
        );
    }
    Ok(Snapshot {
        ranks,
        plan: pass.book_move,
    })
}

fn layer(
    g: &mut Graph,
    exp: &mut dyn Expander,
    front: &Frontier,
    blocked: &HashSet<(Key, u16)>,
) -> Result<usize> {
    let todo: Vec<u32> = front
        .iter()
        .filter_map(|(&i, _)| (g.nodes[i as usize].state == State::Open).then_some(i))
        .collect();
    let old: Vec<_> = front.keys().map(|&i| g.nodes[i as usize].reach).collect();
    for (&i, &p) in front {
        g.nodes[i as usize].reach = p;
    }
    let mut stats = crate::collect::SweepStats::default();
    let mut by_ply = BTreeMap::<u8, Vec<u32>>::new();
    for &i in &todo {
        by_ply.entry(g.nodes[i as usize].ply).or_default().push(i);
    }
    for ids in by_ply.values() {
        g.expand_nodes(exp, ids, &mut stats)?;
    }
    for (&i, r) in front.keys().zip(old) {
        if g.nodes[i as usize].state == State::Expanded {
            stats.followed_later += g.upgrade(i);
        }
        g.nodes[i as usize].reach = r;
    }
    for &i in &todo {
        let x = &mut g.nodes[i as usize];
        if x.ours {
            for e in &mut x.edges {
                if blocked.contains(&(x.key, e.code)) {
                    e.flags &= !CAND;
                }
            }
        }
    }
    Ok(todo.len() + stats.followed_later as usize)
}

// Give every candidate the parent's full reach, even when the initial estimate
// rejected it. Merge duplicate requests by maximum, never by adding the
// probabilities of mutually exclusive study alternatives.
fn expand_candidates(
    g: &mut Graph,
    exp: &mut dyn Expander,
    targets: &Frontier,
    blocked: &HashSet<(Key, u16)>,
    plan: Option<&[i32]>,
) -> Result<usize> {
    let mut next = Frontier::new();
    for (&ix, &r) in targets {
        let i = ix as usize;
        for e in &g.nodes[i].edges {
            if eligible(g, i, e.flags, e.code) {
                offer(&mut next, e.child, r);
            }
        }
    }
    let mut changed = 0;
    for turn in 0..=usize::from(plan.is_some()) {
        changed += layer(g, exp, &next, blocked)?;
        let mut reply = Frontier::new();
        for (&ix, &r) in &next {
            let n = &g.nodes[ix as usize];
            ensure!(n.state != State::Open, "unexpanded candidate");
            for e in &n.edges {
                if e.flags & POLICY != 0 && material(g, r, e.p) {
                    offer(&mut reply, e.child, r * e.p);
                }
            }
        }
        changed += layer(g, exp, &reply, blocked)?;
        for (&ix, &r) in &next {
            ensure!(
                coverage(g, ix as usize, r).2 == 0,
                "unresolved material reply"
            );
        }
        if turn == 0 {
            if let Some(plan) = plan {
                next.clear();
                for (&ix, &r) in &reply {
                    let i = ix as usize;
                    let Some(&j) = plan.get(i) else { continue };
                    if j >= 0 {
                        let e = &g.nodes[i].edges[j as usize];
                        if eligible(g, i, e.flags, e.code) {
                            offer(&mut next, e.child, r);
                        }
                    }
                }
            }
        }
    }
    Ok(changed)
}
fn flipped(prev: Option<&Rank>, after: &Rank) -> bool {
    prev.and_then(|p| p.best.as_ref())
        .zip(after.best.as_ref())
        .is_some_and(|(a, b)| a != b)
}

/// Compare rankings on the fresh graph, after visiting reference policies,
/// after a common reply layer, and after every line's best continuation.
pub fn compare(
    g: &mut Graph,
    exp: &mut dyn Expander,
    refs: &[BookMoves],
    blocked: &HashSet<(Key, u16)>,
    min: f64,
    price: f64,
) -> Result<Report> {
    ensure!(
        min.is_finite() && min > 0. && min <= 1.,
        "invalid comparison reach"
    );
    ensure!(
        exp.reference_mode()
            .is_none_or(|mode| mode == g.relative_reference),
        "incompatible relative gate on a collected graph"
    );
    ensure!(
        price.is_finite() && price >= 0. && !g.discount_future_costs,
        "comparison requires full pricing"
    );
    exclude(g, 0, blocked);
    let mut targets = Frontier::new();
    note_targets(g, &mut targets, min, |i| g.nodes[i].reach);
    let original_nodes = g.nodes.len();
    let mut fresh = snapshot(g, &mut targets, min, price)?.ranks;
    for alt in refs {
        g.sweep_selected(exp, Some(alt))?;
        exclude(g, 0, blocked);
        note_targets(g, &mut targets, min, |i| g.nodes[i].reach);
    }
    let replay_nodes = g.nodes.len();
    let mut replay = snapshot(g, &mut targets, min, price)?.ranks;
    eprintln!(
        "paired exploration: {} decisions after {} policy visits",
        targets.len(),
        refs.len()
    );
    expand_candidates(g, exp, &targets, blocked, None)?;
    let first_nodes = g.nodes.len();
    let mut first = snapshot(g, &mut targets, min, price)?;
    let mut plan = std::mem::take(&mut first.plan);
    let mut passes = 0;
    let balanced = loop {
        passes += 1;
        let changes = expand_candidates(g, exp, &targets, blocked, Some(&plan))?;
        eprintln!(
            "paired pass {passes}: {changes} expansions or reply upgrades, {} nodes",
            g.nodes.len()
        );
        if changes == 0 && !plan.is_empty() {
            // No additional information was required for this pass's best continuations.
            break snapshot(g, &mut targets, min, price)?.ranks;
        }
        ensure!(
            passes < 12,
            "paired exploration did not converge; no book emitted"
        );
        plan = snapshot(g, &mut targets, min, price)?.plan;
    };
    let mut positions = vec![];
    for (ix, last) in balanced {
        let n = &g.nodes[ix as usize];
        ensure!(
            last.options.len()
                == n.edges
                    .iter()
                    .filter(|e| eligible(g, ix as usize, e.flags, e.code))
                    .count(),
            "an eligible move has no finite comparison score at node {ix}"
        );
        ensure!(
            last.options.iter().all(|e| e.unresolved == 0 && e.expanded),
            "coverage check failed"
        );
        let a = fresh.remove(&ix);
        let b = replay.remove(&ix);
        let c = first.ranks.remove(&ix);
        let reversed =
            flipped(a.as_ref(), &last) || flipped(b.as_ref(), &last) || flipped(c.as_ref(), &last);
        let late_reversal = flipped(c.as_ref(), &last);
        positions.push(Comparison {
            epd: chess_core::maia_epd(&g.board(ix)),
            ply: n.ply,
            reach: targets[&ix],
            fresh: a,
            replay: b,
            first: c,
            balanced: last,
            reversed,
            late_reversal,
        });
    }
    Ok(Report {
        min_reach: min,
        price,
        reference_books: refs.len(),
        original_nodes,
        replay_nodes,
        first_nodes,
        final_nodes: g.nodes.len(),
        passes,
        positions,
    })
}
