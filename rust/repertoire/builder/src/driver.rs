//! The build loop: sweep, value, open the candidates worth exploring, repeat; then the budget
//! optimiser.
//!
//! Each round:
//! 1. `sweep`: reaches from the root, expanding what they call for;
//! 2. values (`values`);
//! 3. at every reached position of ours with enough games (`Recipe::book_min_games`), every
//!    admitted candidate not yet opened whose value is within `ExploreRecipe::margin` of the
//!    position's best option (stopping included) is opened: its line is then collected at the
//!    position's whole reach, so the book's alternatives are compared on explored lines, not only
//!    on the results of the games that played them;
//! 4. when nothing is opened the build has converged and the optimiser chooses the book.
//!
//! An unopened candidate keeps a real value (its games' results): booking one means playing it
//! and leaving the book, which the optimiser may do.

use crate::collect::{Expander, ExploreRecipe, Graph, State, CAND, FULL};
use crate::optimise::{optimise, OptParams, OptResult};
use crate::fold::Fold;
use crate::values::{cross_values, values, values_with, Carry, ValueOpts, Values};
use serde::Deserialize;

/// How the build chooses and values (the overfitting experiments).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// all the games; choices on selection keys, raw values carried up
    #[default]
    Raw,
    /// choose on half A (keys carried up), value on half B
    Honest,
    /// all the games; the chosen option's key (posterior mean) carried up
    Shrunk,
    /// cross-fitted: half A's choice valued on B and B's on A (`values::cross_values`); the
    /// optimiser books only those choices, deciding where to stop
    Cross,
}
use anyhow::Result;
use serde::Serialize;
use std::time::Instant;

#[derive(Clone, Debug)]
pub struct BuildParams {
    pub explore: ExploreRecipe,
    pub opt: OptParams,
    pub mode: Mode,
    /// cross mode: choose the moves at the price per move that books the budget (`priced_choice`)
    pub priced: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct Round {
    pub round: usize,
    pub nodes: usize,
    pub reached: u64,
    pub expanded: u64,
    pub new_nodes: u64,
    pub opened: usize,
    pub root_off: f64,
    pub root_attain: f64,
    pub book_value: Option<f64>,
    /// the honest build: the book's value on half B (and on all the games)
    pub book_value_b: Option<f64>,
    pub book_value_all: Option<f64>,
    pub book_moves: Option<usize>,
    pub seconds_sweep: f64,
    pub seconds_values: f64,
    pub seconds_opt: f64,
}

pub struct Built {
    pub rounds: Vec<Round>,
    pub values: Values,
    pub book: OptResult,
    pub converged: bool,
    /// the honest build: the chosen book's value on half B, and on all the games
    pub value_b: Option<f64>,
    pub value_all: Option<f64>,
    /// the priced cross choice's price per move (root value), when used
    pub price: Option<f64>,
}

/// The values a round works with: the choosing values (half A, keys carried, with `honest`; all
/// the games otherwise), which exploration also uses, and with `honest` the reported values (half
/// B following A's choices).
fn round_values(g: &Graph, mode: Mode) -> (Values, Option<Values>) {
    match mode {
        Mode::Raw => (values(g), None),
        Mode::Shrunk => (values_with(g, ValueOpts { fold: Fold::All, carry: Carry::Shrunk, policy: None }), None),
        Mode::Cross => (cross_values(g), None),
        Mode::Honest => {
            let va = values_with(g, ValueOpts { fold: Fold::A, carry: Carry::Shrunk, policy: None });
            let vh = values_with(g, ValueOpts { fold: Fold::B, carry: Carry::Raw, policy: Some(&va.choice) });
            (va, Some(vh))
        }
    }
}

/// The optimiser on the round's values, and with `honest` the book's value on half B and on all.
/// The price per move at which the priced cross choices book about `budget` moves (distinct
/// positions, `pass_book_size`): the lowest price whose choices book at most the budget, found by
/// doubling then bisecting on a log scale. 0 when even price 0 books no more.
///
/// A booked move costs `price / reach` at its node. `reach` starts as `conditional_reach` (one
/// route in) and is then raised, for `REACH_ROUNDS` rounds, to the reach the chosen book actually
/// gives each node (`book_reach`, every route summed): one route in undercounts positions that
/// booked lines transpose into and overcharged them.
pub fn find_price(g: &Graph, budget: i64) -> (f64, crate::values::CrossPass) {
    use crate::values::{book_reach, conditional_reach, cross_base};
    const REACH_ROUNDS: usize = 3;
    let base = cross_base(g);
    let cond = conditional_reach(g);
    let mut reach = cond.clone();
    let mut out = search_price(g, &base, &reach, budget);
    for _ in 0..REACH_ROUNDS {
        if out.0 == 0. {
            break;
        }
        let actual = book_reach(g, &out.1);
        for (r, (&c, &a)) in reach.iter_mut().zip(cond.iter().zip(&actual)) {
            *r = c.max(a);
        }
        out = search_price(g, &base, &reach, budget);
    }
    out
}

fn search_price(g: &Graph, base: &crate::values::CrossBase, reach: &[f64], budget: i64) -> (f64, crate::values::CrossPass) {
    use crate::values::{cross_pass, pass_book_size};
    let size = |p: f64| {
        let pass = cross_pass(g, base, p, reach);
        (pass_book_size(g, &pass) as i64, pass)
    };
    let (n0, pass0) = size(0.);
    if n0 <= budget {
        return (0., pass0);
    }
    // lo books more than the budget, hi at most the budget
    let (mut lo, mut hi) = (0f64, 1e-7);
    while size(hi).0 > budget {
        lo = hi;
        hi *= 4.;
        if hi > 1. {
            break;
        }
    }
    for _ in 0..30 {
        let mid = if lo > 0. { (lo * hi).sqrt() } else { hi / 4. };
        if size(mid).0 > budget {
            lo = mid;
        } else {
            hi = mid;
        }
        if lo > 0. && hi / lo < 1.01 {
            break;
        }
    }
    // the lowest price whose choices fit in the budget: a cheaper one chooses lines for a bigger
    // book (a move that pays only with a follow-up the budget cannot hold); the optimiser fills
    // what is left of the budget with each node's best move at this price (`book_move`)
    let (_, pass) = size(hi);
    (hi, pass)
}

/// The price per move for the priced choice: what one more move is worth in the unpriced book at
/// the budget (its value at 1.25 x the budget, at least one move more, less its value at the budget, per move), and the cross
/// pass at that price, with reach raised to the book's own as in `find_price`.
///
/// The optimiser enforces the budget independently of the price estimate.
pub fn marginal_price(g: &Graph, va: &Values, opt: &OptParams) -> Result<(f64, crate::values::CrossPass)> {
    use crate::values::{book_reach, conditional_reach, cross_base, cross_pass};
    let mut within: std::collections::HashMap<u32, u16> = std::collections::HashMap::new();
    for (i, x) in g.nodes.iter().enumerate() {
        let j = va.choice[i];
        if x.ours && j >= 0 && (j as usize) < x.edges.len() {
            within.insert(i as u32, x.edges[j as usize].code);
        }
    }
    let within = std::sync::Arc::new(within);
    let vall = values(g);
    let b1 = (((opt.budget as f64) * 1.25).round() as i64).max(opt.budget + 1);
    let r0 = optimise(g, &vall, &OptParams { within: Some(within.clone()), ..opt.clone() })?;
    let r1 = optimise(g, &vall, &OptParams { within: Some(within), budget: b1, ..opt.clone() })?;
    let price = ((r1.value - r0.value) / (b1 - opt.budget).max(1) as f64).max(0.);
    let base = cross_base(g);
    let cond = conditional_reach(g);
    let mut reach = cond.clone();
    let mut pass = cross_pass(g, &base, price, &reach);
    for _ in 0..3 {
        let actual = book_reach(g, &pass);
        for (r, (&c, &a)) in reach.iter_mut().zip(cond.iter().zip(&actual)) {
            *r = c.max(a);
        }
        pass = cross_pass(g, &base, price, &reach);
    }
    Ok((price, pass))
}

/// Choose the book on an explored graph (`build`'s last step; `book --cross` on a saved graph).
/// Returns the book, the honest values on half B and all games, and the price when priced.
pub fn choose(g: &Graph, va: &Values, mode: Mode, opt: &OptParams, priced: bool) -> Result<(OptResult, Option<f64>, Option<f64>, Option<f64>)> {
    match mode {
        Mode::Raw => return Ok((optimise(g, va, opt)?, None, None, None)),
        Mode::Shrunk => return Ok((optimise(g, va, &OptParams { shrunk_values: true, ..opt.clone() })?, None, None, None)),
        Mode::Cross if priced => {
            // the moves chosen at the price that books the budget (each node's best move when
            // booking one, so the optimiser still decides coverage), on the all-games values;
            // only where the unpriced cross-fit books a move (`va.choice`): offering a move where
            // it would stop let the optimiser book what the cross-fit rejected on in-sample values
            // At price 0
            // this is the unpriced book exactly.
            let (price, pass) = marginal_price(g, va, opt)?;
            let mut within: std::collections::HashMap<u32, u16> = std::collections::HashMap::new();
            for (i, x) in g.nodes.iter().enumerate() {
                let j = pass.book_move[i];
                if x.ours && va.choice[i] >= 0 && j >= 0 && (j as usize) < x.edges.len() {
                    within.insert(i as u32, x.edges[j as usize].code);
                }
            }
            let vall = values(g);
            let res = optimise(g, &vall, &OptParams { within: Some(std::sync::Arc::new(within)), ..opt.clone() })?;
            return Ok((res, None, None, Some(price)));
        }
        Mode::Cross => {
            // the optimiser books only the cross-fitted choices (where to stop is still its
            // decision), on the all-games values
            let mut within: std::collections::HashMap<u32, u16> = std::collections::HashMap::new();
            for (i, x) in g.nodes.iter().enumerate() {
                let j = va.choice[i];
                if x.ours && j >= 0 && (j as usize) < x.edges.len() {
                    within.insert(i as u32, x.edges[j as usize].code);
                }
            }
            let vall = values(g);
            let res = optimise(g, &vall, &OptParams { within: Some(std::sync::Arc::new(within)), ..opt.clone() })?;
            return Ok((res, None, None, None));
        }
        Mode::Honest => {}
    }
    let res = optimise(g, va, &OptParams { shrunk_values: true, ..opt.clone() })?;
    let moves: Vec<(u32, u16)> = res.moves.iter().map(|m| (m.node, m.code)).collect();
    let vb = values_with(g, ValueOpts { fold: Fold::B, carry: Carry::Raw, policy: None });
    let (b, _) = crate::optimise::book_value(g, &vb, &moves)?;
    let (all, _) = crate::optimise::book_value(g, &values(g), &moves)?;
    Ok((res, Some(b), Some(all), None))
}

/// The candidates to open now: (node, move code). At our positions reached at least `min_reach`
/// often, every admitted candidate whose estimated value's selection key (book value if explored,
/// stop value plus the measured booking gain at its depth if not) is within `margin` of the best
/// (stopping here included) and whose reach * (margin - gap) is at least `threshold`.
/// Whether node `x` is in the trunk (`ExploreRecipe::trunk_reach`, `trunk_max_ply`).
fn in_trunk(x: &crate::collect::Node, e: &ExploreRecipe) -> bool {
    e.trunk_reach > 0. && x.reach >= e.trunk_reach && (e.trunk_max_ply == 0 || x.ply <= e.trunk_max_ply)
}

/// The booking gain measured below explored opponent positions, by ply (reach-weighted): an
/// unexplored candidate is credited the average gain at its depth, so it competes with explored
/// ones on equal terms (a move the population plays badly afterwards can be worth booking).
fn gains_by_ply(g: &Graph, v: &Values) -> Vec<f64> {
    let mut gain_sum = vec![0f64; g.horizon as usize + 2];
    let mut gain_w = vec![0f64; g.horizon as usize + 2];
    for (j, y) in g.nodes.iter().enumerate() {
        if !y.ours && y.state == State::Expanded && y.reach > 0. && y.edges.iter().any(|e| g.nodes[e.child as usize].state == State::Expanded) {
            let d = v.attain[j] - v.off[j];
            if d.is_finite() {
                gain_sum[y.ply as usize] += y.reach * d;
                gain_w[y.ply as usize] += y.reach;
            }
        }
    }
    gain_sum.iter().zip(&gain_w).map(|(s, w)| if *w > 0. { (s / w).max(0.) } else { 0. }).collect()
}

/// A candidate's estimated selection key: an explored one by its book value, an unexplored one by
/// its stop value plus the booking gain measured at its depth (`gains_by_ply`).
fn est_key(g: &Graph, v: &Values, gains: &[f64], c: usize) -> f64 {
    let y = &g.nodes[c];
    let explored = y.state == State::Expanded && y.edges.iter().any(|e| g.nodes[e.child as usize].state == State::Expanded);
    let gain = gains.get(y.ply as usize).copied().unwrap_or(0.);
    let est = if explored { v.attain[c] } else { v.off[c] + gain };
    v.key(est, if explored { v.var_att[c] } else { v.var_off[c] }, v.util[c])
}

pub fn contenders(g: &Graph, v: &Values, margin: f64, min_reach: f64, threshold: f64, ex: &ExploreRecipe) -> Vec<(u32, u16)> {
    let mut out = Vec::new();
    let gains = gains_by_ply(g, v);
    for (i, x) in g.nodes.iter().enumerate() {
        if !x.ours || x.state != State::Expanded || x.reach < min_reach.max(f64::MIN_POSITIVE) || (g.book_min_games > 0 && x.games < g.book_min_games) {
            continue;
        }
        let forced = g.forced.get(&x.key).copied();
        // like for like: an explored candidate by its book value, an unexplored one by its stop value
        // plus the gain booking measured at its depth; comparing an explored candidate's book value
        // with an unexplored one's bare stop value kept the build on the lines it explored first
        let ckey = |c: usize| est_key(g, v, &gains, c);
        let mut best = v.key(v.off[i], v.var_off[i], v.util[i]);
        for e in x.edges.iter().filter(|e| e.flags & CAND != 0) {
            let k = ckey(e.child as usize);
            if k > best || best.is_nan() {
                best = k;
            }
        }
        for e in &x.edges {
            if e.flags & CAND == 0 || e.flags & FULL != 0 || forced.is_some_and(|f| f != e.code) {
                continue;
            }
            let k = ckey(e.child as usize);
            let trunk = in_trunk(x, ex) && forced.is_none();
            if trunk || forced == Some(e.code) || (!k.is_nan() && !best.is_nan() && k >= best - margin && x.reach * (margin - (best - k)) >= threshold) {
                out.push((i as u32, e.code));
            }
        }
    }
    out
}

/// Choice reach: each opened candidate's share of its node's reach for the next sweep. The node's
/// best option (by selection key) passes the whole reach; an alternative 1 - gap / margin (0 at the
/// margin): the book plays one move, so alternatives are explored in proportion to how close they
/// are, and explored alternatives do not multiply the reach below them.
pub fn set_choice_reach(g: &mut Graph, v: &Values, margin: f64, ex: &ExploreRecipe) {
    // Use a consistent value estimate for opened and unopened choices.
    let gains = gains_by_ply(g, v);
    for i in 0..g.nodes.len() {
        let x = &g.nodes[i];
        if !x.ours || x.state != State::Expanded {
            continue;
        }
        let mut best = v.key(v.off[i], v.var_off[i], v.util[i]);
        let keys: Vec<f64> = x.edges.iter().map(|e| if e.flags & CAND != 0 { est_key(g, v, &gains, e.child as usize) } else { f64::NAN }).collect();
        for &k in &keys {
            if k > best || best.is_nan() {
                best = k;
            }
        }
        let forced = g.forced.contains_key(&x.key);
        let floor = if in_trunk(x, ex) { ex.trunk_q.clamp(0., 1.) } else { 0. };
        for (e, &k) in g.nodes[i].edges.iter_mut().zip(&keys) {
            if e.flags & FULL == 0 {
                continue;
            }
            let q = if forced || !(margin > 0.) || k.is_nan() || best.is_nan() { 1.0 } else { (1. - (best - k) / margin).clamp(0., 1.) };
            e.q = q.max(floor) as f32;
        }
    }
}

/// `log` receives each finished round.
pub fn build(g: &mut Graph, exp: &mut dyn Expander, p: &BuildParams, mut log: impl FnMut(&Round, &Graph)) -> Result<Built> {
    let mut rounds = Vec::new();
    for round in 0..p.explore.max_rounds {
        let t0 = Instant::now();
        let sw = g.sweep(exp)?;
        let ts = t0.elapsed().as_secs_f64();
        let t1 = Instant::now();
        let (v, vh) = round_values(g, p.mode);
        let tv = t1.elapsed().as_secs_f64();
        // exploration and choice reach on the choosing values (half A with `honest`: deciding what
        // to explore on half B would select on B and inflate its value of the book); the honest
        // half-B values are reported
        let ve = &v;
        let vr = vh.as_ref().unwrap_or(&v);
        let open = contenders(g, ve, p.explore.margin, p.explore.min_reach, p.explore.threshold, &p.explore);
        let mut r = Round {
            round, nodes: g.nodes.len(), reached: sw.reached, expanded: sw.expanded, new_nodes: sw.new_nodes, opened: 0,
            root_off: vr.stats.root_off, root_attain: vr.stats.root_attain, book_value: None, book_value_b: None, book_value_all: None, book_moves: None,
            seconds_sweep: ts, seconds_values: tv, seconds_opt: 0.,
        };
        for &(n, code) in &open {
            if g.open(n, code) {
                r.opened += 1;
            }
        }
        set_choice_reach(g, ve, p.explore.margin, &p.explore);
        if r.opened == 0 {
            let t2 = Instant::now();
            let (res, b, all, price) = choose(g, &v, p.mode, &p.opt, p.priced)?;
            r.seconds_opt = t2.elapsed().as_secs_f64();
            r.book_value = Some(res.value);
            (r.book_value_b, r.book_value_all) = (b, all);
            r.book_moves = Some(res.moves.len());
            log(&r, g);
            rounds.push(r);
            return Ok(Built { rounds, values: vh.unwrap_or(v), book: res, converged: true, value_b: b, value_all: all, price });
        }
        log(&r, g);
        rounds.push(r);
    }
    // out of rounds: value and optimise what there is
    g.sweep(exp)?;
    let (v, vh) = round_values(g, p.mode);
    let (res, b, all, price) = choose(g, &v, p.mode, &p.opt, p.priced)?;
    Ok(Built { rounds, values: vh.unwrap_or(v), book: res, converged: false, value_b: b, value_all: all, price })
}
