//! Values on a collected graph, by backward induction from the horizon (every edge goes from ply p
//! to p + 1, so nodes are valued in decreasing ply). All values are our expected score, each with
//! its sampling variance.
//!
//! * `off`: the stop value. From here on both sides play as the population played: an expanded
//!   node averages its moves by their shares (followed ones at their child's `off`, the others at
//!   their own results) and the games with no next move there (`extra`). At our nodes a dubious
//!   move counts at no more than its engine value (`collect` module notes), wherever the graph
//!   has explored. An unexpanded node (a cut, the horizon, a position the store has no row for)
//!   is worth the results of the games that arrived there through the graph's edges. Every value
//!   is the games' **raw** result: averaging explored children then gives what the arriving
//!   games give, whatever the depth explored (pulling each thin leaf toward the
//!   engine made a value drift with the exploration, and the optimiser sought out the drift).
//! * `attain`: the best book on the graph with no budget, as the optimiser values books
//!   (`optimise::to_core`): at our nodes the option (stopping, or an admitted candidate) with the
//!   best **selection key**; at opponent nodes the shares-weighted average, the moves not
//!   followed and the extra games at their own results.
//!
//! **Selection keys** (the winner's curse). Every choice compares each option's value shrunk
//! toward its position's engine utility (through the prior's curve) by its sampling variance:
//! key = w * value + (1 - w) * utility, w = tau^2 / (tau^2 + variance), tau^2 = 1 / (4 *
//! prior_games), the spread of real results around the engine (`builder prior`).
//!
//! **The honest build** (`honest`): the choices are made on half A of the games (`fold`), each
//! chosen option carrying its key (the posterior mean, `Carry::Shrunk`), and the book so chosen is
//! valued on half B following A's choices (`ValueOpts::policy`). This limits direct reuse at one
//! decision. Aggregate counts cannot enforce whole-game independence across the graph.
//!
//! A value that cannot be formed (no games and no eval) leaves its mass unresolved and the rest
//! renormalised.

use crate::collect::{move_value, utility_k, Graph, State, CAND, DUBIOUS};
use crate::fold::{at, games_score_our, Fold};
use serde::Serialize;

#[derive(Default, Debug, Serialize, Clone)]
pub struct ValueStats {
    pub root_off: f64,
    /// the best book on the graph with no budget, as the optimiser values it
    pub root_attain: f64,
    pub unresolved_mass_nodes: u64,
    pub max_mass_error: f64,
    /// expanded nodes the store has no row for (every game ended there): valued by the arriving
    /// games' results, leaves to the optimiser
    pub empty_nodes: u64,
}

/// What a chosen option carries up: its raw value, or its selection key (the posterior mean).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Carry {
    Raw,
    Shrunk,
}

#[derive(Clone, Copy, Debug)]
pub struct ValueOpts<'a> {
    pub fold: Fold,
    pub carry: Carry,
    /// follow these choices at our nodes (`Values::choice` of another pass) instead of choosing
    pub policy: Option<&'a [i32]>,
}

impl Default for ValueOpts<'_> {
    fn default() -> Self {
        ValueOpts { fold: Fold::All, carry: Carry::Raw, policy: None }
    }
}

/// `Values::choice` at a node that is not ours or not expanded.
pub const NO_CHOICE: i32 = -2;
/// `Values::choice`: stop here.
pub const STOP: i32 = -1;

pub struct Values {
    pub off: Vec<f64>,
    pub attain: Vec<f64>,
    /// sampling variances of `off` and `attain`
    pub var_off: Vec<f64>,
    pub var_att: Vec<f64>,
    /// the node's own engine utility (our view, through the prior's curve), NaN if none: the
    /// centre its selection keys shrink toward
    pub util: Vec<f64>,
    /// at expanded nodes: the moves not followed and the extra games, sum of share * value
    pub unfollowed_off: Vec<f64>,
    /// ... and their share that has a value
    pub unfollowed_known: Vec<f64>,
    /// at our expanded nodes, `attain`'s option: `STOP` or the chosen edge's index
    pub choice: Vec<i32>,
    /// tau^2 (`selection keys`)
    pub tau2: f64,
    /// `Graph::pessimism`: keys lowered by this many posterior standard deviations
    pub pessimism: f64,
    pub stats: ValueStats,
}

/// The sampling variance of a score measured over `n` games (conservative: a quarter per game).
pub fn score_var(n: f64) -> f64 {
    0.25 / (n + 1.)
}

impl Values {
    /// The selection key's (a, b) for an option of value variance `var` centred on `util`: key =
    /// a * value + b. (1, 0) with no utility.
    pub fn key_ab(&self, var: f64, util: f64) -> (f64, f64) {
        let var = if var.is_finite() { var.max(0.) } else { 0. };
        if util.is_nan() || !(self.tau2 > 0.) || !self.tau2.is_finite() {
            // no prior: the value itself, less the pessimism on its sampling spread
            return (1., -self.pessimism * var.sqrt());
        }
        let w = self.tau2 / (self.tau2 + var);
        // the posterior mean, less `pessimism` posterior standard deviations (w * var)
        (w, (1. - w) * util - self.pessimism * (w * var).sqrt())
    }
    pub fn key(&self, value: f64, var: f64, util: f64) -> f64 {
        let (a, b) = self.key_ab(var, util);
        a * value + b
    }
    /// The posterior variance of a key (`key`'s shrinkage applied to `var`).
    pub fn key_var(&self, var: f64, util: f64) -> f64 {
        let (a, _) = self.key_ab(var, util);
        a * var
    }
}

pub fn values(g: &Graph) -> Values {
    values_with(g, ValueOpts::default())
}

pub fn values_with(g: &Graph, o: ValueOpts) -> Values {
    let n = g.nodes.len();
    let ow = g.our_white;
    let pk = g.prior_k;
    let f = o.fold;
    let tau2 = if g.prior_games > 0. { 0.25 / g.prior_games } else { f64::INFINITY };
    let util: Vec<f64> = g.nodes.iter().map(|x| if x.cp.is_nan() { f64::NAN } else { utility_k(x.cp, ow, pk) }).collect();
    // a move's (games, our score) in the fold
    let edge_gs = |parent: &crate::collect::Node, code: u16, games: u32, score: f32, wdb: [u32; 3]| -> (f64, f64) {
        if f == Fold::All {
            let s = score as f64;
            return (games as f64, if s.is_nan() { f64::NAN } else if ow { s } else { 1. - s });
        }
        games_score_our(at(parent, code, wdb.map(u64::from), f), ow)
    };
    // the games arriving at every node through the graph's edges, and our score in them
    let mut arr_g = vec![0f64; n];
    let mut arr_s = vec![0f64; n];
    for x in &g.nodes {
        for e in &x.edges {
            let (gm, s) = edge_gs(x, e.code, e.games, e.score, e.wdb);
            if gm > 0. && !s.is_nan() {
                let c = e.child as usize;
                arr_g[c] += gm;
                arr_s[c] += gm * s;
            }
        }
    }
    let mut v = Values {
        off: vec![f64::NAN; n],
        attain: vec![f64::NAN; n],
        var_off: vec![0.; n],
        var_att: vec![0.; n],
        util,
        unfollowed_off: vec![0.; n],
        unfollowed_known: vec![0.; n],
        choice: vec![NO_CHOICE; n],
        tau2,
        pessimism: g.pessimism.max(0.),
        stats: ValueStats::default(),
    };
    let leaf_var = if tau2.is_finite() { tau2 } else { 0.25 };
    // a result blended with its engine utility by `Graph::eval_weight`
    let ew = g.eval_weight.clamp(0., 1.);
    let blend = |raw: f64, u: f64| if ew > 0. && !u.is_nan() && !raw.is_nan() { (1. - ew) * raw + ew * u } else { raw };
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(g.nodes[i].ply));
    for &i in &order {
        let x = &g.nodes[i];
        let leaf = |v: &mut Values| {
            let (val, var) = if arr_g[i] > 0. { (blend(arr_s[i] / arr_g[i], v.util[i]), score_var(arr_g[i])) } else { (v.util[i], leaf_var) };
            (v.off[i], v.attain[i], v.var_off[i], v.var_att[i]) = (val, val, var, var);
        };
        match x.state {
            State::Over => {
                (v.off[i], v.attain[i]) = (x.result, x.result);
                continue;
            }
            State::Horizon | State::Open => {
                leaf(&mut v);
                continue;
            }
            State::Expanded if !x.has_evidence() => {
                v.stats.empty_nodes += 1;
                leaf(&mut v);
                continue;
            }
            State::Expanded => {}
        }
        // the moves not followed and the extra games: in both values at their own results
        let (mut uf_mass, mut uf_val, mut uf_var, mut unresolved) = (0., 0., 0., 0.);
        for pm in &x.pending {
            let (gm, s) = edge_gs(x, pm.code, pm.games, pm.score, pm.wdb);
            let dub = x.ours && pm.flags & DUBIOUS != 0;
            let ws = if s.is_nan() { f32::NAN } else if ow { s as f32 } else { (1. - s) as f32 };
            let pu = if (pm.cp as f64).is_nan() { f64::NAN } else { utility_k(pm.cp as f64, ow, pk) };
            let mut val = blend(move_value(gm as u32, ws, pm.cp as f64, false, ow, 0., pk), pu);
            if dub && !pu.is_nan() {
                val = val.min(pu);
            }
            if val.is_nan() {
                unresolved += pm.p;
            } else {
                uf_mass += pm.p;
                uf_val += pm.p * val;
                uf_var += pm.p * pm.p * score_var(gm);
            }
        }
        unresolved += x.rest_unknown;
        if x.rest_mass > 0. {
            uf_mass += x.rest_mass;
            uf_val += match f {
                Fold::All => x.rest_value,
                Fold::A => x.rest_value_ab[0],
                Fold::B => x.rest_value_ab[1],
            };
        }
        if x.extra_mass > 0. {
            let (eg, ev) = match f {
                Fold::All => (x.extra_mass * x.games as f64, x.extra_value),
                _ => games_score_our(at(x, u16::MAX, x.extra_wdb, f), ow),
            };
            if ev.is_nan() {
                unresolved += x.extra_mass;
            } else {
                uf_mass += x.extra_mass;
                uf_val += x.extra_mass * ev;
                uf_var += x.extra_mass * x.extra_mass * score_var(eg);
            }
        }
        v.unfollowed_off[i] = uf_val;
        v.unfollowed_known[i] = uf_mass;
        // the stop value: the followed moves at their children's stop values
        let (mut mass, mut so, mut vo) = (uf_mass, uf_val, uf_var);
        // the book: the followed moves at their children's attainable values
        let (mut amass, mut sa, mut va) = (uf_mass, uf_val, uf_var);
        let mut best: Option<(f64, f64, f64, i32)> = None; // (key, carried value, variance, edge)
        for (j, e) in x.edges.iter().enumerate() {
            let c = e.child as usize;
            if !v.off[c].is_nan() {
                mass += e.p;
                so += e.p * v.off[c];
                vo += e.p * e.p * v.var_off[c];
            }
            if v.attain[c].is_nan() {
                unresolved += e.p;
                continue;
            }
            amass += e.p;
            sa += e.p * v.attain[c];
            va += e.p * e.p * v.var_att[c];
            if x.ours && e.flags & CAND != 0 && x.games >= g.book_min_games && g.forced.get(&x.key).is_none_or(|&c| c == e.code) {
                let k = v.key(v.attain[c], v.var_att[c], v.util[c]);
                let (cv, cvar) = match o.carry {
                    Carry::Raw => (v.attain[c], v.var_att[c]),
                    Carry::Shrunk => (k, v.key_var(v.var_att[c], v.util[c])),
                };
                if best.is_none_or(|b| k > b.0) {
                    best = Some((k, cv, cvar, j as i32));
                }
            }
        }
        v.stats.max_mass_error = v.stats.max_mass_error.max((amass + unresolved - 1.).abs());
        if unresolved > 0. {
            v.stats.unresolved_mass_nodes += 1;
        }
        let (off, var_off) = if mass > 0. { (so / mass, vo / (mass * mass)) } else { (v.util[i], leaf_var) };
        // Board estimates are local to observed decisions. Preserve the ordinary
        // frontier, opponent and terminal rules, including legacy pooled nodes.
        let (off, var_off) = if g.stop_model == crate::stop::StopModel::Board
            && x.ours && x.games > 0 && x.rest_mass == 0. && x.rest_unknown == 0.
        {
            crate::stop::observed(x, ow, f, v.util[i])
        } else {
            (off, var_off)
        };
        v.off[i] = off;
        v.var_off[i] = var_off;
        if x.ours {
            let stop_key = v.key(off, var_off, v.util[i]);
            let (stop_val, stop_var) = match o.carry {
                Carry::Raw => (off, var_off),
                Carry::Shrunk => (stop_key, v.key_var(var_off, v.util[i])),
            };
            let pick = match o.policy {
                // follow the given choices (an edge index, or stop)
                Some(p) => match p[i] {
                    j if j >= 0 && (j as usize) < x.edges.len() && !v.attain[x.edges[j as usize].child as usize].is_nan() => {
                        let c = x.edges[j as usize].child as usize;
                        Some((0., v.attain[c], v.var_att[c], j))
                    }
                    _ => None,
                },
                None => match best {
                    Some(b) if b.0 > stop_key || off.is_nan() => Some(b),
                    _ => None,
                },
            };
            match pick {
                Some((_, val, var, j)) => {
                    v.attain[i] = val;
                    v.var_att[i] = var;
                    v.choice[i] = j;
                }
                None => {
                    v.attain[i] = stop_val;
                    v.var_att[i] = stop_var;
                    v.choice[i] = STOP;
                }
            }
        } else if amass > 0. {
            v.attain[i] = sa / amass;
            v.var_att[i] = va / (amass * amass);
        } else {
            v.attain[i] = off;
            v.var_att[i] = var_off;
        }
    }
    v.stats.root_off = v.off[0];
    v.stats.root_attain = v.attain[0];
    v
}

/// Cross-fitted values and choices (the double estimator). Two halves of the games
/// (`fold`): at each of our nodes half A's choice (on A's selection keys) is valued on half B and
/// half B's choice on A, so the value carried up was never used to make the choice below it, and
/// the winner's curse does not compound. The move chosen at a node maximises the key of the two
/// halves' average. Returns the all-games values with `attain` / `var_att` / `choice` replaced by
/// the cross-fitted ones (exploration and choice reach then use them).
pub fn cross_values(g: &Graph) -> Values {
    cross_values_detail(g).0
}

/// What the cross-fitted values were made of (the build trace): each half's own values,
/// the values carried up (`qa`: half A's value of the line half B chose, `qb` the reverse) and each
/// half's choice at our nodes (`STOP` or an edge index; `NO_CHOICE` elsewhere).
pub struct Cross {
    pub va: Values,
    pub vb: Values,
    pub qa: Vec<f64>,
    pub qb: Vec<f64>,
    pub choice_a: Vec<i32>,
    pub choice_b: Vec<i32>,
    pub charges: Vec<f64>,
    pub cost_a: Vec<f64>,
    pub cost_b: Vec<f64>,
}

/// An option at one of our nodes in the cross-fitted choice: `STOP` or an edge index; its value on
/// half A and on half B (`qa` / `qb` of the child; the node's own stop values for `STOP`), their
/// sampling variances, and the engine utility its key shrinks toward.
#[derive(Clone, Copy, Debug)]
pub struct CrossOption {
    pub id: i32,
    pub a: f64,
    pub b: f64,
    pub var_a: f64,
    pub var_b: f64,
    pub util: f64,
}

impl CrossOption {
    /// Shrink only the gross score. If the net value is g - c and the shrinkage
    /// weight is a, a*(g-c)+b - (1-a)*c = a*g+b-c. Keep the cost of the line
    /// chosen by the opposite fold separate from its game uncertainty.
    pub fn priced_keys(&self, va: &Values, vb: &Values, v: &Values, ca: f64, cb: f64) -> (f64, f64, f64) {
        let key = |values: &Values, net, variance, cost| {
            let (a, b) = values.key_ab(variance, self.util);
            a * net + b - (1. - a) * cost
        };
        (key(va, self.a, self.var_a, ca), key(vb, self.b, self.var_b, cb),
         key(v, 0.5 * (self.a + self.b), 0.25 * (self.var_a + self.var_b), 0.5 * (ca + cb)))
    }

    /// The keys it is compared on: half A's, half B's and the average's.
    pub fn keys(&self, va: &Values, vb: &Values, v: &Values) -> (f64, f64, f64) {
        (va.key(self.a, self.var_a, self.util), vb.key(self.b, self.var_b, self.util), v.key(0.5 * (self.a + self.b), 0.25 * (self.var_a + self.var_b), self.util))
    }
}

/// The options of our node `i`: stop, then every candidate edge whose child has values on both
/// halves.
pub fn cross_options(g: &Graph, i: usize, va: &Values, vb: &Values, util: &[f64], qa: &[f64], qb: &[f64]) -> Vec<CrossOption> {
    let x = &g.nodes[i];
    let mut opts = vec![CrossOption { id: STOP, a: va.off[i], b: vb.off[i], var_a: va.var_off[i], var_b: vb.var_off[i], util: util[i] }];
    for (j, e) in x.edges.iter().enumerate() {
        let c = e.child as usize;
        if e.flags & CAND != 0 && x.games >= g.book_min_games && g.forced.get(&x.key).is_none_or(|&f| f == e.code) && qa[c].is_finite() && qb[c].is_finite() {
            opts.push(CrossOption { id: j as i32, a: qa[c], b: qb[c], var_a: va.var_off[c], var_b: vb.var_off[c], util: util[c] });
        }
    }
    opts
}

/// `cross_values` and what it was made of.
pub fn cross_values_detail(g: &Graph) -> (Values, Cross) {
    cross_values_priced(g, 0., &[])
}

/// The two halves' values and the all-games values a cross pass starts from (they do not depend on
/// the price, so a price search computes them once).
pub struct CrossBase {
    pub va: Values,
    pub vb: Values,
    pub v: Values,
}

pub fn cross_base(g: &Graph) -> CrossBase {
    CrossBase {
        va: values_with(g, ValueOpts { fold: Fold::A, carry: Carry::Raw, policy: None }),
        vb: values_with(g, ValueOpts { fold: Fold::B, carry: Carry::Raw, policy: None }),
        v: values(g),
    }
}

/// One cross pass at a price per booked move (the budget must shape the moves
/// chosen, not only where the book stops). `qa` / `qb` and the choices as in `cross_values`; with a
/// price, booking a move at our node `i` costs `price / reach[i]` on `i`'s own scale (`price` of
/// root value), and that cost is carried up with the values like any other part of them: an option's
/// value is net of the costs of the moves its line books below. Each position is charged once,
/// however many move orders reach it (counting moves along paths charged transposing
/// lines many times over and flipped root moves even at 4,000 moves). Price 0 is exactly
/// `cross_values`; with a price, `qa` / `qb` are the net values.
pub struct CrossPass {
    pub qa: Vec<f64>,
    pub qb: Vec<f64>,
    pub choice_a: Vec<i32>,
    pub choice_b: Vec<i32>,
    /// the cross-fitted choice (stop included)
    pub choice: Vec<i32>,
    /// the best move when booking one (stop excluded): what the optimiser may book at the node
    pub book_move: Vec<i32>,
}

pub fn cross_pass(g: &Graph, base: &CrossBase, price: f64, reach: &[f64]) -> CrossPass {
    priced_pass(g, base, price, reach).0
}

pub(crate) fn priced_pass(g: &Graph, base: &CrossBase, price: f64, reach: &[f64]) -> (CrossPass, Vec<f64>, Vec<f64>) {
    let (va, vb, v) = (&base.va, &base.vb, &base.v);
    let separate = price > 0. && !g.discount_future_costs;
    let ncost = if separate { g.nodes.len() } else { 0 };
    let (mut ca, mut cb) = (vec![0.; ncost], vec![0.; ncost]);
    let n = g.nodes.len();
    let (mut qa, mut qb) = (vec![f64::NAN; n], vec![f64::NAN; n]);
    let (mut choice_a, mut choice_b) = (vec![NO_CHOICE; n], vec![NO_CHOICE; n]);
    let (mut choice, mut book_move) = (vec![NO_CHOICE; n], vec![NO_CHOICE; n]);
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(g.nodes[i].ply));
    for &i in &order {
        let x = &g.nodes[i];
        match x.state {
            State::Over => {
                (qa[i], qb[i]) = (x.result, x.result);
            }
            State::Expanded if x.has_evidence() => {
                if x.ours {
                    // options: stop (-1) and each candidate edge, valued net of their lines' costs
                    let opts = cross_options(g, i, va, vb, &v.util, &qa, &qb);
                    let cost = if price > 0. && reach.get(i).is_some_and(|&r| r > 0.) { price / reach[i] } else { 0. };
                    let c = |o: &CrossOption| if o.id == STOP { 0. } else { cost };
                    let pick = |f: &dyn Fn(usize) -> f64, from: usize| -> usize {
                        let mut best = from;
                        for k in from + 1..opts.len() {
                            if f(k) > f(best) || f(best).is_nan() {
                                best = k;
                            }
                        }
                        best
                    };
                    let future = |o: &CrossOption, costs: &[f64]| {
                        if !separate || o.id == STOP { 0. } else { costs[x.edges[o.id as usize].child as usize] }
                    };
                    // Compute each option's three keys once. Compare the same
                    // keys for a move versus stopping and for move versus move.
                    let keys: Vec<_> = opts.iter().map(|o| {
                        let (a, b, both) = o.priced_keys(va, vb, v, future(o, &ca), future(o, &cb));
                        (a - c(o), b - c(o), both - c(o))
                    }).collect();
                    let (ja, jb, j) = (pick(&|k| keys[k].0, 0), pick(&|k| keys[k].1, 0), pick(&|k| keys[k].2, 0));
                    if separate {
                        ca[i] = future(&opts[jb], &ca) + c(&opts[jb]);
                        cb[i] = future(&opts[ja], &cb) + c(&opts[ja]);
                    }
                    qa[i] = opts[jb].a - c(&opts[jb]);
                    qb[i] = opts[ja].b - c(&opts[ja]);
                    (choice_a[i], choice_b[i]) = (opts[ja].id, opts[jb].id);
                    choice[i] = opts[j].id;
                    if opts.len() > 1 {
                        book_move[i] = opts[pick(&|k| keys[k].2, 1)].id;
                    }
                } else {
                    let (mut ac, mut bc) = (0., 0.);
                    let (mut sma, mut sa, mut smb, mut sb) = (va.unfollowed_known[i], va.unfollowed_off[i], vb.unfollowed_known[i], vb.unfollowed_off[i]);
                    for e in &x.edges {
                        let c = e.child as usize;
                        if qa[c].is_finite() {
                            if separate { ac += e.p * ca[c]; }
                            sma += e.p;
                            sa += e.p * qa[c];
                        }
                        if qb[c].is_finite() {
                            if separate { bc += e.p * cb[c]; }
                            smb += e.p;
                            sb += e.p * qb[c];
                        }
                    }
                    if separate {
                        if sma > 0. { ca[i] = ac / sma; }
                        if smb > 0. { cb[i] = bc / smb; }
                    }
                    qa[i] = if sma > 0. { sa / sma } else { va.off[i] };
                    qb[i] = if smb > 0. { sb / smb } else { vb.off[i] };
                }
            }
            _ => {
                (qa[i], qb[i]) = (va.off[i], vb.off[i]);
            }
        }
    }
    (CrossPass { qa, qb, choice_a, choice_b, choice, book_move }, ca, cb)
}

/// `cross_values` at a price per move (`cross_pass`); `reach` as `conditional_reach`.
pub fn cross_values_priced(g: &Graph, price: f64, reach: &[f64]) -> (Values, Cross) {
    let base = cross_base(g);
    let (pass, cost_a, cost_b) = priced_pass(g, &base, price, reach);
    let CrossBase { va, vb, mut v } = base;
    for i in 0..g.nodes.len() {
        let a = 0.5 * (pass.qa[i] + pass.qb[i]);
        if a.is_finite() {
            v.attain[i] = a;
            v.var_att[i] = 0.25 * (va.var_off[i] + vb.var_off[i]);
        }
        if g.nodes[i].ours && g.nodes[i].state == State::Expanded && g.nodes[i].games > 0 {
            v.choice[i] = pass.choice[i];
        }
    }
    v.stats.root_attain = v.attain[0];
    let CrossPass { qa, qb, choice_a, choice_b, .. } = pass;
    let charges = reach.iter().map(|&r| if r > 0. { price / r } else { 0. }).collect();
    (v, Cross { va, vb, qa, qb, choice_a, choice_b, charges, cost_a, cost_b })
}

/// How often each node is reached if we play into it: 1 at the root; an opponent node takes the
/// largest reach of the positions of ours that move into it (we choose one), a node of ours the sum
/// over the replies into it (the opponent's shares). The price converts a move's root-value cost to
/// a node's own scale with it; the graph's own `reach` is weighted by the current choices, so it
/// would make every alternative line look nearly unreachable.
pub fn conditional_reach(g: &Graph) -> Vec<f64> {
    let n = g.nodes.len();
    let mut r = vec![0f64; n];
    r[0] = 1.;
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&i| g.nodes[i].ply);
    for &i in &order {
        let x = &g.nodes[i];
        if x.state != State::Expanded || r[i] <= 0. {
            continue;
        }
        for e in &x.edges {
            let c = e.child as usize;
            if x.ours {
                if e.flags & CAND != 0 && r[i] > r[c] {
                    r[c] = r[i];
                }
            } else {
                r[c] += r[i] * e.p;
            }
        }
    }
    r
}

/// How often each node is reached when the pass's choices are played (stops end a line; each
/// reply at its share), every route summed: where booked lines transpose, more than
/// `conditional_reach`'s single best route in.
pub fn book_reach(g: &Graph, pass: &CrossPass) -> Vec<f64> {
    let n = g.nodes.len();
    let mut r = vec![0f64; n];
    r[0] = 1.;
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by_key(|&i| g.nodes[i].ply);
    for &i in &order {
        let x = &g.nodes[i];
        if x.state != State::Expanded || r[i] <= 0. {
            continue;
        }
        if x.ours {
            let j = pass.choice[i];
            if j >= 0 && (j as usize) < x.edges.len() {
                r[x.edges[j as usize].child as usize] += r[i];
            }
        } else {
            for e in &x.edges {
                r[e.child as usize] += r[i] * e.p;
            }
        }
    }
    r
}

/// The distinct positions of ours at which the pass's choices book a move, walking from the root
/// (stops end a line; every reply is followed).
pub fn pass_book_size(g: &Graph, pass: &CrossPass) -> usize {
    let mut seen = vec![false; g.nodes.len()];
    let mut stack = vec![0usize];
    let mut count = 0;
    seen[0] = true;
    while let Some(i) = stack.pop() {
        let x = &g.nodes[i];
        if x.state != State::Expanded {
            continue;
        }
        let next: Vec<usize> = if x.ours {
            match pass.choice[i] {
                j if j >= 0 => {
                    count += 1;
                    vec![x.edges[j as usize].child as usize]
                }
                _ => vec![],
            }
        } else {
            x.edges.iter().map(|e| e.child as usize).collect()
        };
        for c in next {
            if !seen[c] {
                seen[c] = true;
                stack.push(c);
            }
        }
    }
    count
}
