//! The budget optimiser on a collected graph: the DP over value-versus-budget curves, distinct-
//! position charging (`match-distinct`) and polish, from `book_builder` (the engines the current
//! books are built with), fed from this builder's graph and values.
//!
//! Mapping onto `book_builder::core::Core`:
//! * every expanded node is a Core node (our nodes first, then opponent nodes); leaves (horizon,
//!   finished boards) are not, and enter as leaf values;
//! * an our node's stop value (`l_node`) is its off-book value; its candidates are the admitted
//!   candidate edges, each worth its child's curve, or, for a child not expanded (a cut, the
//!   horizon, a finished board), the child's off value: booking a cut candidate means playing
//!   it and then leaving the book;
//! * an opponent node's replies are its followed edges with the population's shares; the moves
//!   not followed and the games with no next move enter as a constant (`const_base`) at their
//!   values; where one has no value at all its mass is renormalised away, as `values` does.
//!
//! With no budget the optimiser reaches `values`' `attain` (the test suite holds the two equal).
//!
//! Core keys are the 128-bit position keys; the rare position collected at two plies gets its ply
//! folded into the key's top bits so every node keeps its own identity.

use crate::collect::{Graph, State, CAND};
use crate::values::Values;
use anyhow::{ensure, Result};
use book_builder_rs::core::Core;
use book_builder_rs::dp;
use book_builder_rs::polish;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OptParams {
    pub budget: i64,
    /// curves are built to budget * match_inflate for match-distinct's probes
    pub match_inflate: f64,
    /// the curves' atom cap
    pub grid_cap: usize,
    pub polish: bool,
    /// a reduced book within a parent (the learning ladder): at each of our nodes
    /// only the parent's move (graph node -> move code) may be booked, and nothing where the
    /// parent books nothing, so the book is a subset of the parent with identical moves
    #[serde(skip)]
    pub within: Option<std::sync::Arc<HashMap<u32, u16>>>,
    /// book no move at a position the population has fewer games at (0: off)
    #[serde(default)]
    pub min_position_games: u64,
    /// choose on the values' selection keys themselves (the honest build's half A, whose chosen
    /// options carry their keys) instead of raw values compared by keys
    #[serde(default)]
    pub shrunk_values: bool,
}

impl Default for OptParams {
    fn default() -> Self {
        OptParams { budget: 2000, match_inflate: 1.5, grid_cap: 256, polish: true, within: None, min_position_games: 0, shrunk_values: false }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct BookMove {
    /// graph node index
    pub node: u32,
    pub code: u16,
}

#[derive(Clone, Debug, Serialize)]
pub struct OptResult {
    pub moves: Vec<BookMove>,
    pub dp_size: i64,
    pub dp_charged: i64,
    pub dp_hit_target: bool,
    pub dp_value: f64,
    pub value: f64,
    pub root_off: f64,
    /// the best book on the graph with no budget (`values`' `attain`): what a budget can reach
    pub root_unbudgeted: f64,
    pub core_nodes: usize,
    pub core_our: usize,
    pub flattened: i64,
    pub polish_seconds: f64,
}

fn key128(k: chess_core::Key) -> u128 {
    ((k.hi as u64 as u128) << 64) | (k.lo as u64 as u128)
}

pub struct Mapped {
    pub core: Core,
    /// Core id -> graph node
    pub node_of: Vec<u32>,
}

pub fn to_core(g: &Graph, v: &Values) -> Result<Mapped> {
    to_core_within(g, v, None, 0, false)
}

/// `to_core` with our candidates restricted to `within`'s moves (`OptParams::within`) and to
/// positions with at least `min_games` pool games (`OptParams::min_position_games`).
pub fn to_core_within(g: &Graph, v: &Values, within: Option<&HashMap<u32, u16>>, min_games: u64, shrunk: bool) -> Result<Mapped> {
    // a node is in the Core if it was expanded and has a stop value; one with none (no eval at the
    // node or any of its moves) is a leaf, valued as `values` values it, by its parent's fallback
    // (an expanded node the store has no row for, or an opponent node none of whose moves has a
    // value in these values' games (a half of the honest build), is a leaf too, valued as
    // `values` values it)
    let core_node = |i: u32| {
        let x = &g.nodes[i as usize];
        x.state == State::Expanded && x.has_evidence() && !v.off[i as usize].is_nan() && (x.ours || v.unfollowed_known[i as usize] + x.edges.iter().filter(|e| !v.off[e.child as usize].is_nan()).map(|e| e.p).sum::<f64>() > 0.)
    };
    let expanded: Vec<u32> = (0..g.nodes.len() as u32).filter(|&i| core_node(i)).collect();
    ensure!(!expanded.is_empty() && expanded[0] == 0, "the root is not expanded");
    let (ours, theirs): (Vec<u32>, Vec<u32>) = expanded.iter().partition(|&&i| g.nodes[i as usize].ours);
    let node_of: Vec<u32> = ours.iter().chain(theirs.iter()).copied().collect();
    let mut core_key: HashMap<u32, u128> = HashMap::with_capacity(node_of.len());
    let mut id: HashMap<u128, u32> = HashMap::with_capacity(node_of.len());
    for (cid, &n) in node_of.iter().enumerate() {
        let x = &g.nodes[n as usize];
        let mut k = key128(x.key);
        if id.contains_key(&k) {
            k ^= (x.ply as u128 + 1) << 120;
        }
        ensure!(!id.contains_key(&k), "two nodes share a key");
        id.insert(k, cid as u32);
        core_key.insert(n, k);
    }
    let mut c = Core {
        keys: node_of.iter().map(|n| core_key[n]).collect(),
        n_our: ours.len(),
        id,
        root: core_key[&0],
        ..Default::default()
    };
    // a child's off value (its key with `shrunk`); where it has none, the parent's utility (or off
    // value)
    let leaf = |child: u32, parent: u32| -> f64 {
        let c = child as usize;
        let l = if shrunk { v.key(v.off[c], v.var_off[c], v.util[c]) } else { v.off[c] };
        if !l.is_nan() {
            return l;
        }
        let u = v.util[parent as usize];
        if u.is_nan() { v.off[parent as usize] } else { u }
    };
    // our nodes: every choice compares selection keys (`values` module notes)
    c.c_ptr.push(0);
    for &n in &ours {
        let x = &g.nodes[n as usize];
        let nu = n as usize;
        if shrunk {
            c.l_node.push(v.key(v.off[nu], v.var_off[nu], v.util[nu]));
        } else {
            c.l_node.push(v.off[nu]);
            let (a, b) = v.key_ab(v.var_off[nu], v.util[nu]);
            c.stop_a.push(a);
            c.stop_b.push(b);
        }
        c.crack.push(None);
        let thin = min_games > 0 && x.games < min_games;
        for e in &x.edges {
            if e.flags & CAND == 0 || thin || x.games < g.book_min_games {
                continue;
            }
            if let Some(w) = within {
                if w.get(&n) != Some(&e.code) {
                    continue;
                }
            }
            if g.forced.get(&x.key).is_some_and(|&f| f != e.code) {
                continue;
            }
            let inside = core_node(e.child);
            if !shrunk {
                let (a, b) = v.key_ab(v.var_att[e.child as usize], v.util[e.child as usize]);
                c.sel_a.push(a);
                c.sel_b.push(b);
            }
            c.c_san.push(e.code as i64);
            c.c_bare.push(e.code as i64);
            c.c_key.push(inside.then(|| core_key[&e.child]));
            c.c_in.push(inside);
            c.c_lv.push(if inside { f64::NAN } else { leaf(e.child, n) });
        }
        c.c_ptr.push(c.c_san.len());
    }
    // opponent nodes
    c.k_ptr.push(0);
    c.f_ptr.push(0);
    for &n in &theirs {
        let x = &g.nodes[n as usize];
        // Match values_with and cross_pass. Exclude unresolved replies
        // from both numerator and denominator before normalizing.
        let supported = |e: &&crate::collect::Edge| v.off[e.child as usize].is_finite();
        let mass = v.unfollowed_known[n as usize] + x.edges.iter().filter(supported).map(|e| e.p).sum::<f64>();
        ensure!(mass > 0., "an opponent node with no valued move");
        c.const_base.push(v.unfollowed_off[n as usize] / mass);
        for e in x.edges.iter().filter(supported) {
            let inside = core_node(e.child);
            c.k_p.push(e.p / mass);
            c.k_key.push(inside.then(|| core_key[&e.child]));
            c.k_in.push(inside);
            c.k_lv.push(if inside { f64::NAN } else { leaf(e.child, n) });
        }
        c.k_ptr.push(c.k_p.len());
        c.f_ptr.push(0);
    }
    c.node_reach = node_of.iter().map(|&n| g.nodes[n as usize].reach).collect();
    // Cross mode can lock every offered move before coverage is allocated.
    // In the raw experiment, DP and polish receive the same unadjusted scores,
    // with no extra selection adjustment at ancestors of a changed leaf.
    if g.raw_coverage && within.is_some() && !shrunk {
        c.stop_a.clear();
        c.stop_b.clear();
        c.sel_a.clear();
        c.sel_b.clear();
    }
    c.set_order = (0..node_of.len() as u32).collect();
    c.inc_bare = vec![-1; ours.len()];
    c.link();
    ensure!(c.closed(), "the mapped graph is not closed");
    Ok(Mapped { core: c, node_of })
}

/// The value of a given book on this graph (the optimiser's evaluator, `polish::book_region`).
/// `moves` are (graph node, move code); moves at nodes outside the optimiser's graph (not
/// expanded) or that are not candidates there are left out and counted.
pub fn book_value(g: &Graph, v: &Values, moves: &[(u32, u16)]) -> Result<(f64, usize)> {
    let m = to_core(g, v)?;
    let c = &m.core;
    let core_of: HashMap<u32, u32> = m.node_of.iter().enumerate().map(|(i, &n)| (n, i as u32)).collect();
    let mut book: HashMap<u32, i64> = HashMap::new();
    let mut outside = 0;
    for &(n, code) in moves {
        let ok = core_of.get(&n).filter(|&&u| (u as usize) < c.n_our).filter(|&&u| {
            let (a, b) = (c.c_ptr[u as usize], c.c_ptr[u as usize + 1]);
            c.c_san[a..b].contains(&(code as i64))
        });
        match ok {
            Some(&u) => {
                book.insert(u, code as i64);
            }
            None => outside += 1,
        }
    }
    let (order, _) = c.topo_up();
    let pos = polish::positions(c, &order);
    Ok((polish::book_region(c, &book, &pos, &polish::statics(c)).value, outside))
}

/// The best book with no budget: from the root, at every position the book reaches, the option
/// `values`' `attain` says is best (stopping, or a candidate valued as the optimiser values it),
/// following the book's moves and every reply. Its value is `attain[0]` (ties go to stopping, so
/// it books no move that gains nothing).
pub fn unbudgeted_book(g: &Graph, v: &Values) -> Vec<BookMove> {
    let core = |i: u32| {
        let x = &g.nodes[i as usize];
        x.state == State::Expanded && x.has_evidence() && !v.off[i as usize].is_nan() && (x.ours || v.unfollowed_known[i as usize] + x.edges.iter().filter(|e| !v.off[e.child as usize].is_nan()).map(|e| e.p).sum::<f64>() > 0.)
    };
    let mut out = Vec::new();
    let mut seen = vec![false; g.nodes.len()];
    let mut stack = vec![0u32];
    while let Some(i) = stack.pop() {
        if std::mem::replace(&mut seen[i as usize], true) || !core(i) {
            continue;
        }
        let x = &g.nodes[i as usize];
        if x.ours {
            let leaf = |c: u32| {
                let a = v.attain[c as usize];
                if !a.is_nan() { a } else if !v.util[i as usize].is_nan() { v.util[i as usize] } else { v.off[i as usize] }
            };
            // by selection keys, as `values` chooses
            let mut best = (v.key(v.off[i as usize], v.var_off[i as usize], v.util[i as usize]), None);
            for e in &x.edges {
                if e.flags & CAND == 0 || x.games < g.book_min_games || g.forced.get(&x.key).is_some_and(|&c| c != e.code) {
                    continue;
                }
                let val = if core(e.child) { v.attain[e.child as usize] } else { leaf(e.child) };
                let k = v.key(val, v.var_att[e.child as usize], v.util[e.child as usize]);
                if k > best.0 + 1e-12 {
                    best = (k, Some((e.code, e.child)));
                }
            }
            if let Some((code, child)) = best.1 {
                out.push(BookMove { node: i, code });
                stack.push(child);
            }
        } else {
            for e in &x.edges {
                stack.push(e.child);
            }
        }
    }
    out.sort_by_key(|b| b.node);
    out
}

pub fn optimise(g: &Graph, v: &Values, p: &OptParams) -> Result<OptResult> {
    let m = to_core_within(g, v, p.within.as_deref(), p.min_position_games, p.shrunk_values)?;
    let c = &m.core;
    let bmax = p.budget;
    let probe_bmax = (bmax as f64 * p.match_inflate).ceil() as i64;
    let (curves, flattened) = dp::build_curves(c, bmax, p.grid_cap);
    let (probe, _) = dp::build_curves(c, probe_bmax, p.grid_cap);
    let (book, charged, hit, spent) = dp::match_distinct(c, &curves, bmax, probe_bmax, Some(&probe), 64, Some(bmax));
    let mut moves: HashMap<u32, i64> = book.booked.iter().map(|&(u, j)| (u, c.c_san[j])).collect();
    let (order, _) = c.topo_up();
    let pos = polish::positions(c, &order);
    let dp_value = polish::book_region(c, &moves, &pos, &polish::statics(c)).value;
    let mut value = dp_value;
    let mut seconds = 0.;
    if p.polish {
        let pp = polish::Params { line_k: 8, max_verify: 24, max_steps: 100_000, fill_width: 256, max_exchange: 16, verify_after_hit: 4 };
        let (booked, st) = polish::polish_book(c, &moves, bmax as usize, &order, &pp);
        moves = booked.into_iter().collect();
        value = st.value;
        seconds = st.seconds;
    }
    let mut out: Vec<BookMove> = moves.iter().map(|(&u, &s)| BookMove { node: m.node_of[u as usize], code: s as u16 }).collect();
    out.sort_by_key(|b| b.node);
    Ok(OptResult {
        moves: out,
        dp_size: spent,
        dp_charged: charged,
        dp_hit_target: hit,
        dp_value,
        value,
        root_off: v.off[0],
        root_unbudgeted: v.attain[0],
        core_nodes: c.n(),
        core_our: c.n_our,
        flattened,
        polish_seconds: seconds,
    })
}
