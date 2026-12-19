//! Rolling loss constraints for position-keyed books. A cut only changes selection,
//! never game results, the engine reference, or the absolute and one-move gates.
use crate::collect::{utility, Graph, CAND, DUBIOUS};
use crate::optimise::{optimise, BookMove, OptParams, OptResult};
use crate::values::{book_reach, conditional_reach, cross_pass, CrossBase, Values};
use anyhow::{ensure, Context, Result};
use chess_core::{key, legal_sorted, move_from_code, play, Key};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const EPS: f64 = 1e-12;
type Policy = HashMap<Key, BookMove>;
type Limits = HashMap<Key, f64>;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct Gate {
    pub max_loss: f64,
    pub window: usize,
}
impl Gate {
    pub fn validate(self) -> Result<()> {
        ensure!(
            self.window > 0 && self.window <= 128,
            "window must be 1..128 own moves"
        );
        ensure!(
            self.max_loss.is_finite() && self.max_loss >= 0.,
            "invalid cumulative limit"
        );
        Ok(())
    }
}

// Each component is the maximum sum of a suffix of exactly that length (zero
// padded). These maxima need not come from the same path. Never add two maxima.
fn advance(previous: &[f64], cost: f64) -> Vec<f64> {
    std::iter::once(0.)
        .chain(previous.iter().take(previous.len() - 1).map(|x| x + cost))
        .collect()
}
fn merge(target: &mut [f64], source: &[f64]) {
    for (x, y) in target.iter_mut().zip(source) {
        *x = x.max(*y);
    }
}

/// Read the pre-nomination menu of a training graph. Admitted alternatives
/// below the booking floor or hidden by a force remain in pending. A scored
/// own move rejected by the gates carries DUBIOUS. Permanent exclusions
/// are independent of temporary optimizer cuts and force lines.
#[derive(Clone, Copy)]
pub struct Reference<'a> {
    pub trust: u64,
    pub excluded: &'a HashSet<(Key, u16)>,
}

impl Reference<'_> {
    fn best(self, g: &Graph, id: u32) -> Option<f64> {
        let x = &g.nodes[id as usize];
        let trusted = |code, games: u32, cp: f64| {
            games > 0
                && u64::from(games) >= self.trust
                && cp.is_finite()
                && !self.excluded.contains(&(x.key, code))
        };
        let active = x.edges.iter().filter_map(|e| {
            let cp = g.nodes[e.child as usize].cp;
            (e.flags & CAND != 0 && trusted(e.code, e.games, cp)).then(|| utility(cp, g.our_white))
        });
        let pending = x.pending.iter().filter_map(|e| {
            let cp = f64::from(e.cp);
            (e.flags & DUBIOUS == 0 && trusted(e.code, e.games, cp))
                .then(|| utility(cp, g.our_white))
        });
        active.chain(pending).reduce(f64::max)
    }
}

fn menu(g: &Graph, id: u32, reference: Reference<'_>) -> Result<Vec<(u16, f64)>> {
    let x = &g.nodes[id as usize];
    ensure!(
        x.ours && x.games >= g.book_min_games,
        "not a bookable position"
    );
    let mut moves = Vec::new();
    for e in &x.edges {
        if e.flags & CAND == 0
            || reference.excluded.contains(&(x.key, e.code))
            || g.forced.get(&x.key).is_some_and(|&c| c != e.code)
        {
            continue;
        }
        let cp = g.nodes[e.child as usize].cp;
        ensure!(cp.is_finite(), "bookable candidate missing engine score");
        moves.push((e.code, utility(cp, g.our_white)));
    }
    ensure!(
        !moves.is_empty(),
        "no eligible candidate before the cumulative gate"
    );
    let best = reference
        .best(g, id)
        .context("no trusted comparison for the cumulative gate")?;
    for m in &mut moves {
        m.1 = (best - m.1).max(0.);
    }
    Ok(moves)
}

fn charge(g: &Graph, m: &BookMove, reference: Reference<'_>) -> Result<f64> {
    menu(g, m.node, reference)?
        .into_iter()
        .find(|p| p.0 == m.code)
        .map(|p| p.1)
        .context("selected move is outside the fixed eligible menu")
}

struct Check {
    reached: HashSet<Key>,
    predecessors: HashMap<Key, HashSet<Key>>,
    cuts: Limits,
    peak: f64,
}

// Traverse the actual one-move-per-position export. Include legal transpositions
// via replies below the population threshold, even through a different ply.
fn check(g: &Graph, policy: &Policy, gate: Gate, reference: Reference<'_>) -> Result<Check> {
    gate.validate()?;
    let mut res = Check {
        reached: HashSet::new(),
        predecessors: HashMap::new(),
        cuts: HashMap::new(),
        peak: 0.,
    };
    let mut frontier = HashMap::new();
    let start = g.board(0);
    if g.our_white {
        frontier.insert(key(&start), vec![0.; gate.window]);
    } else {
        for mv in legal_sorted(&start) {
            frontier.insert(key(&play(&start, mv)), vec![0.; gate.window]);
        }
    }
    for _ in 0..(g.horizon as usize + usize::from(g.our_white)) / 2 {
        let mut next = HashMap::new();
        for (k, suffix) in frontier {
            let Some(m) = policy.get(&k) else { continue };
            res.reached.insert(k);
            let spent = suffix[gate.window - 1];
            let cost = charge(g, m, reference)?;
            res.peak = res.peak.max(spent + cost);
            if spent + cost > gate.max_loss + EPS {
                let left = (gate.max_loss - spent).max(0.);
                let bound = res.cuts.entry(k).or_insert(left);
                *bound = bound.min(left);
                continue;
            }
            let out = advance(&suffix, cost);
            let b = g.board(m.node);
            let child = play(&b, move_from_code(&b, m.code).context("illegal book move")?);
            for reply in legal_sorted(&child) {
                let dst = key(&play(&child, reply));
                if policy.contains_key(&dst) {
                    res.predecessors.entry(dst).or_default().insert(k);
                    merge(
                        next.entry(dst).or_insert_with(|| vec![0.; gate.window]),
                        &out,
                    );
                }
            }
        }
        frontier = next;
        if frontier.is_empty() {
            break;
        }
    }
    Ok(res)
}

#[derive(Debug, Serialize, Default)]
pub struct Audit {
    pub iterations: usize,
    pub restricted_positions: usize,
    pub fallback_positions: usize,
    pub peak: f64,
    pub discarded_unreachable: usize,
    pub dp_budget: i64,
}

// Re-run the cross-fitted choice at the control's price, including its reach
// updates, and then reallocate the position budget. A reduced menu may change
// choices upstream of the first failure. Stop values retain all game evidence.
fn reselect(
    g: &Graph,
    base: &CrossBase,
    original: &Values,
    price: f64,
    opt: &OptParams,
) -> Result<OptResult> {
    let cond = conditional_reach(g);
    let mut reach = cond.clone();
    let mut pass = cross_pass(g, base, price, &reach);
    for _ in 0..3 {
        let actual = book_reach(g, &pass);
        for (r, (&c, &a)) in reach.iter_mut().zip(cond.iter().zip(&actual)) {
            *r = c.max(a);
        }
        pass = cross_pass(g, base, price, &reach);
    }
    // Retain the control's unpriced eligibility screen to isolate the cap.
    let mut within = HashMap::new();
    for (i, x) in g.nodes.iter().enumerate() {
        if x.ours && original.choice[i] >= 0 {
            if let Some(e) = x.edges.get(pass.book_move[i] as usize) {
                within.insert(i as u32, e.code);
            }
        }
    }
    optimise(
        g,
        &base.v,
        &OptParams {
            within: Some(Arc::new(within)),
            ..opt.clone()
        },
    )
}

pub struct Selection<'a> {
    pub reference: Reference<'a>,
    pub base: &'a CrossBase,
    pub original: &'a Values,
    pub price: f64,
    pub opt: &'a OptParams,
    /// Position-specific substitutions applied only when the position is booked.
    pub overrides: &'a HashMap<Key, u16>,
}

impl Selection<'_> {
    /// Start each arm from the same control. Cuts tighten monotonically within
    /// one arm. This is conservative if a later pass changes a prefix.
    pub fn run(
        &self,
        g: &mut Graph,
        control: &OptResult,
        gate: Gate,
        export: impl Fn(&Graph, &[BookMove]) -> Vec<BookMove>,
    ) -> Result<(Vec<BookMove>, Audit)> {
        gate.validate()?;
        let mut proposed = control.moves.clone();
        let mut limits = Limits::new();
        let mut protect = Policy::new();
        let mut opt = self.opt.clone();
        let mut audit = Audit::default();
        for round in 0..64 {
            let selected = export(g, &proposed);
            let mut policy = Policy::new();
            for mut m in selected {
                let k = g.nodes[m.node as usize].key;
                if let Some(&code) = self.overrides.get(&k) {
                    m.code = code;
                }
                ensure!(
                    policy.insert(k, m).is_none(),
                    "duplicate decision after position export"
                );
            }
            let mut fallback = HashSet::new();
            for (&k, m) in &protect {
                if let std::collections::hash_map::Entry::Vacant(entry) = policy.entry(k) {
                    entry.insert(m.clone());
                    fallback.insert(k);
                }
            }
            let state = check(g, &policy, gate, self.reference)?;
            let count = state.reached.len() as i64;
            eprintln!(
                "cumulative {:?}: pass {round}, {} first failures, {} reached, peak {:.6}",
                gate,
                state.cuts.len(),
                count,
                state.peak
            );
            if state.cuts.is_empty() && count <= self.opt.budget {
                audit.iterations = round;
                audit.fallback_positions = fallback.intersection(&state.reached).count();
                audit.discarded_unreachable = policy.len() - state.reached.len();
                audit.restricted_positions = limits.len();
                audit.peak = state.peak;
                audit.dp_budget = opt.budget;
                let mut out: Vec<_> = policy
                    .into_iter()
                    .filter(|p| state.reached.contains(&p.0))
                    .map(|p| p.1)
                    .collect();
                out.sort_by_key(|m| m.node);
                return Ok((out, audit));
            }
            if state.cuts.is_empty() {
                opt.budget -= count - self.opt.budget;
                ensure!(opt.budget > 0, "insufficient budget for protected replies");
            }
            // Preserve a response on each control prefix that leads to a
            // breach. The optimiser may reroute upstream, but cannot satisfy
            // the cap by deleting an earlier decision on the unchanged route.
            if round == 0 {
                let mut todo: Vec<_> = state.cuts.keys().copied().collect();
                while let Some(k) = todo.pop() {
                    if protect.contains_key(&k) {
                        continue;
                    }
                    let m = &policy[&k];
                    let best = menu(g, m.node, self.reference)?
                        .into_iter()
                        .min_by(|a, b| a.1.total_cmp(&b.1))
                        .context("no fallback")?;
                    protect.insert(
                        k,
                        BookMove {
                            node: m.node,
                            code: self.overrides.get(&k).copied().unwrap_or(best.0),
                        },
                    );
                    if let Some(v) = state.predecessors.get(&k) {
                        todo.extend(v.iter().copied());
                    }
                }
            }
            for (k, left) in state.cuts {
                let m = &policy[&k];
                ensure!(
                    !self.overrides.contains_key(&k),
                    "a requested substitution exceeds the cap"
                );
                ensure!(
                    limits.get(&k).is_none_or(|old| left + EPS < *old),
                    "stalled cumulative cut"
                );
                limits.insert(k, left);
                // A trusted reference can be unbookable. Never invent a free
                // fallback. If none fits, allow reallocation or an earlier exit.
                let Some(best) = menu(g, m.node, self.reference)?
                    .into_iter()
                    .filter(|p| p.1 <= left + EPS)
                    .min_by(|a, b| a.1.total_cmp(&b.1))
                else {
                    protect.remove(&k);
                    continue;
                };
                protect.insert(
                    k,
                    BookMove {
                        node: m.node,
                        code: best.0,
                    },
                );
            }
            // Temporarily mask selection flags only. Restore even on error so the
            // next cap cannot inherit a pruned menu or a cheaper reference.
            let mut mask = Vec::new();
            for (i, x) in g.nodes.iter().enumerate() {
                let Some(&left) = limits.get(&x.key) else {
                    continue;
                };
                if !x.ours || x.edges.is_empty() {
                    continue;
                }
                let moves = menu(g, i as u32, self.reference)?;
                for (j, e) in x.edges.iter().enumerate() {
                    if moves.iter().any(|p| p.0 == e.code && p.1 > left + EPS) {
                        mask.push((i, j));
                    }
                }
            }
            for &(i, j) in &mask {
                g.nodes[i].edges[j].flags &= !CAND;
            }
            let result = reselect(g, self.base, self.original, self.price, &opt);
            for (i, j) in mask {
                g.nodes[i].edges[j].flags |= CAND;
            }
            proposed = result?.moves;
        }
        anyhow::bail!("cumulative selection did not converge; no export")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collect::{Edge, Node, State};
    use crate::packed::Packed;
    use chess_core::{move_code, parse_san, shakmaty::Chess};
    fn position(line: &str) -> Chess {
        let mut b = Chess::default();
        for s in line.split_whitespace() {
            let m = parse_san(&b, s.as_bytes()).unwrap();
            b = play(&b, m);
        }
        b
    }
    fn add(g: &mut Graph, line: &str, choice: &str, cp: f64, best: &str, top: f64) -> BookMove {
        let b = position(line);
        let mut x = Node::new(
            key(&b),
            line.split_whitespace().count() as u8,
            true,
            999.,
            State::Expanded,
            f64::NAN,
        );
        x.games = 100;
        for (s, score) in [(choice, cp), (best, top)] {
            let m = parse_san(&b, s.as_bytes()).unwrap();
            let child = play(&b, m);
            x.edges.push(Edge {
                code: move_code(m),
                child: g.nodes.len() as u32,
                flags: CAND,
                games: 50,
                score: 0.5,
                p: 0.5,
                q: 1.,
                wdb: [25, 0, 25],
            });
            g.nodes.push(Node::new(
                key(&child),
                x.ply + 1,
                false,
                score,
                State::Open,
                f64::NAN,
            ));
            g.boards.push(Packed::pack(&child).unwrap());
        }
        let out = BookMove {
            node: g.nodes.len() as u32,
            code: x.edges[0].code,
        };
        g.nodes.push(x);
        g.boards.push(Packed::pack(&b).unwrap());
        out
    }
    fn reference() -> Reference<'static> {
        static EMPTY: std::sync::LazyLock<HashSet<(Key, u16)>> =
            std::sync::LazyLock::new(HashSet::new);
        Reference {
            trust: 20,
            excluded: &EMPTY,
        }
    }
    #[test]
    fn independent_reference_on_both_sides() {
        for white in [false, true] {
            let mut g = black();
            g.our_white = white;
            g.min_cand_games = 50;
            let (line, chosen, other) = if white {
                ("", "h3", "b3")
            } else {
                ("h3", "a5", "b5")
            };
            let top = if white { 45. } else { -45. };
            let mv = add(&mut g, line, chosen, 0., other, top);
            let i = mv.node as usize;
            let k = g.nodes[i].key;
            let baseline = charge(&g, &mv, reference()).unwrap();
            assert!(baseline > 0.04);
            g.forced.insert(k, mv.code);
            assert_eq!(charge(&g, &mv, reference()).unwrap(), baseline);
            let e = g.nodes[i].edges.pop().unwrap();
            g.nodes[i].pending.push(crate::collect::Pending {
                code: e.code,
                p: 0.25,
                cp: top as f32,
                games: 25,
                score: 0.5,
                flags: 0,
                wdb: [12, 1, 12],
            });
            assert_eq!(
                menu(&g, mv.node, reference()).unwrap(),
                vec![(mv.code, baseline)]
            );
            let banned = HashSet::from([(k, e.code)]);
            assert_eq!(
                charge(
                    &g,
                    &mv,
                    Reference {
                        trust: 20,
                        excluded: &banned
                    }
                )
                .unwrap(),
                0.
            );
            for (games, flags, score) in [
                (19, 0, top as f32),
                (25, DUBIOUS, top as f32),
                (25, 0, f32::NAN),
            ] {
                let q = &mut g.nodes[i].pending[0];
                q.games = games;
                q.flags = flags;
                q.cp = score;
                assert_eq!(charge(&g, &mv, reference()).unwrap(), 0.);
            }
        }
    }
    fn black() -> Graph {
        let b = Chess::default();
        let mut g = Graph::from_nodes(
            vec![Node::new(key(&b), 0, false, 0., State::Expanded, f64::NAN)],
            false,
            30,
            150.,
        );
        g.boards.push(Packed::pack(&b).unwrap());
        g
    }
    #[test]
    fn transposing_paths_need_the_stricter_history() {
        let mut g = black();
        let first = add(&mut g, "a3", "a5", 42., "Nh6", -18.);
        let second = add(&mut g, "h3", "a5", 22., "h6", 22.);
        let reply = add(&mut g, "h3 a5 a3", "h5", -8., "Ra6", -39.);
        let k = key(&position("a3 a5 h3"));
        assert_eq!(k, key(&position("h3 a5 a3")));
        let mut p = Policy::new();
        p.insert(key(&position("h3")), second);
        p.insert(k, reply.clone());
        let gate = Gate {
            window: 5,
            max_loss: 0.08,
        };
        assert!(check(&g, &p, gate, reference()).unwrap().cuts.is_empty());
        p.insert(key(&position("a3")), first);
        let audit = check(&g, &p, gate, reference()).unwrap();
        assert_eq!(audit.cuts.len(), 1);
        assert!((audit.peak - 0.083623).abs() < 1e-5);
        assert!(check(&g, &p, Gate { window: 1, ..gate }, reference())
            .unwrap()
            .cuts
            .is_empty());
        assert!(check(
            &g,
            &p,
            Gate {
                max_loss: audit.peak,
                ..gate
            },
            reference()
        )
        .unwrap()
        .cuts
        .is_empty());
        p.get_mut(&k).unwrap().code = g.nodes[reply.node as usize].edges[1].code;
        assert!(check(&g, &p, gate, reference()).unwrap().cuts.is_empty());
    }
    #[test]
    fn zero_cost_ties_and_excluded_leader() {
        let mut g = black();
        let a = add(&mut g, "h3", "a5", 22., "h6", 22.);
        assert_eq!(charge(&g, &a, reference()).unwrap(), 0.);
        let b = add(&mut g, "a3", "a5", 42., "Nh6", -18.);
        assert!(charge(&g, &b, reference()).unwrap() > 0.055);
        g.nodes[b.node as usize].edges[1].flags = 0;
        assert_eq!(charge(&g, &b, reference()).unwrap(), 0.);
        g.nodes[b.node as usize].edges[0].flags = 0;
        assert!(charge(&g, &b, reference()).is_err());
    }
    #[test]
    fn expiry_and_distinct_suffix_maxima() {
        let mut h = vec![0.; 5];
        for x in [0.05, 0., 0., 0.] {
            h = advance(&h, x);
        }
        assert_eq!(h[4], 0.05);
        merge(&mut h, &[0., 0.03, 0.03, 0.03, 0.03]);
        assert_eq!(h[4], 0.05);
        h = advance(&h, 0.);
        assert_eq!(h[4], 0.03);
        assert_eq!(advance(&[0.], 0.05), vec![0.]);
        for (window, max_loss) in [(0, 0.06), (5, -0.01), (5, f64::NAN)] {
            assert!(Gate { window, max_loss }.validate().is_err());
        }
    }
}
