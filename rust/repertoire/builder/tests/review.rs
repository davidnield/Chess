//! Synthetic inputs for regression tests. No published games or personal selections.
//! Regression tests for the evaluator.
//! The World fixture and helpers come from builder/tests/empirical.rs.
//! These seven regressions were reproduced before the referee and selection repairs.
use anyhow::Result;
use builder::collect::{utility, BookMoves, Expander, ExploreRecipe, Graph, Menu, MoveInfo, Query};
use builder::driver::{build, BuildParams};
use builder::optimise::OptParams;
use builder::values::values;
use chess_core::shakmaty::{san::San, Chess};
use chess_core::{key, legal_sorted, move_code, parse_san, play, Key};
use std::collections::HashMap;

/// Per position: per SAN, (white wins, draws, black wins, admitted, child cp); and games with no
/// next move (white wins, draws, black wins).
#[derive(Default)]
struct World {
    our_white: bool,
    moves: HashMap<Key, Vec<(String, [u64; 3], bool, f64)>>,
    extra: HashMap<Key, [u64; 3]>,
    evals: HashMap<Key, f64>,
}

fn pos(line: &str) -> Chess {
    let mut b = Chess::default();
    for s in line.split_whitespace() {
        let m = parse_san(&b, s.as_bytes()).unwrap_or_else(|| panic!("{s} illegal in {line}"));
        b = play(&b, m);
    }
    b
}

/// (white wins, draws, black wins) for `n` games where White scores `s`, no draws.
fn wdb(n: u64, s: f64) -> [u64; 3] {
    let w = (n as f64 * s).round() as u64;
    [w, 0, n - w]
}

impl World {
    fn new(our_white: bool) -> World {
        World {
            our_white,
            ..Default::default()
        }
    }
    /// moves: (SAN, games, White's score, admitted, child cp)
    fn at(&mut self, line: &str, moves: &[(&str, u64, f64, bool, f64)]) {
        let b = pos(line);
        let k = key(&b);
        let mut v = Vec::new();
        for &(san, n, s, adm, cp) in moves {
            let child = play(&b, parse_san(&b, san.as_bytes()).unwrap());
            self.evals.insert(key(&child), cp);
            v.push((san.to_string(), wdb(n, s), adm, cp));
        }
        self.moves.insert(k, v);
    }
}

impl Expander for World {
    fn evals(&mut self, keys: &[Key]) -> Result<Vec<f64>> {
        Ok(keys
            .iter()
            .map(|k| *self.evals.get(k).unwrap_or(&f64::NAN))
            .collect())
    }
    fn menus(&mut self, q: &[Query]) -> Result<Vec<Menu>> {
        let mut out = Vec::new();
        for x in q {
            let legal = legal_sorted(x.board);
            let spec = self.moves.get(&x.key);
            let extra = *self.extra.get(&x.key).unwrap_or(&[0; 3]);
            let mut moves = Vec::new();
            for m in &legal {
                let san = San::from_move(x.board, *m).to_string();
                let child_cp = *self
                    .evals
                    .get(&key(&play(x.board, *m)))
                    .unwrap_or(&f64::NAN);
                let (w, adm, cp) = spec
                    .and_then(|s| s.iter().find(|e| e.0 == san))
                    .map_or(([0; 3], false, child_cp), |e| (e.1, e.2, e.3));
                let n: u64 = w.iter().sum();
                moves.push(MoveInfo {
                    code: move_code(*m),
                    p: n as f64,
                    admitted: adm && x.ours,
                    dubious: x.ours && !adm && n > 0 && !cp.is_nan(),
                    cp,
                    wdb: w,
                });
            }
            let total: f64 =
                moves.iter().map(|m| m.p).sum::<f64>() + extra.iter().sum::<u64>() as f64;
            for m in moves.iter_mut() {
                m.p = if total > 0. { m.p / total } else { 0. };
            }
            let side = |cp: f64| utility(cp, self.our_white);
            let best = moves
                .iter()
                .enumerate()
                .filter(|(_, m)| m.admitted)
                .max_by(|a, b| side(a.1.cp).total_cmp(&side(b.1.cp)))
                .map(|(i, _)| i);
            let cands = moves.iter().filter(|m| m.p > 0.).count() as u16;
            out.push(Menu {
                moves,
                cands,
                best,
                extra,
            });
        }
        Ok(out)
    }
}

fn params(margin: f64, budget: i64) -> BuildParams {
    BuildParams {
        explore: ExploreRecipe {
            margin,
            min_reach: 0.,
            threshold: 0.,
            trunk_reach: 0.,
            trunk_q: 0.25,
            trunk_max_ply: 0,
            max_rounds: 20,
        },
        opt: OptParams {
            budget,
            ..Default::default()
        },
        mode: builder::driver::Mode::Raw,
        priced: false,
    }
}

fn root_move(g: &Graph, moves: &[builder::optimise::BookMove]) -> Option<String> {
    let m = moves.iter().find(|m| m.node == 0)?;
    let board = &g.board(0);
    Some(San::from_move(board, chess_core::move_from_code(board, m.code).unwrap()).to_string())
}

/// Equal up to the f32 the stored scores are kept in.
fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-6
}

#[test]
fn review_opens_the_best_eligible_candidate() {
    let mut w = World::new(true);
    // Only h4 clears the 50-game floor. Both moves passed the engine gate.
    w.at(
        "",
        &[("a4", 49, 0.60, true, 30.), ("h4", 51, 0.55, true, 20.)],
    );

    let mut g = Graph::new(&mut w, true, 4, 5e-6, 0.002, 150.).unwrap();
    g.min_cand_games = 50;
    g.sweep(&mut w).unwrap();
    assert_eq!(g.nodes[0].edges.len(), 1);
    assert_eq!(
        g.nodes[0]
            .edges
            .iter()
            .filter(|e| e.flags & builder::collect::FULL != 0)
            .count(),
        1
    );
}

#[test]
fn review_unfollowed_reply_does_not_change_value_between_pending_and_rest() {
    let run = |floor| {
        let mut w = World::new(false);
        // Black. The rare reply gives Black zero empirical points, but 0.5 engine.
        w.at("", &[("a4", 998, 0.5, false, 0.), ("h4", 1, 1., false, 0.)]);
        // epsilon prevents following h4 in both runs.
        let mut g = Graph::new(&mut w, false, 1, 0.005, floor, 150.).unwrap();
        g.eval_weight = 0.25;
        g.sweep(&mut w).unwrap();
        let v = values(&g);
        (v.off[0], v.var_off[0])
    };
    let pending = run(0.001);
    let rest = run(0.002);
    assert!(
        (pending.0 - rest.0).abs() < 1e-10 && (pending.1 - rest.1).abs() < 1e-12,
        "pending {pending:?}, rest {rest:?}"
    );
}

#[test]
fn review_forced_move_survives_cross_choice() {
    let mut w = World::new(true);
    // h4 scores .60, better than stopping (.50), but loses to an excluded alternative.
    w.at(
        "",
        &[
            ("a4", 50000, 0.70, true, 20.),
            ("h4", 50000, 0.60, true, 20.),
            ("b4", 50000, 0.20, true, 20.),
        ],
    );
    let mut g = Graph::new(&mut w, true, 1, 5e-6, 0.002, 150.).unwrap();
    g.forced = builder::collect::resolve_force_lines(&["h4".into()], true).unwrap();
    let mut p = params(0.02, 1);
    p.mode = builder::driver::Mode::Cross;
    p.priced = true;
    let b = build(&mut g, &mut w, &p, |_, _| {}).unwrap();
    assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some("h4"));
}

#[test]
fn review_graph_roundtrip_preserves_restrictions() {
    let mut w = World::new(true);
    let mut g = Graph::new(&mut w, true, 1, 5e-6, 0.002, 150.).unwrap();
    g.forced = builder::collect::resolve_force_lines(&["h4".into()], true).unwrap();
    g.book_min_games = 123;
    let mut r: Graph = serde_json::from_slice(&serde_json::to_vec(&g).unwrap()).unwrap();
    r.restore();
    assert_eq!((r.forced.len(), r.book_min_games), (1, 123));
}

// A small mixed population menu. It feeds exactly the same mix_shares function
// as the production expander. The White h4 reply has OTB games but no online
// games or evaluation. For a4 White scored .80, so Black scored .20.
struct Mixed(World);
impl Expander for Mixed {
    fn evals(&mut self, keys: &[Key]) -> Result<Vec<f64>> {
        self.0.evals(keys)
    }
    fn menus(&mut self, q: &[Query]) -> Result<Vec<Menu>> {
        let mut menus = self.0.menus(q)?;
        for (x, menu) in q.iter().zip(&mut menus) {
            if x.key == key(&pos("")) {
                let h4 = move_code(parse_san(&pos(""), b"h4").unwrap());
                let online = menu
                    .moves
                    .iter()
                    .map(|m| m.wdb.iter().sum::<u64>() as f64)
                    .collect::<Vec<_>>();
                let otb = menu
                    .moves
                    .iter()
                    .map(|m| if m.code == h4 { 50. } else { 0. })
                    .collect::<Vec<_>>();
                let shares = builder::collect::mix_shares(&online, &otb, 0.5, 50.);
                for (m, p) in menu.moves.iter_mut().zip(shares) {
                    m.p = p;
                }
            }
        }
        Ok(menus)
    }
}

#[test]
fn review_empty_book_equals_stop_with_unresolved_reply() {
    let mut w = Mixed(World::new(false));
    w.0.evals.insert(key(&pos("")), 0.);
    w.0.at("", &[("a4", 100, 0.80, false, 0.)]);
    let p = builder::score::ScoreParams {
        our_white: false,
        horizon: 1,
        epsilon: 5e-6,
        share_floor: 0.002,
        prior_games: 150.,
        prior_k: 0.00261,
    };
    let r = builder::score::score_book(&mut w, &p, &BookMoves::default()).unwrap();
    assert!(
        close(r.root_off, r.value),
        "stop {} empty book {}",
        r.root_off,
        r.value
    );
}

#[test]
fn review_otb_only_menu_follows_its_reply() {
    // Isolate an OTB-only opponent position. An observed 100% OTB response
    // goes from a level engine prior to +100 for White. No online results.
    let mut w = Mixed(World::new(false));
    w.0.evals.insert(key(&pos("")), 0.);
    w.0.evals.insert(key(&pos("h4")), 100.);
    let mut g = Graph::new(&mut w, false, 1, 5e-6, 0.002, 150.).unwrap();
    g.sweep(&mut w).unwrap();
    assert_eq!(g.nodes[0].edges[0].p, 1.);
    let v = values(&g);
    assert!(
        close(v.off[0], utility(100., false)),
        "stop {} expected {}",
        v.off[0],
        utility(100., false)
    );
}

#[test]
fn review_held_out_singleton_does_not_enter_both_folds() {
    // Losing reply for Black in a single game, no child eval. This can be
    // pooled in rest or kept as pending without following it in either case.
    let run = |floor| {
        let mut w = World::new(false);
        w.at(
            "",
            &[("a4", 998, 0.5, false, 0.), ("h4", 1, 1., false, f64::NAN)],
        );
        let mut g = Graph::new(&mut w, false, 1, 0.005, floor, 150.).unwrap();
        g.sweep(&mut w).unwrap();
        let b = builder::values::cross_base(&g);
        (b.va.off[0], b.vb.off[0])
    };
    let p = run(0.001);
    let r = run(0.002);
    assert!(
        close(p.0, r.0) && close(p.1, r.1),
        "pending {p:?}, rest {r:?}"
    );
}

#[test]
fn mixed_endings_keep_their_weight_and_dropped_mass_is_reported() {
    let mut w = World::new(false);
    w.at("", &[("a4", 75, 0.80, false, 0.)]);
    w.extra.insert(key(&pos("")), [0, 0, 25]);
    let p = builder::score::ScoreParams {
        our_white: false,
        horizon: 2,
        epsilon: 5e-6,
        share_floor: 0.002,
        prior_games: 150.,
        prior_k: 0.00261,
    };
    let mut book = BookMoves::default();
    let b = pos("a4");
    book.add(key(&b), None, move_code(parse_san(&b, b"h5").unwrap()));
    let r = builder::score::score_book(&mut w, &p, &book).unwrap();
    assert!(close(r.value, 0.40));
    assert!(close(r.first_dropped_reach, 0.75));
    assert_eq!((r.played, r.outside_core, r.distinct_played), (0, 1, 0));
}

#[test]
fn a_miss_ends_preparation_recursively() {
    let mut w = World::new(true);
    w.at(
        "",
        &[("a4", 100, 0.7, true, 0.), ("h4", 100, 0.3, true, 0.)],
    );
    w.at("a4", &[("h5", 100, 0.7, false, 0.)]);
    w.at(
        "a4 h5",
        &[("Na3", 50, 0.9, true, 0.), ("h4", 50, 0.5, true, 0.)],
    );
    let p = builder::score::ScoreParams {
        our_white: true,
        horizon: 3,
        epsilon: 5e-6,
        share_floor: 0.002,
        prior_games: 150.,
        prior_k: 0.00261,
    };
    let mut book = BookMoves::default();
    for (line, san) in [("", "a4"), ("a4 h5", "Na3")] {
        let b = pos(line);
        book.add(
            key(&b),
            None,
            move_code(parse_san(&b, san.as_bytes()).unwrap()),
        );
    }
    let r = builder::score::score_book(&mut w, &p, &book).unwrap();
    for (rate, score) in r.recall {
        assert!(close(score, 0.5 + 0.2 * rate + 0.2 * rate * rate));
    }
    assert_eq!(r.distinct_played, 2);
}

#[test]
fn selected_pass_uses_the_actual_book_even_for_unopened_candidates() {
    let mut w = World::new(true);
    w.at(
        "",
        &[("a4", 50, 0.5, true, 20.), ("h4", 50, 0.5, true, 10.)],
    );
    w.at("h4", &[("a5", 50, 0.5, false, 0.)]);
    let mut g = Graph::new(&mut w, true, 2, 5e-6, 0.002, 150.).unwrap();
    g.sweep(&mut w).unwrap();
    let d = g.node_at(key(&pos("h4")), 1).unwrap();
    assert_eq!(g.nodes[d as usize].state, builder::collect::State::Open);
    let mut book = BookMoves::default();
    book.add(
        key(&pos("")),
        None,
        move_code(parse_san(&pos(""), b"h4").unwrap()),
    );
    g.sweep_selected(&mut w, Some(&book)).unwrap();
    assert_eq!(g.nodes[d as usize].state, builder::collect::State::Expanded);
    assert_eq!(g.nodes[d as usize].reach, 1.);
}


#[test]
fn priced_selection_charges_the_full_future_cost_once() {
    use builder::values::{cross_base, cross_pass, STOP};
    let mut w = World::new(true);
    w.at("", &[("a4", 500, 0.5, true, 0.)]);
    w.at("a4", &[("h5", 500, 0.5, false, 0.)]);
    w.at("a4 h5", &[("Na3", 500, 0.6, true, 0.)]);
    let mut g = Graph::new(&mut w, true, 3, 0., 0., 150.).unwrap();
    g.sweep(&mut w).unwrap();
    let mut base = cross_base(&g);
    let id = |s| g.nodes.iter().position(|x| x.key == key(&pos(s))).unwrap();
    let (opp, next, leaf) = (id("a4"), id("a4 h5"), id("a4 h5 Na3"));
    for v in [&mut base.va, &mut base.vb, &mut base.v] {
        for (j, q) in [(0, 0.555), (opp, 0.60), (next, 0.30), (leaf, 0.60)] {
            v.off[j] = q;
            v.util[j] = q;
            v.var_off[j] = 0.;
        }
        v.var_off[opp] = 3. * v.tau2;
    }
    let reach = vec![1.; g.nodes.len()];
    let free = cross_pass(&g, &base, 0., &reach);
    assert!(free.choice[0] >= 0);
    let full = cross_pass(&g, &base, 0.03, &reach);
    // Two 0.03 costs make 0.60 worth 0.54. Stopping is worth 0.555.
    assert_eq!(full.choice[0], STOP);
    assert_eq!(full.choice_a[0], STOP);
    assert_eq!(full.choice_b[0], STOP);
    assert!(close(full.qa[opp], 0.57) && close(full.qb[opp], 0.57));
    assert!(close(full.qa[0], 0.555));
    g.discount_future_costs = true;
    let legacy = cross_pass(&g, &base, 0.03, &reach);
    // Legacy weight 0.4 discounts the downstream cost. 0.60 - 0.012 - 0.03 wins.
    assert!(legacy.choice[0] >= 0);
    assert_eq!(free.choice, cross_pass(&g, &base, 0., &reach).choice);
}

#[test]
fn unequal_fold_costs_stay_separate_from_noise() {
    use builder::values::CrossOption;
    let mut w = World::new(true);
    let g = Graph::new(&mut w, true, 3, 0., 0., 150.).unwrap();
    let v = values(&g);
    let gross = CrossOption { id: 0, a: 0.6, b: 0.6, var_a: v.tau2, var_b: 4. * v.tau2, util: 0.42 };
    let net = CrossOption { a: 0.57, b: 0.51, ..gross };
    let keys = gross.keys(&v, &v, &v);
    let adj = net.priced_keys(&v, &v, &v, 0.03, 0.09);
    assert!(close(adj.0, keys.0 - 0.03) && close(adj.1, keys.1 - 0.09));
    assert!(close(adj.2, keys.2 - 0.06));
}

#[test]
fn raw_fixed_offer_coverage_agrees_with_exact_transposition_search() {
    use builder::optimise::{book_value, optimise};
    let mut w = World::new(true);
    w.at("", &[("Na3", 800, 0.6, true, 0.), ("h4", 200, 0.1, false, 0.)]);
    w.at("Na3", &[("a5", 500, 0.6, false, 0.), ("Nh6", 300, 0.6, false, 0.)]);
    for line in ["Na3 a5", "Na3 Nh6"] {
        w.at(line, &[("b3", 300, 0.65, true, 0.), ("h4", 100, 0.35, false, 0.)]);
    }
    w.at("Na3 a5 b3", &[("Nh6", 300, 0.65, false, 0.)]);
    w.at("Na3 Nh6 b3", &[("a5", 300, 0.65, false, 0.)]);
    w.at("Na3 a5 b3 Nh6", &[("Bb2", 200, 0.8, true, 0.), ("g3", 100, 0.35, false, 0.)]);
    let mut g = Graph::new(&mut w, true, 5, 0.000001, 0., 150.).unwrap();
    g.raw_coverage = true;
    g.sweep(&mut w).unwrap();
    let v = values(&g);
    let mut options = Vec::new();
    for (line, m) in [("", "Na3"), ("Na3 a5", "b3"), ("Na3 Nh6", "b3"), ("Na3 a5 b3 Nh6", "Bb2")] {
        let b = pos(line);
        let j = g.nodes.iter().position(|x| x.key == key(&b)).unwrap() as u32;
        options.push((j, move_code(parse_san(&b, m.as_bytes()).unwrap())));
    }
    let within = std::sync::Arc::new(options.iter().copied().collect::<HashMap<_, _>>());
    for limit in 1..=4 {
        let mut exact = 0f64;
        for mask in 0usize..16 {
            if mask.count_ones() > limit { continue; }
            let subset: Vec<_> = options.iter().enumerate()
                .filter(|(i, _)| mask & (1 << i) != 0).map(|(_, pair)| *pair).collect();
            let (value, outside) = book_value(&g, &v, &subset).unwrap();
            assert_eq!(outside, 0);
            exact = exact.max(value);
        }
        let chosen = optimise(&g, &v, &OptParams {
            budget: i64::from(limit), within: Some(within.clone()), ..Default::default()
        }).unwrap();
        let actual: Vec<_> = chosen.moves.iter().map(|m| (m.node, m.code)).collect();
        assert!(actual.len() <= limit as usize);
        assert!(close(exact, book_value(&g, &v, &actual).unwrap().0), "budget {limit}");
    }
}

#[test]
fn saved_graph_preserves_cost_and_coverage_semantics() {
    let mut w = World::new(true);
    let mut g = Graph::new(&mut w, true, 2, 0., 0., 150.).unwrap();
    assert!(!g.discount_future_costs && !g.raw_coverage);
    g.raw_coverage = true;
    let mut obj = serde_json::to_value(&g).unwrap();
    let round: Graph = serde_json::from_value(obj.clone()).unwrap();
    assert!(!round.discount_future_costs && round.raw_coverage);
    obj.as_object_mut().unwrap().remove("discount_future_costs");
    obj.as_object_mut().unwrap().remove("raw_coverage");
    let old: Graph = serde_json::from_value(obj).unwrap();
    assert!(old.discount_future_costs && !old.raw_coverage);
}
