//! Synthetic inputs for regression tests. No published games or personal selections.
//! The builder on small synthetic worlds: real chess positions, made-up games and evals. Values
//! come from the population's results, pulled toward the engine by the prior.

use anyhow::Result;
use builder::collect::{utility, BookMoves, Expander, ExploreRecipe, Graph, Menu, MoveInfo, Query, State};
use builder::driver::{build, BuildParams};
use builder::optimise::{book_value, optimise, OptParams};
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
        World { our_white, ..Default::default() }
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
        Ok(keys.iter().map(|k| *self.evals.get(k).unwrap_or(&f64::NAN)).collect())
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
                let child_cp = *self.evals.get(&key(&play(x.board, *m))).unwrap_or(&f64::NAN);
                let (w, adm, cp) = spec.and_then(|s| s.iter().find(|e| e.0 == san)).map_or(([0; 3], false, child_cp), |e| (e.1, e.2, e.3));
                let n: u64 = w.iter().sum();
                moves.push(MoveInfo { code: move_code(*m), p: n as f64, admitted: adm && x.ours, dubious: x.ours && !adm && n > 0 && !cp.is_nan(), cp, wdb: w });
            }
            let total: f64 = moves.iter().map(|m| m.p).sum::<f64>() + extra.iter().sum::<u64>() as f64;
            for m in moves.iter_mut() {
                m.p = if total > 0. { m.p / total } else { 0. };
            }
            let side = |cp: f64| utility(cp, self.our_white);
            let best = moves.iter().enumerate().filter(|(_, m)| m.admitted).max_by(|a, b| side(a.1.cp).total_cmp(&side(b.1.cp))).map(|(i, _)| i);
            let cands = moves.iter().filter(|m| m.p > 0.).count() as u16;
            out.push(Menu { moves, cands, best, extra });
        }
        Ok(out)
    }
}

fn params(margin: f64, budget: i64) -> BuildParams {
    BuildParams { explore: ExploreRecipe { margin, min_reach: 0., threshold: 0., trunk_reach: 0., trunk_q: 0.25, trunk_max_ply: 0, max_rounds: 20 }, opt: OptParams { budget, ..Default::default() }, mode: builder::driver::Mode::Raw, priced: false }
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
fn a_stop_is_worth_the_populations_result_and_the_book_takes_the_better_move() {
    // horizon 1: both moves end at the horizon, worth their games' results (no prior)
    let mut w = World::new(true);
    w.at("", &[("h4", 100, 0.60, true, 30.), ("a4", 100, 0.50, true, 40.)]);
    let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 0.).unwrap();
    let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
    assert!(b.converged);
    assert!(close(b.values.off[0], 0.55), "stop {}", b.values.off[0]);
    assert!(close(b.values.attain[0], 0.60));
    // the engine prefers 1.a4; the results say 1.h4
    assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some("h4"));
    assert!(close(b.book.value, 0.60));
}

#[test]
fn the_selection_keys_keep_a_lucky_thin_move_from_winning() {
    // 1.h4 3-0 in three games, 1.a4 60% in a thousand, 1.b3 50% in a thousand, every child level
    let mut w = World::new(true);
    w.at("", &[("h4", 3, 1.0, true, 0.), ("a4", 1000, 0.60, true, 0.), ("b3", 1000, 0.50, true, 0.)]);
    w.evals.insert(key(&pos("")), 0.);
    for (m, want) in [(0., "h4"), (150., "a4")] {
        let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, m).unwrap();
        let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
        assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some(want), "prior {m}");
        // the value carried is the chosen move's raw result
        assert!(close(b.book.value, if want == "h4" { 1.0 } else { 0.60 }), "prior {m}: {}", b.book.value);
    }
}

#[test]
fn games_that_end_at_a_position_count_in_its_value() {
    // 1.h4: 90 games go on 1...h5 (White scores 50%), 10 end there, all won by White (resigned or
    // flagged): the reply node is worth 0.9 * 0.5 + 0.1 * 1
    let mut w = World::new(true);
    w.at("", &[("h4", 100, 0.55, true, 30.)]);
    w.at("h4", &[("h5", 90, 0.5, false, 30.)]);
    w.extra.insert(key(&pos("h4")), [10, 0, 0]);
    w.at("h4 h5", &[("Nh3", 90, 0.5, true, 30.)]);
    let mut g = Graph::new(&mut w, true, 3, 1e-3, 1e-3, 0.).unwrap();
    let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
    let h4 = g.node_at(key(&pos("h4")), 1).unwrap() as usize;
    assert_eq!(g.nodes[h4].state, State::Expanded);
    assert!(close(b.values.off[h4], 0.55), "reply node {}", b.values.off[h4]);
    assert!(close(b.values.attain[0], 0.55));
}

#[test]
fn a_trap_the_gates_reject_is_not_credited_to_stopping_but_a_blunder_keeps_its_cost() {
    // after 1.h4 h5 (ours, ply 2): Nh3 is admitted (50%); a3 fails the gates (engine -300) but
    // scores 90% because the population falls for it; g3 also fails (engine -100) and scores 10%
    let mut w = World::new(true);
    w.at("", &[("h4", 1000, 0.6, true, 30.)]);
    w.at("h4", &[("h5", 1000, 0.6, false, 30.)]);
    w.at("h4 h5", &[("Nh3", 500, 0.5, true, 0.), ("a3", 400, 0.9, false, -300.), ("g3", 100, 0.1, false, -100.)]);
    let mut g = Graph::new(&mut w, true, 3, 1e-3, 1e-3, 0.).unwrap();
    let b = build(&mut g, &mut w, &params(0.0, 5), |_, _| {}).unwrap();
    let x = g.node_at(key(&pos("h4 h5")), 2).unwrap() as usize;
    let (u_first, u_other) = (utility(-300., true), utility(-100., true));
    let want = 0.5 * 0.5 + 0.4 * u_first.min(0.9) + 0.1 * 0.1f64.min(u_other);
    assert!(close(b.values.off[x], want), "stop {} vs {want}", b.values.off[x]);
    // uncapped, stopping (0.25 + 0.36 + 0.01 = 0.62) would beat 2.Nh3 (0.5); capped it does not
    assert!(b.values.off[x] < 0.5);
    assert!(close(b.values.attain[x], 0.5));
    let knight = b.book.moves.iter().any(|m| m.node as usize == x);
    assert!(knight, "the book plays 2.Nh3 rather than stop in front of the trap");
}

#[test]
fn exploration_opens_a_candidate_within_the_margin_and_the_book_follows_results() {
    // the engine opens 1.h4 first (+50 vs +30); 1.a4 scores better and is opened, explored, booked
    let mut w = World::new(true);
    w.at("", &[("h4", 1000, 0.52, true, 50.), ("a4", 1000, 0.56, true, 30.)]);
    w.at("h4", &[("h5", 1000, 0.52, false, 50.)]);
    w.at("h4 h5", &[("Nh3", 1000, 0.52, true, 50.)]);
    w.at("a4", &[("a5", 1000, 0.56, false, 30.)]);
    w.at("a4 a5", &[("b3", 600, 0.60, true, 30.), ("Nh3", 400, 0.50, true, 20.)]);
    let mut g = Graph::new(&mut w, true, 3, 1e-3, 1e-3, 0.).unwrap();
    let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
    assert!(b.converged);
    let a4 = g.node_at(key(&pos("a4")), 1).unwrap() as usize;
    assert_eq!(g.nodes[a4].state, State::Expanded, "1.a4 was explored");
    assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some("a4"));
    // 1.a4 a5 2.b3 (60%) is booked: the value is the explored line's
    assert!(close(b.book.value, 0.60), "book {}", b.book.value);
}

#[test]
fn with_no_budget_limit_the_optimiser_reaches_attain() {
    let mut w = World::new(true);
    w.at("", &[("h4", 1000, 0.52, true, 50.), ("a4", 1000, 0.56, true, 30.)]);
    w.at("h4", &[("h5", 700, 0.52, false, 50.), ("b5", 300, 0.40, false, 40.)]);
    w.at("h4 h5", &[("Nh3", 700, 0.52, true, 50.), ("Rh3", 100, 0.62, true, 40.)]);
    w.at("h4 b5", &[("Nh3", 300, 0.40, true, 40.), ("g3", 50, 0.55, true, 30.)]);
    w.at("a4", &[("a5", 1000, 0.56, false, 30.)]);
    w.at("a4 a5", &[("b3", 600, 0.60, true, 30.)]);
    let mut g = Graph::new(&mut w, true, 3, 1e-3, 1e-3, 5.).unwrap();
    let b = build(&mut g, &mut w, &params(1.0, 50), |_, _| {}).unwrap();
    let v = values(&g);
    let r = optimise(&g, &v, &OptParams { budget: 50, ..Default::default() }).unwrap();
    assert!((r.value - v.attain[0]).abs() < 1e-9, "optimiser {} vs attain {}", r.value, v.attain[0]);
    assert!(close(b.book.value, v.attain[0]));
}

#[test]
fn scoring_plays_the_books_move_even_where_the_gates_reject_it_or_it_has_no_games() {
    // the scored book plays 1.h4 (admitted) and after 1...h5 2.Rh3, which these data reject and
    // which has no games here: the book still plays it, worth its engine value
    let mut w = World::new(true);
    w.at("", &[("h4", 1000, 0.55, true, 30.), ("a4", 1000, 0.50, true, 30.)]);
    w.at("h4", &[("h5", 1000, 0.55, false, 30.)]);
    w.at("h4 h5", &[("Nh3", 1000, 0.55, true, 30.)]);
    w.evals.insert(key(&pos("h4 h5 Rh3")), 100.);
    let mut g = Graph::new(&mut w, true, 3, 1e-3, 1e-3, 0.).unwrap();
    let mut bm = BookMoves::default();
    let h4 = move_code(parse_san(&pos(""), b"h4").unwrap());
    let rook = move_code(parse_san(&pos("h4 h5"), b"Rh3").unwrap());
    bm.add(key(&pos("")), Some(0), h4);
    bm.add(key(&pos("h4 h5")), None, rook);
    g.scoring = Some(bm);
    g.sweep(&mut w).unwrap();
    let v = values(&g);
    let x = g.node_at(key(&pos("h4 h5")), 2).unwrap();
    let (val, outside) = book_value(&g, &v, &[(0, h4), (x, rook)]).unwrap();
    assert_eq!(outside, 0);
    assert!(close(val, utility(100., true)), "book {val}");
    // 1.a4 was not opened: scoring explores only the books' lines
    let a4 = g.node_at(key(&pos("a4")), 1).unwrap() as usize;
    assert_eq!(g.nodes[a4].state, State::Open);
}

#[test]
fn a_position_every_game_ended_at_is_worth_the_arriving_games_results() {
    // the store holds no row for a position where all its games ended: 1.h4 (100 games, White
    // 70%) reaches such a position; it is worth those games' results, and the optimiser copes
    let mut w = World::new(true);
    w.at("", &[("h4", 100, 0.70, true, 30.), ("a4", 100, 0.50, true, 30.)]);
    let mut g = Graph::new(&mut w, true, 4, 1e-3, 1e-3, 0.).unwrap();
    let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
    let h4 = g.node_at(key(&pos("h4")), 1).unwrap() as usize;
    assert_eq!((g.nodes[h4].state, g.nodes[h4].games), (State::Expanded, 0));
    assert!(close(b.values.off[h4], 0.70));
    assert_eq!(b.values.stats.empty_nodes, 1, "1.a4 (0.50) is never opened: more than the margin below 1.h4");
    assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some("h4"));
    assert!(close(b.book.value, 0.70));
}

#[test]
fn the_prior_centre_follows_the_fitted_curve() {
    // 1.h4: 50 games at 50% into a +200 position; 1.a4: 2000 games at 61% into a level one. The
    // thin move's key leans on its engine value: through the Lichess curve 1.h4 wins, through a
    // flatter fitted curve 1.a4 does
    let mut w = World::new(true);
    w.at("", &[("h4", 50, 0.50, true, 200.), ("a4", 2000, 0.61, true, 0.)]);
    w.evals.insert(key(&pos("")), 0.);
    for (k, want) in [(builder::collect::LICHESS_K, "h4"), (0.0025, "a4")] {
        let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 150.).unwrap();
        g.prior_k = k;
        let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
        assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some(want), "k {k}");
    }
    assert!(builder::collect::utility_k(200., true, 0.0025) < utility(200., true));
}

#[test]
fn otb_shares_are_pulled_toward_the_population_then_mixed() {
    // the population plays a 90 / b 10; OTB players (20 games) only c: with strength 50 the OTB
    // component is (o + 50 * pop) / (20 + 50), then half and half
    let m = builder::collect::mix_shares(&[90., 10., 0.], &[0., 0., 20.], 0.5, 50.);
    let otb = [45. / 70., 5. / 70., 20. / 70.];
    let want = [0.5 * otb[0] + 0.45, 0.5 * otb[1] + 0.05, 0.5 * otb[2]];
    for (a, b) in m.iter().zip(want) {
        assert!((a - b).abs() < 1e-12, "{m:?}");
    }
    assert!((m.iter().sum::<f64>() - 1.).abs() < 1e-12);
    // no population games: the OTB counts alone
    assert_eq!(builder::collect::mix_shares(&[0., 0.], &[3., 1.], 0.5, 50.), vec![0.75, 0.25]);
}

#[test]
fn the_honest_build_chooses_on_one_half_and_values_on_the_other() {
    // the lucky 3-0 move against a thousand games at 60%: on half A the thin move's key cannot win
    // either; the book's value on half B is about 0.60 (500 games), on all games exactly 0.60
    let mut w = World::new(true);
    w.at("", &[("h4", 3, 1.0, true, 0.), ("a4", 1000, 0.60, true, 0.), ("b3", 1000, 0.50, true, 0.)]);
    w.evals.insert(key(&pos("")), 0.);
    let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 150.).unwrap();
    let mut p = params(0.02, 5);
    p.mode = builder::driver::Mode::Honest;
    let b = build(&mut g, &mut w, &p, |_, _| {}).unwrap();
    assert!(b.converged);
    assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some("a4"));
    let (vb, all) = (b.value_b.unwrap(), b.value_all.unwrap());
    assert!(close(all, 0.60), "all {all}");
    assert!((vb - 0.60).abs() < 0.07, "half B {vb}");
}

#[test]
fn the_eval_weight_blends_leaf_results_with_the_engine() {
    // 1.h4 scores 70% in 100 games into a level position (utility 0.5): with eval weight 0.75 the
    // leaf is worth 0.25 * 0.7 + 0.75 * 0.5
    let mut w = World::new(true);
    w.at("", &[("h4", 100, 0.70, true, 0.)]);
    w.evals.insert(key(&pos("")), 0.);
    let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 0.).unwrap();
    g.eval_weight = 0.75;
    let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
    let h4 = g.node_at(key(&pos("h4")), 1).unwrap() as usize;
    assert!(close(b.values.off[h4], 0.25 * 0.7 + 0.75 * 0.5), "{}", b.values.off[h4]);
}

#[test]
fn shrunk_and_cross_fitted_builds_keep_a_lucky_thin_move_from_winning() {
    for mode in [builder::driver::Mode::Shrunk, builder::driver::Mode::Cross] {
        let mut w = World::new(true);
        w.at("", &[("h4", 3, 1.0, true, 0.), ("a4", 1000, 0.60, true, 0.), ("b3", 1000, 0.50, true, 0.)]);
        w.evals.insert(key(&pos("")), 0.);
        let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 150.).unwrap();
        let mut p = params(0.02, 5);
        p.mode = mode;
        let b = build(&mut g, &mut w, &p, |_, _| {}).unwrap();
        assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some("a4"), "{mode:?}");
    }
}

#[test]
fn a_move_below_the_candidate_floor_cannot_be_booked_but_counts_when_stopping() {
    // 1.h4 3-0 (3 games), 1.a4 at 55% and 1.b3 at 40% (1000 games each), no prior: without a
    // floor 1.h4 is booked; with a floor of 20 games it cannot be, yet its games still count in
    // the stop value
    for (floor, want) in [(0u64, "h4"), (20, "a4")] {
        let mut w = World::new(true);
        w.at("", &[("h4", 3, 1.0, true, 0.), ("a4", 1000, 0.55, true, 0.), ("b3", 1000, 0.40, true, 0.)]);
        let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 0.).unwrap();
        g.min_cand_games = floor;
        let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
        assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some(want), "floor {floor}");
        assert!(close(b.values.off[0], (3. + 550. + 400.) / 2003.), "stop {}", b.values.off[0]);
    }
}

#[test]
fn pessimism_charges_an_option_for_the_spread_left_in_it() {
    // 1.h4: 30 games at 70% into a +100 position; 1.a4: 3000 games at 59% into a level one; prior
    // 150. Posterior means favour 1.h4 (the prior centre is high), but most of that rests on the
    // prior: one posterior standard deviation of pessimism books 1.a4 (1.b3, 45% in 3000 games,
    // keeps stopping below both)
    for (kappa, want) in [(0., "h4"), (1., "a4")] {
        let mut w = World::new(true);
        w.at("", &[("h4", 30, 0.70, true, 100.), ("a4", 3000, 0.59, true, 0.), ("b3", 3000, 0.45, true, 0.)]);
        w.evals.insert(key(&pos("")), 0.);
        let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 150.).unwrap();
        g.pessimism = kappa;
        let b = build(&mut g, &mut w, &params(0.02, 5), |_, _| {}).unwrap();
        assert_eq!(root_move(&g, &b.book.moves).as_deref(), Some(want), "pessimism {kappa}");
    }
}

#[test]
fn the_eval_scale_divides_fishnet_and_auxiliary_only() {
    let s = builder::collect::EvalScale { fishnet: 1.25, auxiliary: 1.5 };
    assert!(close(s.apply(125., 2), 100.) && close(s.apply(150., 4), 100.) && close(s.apply(150., 5), 100.));
    for src in [0u8, 1, 3, 8] {
        assert_eq!(s.apply(250., src), 250.);
    }
}

#[test]
fn the_trace_records_every_option_with_both_halves_and_the_choices() {
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::RowAccessor;
    let mut w = World::new(true);
    w.at("", &[("h4", 3, 1.0, true, 0.), ("a4", 1000, 0.60, true, 0.), ("b3", 1000, 0.50, true, 0.)]);
    w.evals.insert(key(&pos("")), 0.);
    let mut g = Graph::new(&mut w, true, 1, 1e-3, 1e-3, 150.).unwrap();
    let mut p = params(0.02, 5);
    p.mode = builder::driver::Mode::Cross;
    let b = build(&mut g, &mut w, &p, |_, _| {}).unwrap();
    let (v, cr) = builder::values::cross_values_detail(&g);
    // the detail's values are the build's own
    let v0 = builder::values::cross_values(&g);
    assert_eq!(v.choice, v0.choice);
    assert!(v.attain.iter().zip(&v0.attain).all(|(a, b)| a == b || (a.is_nan() && b.is_nan())));
    let dir = std::env::temp_dir().join(format!("builder-trace-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("trace.parquet");
    let n = builder::trace::write_trace(&g, &v, Some(&cr), &b.book.moves, 0., &out).unwrap();
    assert!(n >= 3);
    let r = SerializedFileReader::new(std::fs::File::open(&out).unwrap()).unwrap();
    let schema = r.metadata().file_metadata().schema_descr();
    let col = |name: &str| (0..schema.num_columns()).find(|&i| schema.column(i).name() == name).unwrap_or_else(|| panic!("no column {name}"));
    let (san, games, ga, gb, cand, key_c, choice, book, ply) = (col("move_san"), col("games"), col("games_a"), col("games_b"), col("cand"), col("key"), col("choice"), col("book_move"), col("ply"));
    let mut seen = HashMap::new();
    for row in r.get_row_iter(None).unwrap() {
        let row = row.unwrap();
        if row.get_int(ply).unwrap() != 0 {
            continue;
        }
        let m = row.get_string(san).unwrap().clone();
        assert_eq!(row.get_long(ga).unwrap() + row.get_long(gb).unwrap(), row.get_long(games).unwrap(), "{m}: halves add up");
        assert_eq!(row.get_string(choice).unwrap(), "a4");
        assert_eq!(row.get_string(book).unwrap(), "a4");
        seen.insert(m, (row.get_bool(cand).unwrap(), row.get_double(key_c).ok()));
    }
    let (h4, a4, b3) = (seen["h4"], seen["a4"], seen["b3"]);
    assert!(h4.0 && a4.0 && b3.0, "all three are candidates");
    assert!(a4.1.unwrap() > h4.1.unwrap() && a4.1.unwrap() > b3.1.unwrap(), "the chosen move has the best key: {seen:?}");
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn a_priced_choice_picks_what_pays_within_the_budget_and_the_unpriced_one_does_not() {
    // 1.h4 pays only with a second booked move (2.a3 after 1...h5); 1.a4 pays at once and booking
    // more gains nothing. One move: 1.a4. Two moves: 1.h4 2.a3. (A price reaches only choices on
    // the convex hull of value against moves: 1.a4 must gain more per move than 1.h4's second
    // move adds, or no price prefers it to both stopping and 1.h4; 1.g3, played most, keeps
    // stopping at the root, the population's mix, cheap.)
    let world = || {
        let mut w = World::new(true);
        w.at("", &[("h4", 1000, 0.52, true, 0.), ("a4", 1000, 0.70, true, 0.), ("g3", 3000, 0.40, true, 0.)]);
        w.at("h4", &[("h5", 1000, 0.52, true, 0.)]);
        w.at("h4 h5", &[("Nh3", 1000, 0.40, true, 0.), ("a3", 1000, 0.78, true, 0.)]);
        w.at("a4", &[("a5", 1000, 0.70, true, 0.)]);
        w.at("a4 a5", &[("b3", 1000, 0.70, true, 0.)]);
        w.evals.insert(key(&pos("")), 0.);
        w
    };
    let run = |budget: i64, priced: bool| {
        let mut w = world();
        let mut g = Graph::new(&mut w, true, 4, 1e-3, 1e-3, 150.).unwrap();
        let mut p = params(0.2, budget);
        p.mode = builder::driver::Mode::Cross;
        p.priced = priced;
        let b = build(&mut g, &mut w, &p, |_, _| {}).unwrap();
        (root_move(&g, &b.book.moves), b.book.moves.len(), b.price)
    };
    let (m, n, price) = run(1, true);
    assert_eq!((m.as_deref(), n), (Some("a4"), 1), "priced, one move (price {price:?})");
    assert!(price.unwrap() > 0.);
    let (m, _, _) = run(2, true);
    assert_eq!(m.as_deref(), Some("h4"), "priced, two moves");
    // unpriced, the choice is 1.h4 at every budget: one move cannot hold its line, so the
    // optimiser books nothing rather than the 1.a4 a one-move book wants
    let (m, _, price) = run(1, false);
    assert_ne!(m.as_deref(), Some("a4"), "unpriced (price {price:?})");
}

#[test]
fn a_saved_graph_with_valueless_moves_loads_back() {
    // a move with no games has score NaN, saved as null, and loading refused it
    let e = builder::collect::Edge { child: 1, code: 2, flags: 0, p: 0.1, games: 0, score: f32::NAN, wdb: [0; 3], q: f32::NAN };
    let back: builder::collect::Edge = serde_json::from_str(&serde_json::to_string(&e).unwrap()).unwrap();
    assert!(back.score.is_nan() && back.q.is_nan());
    let p = builder::collect::Pending { code: 3, p: 0.01, cp: f32::NAN, games: 0, score: f32::NAN, flags: 0, wdb: [0; 3] };
    let back: builder::collect::Pending = serde_json::from_str(&serde_json::to_string(&p).unwrap()).unwrap();
    assert!(back.score.is_nan() && back.cp.is_nan());
}

/// A book's moves as `BookMoves`: (line to the position, SAN).
fn book_of(rows: &[(&str, &str)]) -> BookMoves {
    let mut by = BookMoves::default();
    for &(line, san) in rows {
        let b = pos(line);
        by.add(key(&b), None, move_code(parse_san(&b, san.as_bytes()).unwrap()));
    }
    by
}

#[test]
fn a_books_score_does_not_depend_on_the_other_books_scored_with_it() {
    // A stops after 1.h4 b5; B carries on there with 2.Nh3, which scores badly a move later. On a
    // shared collection B's 2.Nh3 was opened at A's stop and A's
    // stop value there followed it; each book on its own graph is untouched by the other.
    let mut w = World::new(true);
    w.at("", &[("h4", 1000, 0.55, true, 30.)]);
    w.at("h4", &[("h5", 900, 0.55, true, 30.), ("b5", 100, 0.45, true, 30.)]);
    w.at("h4 h5", &[("Nh3", 800, 0.60, true, 30.), ("Rh3", 100, 0.50, true, 30.)]);
    w.at("h4 b5", &[("Nh3", 80, 0.40, true, 30.), ("g3", 20, 0.60, true, 30.)]);
    w.at("h4 b5 Nh3", &[("a6", 80, 0.20, true, 30.)]);
    w.at("h4 h5 Nh3", &[("Nh6", 800, 0.60, true, 30.)]);
    let a = book_of(&[("", "h4"), ("h4 h5", "Nh3")]);
    let b = book_of(&[("", "h4"), ("h4 h5", "Nh3"), ("h4 b5", "Nh3")]);
    let p = builder::score::ScoreParams { our_white: true, horizon: 4, epsilon: 1e-6, share_floor: 1e-3, prior_games: 0., prior_k: builder::collect::LICHESS_K };
    let alone = builder::score::score_book(&mut w, &p, &a).unwrap().value;
    let _ = builder::score::score_book(&mut w, &p, &b).unwrap();
    assert!(close(builder::score::score_book(&mut w, &p, &a).unwrap().value, alone));
    // the world is one where sharing mattered: A valued on a graph collected with both books
    let mut both = a.clone();
    for (k, v) in &b.any {
        for &c in v {
            if !both.get(*k, 0).contains(&c) {
                both.add(*k, None, c);
            }
        }
    }
    let mut g = Graph::new(&mut w, true, 4, 1e-6, 1e-3, 0.).unwrap();
    g.scoring = Some(both);
    g.sweep(&mut w).unwrap();
    let shared = builder::score::value_on(&g, &values(&g), &a).unwrap().0;
    assert!((shared - alone).abs() > 1e-3, "shared {shared} alone {alone}");
}

#[test]
fn another_fold_seed_deals_new_halves_and_the_default_is_the_old_salt() {
    // (the seed itself is process-wide and tests run in parallel: only the pure form is used here)
    use builder::fold::{part, salt, salt_seeded, seed, Fold, DEFAULT_SEED};
    let k = Key { lo: 987654321, hi: 42 };
    assert_eq!(seed(), DEFAULT_SEED);
    assert_eq!(salt(k, 3), salt_seeded(DEFAULT_SEED, k, 3));
    let other = salt_seeded(7, k, 3);
    assert_ne!(other, salt(k, 3));
    let w = [10_000u64, 500, 9_000];
    let (a, b) = (part(w, other, Fold::A), part(w, other, Fold::B));
    assert_eq!([a[0] + b[0], a[1] + b[1], a[2] + b[2]], w);
    assert_ne!(a, part(w, salt(k, 3), Fold::A));
}
