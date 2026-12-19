//! Fit a complete policy on K-1 game-ID groups and evaluate it on the
//! excluded group. Repeat with a fresh graph for every outer split.
use anyhow::{ensure, Result};
use builder::{
    collect::{BookMoves, DataExpander, Graph, Recipe},
    driver::{build, BuildParams, Mode},
    grouped::Games,
    optimise::OptParams,
    score::ScoreParams,
};
use chess_core::{move_from_code, shakmaty::san::San};
use serde_json::json;
use std::{collections::HashSet, fs, path::Path, time::Instant};
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(
        args.len() >= 5,
        "game_crossfit PARTITION_DIRECTORY NEW_DIRECTORY BUDGET RECIPE..."
    );
    let games = Games::open(Path::new(&args[1]))?;
    let out = Path::new(&args[2]);
    let budget: i64 = args[3].parse()?;
    ensure!(budget > 0);
    fs::create_dir(out)?;
    let now = Instant::now();
    for (idx, f) in args[4..].iter().enumerate() {
        let r: Recipe = serde_json::from_slice(&fs::read(f)?)?;
        ensure!(
            r.horizon() == games.horizon && r.priced_choice && r.mode == Some(Mode::Cross),
            "need a matching horizon and priced cross recipe"
        );
        ensure!(
            r.outcomes.is_none(),
            "the grouped population provides its own terminal records"
        );
        let mut x = DataExpander::open(&r)?;
        let mut results = vec![];
        for held in 0..games.folds {
            let (training, validation) = games.split(held)?;
            let masks = training.masks();
            let expected: u64 = games
                .counts
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != held as usize)
                .flat_map(|(_, a)| a)
                .sum();
            let test_size: u64 = games.counts[held as usize].iter().sum();
            x.select_groups(training);
            let mut g = Graph::new(
                &mut x,
                r.our_white(),
                r.horizon(),
                r.epsilon,
                r.share_floor,
                r.prior_games,
            )?;
            g.relative_reference = r.gate.relative_reference;
            g.discount_future_costs = r.discount_future_costs;
            g.stop_model = r.stop_model;
            g.raw_coverage = r.raw_coverage;
            g.prior_k = r.prior_k.unwrap_or(builder::collect::LICHESS_K);
            g.eval_weight = r.eval_weight;
            g.min_cand_games = r.min_cand_games;
            g.pessimism = r.pessimism;
            g.forced = builder::collect::resolve_force_lines(&r.force_lines, r.our_white())?;
            g.book_min_games = r.book_min_games;
            let p = BuildParams {
                explore: r.explore.clone(),
                opt: OptParams {
                    budget,
                    min_position_games: g.book_min_games,
                    ..Default::default()
                },
                mode: Mode::Cross,
                priced: true,
            };
            eprintln!("fit {idx} held {held} training {expected} validation {test_size}");
            let fit = build(&mut g, &mut x, &p, |round, _| {
                if round.round % 10 == 0 {
                    eprintln!("round {} {} nodes", round.round, round.nodes);
                }
            })?;
            ensure!(fit.converged, "fold did not converge");
            ensure!(
                g.nodes
                    .iter()
                    .all(|n| n.state != builder::collect::State::Expanded || n.game_a.is_some()),
                "missing whole-game counts"
            );
            // A game may revisit the initial board, so root visits can exceed unique games.
            ensure!(g.nodes[0].games >= expected);
            let mut by = BookMoves::default();
            let mut seen = HashSet::new();
            let reach = own_reach(&g, &fit.book.moves);
            let mut moves = fit.book.moves.clone();
            moves.sort_by(|a, b| reach[b.node as usize].total_cmp(&reach[a.node as usize]));
            let mut rows = vec![];
            for m in moves {
                let node = &g.nodes[m.node as usize];
                if !seen.insert(node.key) {
                    continue;
                }
                let b = g.board(m.node);
                let mv = move_from_code(&b, m.code)
                    .ok_or_else(|| anyhow::anyhow!("illegal book move"))?;
                by.add(node.key, None, m.code);
                rows.push(json!({"epd":chess_core::maia_epd(&b),"san":San::from_move(&b,mv).to_string(),"ply":node.ply,"reach":reach[m.node as usize]}));
            }
            ensure!(!rows.is_empty() && rows.len() <= budget as usize);
            let file = out.join(format!("recipe-{idx}-fold-{held}.json"));
            let book = json!({"training_mask":masks.0,"inner_a_mask":masks.1,"inner_b_mask":masks.0^masks.1,"held":held,
    "budget":budget,"price":fit.price,"train_games":expected,"validation_games":test_size,"population_sha256":games.digest,"moves":rows});
            fs::write(file, serde_json::to_vec(&book)?)?;
            let sp = ScoreParams {
                our_white: r.our_white(),
                horizon: r.horizon(),
                epsilon: r.epsilon,
                share_floor: r.share_floor,
                prior_games: r.prior_games,
                prior_k: g.prior_k,
            };
            drop(fit);
            drop(g);
            x.select_groups(validation);
            let s = builder::score::score_with_model(&mut x, &sp, &by, r.stop_model)?;
            ensure!(s.value.is_finite() && (0.0..=1.0).contains(&s.value));
            results.push(json!({"held":held,"moves":rows.len(),"score":s,"training_mask":masks.0,"validation_games":test_size}));
            eprintln!(
                "scored {idx} held {held} {:.6} moves {} elapsed {:.1}s",
                s.value,
                rows.len(),
                now.elapsed().as_secs_f64()
            );
        }
        let result =
            json!({"recipe":r,"budget":budget,"population_sha256":games.digest,"folds":results});
        fs::write(
            out.join(format!("recipe-{idx}-scores.json")),
            serde_json::to_vec_pretty(&result)?,
        )?;
    }
    fs::write(
        out.join("complete.json"),
        serde_json::to_vec(
            &json!({"recipes":args.len()-4,"folds":games.folds,"population_sha256":games.digest}),
        )?,
    )?;
    Ok(())
}

fn own_reach(g: &Graph, moves: &[builder::optimise::BookMove]) -> Vec<f64> {
    let booked: std::collections::HashMap<u32, u16> =
        moves.iter().map(|m| (m.node, m.code)).collect();
    let mut r = vec![0f64; g.nodes.len()];
    r[0] = 1.;
    let mut order: Vec<usize> = (0..g.nodes.len()).collect();
    order.sort_by_key(|&i| g.nodes[i].ply);
    for &i in &order {
        let x = &g.nodes[i];
        if r[i] <= 0. || x.state != builder::collect::State::Expanded {
            continue;
        }
        if x.ours {
            if let Some(&code) = booked.get(&(i as u32)) {
                if let Some(e) = x.edges.iter().find(|e| e.code == code) {
                    r[e.child as usize] += r[i];
                }
            }
        } else {
            for e in &x.edges {
                r[e.child as usize] += r[i] * e.p;
            }
        }
    }
    r
}
