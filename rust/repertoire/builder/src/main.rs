//! `builder <command>`: see each subcommand's help.
//!
//! The builder values books on one real population's games (`collect` module notes); `score` is
//! the referee: the same valuation on another month range's store (holdout).

use anyhow::{Context, Result};
use builder::collect::{BookMoves, DataExpander, Graph, Recipe, State, CAND, FULL};
use builder::driver::{build, BuildParams};
use builder::optimise::OptParams;
use chess_core::{key, move_code, parse_san, shakmaty::san::San};
use clap::{Parser, Subcommand};
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// One bounded sweep at the exported book's own reach, then reprice on the enriched graph.
    Refine {
        /// The build directory containing graph.json, book.json and recipe.json.
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        out: PathBuf,
        /// Extra lines whose moves on our side must be used wherever booked.
        #[arg(long = "force")]
        force: Vec<String>,
        /// Book-format file of position/move pairs ruled out by a soundness audit.
        #[arg(long)]
        reject: Option<PathBuf>,
        /// Give all eligible moves comparable exploration at this minimum training reach.
        /// Also write <out stem>.stability.json with before/after scores and reversals.
        #[arg(long)]
        compare_reach: Option<f64>,
        /// Visit an existing book's continuations without constraining the result. Repeatable.
        #[arg(long, requires = "compare_reach")]
        reference: Vec<PathBuf>,
        /// Also produce capped variants of this refinement, one per limit (0.08 = 8 pp).
        #[arg(long, value_delimiter = ',')]
        cumulative_loss: Vec<f64>,
        /// Number of our decisions in a rolling window, including this move.
        #[arg(long, default_value_t = 5)]
        window: usize,
        /// Position-specific replacements in the capped exports, checked against the eligible menu.
        #[arg(long, requires = "cumulative_loss")]
        substitute: Option<PathBuf>,
        #[arg(long, default_value_t = 2000)]
        budget: i64,
    },
    /// Build a book: collect, value, open the candidates within the margin, repeat; then the
    /// budget optimiser (DP + match-distinct + polish).
    Build {
        #[arg(long)]
        recipe: PathBuf,
        #[arg(long, default_value_t = 2000)]
        budget: i64,
        /// output directory: recipe.json, rounds.jsonl, build.json, book.json (and graph.json
        /// with --save-graph, trace.parquet with --trace)
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        levels: Option<u8>,
        #[arg(long)]
        save_graph: bool,
        /// also write trace.parquet: every option at the positions reached at least
        /// --trace-min-reach often, with how it was valued (the `trace` module)
        #[arg(long)]
        trace: bool,
        #[arg(long, default_value_t = 1e-6)]
        trace_min_reach: f64,
    },
    /// Choose the book on a saved graph: DP + match-distinct + polish under a budget.
    Book {
        #[arg(long)]
        graph: PathBuf,
        #[arg(long, default_value_t = 2000)]
        budget: i64,
        #[arg(long)]
        no_polish: bool,
        /// the best book with no budget instead (every position where a move beats stopping)
        #[arg(long)]
        unbudgeted: bool,
        #[arg(long)]
        out: Option<PathBuf>,
        /// a reduced book within this parent book (built on the same graph): only the parent's
        /// moves may be booked, so the result is a subset with identical moves (the ladder)
        #[arg(long)]
        within: Option<PathBuf>,
        /// book no move at a position with fewer population games than this (0: off)
        #[arg(long)]
        min_position_games: Option<u64>,
        /// choose as a cross-mode build does (the cross-fitted moves; the optimiser decides
        /// where to stop); the graph must come from a cross-mode recipe's exploration
        #[arg(long)]
        cross: bool,
        /// with --cross: choose the moves at the price per move that books the budget
        /// (recipe `priced_choice`)
        #[arg(long)]
        priced: bool,
    },
    /// Score books (book.json files) on a recipe's population (the referee on a holdout store):
    /// each book's lines are collected with the book's moves played wherever they arise, then
    /// each book is valued as the builder values books.
    Score {
        #[arg(long)]
        recipe: PathBuf,
        /// LABEL=book.json, one or more
        #[arg(long, num_args = 1..)]
        book: Vec<String>,
        #[arg(long)]
        out: PathBuf,
        #[arg(long)]
        levels: Option<u8>,
        /// score on this saved graph (a build's, with its exploration) instead of collecting the
        /// books' lines afresh: each book move that is a candidate there is opened and its line
        /// collected; one that is not is counted and left out
        #[arg(long)]
        graph: Option<PathBuf>,
    },
    /// Value a saved graph: stop value and the unbudgeted book value.
    Values {
        #[arg(long)]
        graph: PathBuf,
    },
    /// How far real results stray from the engine's verdict (a saved graph's candidate edges at our
    /// positions): per band of games and plies, the mean and mean square of (result - utility), the
    /// sampling variance expected from the games alone, the spread left over (tau^2) and the prior
    /// strength it implies, m = s(1 - s) / tau^2 games.
    Prior {
        #[arg(long)]
        graph: PathBuf,
    },
    /// Explain one position of a saved graph (reached by a line of SAN moves from the start): its
    /// games and values and every move the graph keeps there.
    Explain {
        #[arg(long)]
        graph: PathBuf,
        /// SAN moves from the start, space-separated ("" for the start position)
        #[arg(long, default_value = "")]
        line: String,
    },
}

fn r_summary(r: &builder::optimise::OptResult) -> serde_json::Value {
    let mut v = serde_json::to_value(r).unwrap();
    v.as_object_mut().unwrap().remove("moves");
    v["ply_rows"] = serde_json::json!(r.moves.len());
    v["scope"] = serde_json::json!("optimizer before position export; score the exported moves separately");
    v
}

/// Booked moves as rows (EPD, ply, reach, SAN), most reached first.
/// How often the book itself reaches each node: 1 at the root, our booked move at our nodes (none
/// past a node the book stops at), every reply at its population share at the opponent's, routes
/// through transpositions summed. (rows carried the graph's `reach`, the exploration's
/// weighting by the unpriced choices, which puts a priced book's own lines near zero.)
fn own_reach(g: &Graph, moves: &[builder::optimise::BookMove]) -> Vec<f64> {
    let booked: std::collections::HashMap<u32, u16> = moves.iter().map(|m| (m.node, m.code)).collect();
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

fn position_export(g: &Graph, moves: &[builder::optimise::BookMove]) -> Vec<builder::optimise::BookMove> {
    let own = own_reach(g, moves);
    let mut unique = moves.to_vec();
    unique.sort_by(|a,b| own[b.node as usize].total_cmp(&own[a.node as usize]));
    let mut seen = std::collections::HashSet::new();
    unique.retain(|m| seen.insert(g.nodes[m.node as usize].key));
    unique
}

fn move_rows(g: &Graph, moves: &[builder::optimise::BookMove]) -> Result<Vec<serde_json::Value>> {
    let mut rows: Vec<serde_json::Value> = Vec::new();
    let own = own_reach(g, moves);
    for m in moves {
        let b = &g.board(m.node);
        let mv = chess_core::move_from_code(b, m.code).ok_or_else(|| anyhow::anyhow!("booked move not legal"))?;
        let n = &g.nodes[m.node as usize];
        rows.push(serde_json::json!({
            "epd": chess_core::maia_epd(b), "ply": n.ply, "reach": own[m.node as usize], "graph_reach": n.reach,
            "san": San::from_move(b, mv).to_string(),
        }));
    }
    rows.sort_by(|a, b| b["reach"].as_f64().unwrap().total_cmp(&a["reach"].as_f64().unwrap()));
    // The trainer and explorer key decisions by position. Keep the highest
    // reach row deterministically, retaining the raw ply detail separately.
    let mut seen = HashMap::new();
    let mut conflicts = 0;
    rows.retain(|row| {
        let b = chess_core::from_epd(row["epd"].as_str().unwrap()).unwrap();
        let san = row["san"].as_str().unwrap();
        match seen.entry(key(&b)) {
            std::collections::hash_map::Entry::Vacant(e) => { e.insert(san.to_string()); true },
            std::collections::hash_map::Entry::Occupied(e) => { conflicts += usize::from(e.get() != san); false },
        }
    });
    eprintln!("position export: {} decisions, {} ply rows, {} conflicting lower-reach rows removed; rescore the export", rows.len(), moves.len(), conflicts);
    Ok(rows)
}

/// The build trace from the final graph: its values recomputed as the last round did (cross-fitted
/// detail in cross mode; the build is deterministic, so they are the round's).
fn write_build_trace(g: &Graph, p: &BuildParams, price: Option<f64>, book: &[builder::optimise::BookMove], min_reach: f64, out: &std::path::Path) -> Result<()> {
    let t = std::time::Instant::now();
    let n = if p.mode == builder::driver::Mode::Cross {
        // a priced build's choices and keys are the priced pass's (keys charged for the moves
        // each option books)
        let (v, cr) = match price {
            Some(pr) if pr > 0. => {
                use builder::values::{cross_base, cross_pass, book_reach, conditional_reach, cross_values_priced};
                let cond = conditional_reach(g);
                let mut reach = cond.clone();
                let base = cross_base(g);
                for _ in 0..3 {
                    let actual = book_reach(g, &cross_pass(g, &base, pr, &reach));
                    for (r, (&c, &a)) in reach.iter_mut().zip(cond.iter().zip(&actual)) { *r = c.max(a); }
                }
                drop(base);
                cross_values_priced(g, pr, &reach)
            },
            _ => builder::values::cross_values_detail(g),
        };
        builder::trace::write_trace(g, &v, Some(&cr), book, min_reach, out)?
    } else {
        builder::trace::write_trace(g, &builder::values::values(g), None, book, min_reach, out)?
    };
    eprintln!("trace: {n} rows to {} ({:.0} s)", out.display(), t.elapsed().as_secs_f64());
    Ok(())
}

fn print_top(rows: &[serde_json::Value]) {
    for x in rows.iter().take(12) {
        println!("{:>3} {:.4}  {}  {}", x["ply"], x["reach"].as_f64().unwrap(), x["san"].as_str().unwrap(), x["epd"].as_str().unwrap());
    }
}

fn load_graph(p: &PathBuf) -> Result<Graph> {
    let mut g: Graph = serde_json::from_slice(&std::fs::read(p)?)?;
    builder::fold::set_seed(g.fold_seed);
    anyhow::ensure!(!g.nodes.iter().any(|x| x.rest_mass > 0. || x.rest_unknown > 0.),
        "legacy graph with lossy pooled replies: rebuild with individual reply evidence");
    g.restore();
    Ok(g)
}

fn recipe_of(p: &PathBuf, levels: Option<u8>) -> Result<Recipe> {
    let mut r: Recipe = serde_json::from_slice(&std::fs::read(p)?).with_context(|| format!("{}: not a recipe of this builder", p.display()))?;
    anyhow::ensure!(matches!(r.colour.as_str(), "white" | "black"), "invalid colour {}", r.colour);
    if levels.is_some() {
        r.max_levels = levels;
    }
    Ok(r)
}

/// A book file's moves: (position key, ply if recorded, SAN).
fn book_file(path: &str) -> Result<Vec<(chess_core::Key, Option<u8>, String, chess_core::shakmaty::Chess)>> {
    let j: serde_json::Value = serde_json::from_slice(&std::fs::read(path).with_context(|| format!("read {path}"))?)?;
    j["moves"]
        .as_array()
        .ok_or_else(|| anyhow::anyhow!("{path}: no moves"))?
        .iter()
        .map(|m| {
            let epd = m["epd"].as_str().unwrap_or("");
            let b = chess_core::from_epd(epd).ok_or_else(|| anyhow::anyhow!("bad EPD {epd} in {path}"))?;
            Ok((key(&b), m.get("ply").filter(|p| !p.is_null()).map(|p| u8::try_from(p.as_u64().context("bad ply")?).context("ply out of range")).transpose()?, m["san"].as_str().unwrap_or("").to_owned(), b))
        })
        .collect()
}

/// A position-keyed training ladder may book a parent's move on any route.
fn parent_moves(g: &Graph, path: &PathBuf) -> Result<(HashMap<u32, u16>, usize)> {
    let mut map = HashMap::new();
    let mut parent = HashMap::new();
    let mut found = std::collections::HashSet::new();
    for (k, _, san, b) in book_file(&path.to_string_lossy())? {
        let code = move_code(parse_san(&b, san.as_bytes()).context("illegal parent move")?);
        anyhow::ensure!(parent.insert(k,code).is_none(), "duplicate parent position");
    }
    for (i,x) in g.nodes.iter().enumerate().filter(|(_,x)| x.ours) {
        if let Some(&code) = parent.get(&x.key) {
            if x.edges.iter().any(|e| e.code == code && e.flags & CAND != 0) {
                map.insert(i as u32, code);
                found.insert(x.key);
            }
        }
    }
    Ok((map, parent.len() - found.len()))
}

/// `builder score`: the referee.
///
/// Each book is collected and valued on its OWN graph. The books of a run used to
/// share one: a reply was followed where the reach of every book playing into it cleared epsilon,
/// and a book's stop values changed where another book carried on, so a book's score depended on
/// the other books in the run (.001-.003 lower with four books, .002-.005 with 28, unevenly by
/// book). Alone, a book's score moves by at most .0001 when epsilon is cut fourfold.
/// With `--graph` the books are still valued together on that saved graph.
fn score(recipe: &PathBuf, specs: &[String], out: &PathBuf, levels: Option<u8>, graph: Option<&PathBuf>) -> Result<()> {
    let t0 = std::time::Instant::now();
    let r = recipe_of(recipe, levels)?;
    let mut books: Vec<(String, Vec<(chess_core::Key, Option<u8>, u16)>)> = Vec::new();
    for s in specs {
        let (label, path) = s.split_once('=').ok_or_else(|| anyhow::anyhow!("--book wants LABEL=PATH"))?;
        let mut rows = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (k, _ply, san, b) in book_file(path)? {
            use chess_core::shakmaty::{Color, Position};
            anyhow::ensure!((b.turn() == Color::White) == r.our_white(), "wrong side in {path}");
            anyhow::ensure!(seen.insert(k), "duplicate position in {path}, export a single policy first");
            let mv = parse_san(&b, san.as_bytes()).ok_or_else(|| anyhow::anyhow!("{san} not legal in {path}"))?;
            rows.push((k, None, move_code(mv)));
        }
        books.push((label.to_owned(), rows));
    }
    let moves_of = |rows: &[(chess_core::Key, Option<u8>, u16)]| {
        let mut by = BookMoves::default();
        for &(k, ply, code) in rows {
            by.add(k, ply, code);
        }
        by
    };
    let value_on = builder::score::value_on;
    let mut x = DataExpander::open(&r)?;
    let mut report = Vec::new();
    let mut summary = serde_json::Map::new();
    match graph {
        None => {
            let sp = builder::score::ScoreParams { our_white: r.our_white(), horizon: r.horizon(), epsilon: r.epsilon, share_floor: r.share_floor,
                prior_games: r.prior_games, prior_k: r.prior_k.unwrap_or(builder::collect::LICHESS_K) };
            for (label, rows) in &books {
                let s = builder::score::score_with_model(&mut x, &sp, &moves_of(rows), r.stop_model)?;
                eprintln!("{label}: collected {} nodes ({} expanded) in {:.0} s; {} moves, {} played at collected positions, value {:.5}",
                    s.nodes, s.expanded, s.seconds, rows.len(), s.played, s.value);
                report.push(serde_json::json!({"label": label, "moves": rows.len(), "played": s.played, "outside_core": s.outside_core, "value": s.value,
                    "nodes": s.nodes, "root_off": s.root_off, "recall": s.recall, "first_dropped_reach": s.first_dropped_reach,
                    "first_unresolved_reply_reach": s.first_unresolved_reply_reach, "first_engine_leaf_reach": s.first_engine_leaf_reach,
                    "distinct_played": s.distinct_played}));
            }
            summary.insert("collection".into(), "per book".into());
        }
        Some(p) => {
            let mut all = BookMoves::default();
            for (_, rows) in &books {
                for &(k, ply, code) in rows {
                    all.add(k, ply, code);
                }
            }
            let saved = recipe_of(&p.with_file_name("recipe.json"), None)?;
            anyhow::ensure!(serde_json::to_value(&saved)? == serde_json::to_value(&r)?,
                "score --graph requires its original recipe. Omit --graph for a different population");
            let mut g = load_graph(p)?;
            anyhow::ensure!(g.stop_model == r.stop_model, "stop model differs from saved graph");
            g.scoring = Some(all.clone());
            let mut not_cand = 0usize;
            // open the books' moves where the graph has them as candidates, collect, repeat
            for round in 0..64 {
                let mut opened = 0;
                let mut missing = 0;
                for i in 0..g.nodes.len() as u32 {
                    let n = &g.nodes[i as usize];
                    if !n.ours || n.state != State::Expanded || n.reach <= 0. {
                        continue;
                    }
                    for c in all.get(n.key, n.ply) {
                        if g.nodes[i as usize].edges.iter().any(|e| e.code == c && e.flags & CAND != 0) {
                            if g.open(i, c) {
                                opened += 1;
                            }
                        } else {
                            missing += 1;
                        }
                    }
                }
                not_cand = missing;
                let sw = g.sweep(&mut x)?;
                eprintln!("score on graph, round {round}: opened {opened}, expanded {}, book moves not candidates here {missing}", sw.expanded);
                if opened == 0 && sw.expanded == 0 {
                    break;
                }
            }
            let v = builder::values::values(&g);
            for (label, rows) in &books {
                let (value, played, outside) = value_on(&g, &v, &moves_of(rows))?;
                eprintln!("{label}: {} moves, {} played at collected positions, value {:.5}", rows.len(), played, value);
                report.push(serde_json::json!({"label": label, "moves": rows.len(), "played": played, "outside_core": outside, "value": value}));
            }
            summary.insert("collection".into(), "shared saved graph".into());
            summary.insert("graph".into(), serde_json::json!(p));
            summary.insert("book_moves_not_candidates".into(), not_cand.into());
            summary.insert("nodes".into(), g.nodes.len().into());
            summary.insert("root_off".into(), v.stats.root_off.into());
            summary.insert("values".into(), serde_json::to_value(&v.stats)?);
        }
    }
    summary.insert("recipe".into(), serde_json::json!(recipe));
    summary.insert("stop_model".into(), serde_json::to_value(r.stop_model)?);
    summary.insert("books".into(), report.into());
    summary.insert("expander".into(), serde_json::to_value(&x.stats)?);
    summary.insert("seconds".into(), t0.elapsed().as_secs_f64().into());
    use std::io::Write;
    let tmp = out.with_extension(format!("{}.partial", std::process::id()));
    let mut f = std::fs::OpenOptions::new().create_new(true).write(true).open(&tmp)?;
    f.write_all(&serde_json::to_vec_pretty(&serde_json::Value::Object(summary))?)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(tmp, out)?;
    Ok(())
}

/// `builder explain`: one position of a saved graph.
fn explain(graph: &PathBuf, line: &str) -> Result<()> {
    let g = load_graph(graph)?;
    let v = builder::values::values(&g);
    let mut n = 0u32;
    for san in line.split_whitespace() {
        let b = g.board(n);
        let mv = parse_san(&b, san.as_bytes()).ok_or_else(|| anyhow::anyhow!("{san} is not legal after {line:?}"))?;
        let code = move_code(mv);
        let e = g.nodes[n as usize].edges.iter().find(|e| e.code == code).ok_or_else(|| anyhow::anyhow!("{san}: no such edge in the graph"))?;
        n = e.child;
    }
    let x = &g.nodes[n as usize];
    let b = g.board(n);
    println!("{}  ply {}  {}  reach {:.5}  games {}  state {:?}", chess_core::maia_epd(&b), x.ply, if x.ours { "ours" } else { "theirs" }, x.reach, x.games, x.state);
    println!("stop {:.4}  attain {:.4}  engine {:.4}  extra {:.4} at {:.4}  rest {:.4}", v.off[n as usize], v.attain[n as usize], v.util[n as usize], x.extra_mass, x.extra_value, x.rest_mass);
    let mut rows: Vec<_> = x.edges.iter().collect();
    rows.sort_by(|a, b| b.p.total_cmp(&a.p));
    for e in rows {
        let san = San::from_move(&b, chess_core::move_from_code(&b, e.code).unwrap()).to_string();
        let c = e.child as usize;
        println!("  {:>7} share {:.4} games {:>9} score {:.4}  {}{}  stop {:.4} attain {:.4} engine {:.4}  {:?}", san, e.p, e.games,
            builder::collect::side_score(e.score as f64, g.our_white), if e.flags & CAND != 0 { "cand" } else { "    " }, if e.flags & FULL != 0 { "+open" } else { "     " },
            v.off[c], v.attain[c], v.util[c], g.nodes[c].state);
    }
    for p in &x.pending {
        let san = San::from_move(&b, chess_core::move_from_code(&b, p.code).unwrap()).to_string();
        println!("  {:>7} share {:.4} games {:>9} score {:.4}  not followed{}", san, p.p, p.games, builder::collect::side_score(p.score as f64, g.our_white),
            if p.flags & builder::collect::DUBIOUS != 0 { ", dubious (counted at no more than the engine)" } else { "" });
    }
    Ok(())
}

/// `builder prior`.
fn prior_report(graph: &PathBuf) -> Result<()> {
    let g = load_graph(graph)?;
    let ow = g.our_white;
    let games_bins: [(u32, u32); 5] = [(1, 9), (10, 99), (100, 999), (1000, 9999), (10000, u32::MAX)];
    let ply_bins: [(u8, u8); 4] = [(0, 9), (10, 17), (18, 23), (24, 30)];
    // (sum d, sum d^2, sum s(1-s)/n, sum s(1-s), count)
    let mut acc = vec![[0f64; 5]; games_bins.len() * ply_bins.len()];
    for x in &g.nodes {
        if !x.ours {
            continue;
        }
        for e in x.edges.iter().filter(|e| e.flags & CAND != 0 && e.games > 0) {
            let c = &g.nodes[e.child as usize];
            if c.cp.is_nan() || e.score.is_nan() {
                continue;
            }
            let (s, u) = (builder::collect::side_score(e.score as f64, ow), builder::collect::utility_k(c.cp, ow, g.prior_k));
            let (Some(gb), Some(pb)) = (games_bins.iter().position(|&(a, b)| e.games >= a && e.games <= b), ply_bins.iter().position(|&(a, b)| x.ply >= a && x.ply <= b)) else { continue };
            let a = &mut acc[gb * ply_bins.len() + pb];
            let d = s - u;
            a[0] += d;
            a[1] += d * d;
            a[2] += s * (1. - s) / e.games as f64;
            a[3] += s * (1. - s);
            a[4] += 1.;
        }
    }
    // E[result | engine utility] on edges with 1000+ games (sampling noise ~0.01): is the prior's
    // centre (the engine utility through the uniform curve) calibrated?
    let ub: [f64; 9] = [0., 0.2, 0.3, 0.4, 0.45, 0.55, 0.6, 0.7, 0.8];
    let mut cal = vec![[0f64; 3]; ub.len()];
    for x in g.nodes.iter().filter(|x| x.ours) {
        for e in x.edges.iter().filter(|e| e.flags & CAND != 0 && e.games >= 1000) {
            let c = &g.nodes[e.child as usize];
            if c.cp.is_nan() || e.score.is_nan() {
                continue;
            }
            let (s, u) = (builder::collect::side_score(e.score as f64, ow), builder::collect::utility_k(c.cp, ow, g.prior_k));
            let b = ub.iter().rposition(|&lo| u >= lo).unwrap_or(0);
            cal[b][0] += 1.;
            cal[b][1] += u;
            cal[b][2] += s;
        }
    }
    println!("utility bin   n      mean utility  mean result  result - utility   (candidate edges, 1000+ games; utility through the graph's prior curve, k {})", g.prior_k);
    for (b, a) in cal.iter().enumerate() {
        if a[0] < 10. {
            continue;
        }
        println!("{:>4.2}-{:<4.2} {:>7}   {:.4}        {:.4}       {:+.4}", ub[b], ub.get(b + 1).copied().unwrap_or(1.), a[0], a[1] / a[0], a[2] / a[0], (a[2] - a[1]) / a[0]);
    }
    // the prior curve's slope fitted on every edge with 1000+ games (least squares on the result)
    let pts: Vec<(f64, f64)> = g
        .nodes
        .iter()
        .flat_map(|x| x.edges.iter())
        .filter(|e| e.games >= 1000 && !e.score.is_nan())
        .filter_map(|e| {
            let c = g.nodes[e.child as usize].cp;
            (!c.is_nan()).then(|| (c, builder::collect::side_score(e.score as f64, ow)))
        })
        .collect();
    let sse = |k: f64| pts.iter().map(|&(c, s)| (s - builder::collect::utility_k(c, ow, k)).powi(2)).sum::<f64>();
    let (mut lo, mut hi) = (0.0005f64, 0.008f64);
    for _ in 0..80 {
        let (a, b) = (lo + (hi - lo) * 0.382, lo + (hi - lo) * 0.618);
        if sse(a) < sse(b) { hi = b } else { lo = a }
    }
    let kf = (lo + hi) / 2.;
    println!("fitted prior_k {kf:.6} on {} edges with 1000+ games (rms {:.4}; Lichess {} gives rms {:.4})", pts.len(), (sse(kf) / pts.len() as f64).sqrt(), builder::collect::LICHESS_K, (sse(builder::collect::LICHESS_K) / pts.len() as f64).sqrt());
    println!();
    println!("games        plies    n      mean(s-u)  rms(s-u)  sampling sd  tau     implied m");
    for (gi, gb) in games_bins.iter().enumerate() {
        for (pi, pb) in ply_bins.iter().enumerate() {
            let a = &acc[gi * ply_bins.len() + pi];
            if a[4] < 20. {
                continue;
            }
            let n = a[4];
            let (md, ms, noise, sv) = (a[0] / n, a[1] / n, a[2] / n, a[3] / n);
            let tau2 = (ms - md * md - noise).max(0.);
            let m = if tau2 > 0. { sv / tau2 } else { f64::INFINITY };
            println!("{:>5}-{:<6} {:>2}-{:<2} {:>8} {:+.4}     {:.4}    {:.4}       {:.4}  {:.0}", gb.0, if gb.1 == u32::MAX { "".into() } else { gb.1.to_string() }, pb.0, pb.1, n, md, ms.sqrt(), noise.sqrt(), tau2.sqrt(), m);
        }
    }
    Ok(())
}

fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Refine { from, out, force, reject, compare_reach, reference, budget, cumulative_loss, window, substitute } => {
            use builder::concessions::{Gate,Selection};
            anyhow::ensure!(!out.exists() && budget > 0,"need an unused output and positive budget");
            let mut variants = Vec::new();
            for (i,max_loss) in cumulative_loss.into_iter().enumerate() {
                let gate = Gate {max_loss,window};
                gate.validate()?;
                let target = out.with_extension(format!("cap-{}.json",i+1));
                anyhow::ensure!(!target.exists(),"refusing to overwrite {}",target.display());
                variants.push((gate,target));
            }
            let mut r = recipe_of(&from.join("recipe.json"), None)?;
            let mut g = load_graph(&from.join("graph.json"))?;
            anyhow::ensure!(g.stop_model == r.stop_model, "stop model differs from saved graph");
            let raw: serde_json::Value = serde_json::from_slice(&std::fs::read(from.join("recipe.json"))?)?;
            if raw["gate"].get("relative_reference").is_none() {
                r.gate.relative_reference = g.relative_reference;
            }
            if raw.get("discount_future_costs").is_none() {
                r.discount_future_costs = g.discount_future_costs;
            }
            anyhow::ensure!(r.discount_future_costs == g.discount_future_costs && r.raw_coverage == g.raw_coverage,
                "pricing or coverage mode differs from saved graph; rebuild first");
            anyhow::ensure!(r.gate.relative_reference == g.relative_reference, "gate reference differs from graph; rebuild first");
            anyhow::ensure!(r.our_white() == g.our_white && r.horizon() == g.horizon && r.fold_seed == g.fold_seed
                && r.min_cand_games == g.min_cand_games && r.book_min_games == g.book_min_games
                && builder::collect::resolve_force_lines(&r.force_lines,g.our_white)? == g.forced
                && r.priced_choice, "refine requires the matching priced cross recipe");
            let mut lines = r.force_lines.clone();
            lines.extend(force);
            g.forced = builder::collect::resolve_force_lines(&lines, g.our_white)?;
            let mut policy = BookMoves::default();
            for (k, _, san, b) in book_file(&from.join("book.json").to_string_lossy())? {
                anyhow::ensure!(!policy.any.contains_key(&k), "conflicting book rows");
                policy.add(k,None,move_code(parse_san(&b,san.as_bytes()).context("illegal policy move")?));
            }
            let mut x = DataExpander::open(&r)?;
            let sw = g.sweep_selected(&mut x, Some(&policy))?;
            // Restrict selection only. Keep every observed result in the stop,
            // apply to all plies, and refuse contradictory constraints.
            let mut excluded = std::collections::HashSet::new();
            if let Some(path) = &reject {
                for (k, _, san, board) in book_file(&path.to_string_lossy())? {
                    let code = move_code(parse_san(&board,san.as_bytes()).context("illegal rejected move")?);
                    anyhow::ensure!(g.forced.get(&k) != Some(&code), "forced and rejected move at the same position");
                    excluded.insert((k,code));
                }
            }
            let mut removed = std::collections::HashSet::new();
            for n in g.nodes.iter_mut().filter(|n| n.ours && !excluded.is_empty()) {
                // Below-floor alternatives can still determine the trusted reference.
                removed.extend(n.pending.iter().map(|p| (n.key,p.code)).filter(|k| excluded.contains(k)));
                for e in &mut n.edges {
                    if excluded.contains(&(n.key,e.code)) {
                        e.flags &= !CAND;
                        removed.insert((n.key,e.code));
                    }
                }
            }
            let mut paired = None;
            let stability = if let Some(min) = compare_reach {
                let audit = out.with_extension("stability.json");
                anyhow::ensure!(!audit.exists() && audit != out && variants.iter().all(|(_,f)| *f != audit),
                    "need an unused, distinct stability output");
                let initial: serde_json::Value = serde_json::from_slice(&std::fs::read(from.join("build.json"))?)?;
                anyhow::ensure!(initial["converged"] == true, "comparison needs a converged build");
                let pr = initial["price"].as_f64().context("initial study price missing")?;
                let mut refs = Vec::new();
                for path in &reference {
                    let mut by = BookMoves::default();
                    for (k, _, san, board) in book_file(&path.to_string_lossy())? {
                        use chess_core::shakmaty::{Position, Color};
                        anyhow::ensure!((board.turn() == Color::White) == g.our_white, "reference has wrong side");
                        let code = move_code(parse_san(&board, san.as_bytes()).context("illegal reference move")?);
                        anyhow::ensure!(!by.any.contains_key(&k), "duplicate reference position");
                        by.add(k, None, code);
                    }
                    refs.push(by);
                }
                let report = builder::explore::compare(&mut g, &mut x, &refs, &excluded, min, pr)?;
                // Some exclusions are not on the freely explored tree. Check the
                // actual invariant, including moves introduced by reference passes.
                for n in g.nodes.iter().filter(|n| n.ours) {
                    removed.extend(n.pending.iter().map(|p| (n.key,p.code)).filter(|k| excluded.contains(k)));
                    for e in n.edges.iter().filter(|e| excluded.contains(&(n.key,e.code))) {
                        anyhow::ensure!(e.flags & CAND == 0, "rejected move remains eligible");
                        removed.insert((n.key,e.code));
                    }
                }
                eprintln!("compared {} decisions, {} reversals, {} excluded pairs present out of {}",
                    report.positions.len(), report.positions.iter().filter(|r|r.reversed).count(), removed.len(), excluded.len());
                std::fs::write(&audit,serde_json::to_vec_pretty(&report)?)?;
                paired = Some(report);
                Some(audit)
            } else {
                anyhow::ensure!(excluded == removed, "a rejected pair was absent from the graph");
                None
            };
            let v = builder::values::cross_values(&g);
            let p = OptParams { budget, min_position_games: g.book_min_games, ..Default::default() };
            let (book, _, _, price) = builder::driver::choose(&g,&v,builder::driver::Mode::Cross,&p,true)?;
            let rows = move_rows(&g,&book.moves)?;
            let mut covered = std::collections::HashSet::new();
            for row in &rows {
                let b = chess_core::from_epd(row["epd"].as_str().unwrap()).unwrap();
                let k = key(&b);
                if let Some(code) = g.forced.get(&k) {
                    anyhow::ensure!(Some(*code) == parse_san(&b,row["san"].as_str().unwrap().as_bytes()).map(move_code),"force violated");
                    covered.insert(k);
                }
            }
            let export_review = |graph: &Graph, rows: &[serde_json::Value]| -> Result<_> {
                let Some(cmp) = &paired else { return Ok(None); };
                let mut by = BookMoves::default();
                for row in rows {
                    let board = chess_core::from_epd(row["epd"].as_str().unwrap()).context("bad export board")?;
                    let san = row["san"].as_str().unwrap();
                    by.add(key(&board),None,move_code(parse_san(&board,san.as_bytes()).context("bad export move")?));
                }
                let flags = cmp.review(graph,&by);
                let pending = flags.iter().filter(|f|f.needs_comparison).count();
                if pending>0 { eprintln!("{pending} major decisions need comparison. Include this export as another --reference before adopting it."); }
                Ok(Some(flags))
            };
            let review = export_review(&g, &rows)?;
            let report = serde_json::json!({"moves":rows, "export_review":review, "summary":r_summary(&book), "sweep":sw, "price":price, "stop_model":g.stop_model, "stability":stability, "references":reference, "relative_reference": g.relative_reference, "discount_future_costs":g.discount_future_costs,"raw_coverage":g.raw_coverage,
                "force_lines":lines, "forced_positions":g.forced.len(), "covered_forced_positions":covered.len(),
                "reject":reject,"rejected_moves":removed.len()});
            anyhow::ensure!(!out.exists(),"refusing to overwrite a refinement");
            let tmp = out.with_extension(format!("{}.partial",std::process::id()));
            std::fs::write(&tmp,serde_json::to_vec_pretty(&report)?)?;
            std::fs::rename(&tmp,&out)?;
            if !variants.is_empty() {
                let mut overrides = HashMap::new();
                if let Some(path) = &substitute {
                    for (k, _, san, board) in book_file(&path.to_string_lossy())? {
                        let code = move_code(parse_san(&board,san.as_bytes()).context("illegal substitution")?);
                        anyhow::ensure!(overrides.insert(k,code).is_none(),"duplicate substitution");
                    }
                }
                let base = builder::values::cross_base(&g);
                let gate_reference = builder::concessions::Reference {
                    trust: u64::try_from(r.gate.rare_trust).context("negative trust floor")?,
                    excluded: &excluded,
                };
                let select = Selection { reference:gate_reference, base:&base, original:&v, price:price.context("missing price")?, opt:&p, overrides:&overrides };
                for (gate,target) in variants {
                    let (moves,audit) = select.run(&mut g,&book,gate,position_export)?;
                    let rows = move_rows(&g,&moves)?;
                    anyhow::ensure!(rows.len()==moves.len() && rows.len()<=budget as usize,"invalid constrained export");
                    let review = export_review(&g, &rows)?;
                    let result = serde_json::json!({"moves":rows,"export_review":review,"concession_gate":gate,"reference_floor":gate_reference.trust,"audit":audit,
                        "stop_model":g.stop_model,"stability":stability,"references":reference,"relative_reference":g.relative_reference,"discount_future_costs":g.discount_future_costs,"raw_coverage":g.raw_coverage,"control":out,"force_lines":lines,
                        "reject":reject,"substitute":substitute,"price":price,"budget":budget});
                    let temp = target.with_extension(format!("{}.partial",std::process::id()));
                    std::fs::write(&temp,serde_json::to_vec_pretty(&result)?)?;
                    std::fs::rename(&temp,&target)?;
                }
            }
        }
        Cmd::Build { recipe, budget, out, levels, save_graph, trace, trace_min_reach } => {
            let r = recipe_of(&recipe, levels)?;
            std::fs::create_dir_all(&out)?;
            std::fs::write(out.join("recipe.json"), serde_json::to_vec_pretty(&r)?)?;
            let t0 = std::time::Instant::now();
            let mut x = DataExpander::open(&r)?;
            builder::fold::set_seed(r.fold_seed);
            let mut g = Graph::new(&mut x, r.our_white(), r.horizon(), r.epsilon, r.share_floor, r.prior_games)?;
            g.relative_reference = r.gate.relative_reference;
            g.discount_future_costs = r.discount_future_costs;
            g.stop_model = r.stop_model;
            g.raw_coverage = r.raw_coverage;
            g.prior_k = r.prior_k.unwrap_or(builder::collect::LICHESS_K);
            g.fold_seed = r.fold_seed;
            g.eval_weight = r.eval_weight;
            g.min_cand_games = r.min_cand_games;
            g.pessimism = r.pessimism;
            g.forced = builder::collect::resolve_force_lines(&r.force_lines, r.our_white())?;
            g.book_min_games = r.book_min_games;
            let p = BuildParams { explore: r.explore.clone(), opt: OptParams { budget, min_position_games: r.book_min_games, ..Default::default() }, mode: r.mode.unwrap_or(if r.honest { builder::driver::Mode::Honest } else { builder::driver::Mode::Raw }), priced: r.priced_choice };
            anyhow::ensure!(!r.priced_choice || p.mode == builder::driver::Mode::Cross, "priced_choice needs mode cross");
            let log_path = out.join("rounds.jsonl");
            std::fs::write(&log_path, b"")?;
            let built = build(&mut g, &mut x, &p, |rd, _| {
                eprintln!(
                    "round {}: {} nodes ({} reached, {} expanded, {} new); opened {}; root stop {:.5} attainable {:.5}{}; {:.0} s sweep, {:.1} s values, {:.0} s opt",
                    rd.round, rd.nodes, rd.reached, rd.expanded, rd.new_nodes, rd.opened, rd.root_off, rd.root_attain,
                    rd.book_value.map_or(String::new(), |b| format!("; book {:.5} ({} moves){}", b, rd.book_moves.unwrap_or(0),
                        rd.book_value_b.map_or(String::new(), |vb| format!(", on half B {:.5}, on all games {:.5}", vb, rd.book_value_all.unwrap_or(f64::NAN))))),
                    rd.seconds_sweep, rd.seconds_values, rd.seconds_opt
                );
                use std::io::Write;
                if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&log_path) {
                    let _ = writeln!(f, "{}", serde_json::to_string(rd).unwrap_or_default());
                }
            })?;
            let rows = move_rows(&g, &built.book.moves)?;
            print_top(&rows);
            let summary = serde_json::json!({
                "stop_model": g.stop_model, "converged": built.converged, "rounds": built.rounds.len(), "nodes": g.nodes.len(),
                "honest": r.honest, "mode": r.mode, "priced_choice": r.priced_choice, "price": built.price, "book_value_b": built.value_b, "book_value_all": built.value_all,
                "values": built.values.stats, "book": r_summary(&built.book), "mem": g.mem_report(),
                "expander": x.stats, "seconds": t0.elapsed().as_secs_f64(),
            });
            eprintln!("{}", serde_json::to_string_pretty(&summary)?);
            std::fs::write(out.join("build.json"), serde_json::to_vec_pretty(&summary)?)?;
            std::fs::write(out.join("book.json"), serde_json::to_vec_pretty(&serde_json::json!({"summary": r_summary(&built.book), "moves": rows}))?)?;
            if save_graph {
                std::fs::write(out.join("graph.json"), serde_json::to_vec(&g)?)?;
            }
            if trace {
                write_build_trace(&g, &p, built.price, &built.book.moves, trace_min_reach, &out.join("trace.parquet"))?;
            }
        }
        Cmd::Book { graph, unbudgeted: true, out, .. } => {
            let g = load_graph(&graph)?;
            let v = builder::values::values(&g);
            let moves = builder::optimise::unbudgeted_book(&g, &v);
            let (value, _) = builder::optimise::book_value(&g, &v, &moves.iter().map(|m| (m.node, m.code)).collect::<Vec<_>>())?;
            eprintln!("unbudgeted book: {} moves, value {:.5} (attainable {:.5}, stop {:.5})", moves.len(), value, v.stats.root_attain, v.stats.root_off);
            let rows = move_rows(&g, &moves)?;
            print_top(&rows);
            if let Some(o) = out {
                std::fs::write(o, serde_json::to_vec_pretty(&serde_json::json!({"summary": {"moves": moves.len(), "value": value, "attain": v.stats.root_attain}, "moves": rows}))?)?;
            }
        }
        Cmd::Book { graph, budget, no_polish, out, within: None, min_position_games, cross: true, priced, .. } => {
            let t = std::time::Instant::now();
            let mut g = load_graph(&graph)?;
            let min_position_games = min_position_games.unwrap_or(g.book_min_games);
            g.book_min_games = min_position_games;
            // the cross-fitted choices, as a cross build's last round has them
            let v = builder::values::cross_values(&g);
            let p = OptParams { budget, polish: !no_polish, min_position_games, ..Default::default() };
            let (r, _, _, price) = builder::driver::choose(&g, &v, builder::driver::Mode::Cross, &p, priced)?;
            eprintln!("{} moves; price {:?}; polished {:.5}; {:.0} s", r.moves.len(), price, r.value, t.elapsed().as_secs_f64());
            let rows = move_rows(&g, &r.moves)?;
            print_top(&rows);
            if let Some(o) = out {
                std::fs::write(o, serde_json::to_vec_pretty(&serde_json::json!({"summary": r_summary(&r), "price": price, "priced_choice": priced, "moves": rows}))?)?;
            }
        }
        Cmd::Book { cross: true, .. } => anyhow::bail!("--cross takes no --within"),
        Cmd::Book { priced: true, .. } => anyhow::bail!("--priced needs --cross"),
        Cmd::Book { graph, budget, no_polish, out, within, min_position_games, .. } => {
            let mut g = load_graph(&graph)?;
            let min_position_games = min_position_games.unwrap_or(g.book_min_games);
            g.book_min_games = min_position_games;
            let v = builder::values::values(&g);
            let mut p = OptParams { budget, polish: !no_polish, min_position_games, ..Default::default() };
            if let Some(path) = &within {
                let (m, missing) = parent_moves(&g, path)?;
                eprintln!("within {}: {} parent moves on this graph, {} not", path.display(), m.len(), missing);
                p.within = Some(std::sync::Arc::new(m));
            }
            let r = builder::optimise::optimise(&g, &v, &p)?;
            eprintln!("{} moves; unbudgeted {:.5}, dp {:.5}, polished {:.5}", r.moves.len(), r.root_unbudgeted, r.dp_value, r.value);
            let rows = move_rows(&g, &r.moves)?;
            print_top(&rows);
            if let Some(o) = out {
                std::fs::write(o, serde_json::to_vec_pretty(&serde_json::json!({"summary": r_summary(&r), "moves": rows}))?)?;
            }
        }
        Cmd::Score { recipe, book, out, levels, graph } => score(&recipe, &book, &out, levels, graph.as_ref())?,
        Cmd::Values { graph } => {
            let g = load_graph(&graph)?;
            let v = builder::values::values(&g);
            eprintln!("{}", serde_json::to_string_pretty(&v.stats)?);
            // where the book's attainable value most exceeds stopping (reach-weighted), deep first
            let mut gaps: Vec<(f64, usize)> = (0..g.nodes.len())
                .filter(|&i| g.nodes[i].ours && g.nodes[i].state == State::Expanded && g.nodes[i].ply >= 16)
                .map(|i| (g.nodes[i].reach * (v.attain[i] - v.off[i]), i))
                .filter(|x| x.0.is_finite())
                .collect();
            gaps.sort_by(|a, b| b.0.total_cmp(&a.0));
            for &(w, i) in gaps.iter().take(15) {
                let x = &g.nodes[i];
                let b = g.board(i as u32);
                let best = x.edges.iter().filter(|e| e.flags & CAND != 0).max_by(|a, c| v.attain[a.child as usize].total_cmp(&v.attain[c.child as usize]));
                if let Some(e) = best {
                    let c = e.child as usize;
                    eprintln!("ply {} reach {:.2e} stop {:.3} attain {:.3} (w {:.2e}) {} | best {} games {} result {:.3} child {:?} games {} stop {:.3} attain {:.3} engine {:.3}",
                        x.ply, x.reach, v.off[i], v.attain[i], w, chess_core::maia_epd(&b),
                        San::from_move(&b, chess_core::move_from_code(&b, e.code).unwrap()), e.games, builder::collect::side_score(e.score as f64, g.our_white),
                        g.nodes[c].state, g.nodes[c].games, v.off[c], v.attain[c], v.util[c]);
                }
            }
            // expanded positions the population has no games at, with the edges that reach them
            let mut shown = 0;
            for (i, x) in g.nodes.iter().enumerate() {
                if x.state != State::Expanded || x.games > 0 || shown >= 10 {
                    continue;
                }
                shown += 1;
                eprintln!("no games: ply {} {} {}", x.ply, if x.ours { "ours" } else { "theirs" }, chess_core::maia_epd(&g.board(i as u32)));
                for (j, p) in g.nodes.iter().enumerate() {
                    for e in p.edges.iter().filter(|e| e.child as usize == i) {
                        let b = g.board(j as u32);
                        eprintln!("   from {} by {} (edge games {}, flags {})", chess_core::maia_epd(&b), San::from_move(&b, chess_core::move_from_code(&b, e.code).unwrap()), e.games, e.flags);
                    }
                }
            }
        }
        Cmd::Explain { graph, line } => explain(&graph, &line)?,
        Cmd::Prior { graph } => prior_report(&graph)?,
    }
    Ok(())
}
