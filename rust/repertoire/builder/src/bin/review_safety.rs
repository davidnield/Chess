//! Read-only review of exported repertoire books. Run with CONFIG.json NEW_REPORT.json.
//! Every scored legal child participates in review. Only eligible children set the selection reference.
use anyhow::{ensure, Context, Result};
use builder::collect::{
    utility, DataExpander, Expander, MoveInfo, Query, Recipe, RelativeReference,
};
use chess_core::{
    from_epd, key, legal_sorted, maia_epd, move_code, move_from_code, parse_san, play,
    shakmaty::{san::San, Chess, Color, Position},
    Key, START_KEY,
};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Write,
    path::Path,
};
const EPS: f64 = 1e-10;
fn load(path: &str) -> Result<Value> {
    Ok(serde_json::from_slice(
        &fs::read(path).with_context(|| path.to_owned())?,
    )?)
}
fn num(m: &MoveInfo) -> u64 {
    m.wdb.iter().sum()
}
fn eligible(m: &MoveInfo, ban: bool, floor: u64) -> bool {
    m.cp.is_finite() && m.admitted && !ban && num(m) >= floor
}
fn loss(chosen: f64, other: f64, white: bool) -> f64 {
    (utility(other, white) - utility(chosen, white)).max(0.)
}
fn exceeds(gap: f64, limit: f64) -> bool {
    gap > limit + EPS
}
fn roll(x: [f64; 4], cost: f64) -> (f64, [f64; 4]) {
    (x.iter().sum::<f64>() + cost, [x[1], x[2], x[3], cost])
}
fn moves(doc: &Value) -> Result<Vec<(Chess, u16)>> {
    let mut result = vec![];
    for x in doc["moves"].as_array().context("missing moves")? {
        let b = from_epd(x["epd"].as_str().context("missing EPD")?).context("invalid EPD")?;
        let m = parse_san(&b, x["san"].as_str().context("missing SAN")?.as_bytes())
            .context("invalid move")?;
        result.push((b, move_code(m)));
    }
    Ok(result)
}
struct Choice {
    cost: f64,
    broad: f64,
    children: Vec<(Key, String)>,
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(args.len() == 3, "review_safety CONFIG.json NEW_REPORT.json");
    ensure!(!Path::new(&args[2]).exists(), "output already exists");
    let cfg = load(&args[1])?;
    let mut report = vec![];
    let mut details = vec![];
    let mut flags = vec![];
    for c in ["w", "b"] {
        let Some(side) = cfg.get(c) else {
            continue;
        };
        let white = c == "w";
        let mut recipe: Recipe =
            serde_json::from_value(load(side["recipe"].as_str().context("recipe path")?)?)?;
        ensure!(
            recipe.our_white() == white
                && matches!(recipe.gate.relative_reference, RelativeReference::Moves),
            "expected same-board reference and correct side"
        );
        ensure!(recipe.horizon() == 30, "this audit expects a 30-ply book");
        recipe.lookup_cache = None;
        let limit = recipe.gate.max_score_loss;
        let reference_floor =
            u64::try_from(recipe.gate.rare_trust).context("negative trust floor")?;
        let cap = side["rolling_points"].as_f64().context("rolling_points")? / 100.;
        ensure!((0.0..=1.).contains(&limit) && (0.0..=5.).contains(&cap));
        let mut bans = HashSet::new();
        for (b, m) in moves(&load(
            side["exclusions"].as_str().context("exclusions path")?,
        )?)? {
            bans.insert((key(&b), m));
        }
        let mut boards = vec![];
        let mut ids = HashMap::new();
        let mut policies = vec![];
        for (name, run) in side["books"].as_object().context("books")? {
            let floor = run["floor"].as_u64().context("floor")?;
            let raw = load(run["path"].as_str().context("path")?)?;
            let mut pol = vec![];
            for (b, m) in moves(&raw)? {
                ensure!((b.turn() == Color::White) == white, "wrong side in {name}");
                let j = *ids.entry(key(&b)).or_insert_with(|| {
                    boards.push(b);
                    boards.len() - 1
                });
                pol.push((j, m));
            }
            ensure!(!pol.is_empty(), "empty book");
            policies.push((name, floor, pol, raw["peak"].as_f64()));
        }
        let mut source = DataExpander::open(&recipe)?;
        let menus = source.menus(
            &boards
                .iter()
                .map(|b| Query {
                    key: key(b),
                    board: b,
                    ours: true,
                    cp: f64::NAN,
                })
                .collect::<Vec<_>>(),
        )?;
        ensure!(menus.len() == boards.len());
        for (b, menu) in boards.iter().zip(&menus) {
            let actual: HashSet<_> = menu.moves.iter().map(|m| m.code).collect();
            let legal: HashSet<_> = legal_sorted(b).into_iter().map(move_code).collect();
            ensure!(
                actual.len() == menu.moves.len() && actual == legal,
                "incomplete legal menu"
            );
        }
        let start = Chess::default();
        let init = if white {
            vec![(START_KEY, String::new())]
        } else {
            legal_sorted(&start)
                .into_iter()
                .map(|m| (key(&play(&start, m)), San::from_move(&start, m).to_string()))
                .collect()
        };
        for (name, floor, pol, expected) in policies {
            let mut decisions = HashMap::new();
            let mut rows = vec![];
            let mut alerts = vec![];
            let mut worst = 0f64;
            let mut legal = 0usize;
            let mut scored = 0usize;
            let mut invalid = 0;
            let mut incomplete = 0;
            for (i, m) in pol {
                let b = &boards[i];
                let k = key(b);
                let mm = &menus[i].moves;
                let selected = mm.iter().find(|v| v.code == m).context("missing choice")?;
                let picked = move_from_code(b, m).context("choice")?;
                let san = San::from_move(b, picked).to_string();
                let is_ok = |z: &MoveInfo| eligible(z, bans.contains(&(k, z.code)), floor);
                let best = mm
                    .iter()
                    .filter(|v| eligible(v, bans.contains(&(k, v.code)), reference_floor))
                    .map(|v| v.cp)
                    .max_by(|a, b| utility(*a, white).total_cmp(&utility(*b, white)));
                let valid = is_ok(selected);
                let gap = best
                    .filter(|_| selected.cp.is_finite())
                    .map(|cp| loss(selected.cp, cp, white));
                let ok = valid && gap.is_some_and(|v| !exceeds(v, limit));
                if !ok {
                    invalid += 1;
                }
                let cost = gap.unwrap_or(0.);
                worst = worst.max(cost);
                let mut broad = 0f64;
                let mut best_any = san.clone();
                let mut best_games = num(selected);
                let mut count = 0;
                let mut missing = vec![];
                let mut missing_counts = Vec::new();
                for other in mm {
                    if !other.cp.is_finite() {
                        missing_counts.push(num(other));
                        missing.push(
                            San::from_move(
                                b,
                                move_from_code(b, other.code).context("alternative")?,
                            )
                            .to_string(),
                        );
                        continue;
                    }
                    count += 1;
                    if other.code == m || !selected.cp.is_finite() {
                        continue;
                    }
                    let wide = loss(selected.cp, other.cp, white);
                    if wide > broad {
                        best_any =
                            San::from_move(b, move_from_code(b, other.code).context("reference")?)
                                .to_string();
                        best_games = num(other);
                        broad = wide;
                    }
                    if exceeds(wide, limit) {
                        let mv = move_from_code(b, other.code).context("alternative")?;
                        alerts.push((
                            k,
                            json!({
                                "side":c,
                                "book":name,
                                "epd":maia_epd(b),
                                "booked":san,
                                "cp":selected.cp,
                                "games":num(selected),
                                "alt":San::from_move(b,mv).to_string(),
                                "alt_cp":other.cp,
                                "alt_games":num(other),
                                "admitted":other.admitted,
                                "excluded":bans.contains(&(k,other.code)),
                                "floor":floor, "reference_floor":reference_floor,
                                "eligible":is_ok(other),
                                "reference_eligible":eligible(other,bans.contains(&(k,other.code)),reference_floor),
                                "official":gap.map(|v|100.*v),
                                "gap":wide*100.
                            }),
                        ));
                    }
                }
                if count != mm.len() {
                    incomplete += 1;
                }
                legal += mm.len();
                scored += count;
                rows.push((
                    k,
                    json!({
                        "side":c,
                        "book":name,
                        "epd":maia_epd(b),
                        "booked":san,
                        "games":num(selected),
                        "cp":selected.cp,
                        "floor":floor, "reference_floor":reference_floor,
                        "admitted":selected.admitted,
                        "excluded":bans.contains(&(k,m)),
                        "valid":ok,
                        "official":gap.map(|v|100.*v),
                        "broad":if selected.cp.is_finite(){Some(100.*broad)}else{None},
                        "best_scored":best_any,
                        "best_games":best_games,
                        "legal":mm.len(),
                        "scored":count,
                        "missing":missing.join(" "),
                        "missing_training_games":missing_counts.iter().sum::<u64>(),
                        "largest_missing":missing_counts.iter().max().copied().unwrap_or(0),
                        "missing_at_floor":missing_counts.iter().filter(|&&n|n>=floor).count()
                    }),
                ));
                let after = play(b, picked);
                let children = legal_sorted(&after)
                    .into_iter()
                    .map(|r| {
                        (
                            key(&play(&after, r)),
                            format!("{} {}", san, San::from_move(&after, r)),
                        )
                    })
                    .collect();
                ensure!(
                    decisions
                        .insert(
                            k,
                            Choice {
                                cost,
                                broad,
                                children
                            }
                        )
                        .is_none(),
                    "duplicate decision in {name}"
                );
            }
            // Keep each incoming path. Transpositions can carry different four-decision histories.
            let mut routes: HashMap<Key, (u8, String)> = HashMap::new();
            let mut pending = init
                .iter()
                .map(|(k, s)| (*k, [0.; 4], [0.; 4], 0u8, s.clone()))
                .collect::<Vec<_>>();
            let (mut peak, mut wide_peak) = (0f64, 0f64);
            let mut visits = 0;
            let mut path = String::new();
            let mut wide_fails = 0;
            while let Some((k, h, bh, d, route)) = pending.pop() {
                let Some(dec) = decisions.get(&k) else {
                    continue;
                };
                if routes.get(&k).is_none_or(|x| d < x.0) {
                    routes.insert(k, (d, route.clone()));
                }
                visits += 1;
                let (sum, next) = roll(h, dec.cost);
                let (broad, bnext) = roll(bh, dec.broad);
                peak = peak.max(sum);
                if broad > wide_peak {
                    wide_peak = broad;
                    path = route.clone();
                }
                if exceeds(broad, cap) {
                    wide_fails += 1;
                }
                if d < 14 {
                    for (child, line) in &dec.children {
                        if decisions.contains_key(child) {
                            pending.push((
                                *child,
                                next,
                                bnext,
                                d + 1,
                                format!("{route} {line}").trim().to_owned(),
                            ));
                        }
                    }
                }
            }
            let add_route = |(k, mut v): (Key, Value)| {
                v["route"] = json!(routes.get(&k).map(|r| &r.1));
                v
            };
            let flagged = alerts.len();
            details.extend(rows.into_iter().map(add_route));
            flags.extend(alerts.into_iter().map(add_route));
            report.push(json!({
                "side":c,
                "book":name,
                "decisions":decisions.len(),
                "reached":routes.len(),
                "visits":visits,
                "invalid":invalid,
                "eligible_peak":peak*100.,
                "booking_floor":floor,"reference_floor":reference_floor,
                "peak_matches":expected.map(|q|(peak-q).abs()<1e-9),
                "rolling_cap":cap*100.,
                "gate_cap":limit*100.,
                "eligible_max":worst*100.,
                "selection_ok": decisions.len() <= 2000 && invalid == 0 &&
                  routes.len() == decisions.len() && !exceeds(peak,cap),
                "broad_peak":100.*wide_peak,
                "broad_path":path,
                "broad_over_visits":wide_fails,
                "legal":legal,
                "scored":scored,
                "incomplete":incomplete,
                "alerts":flagged
            }));
        }
    }
    ensure!(!report.is_empty());
    let output = json!({"audit":report,"positions":details,"flags":flags});
    // Creation is exclusive even if another process created the file during the scan.
    let mut dst = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&args[2])?;
    dst.write_all(&serde_json::to_vec(&output)?)?;
    dst.sync_all()?;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    fn alt(n: u64, cp: f64) -> MoveInfo {
        MoveInfo {
            code: 1,
            p: 0.,
            admitted: true,
            dubious: false,
            cp,
            wdb: [n, 0, 0],
        }
    }
    #[test]
    fn below_floor_is_review_only() {
        let x = alt(11, -66.);
        assert!(!eligible(&x, false, 20));
        assert!(exceeds(loss(0., x.cp, false), 0.06));
        assert_eq!(loss(0., x.cp, true), 0.);
    }
    #[test]
    fn reference_survives_a_higher_booking_floor() {
        let m = alt(25, -32.);
        assert!(eligible(&m, false, 20));
        assert!(!eligible(&m, false, 50));
        assert!(loss(8., m.cp, false) > 0.03);
    }
    #[test]
    fn exclusions_and_missing_data() {
        assert!(!eligible(&alt(100, f64::NAN), false, 20));
        assert!(!eligible(&alt(100, 40.), true, 20));
        assert!(eligible(&alt(20, 0.), false, 20));
        let mut rejected = alt(100, 0.);
        rejected.admitted = false;
        assert!(!eligible(&rejected, false, 20));
    }
    #[test]
    fn zero_and_boundary() {
        assert_eq!(loss(12., 12., false), 0.);
        assert!(!exceeds(0.06, 0.06));
        assert!(exceeds(0.0601, 0.06));
    }
    #[test]
    fn rolling_window() {
        let (q, x) = roll([0.03, 0.01, 0.02, 0.01], 0.02);
        assert!(exceeds(q, 0.08));
        assert!(!exceeds(roll(x, 0.01).0, 0.08));
    }
}
