//! Synthetic inputs for regression tests. No published games or personal selections.
//! Regression cases for comparable continuation search.
use anyhow::Result;
use builder::{
    collect::{BookMoves, Expander, Graph, Menu, MoveInfo, Query, CAND, FULL},
    explore::compare,
    stop::StopModel,
};
use chess_core::{key, move_code, parse_san, play, shakmaty::Chess, Key};
use std::collections::HashSet;

fn pos(s: &str) -> Chess {
    s.split_whitespace().fold(Chess::default(), |b, m| {
        play(&b, parse_san(&b, m.as_bytes()).unwrap())
    })
}
fn choice(line: &str, m: &str) -> (Key, u16) {
    let b = pos(line);
    (key(&b), move_code(parse_san(&b, m.as_bytes()).unwrap()))
}
// a4 has poor raw results but strong play after a5 b3. The rare
// sideline is below the share floor. A blocked move is introduced at ply two.
struct Mini;
impl Expander for Mini {
    fn evals(&mut self, keys: &[Key]) -> Result<Vec<f64>> {
        Ok(vec![0.; keys.len()])
    }
    fn menus(&mut self, qs: &[Query]) -> Result<Vec<Menu>> {
        Ok(qs
            .iter()
            .map(|q| {
                let specs: &[(&str, u64, u64)] = if q.key == key(&pos("")) {
                    &[
                        ("h4", 10000, 5500),
                        ("a4", 10000, 3000),
                        ("b3", 10000, 7000),
                    ]
                } else if q.key == key(&pos("h4")) {
                    &[("h5", 10000, 5500)]
                } else if q.key == key(&pos("a4")) {
                    &[("a5", 9990, 2990), ("h5", 10, 10)]
                } else if q.key == key(&pos("a4 a5")) {
                    &[("b3", 3000, 2700), ("h4", 100, 100), ("Nh3", 6890, 190)]
                } else if q.key == key(&pos("a4 a5 b3")) {
                    &[("h6", 3000, 2700)]
                } else {
                    &[]
                };
                let total = specs.iter().map(|r| r.1).sum::<u64>() as f64;
                let moves = specs
                    .iter()
                    .map(|&(m, n, w)| MoveInfo {
                        code: move_code(parse_san(q.board, m.as_bytes()).unwrap()),
                        p: n as f64 / total,
                        admitted: q.ours,
                        dubious: false,
                        cp: 0.,
                        wdb: [w, 0, n - w],
                    })
                    .collect();
                Menu {
                    moves,
                    best: (q.ours && !specs.is_empty()).then_some(0),
                    extra: if q.key == key(&pos("a4 a5 b3 h6")) {
                        [2700, 0, 300]
                    } else if specs.is_empty() {
                        [5500, 0, 4500]
                    } else {
                        [0; 3]
                    },
                    cands: specs.len() as u16,
                }
            })
            .collect())
    }
}
#[test]
fn fair_comparison_finds_previously_hidden_leader() {
    let mut x = Mini;
    let mut g = Graph::new(&mut x, true, 6, 5e-6, 0.002, 150.).unwrap();
    g.stop_model = StopModel::Board;
    let mut policy = BookMoves::default();
    let (k, m) = choice("", "h4");
    policy.add(k, None, m);
    g.sweep_selected(&mut x, Some(&policy)).unwrap();
    let full = |g: &Graph| {
        g.nodes[0]
            .edges
            .iter()
            .map(|e| e.flags & FULL)
            .collect::<Vec<_>>()
    };
    let before = full(&g);
    let blocked = HashSet::from([choice("", "b3"), choice("a4 a5", "h4")]);
    let r = compare(&mut g, &mut x, &[], &blocked, 0.02, 0.00001).unwrap();
    let root = &r.positions[0];
    assert_eq!(root.fresh.as_ref().unwrap().best.as_deref(), Some("h4"));
    assert!(root.reversed);
    assert_eq!(root.balanced.best.as_deref(), Some("a4"));
    assert_eq!(root.balanced.options.len(), 2);
    let d = &root.balanced.options[0];
    assert!(d.expanded && d.unresolved == 0 && (d.followed - 0.999).abs() < 1e-6);
    assert_eq!(before, full(&g));
    assert!(g.nodes.iter().any(|n| n.key == key(&pos("a4 a5 b3 h6"))));
    for n in &g.nodes {
        for e in &n.edges {
            assert!(!blocked.contains(&(n.key, e.code)) || e.flags & CAND == 0);
        }
    }
}
#[test]
fn legacy_graph_defaults_and_invalid_settings() {
    let mut x = Mini;
    let mut g = Graph::new(&mut x, true, 4, 5e-6, 0.002, 150.).unwrap();
    let mut raw = serde_json::to_value(&g).unwrap();
    raw.as_object_mut().unwrap().remove("stop_model");
    let legacy: Graph = serde_json::from_value(raw).unwrap();
    assert_eq!(legacy.stop_model, StopModel::Recursive);
    for r in [0., -0.2, f64::NAN, 1.1] {
        assert!(compare(&mut g, &mut x, &[], &HashSet::new(), r, 0.).is_err());
    }
}

#[test]
fn post_cap_change_and_missing_comparison_are_distinct() {
    let mut x = Mini;
    let mut g = Graph::new(&mut x, true, 6, 5e-6, 0.002, 150.).unwrap();
    g.stop_model = StopModel::Board;
    g.sweep(&mut x).unwrap();
    let mut report = compare(&mut g, &mut x, &[], &HashSet::new(), 0.02, 0.00001).unwrap();
    let mut export = BookMoves::default();
    let (k, m) = choice("", "h4");
    export.add(k, None, m);
    let flags = report.review(&g, &export);
    assert_eq!(flags.len(), 1);
    assert!(!flags[0].needs_comparison);
    report.positions.clear();
    let missing = report.review(&g, &export);
    assert!(missing[0].needs_comparison && missing[0].leader.is_none());
}

#[test]
fn replaying_a_reference_is_not_a_forced_move() {
    let mut x = Mini;
    let mut g = Graph::new(&mut x, true, 6, 5e-6, 0.002, 150.).unwrap();
    g.stop_model = StopModel::Board;
    g.sweep(&mut x).unwrap();
    let mut policy = BookMoves::default();
    let (k, m) = choice("", "h4");
    policy.add(k, None, m);
    let report = compare(
        &mut g,
        &mut x,
        &[policy],
        &HashSet::from([choice("", "b3"), choice("a4 a5", "h4")]),
        0.02,
        0.00001,
    )
    .unwrap();
    assert!(g.forced.is_empty());
    assert_eq!(report.positions[0].balanced.best.as_deref(), Some("a4"));
    assert_eq!(report.reference_books, 1);
}
