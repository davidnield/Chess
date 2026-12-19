fn toy() -> Graph {
    // At board 0, a safe 55% or a seemingly weak line with 90% after preparation.
    // Both opponent replies transpose to 3. Two different boards can use the same reply.
    let d = |s, n| Decision {
        mask: 100,
        cut: 100,
        stop: 0.5,
        start: s,
        len: n,
        ..Default::default()
    };
    let a = |k, n, c| Action {
        n,
        mask: n,
        group: k,
        cost: c,
        ..Default::default()
    };
    let group = |b, l, s| Group {
        base: b,
        last: b,
        start: s,
        len: l,
        ..Default::default()
    };
    let link = |q, p| Link { q, p, cut: 0 };
    Graph {
        w: true,
        d: vec![d(0, 2), d(2, 1), d(3, 1), d(4, 2)],
        a: vec![
            a(0, 50, 0.),
            a(1, 50, 0.05),
            a(2, 100, 0.),
            a(3, 100, 0.),
            a(4, 50, 0.),
            a(5, 50, 0.06),
        ],
        g: vec![
            group(0.55, 0, 0),
            group(0., 2, 0),
            group(0., 1, 2),
            group(0., 1, 3),
            group(0.4, 0, 4),
            group(0.9, 0, 4),
        ],
        l: vec![link(1, 0.3), link(2, 0.7), link(3, 1.), link(3, 1.)],
    }
}
#[test]
fn stopping_cannot_cash_out_forbidden_points() {
    let g = toy();
    let mut e = Pricing::new(&g, 0.1, 100.);
    let z = e.stop(3, 3, ZERO);
    let restricted = e.stop(3, 3, [0., 0.05, 0., 0.]);
    assert!(z > restricted && restricted <= 0.4 && z < 0.5);
    assert!((e.stop(3, 3, [0.05, 0., 0., 0.]) - restricted).abs() < EPS);
    assert_eq!(e.stop(1, 4, [0.05, 0., 0., 0.]), e.stop(1, 4, ZERO));
    assert!(e.stop(1, 4, [0., 0., 0., 0.05]) < e.stop(1, 4, ZERO));
}
#[test]
fn all_feasible_policies_are_bounded() {
    let g = toy();
    let mut e = Pricing::new(&g, 0.12, 100.);
    let r = max_visits(&g);
    assert!(r[3] >= 1. && r[3] < 1.00001);
    for fee in [0., 0.01, 0.06] {
        let y = bound(&g, 100., fee, &r);
        for root in 0..3 {
            for a in 0..2 {
                for b in 0..2 {
                    for c in 0..3 {
                        let mut n = 0.;
                        let val = if root == 0 {
                            e.base()
                        } else if root == 1 {
                            n += 1.;
                            0.55
                        } else {
                            n += 1.;
                            let mut v = 0.;
                            for (i, flag, p) in [(1, a, 0.3), (2, b, 0.7)] {
                                v += p * if flag == 0 {
                                    e.stop(i, 1, [0., 0., 0., 0.05])
                                } else {
                                    n += 1.;
                                    if c == 0 {
                                        e.stop(3, 2, [0., 0., 0.05, 0.])
                                    } else if c == 1 {
                                        0.4
                                    } else {
                                        0.9
                                    }
                                };
                            }
                            if c > 0 && a + b > 0 {
                                n += 1.;
                            }
                            v
                        };
                        assert!(val <= y[0][0] + fee * n + EPS);
                    }
                }
            }
        }
    }
}
#[test]
fn weak_exit_can_hide_a_winning_subtree() {
    let g = toy();
    let mut e = Pricing::new(&g, 0.12, 100.);
    let base = e.base();
    let free = bound(&g, 100., 0., &[]);
    let mut d = Draft {
        e: &mut e,
        free: &free,
        fee: 0.01,
        visits: 0,
        cache: HashMap::new(),
        watched: HashSet::new(),
    };
    let t = d.run(&[]);
    assert_eq!(t.picks.len(), 5);
    assert_eq!(t.picks.last().unwrap().j, 1);
    assert!((t.value + base + 0.05 - 0.9).abs() < EPS);
    assert!((d.run(&[Step { u: 0, j: 0 }]).value + base + 0.01 - 0.55).abs() < EPS);
    assert_eq!(t.value, d.run(&[]).value);
}
#[test]
fn forced_routes_never_steal_roll_budget() {
    let g = toy();
    let mut e = Pricing::new(&g, 0.10, 100.);
    let free = bound(&g, 100., 0., &[]);
    let mut d = Draft {
        e: &mut e,
        free: &free,
        fee: 0.01,
        visits: 0,
        cache: HashMap::new(),
        watched: HashSet::new(),
    };
    assert_eq!(d.run(&[]).picks[0].j, 0);
    assert_eq!(d.run(&[Step { u: 0, j: 1 }]).picks.last().unwrap().j, 1);
}
