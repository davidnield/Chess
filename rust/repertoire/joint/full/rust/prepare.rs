include!("compact.rs");
include!("direct_hang.rs");

fn util(cp: f64, w: bool) -> f64 {
    utility_k(cp, w, 0.00261)
}
fn own(n: u32, s: u32, w: bool) -> f64 {
    let y = (s as f64 * 0.5) / n as f64;
    if w {
        y
    } else {
        1. - y
    }
}
fn var(n: u32) -> f64 {
    0.25 / (1. + n as f64)
}
// Preserve the engine fallback when there is no observation.
// Shrinkage is applied separately by weight and post.
fn observed_or_engine(x: f64, u: f64) -> f64 {
    if x.is_nan() {
        u
    } else {
        x
    }
}
fn weight(v: f64, u: f64, prior: f64) -> f64 {
    if u.is_nan() {
        1.
    } else {
        1. / (1. + 4. * prior * v)
    }
}
fn post(x: f64, u: f64, a: f64) -> f64 {
    if a == 1. {
        x
    } else {
        a * x + (1. - a) * u
    }
}
fn stop(x: Node, w: bool, prior: f64) -> f64 {
    let u = util(x.cp, w);
    post(own(x.n, x.white2, w), u, weight(var(x.n), u, prior))
}
fn fallback(u: f64) -> f64 {
    if u.is_finite() {
        u
    } else {
        0.5
    }
}
// Base edges on our turn already passed the training count, exclusion,
// absolute tier and sibling-relative tests. Pooled outcomes can only lower the stop.
fn allowed_stop(x: Node, b: &Base, prior: f64, limit: f64) -> f64 {
    let (mut n, mut s) = (0u64, 0u64);
    for j in x.range() {
        let e = b.edges[j];
        if e.p <= limit {
            n += e.n as u64;
            s += e.white2 as u64;
        }
    }
    let u = util(x.cp, b.w);
    if n == 0 {
        return fallback(u);
    }
    // Keep observed frequencies. Capping the excluded group at its
    // engine expectation avoids assuming we always find a rare move.
    assert!(n <= u64::from(x.n));
    let y = s as f64 * 0.5 / n as f64;
    let u = fallback(u);
    let a = weight(var(x.n), u, prior);
    let eligible = post(if b.w { y } else { 1. - y }, u, a * n as f64 / x.n as f64);
    // Same denominator and prior on both sides. Pool the downside before
    // shrinkage so that splitting a rare move cannot create extra penalties.
    eligible.min(post(own(x.n, x.white2, b.w), u, a))
}
fn fill(c: &str, b: &mut Base) -> Result<Vec<f64>> {
    let mut pending = vec![f64::NAN; b.edges.len()];
    let mut n = 0;
    let mut s = 0;
    for j in 0..512 {
        let data = fs::read(format!("{}/leaf/{j:03}.bin", std::env::var("INPUT_GRAPH")?))?;
        let len = usize::from_le_bytes(data[..8].try_into()?);
        let buf = zstd::bulk::decompress(&data[8..], len)?;
        for r in buf.chunks_exact(20) {
            let id = u32::from_le_bytes(r[..4].try_into()?);
            if id >> 31 != (c == "b") as u32 {
                continue;
            }
            let i = (id & 0x3fffffff) as usize;
            let cp = f64::from_le_bytes(r[12..].try_into()?);
            if id & (1 << 30) != 0 {
                pending[i] = cp;
                s += 1;
            } else {
                let x = &mut b.nodes[i];
                assert_eq!(x.key.bucket(), j);
                assert_eq!(x.n, 0);
                x.n = u32::from_le_bytes(r[4..8].try_into()?);
                x.white2 = u32::from_le_bytes(r[8..12].try_into()?);
                x.cp = cp;
                n += 1;
            }
        }
    }
    eprintln!("{c} exit records {n} pending {s}");
    Ok(pending)
}
#[derive(Default)]
struct Mix {
    mass: f64,
    val: f64,
    v: f64,
}
impl Mix {
    fn add(&mut self, p: f64, x: f64, variance: f64) {
        if x.is_finite() {
            self.mass += p;
            self.val += p * x;
            self.v += p * p * variance
        }
    }
    fn shrunk(&self, u: f64, root: bool, prior: f64) -> (f64, f64) {
        if self.mass == 0. {
            return (u, 0.);
        }
        let a = if root {
            1.
        } else {
            weight(self.v / (self.mass * self.mass), u, prior)
        };
        (post(self.val / self.mass, u, a), a / self.mass)
    }
}
fn estimate(
    b: &Base,
    i: usize,
    pend: &[f64],
    map: &[u32],
    d: &[Decision],
    l: &mut Vec<Link>,
    arr: &[(u64, f64)],
    mark: &mut [usize; 5],
    consistent: bool,
    strict: bool,
    prior: f64,
) -> Group {
    let x = b.nodes[i];
    let w = b.w;
    let mut group = Group {
        start: l.len() as u32,
        parent: if x.parent == NIL {
            NIL
        } else {
            map[x.parent as usize]
        },
        code: x.code,
        ..Group::default()
    };
    let u = util(x.cp, w);
    let mut avg = Mix::default();
    let mut at_end = Mix::default();
    if x.result.is_finite() {
        group.base = x.result;
        group.last = x.result;
        return group;
    }
    if x.extra > 0 {
        let p = x.extra as f64 / x.n as f64;
        let v = own(x.extra, x.ext2, w);
        avg.add(p, v, var(x.extra));
        at_end.add(p, v, var(x.extra));
    }
    for j in x.range() {
        let e = b.edges[j];
        if e.child == NIL {
            let u = util(pend[j], w);
            let s = if strict {
                fallback(u)
            } else if e.n == 0 {
                u
            } else {
                let ws = own(e.n, e.white2, true) as f32 as f64;
                observed_or_engine(if w { ws } else { 1. - ws }, u)
            };
            avg.add(e.p, s, if e.n == 0 { 0.25 / prior } else { var(e.n) });
            at_end.add(e.p, s, var(e.n));
            continue;
        }
        let k = e.child as usize;
        let z = b.nodes[k];
        let q = map[k];
        let tu = util(z.cp, w);
        if strict {
            // Preserve the original precision of the opponent mixture.
            // Excluded moves can only lower the aggregate exit estimate.
            if z.result.is_finite() {
                avg.add(e.p, z.result, 0.);
            } else if q == NIL || d[q as usize].len == 0 {
                let v = if z.n > 0 {
                    var(z.n)
                } else if e.n > 0 {
                    var(e.n)
                } else {
                    0.25 / prior
                };
                avg.add(e.p, fallback(tu), v);
                mark[2] += 1;
            } else {
                avg.add(e.p, 0., var(z.n));
                l.push(Link {
                    q,
                    p: e.p,
                    cut: e.cut,
                });
                mark[3] += 1;
            }
            continue;
        }
        let (n, s) = arr[k];
        let (leaf, lv) = if z.result.is_finite() {
            (z.result, 0.)
        } else if n > 0 {
            (observed_or_engine(s / n as f64, tu), 0.25 / (n as f64 + 1.))
        } else {
            (tu, 0.25 / prior)
        };
        at_end.add(e.p, leaf, lv);
        if z.n == 0 || z.result.is_finite() {
            let (s, v) = if z.result.is_finite() {
                (z.result, 0.)
            } else if e.n > 0 {
                (observed_or_engine(own(e.n, e.white2, w), tu), var(e.n))
            } else {
                (tu, 0.25 / prior)
            };
            avg.add(e.p, s, v);
            mark[0] += 1;
            if !s.is_finite() {
                mark[1] += 1
            }
        } else if q == NIL {
            // A non-bookable board with its own observations is still a stop.
            // Keep terminal, unlinked tiny replies and the horizon unchanged.
            let value = if consistent {
                stop(z, w, prior)
            } else {
                own(z.n, z.white2, w)
            };
            avg.add(e.p, value, var(z.n));
            mark[2] += 1;
        } else {
            avg.add(e.p, d[q as usize].stop, var(z.n));
            l.push(Link {
                q,
                p: e.p,
                cut: e.cut,
            });
            mark[3] += 1;
        }
    }
    let (y, a) = avg.shrunk(u, i == 0, prior);
    group.base = if strict { fallback(y) } else { y };
    group.a = a;
    group.len = (l.len() - group.start as usize).try_into().unwrap();
    for v in &mut l[group.start as usize..] {
        v.p *= a
    }
    if strict {
        // No verified next decision at the horizon. Never reuse arrivals.
        group.last = fallback(u);
    } else if w {
        group.last = at_end.shrunk(u, false, prior).0
    } else {
        // Black's final selected move ends immediately at ply 30.
        let (n, s) = arr[i];
        group.last = if n > 0 {
            let v = 0.25 / (n as f64 + 1.);
            post(observed_or_engine(s / n as f64, u), u, weight(v, u, prior))
        } else {
            u
        };
    }
    if avg.mass == 0. {
        mark[4] += 1;
    }
    assert!(
        group.base.is_finite() && group.last.is_finite(),
        "nonfinite group {i}"
    );
    group
}
fn make(c: &str) -> Result<()> {
    ensure!(matches!(c, "w" | "b"));
    let r = recipes(c)?;
    let prior = r.prior_games;
    let consistent = match std::env::var("JOINT_EXIT_MODE").as_deref() {
        Ok("consistent" | "gated") => true,
        Ok("legacy") | Err(std::env::VarError::NotPresent) => false,
        _ => anyhow::bail!("invalid JOINT_EXIT_MODE"),
    };
    let strict = gated();
    let r_weight = r.eval_weight;
    let floor = u32::try_from(r.min_cand_games)?;
    ensure!(
        r.eval_weight == 0.0 && prior > 0.0 && prior.is_finite(),
        "use a zero flat weight and a positive training prior"
    );
    ensure!(
        r.gate.rare_trust == i64::from(floor)
            && matches!(floor, 1 | 2 | 3 | 5 | 10 | 15 | 20 | 30 | 40)
            && floor == std::env::var("BOOKING_FLOOR")?.parse::<u32>()?
    );
    ensure!(
        r.our_white() == (c == "w")
            && r.prior_k == Some(0.00261)
            && r.max_ply == 30
            && r.epsilon == 0.
            && r.share_floor == 0.002
    );

    let t = Instant::now();
    let mut b = Base::open(c)?;
    let w = b.w;
    let mut g = Graph {
        w,
        d: vec![],
        g: vec![],
        a: vec![],
        l: vec![],
    };
    let mut map = vec![NIL; b.nodes.len()];
    let mut nd = 0;
    let mut ng = 0;
    for (i, x) in b.nodes.iter().enumerate() {
        if ours(w, x.all.trailing_zeros() as usize) {
            if x.len > 0 {
                map[i] = nd;
                nd += 1
            }
        } else {
            map[i] = ng;
            ng += 1
        }
    }
    g.d.reserve_exact(nd as usize);
    g.g.reserve_exact(ng as usize);
    g.a.reserve_exact(
        b.nodes
            .iter()
            .filter(|x| ours(w, x.all.trailing_zeros() as usize))
            .map(|x| x.len as usize)
            .sum(),
    );
    g.l.reserve_exact(50000000.max(ng as usize + ng as usize / 3));
    let pend = fill(c, &mut b)?;
    let arr = vec![];
    let abs: f64 = std::env::var("ABS")?.parse::<f64>()? / 100.;
    let rel: f64 = std::env::var("REL")?.parse::<f64>()? / 100.;
    ensure!(strict && abs <= 0.09 && rel <= 0.12 && prior > 0.);
    let threshold = if w {
        r.gate.slice_prior
    } else {
        1. - r.gate.slice_prior
    } - abs;
    let mut active = 0u64;
    let mut fallback_count = 0u64;
    for (i, &x) in b.nodes.iter().enumerate() {
        if ours(w, x.all.trailing_zeros() as usize) && x.len != 0 {
            let mut a = Decision {
                key: x.key,
                stop: fallback(util(x.cp, w)),
                start: g.a.len() as u32,
                mask: x.n,
                cut: x.white2,
                parent: NIL,
                ..Default::default()
            };
            if x.parent != NIL {
                let y = b.nodes[x.parent as usize];
                a.reply = x.code;
                if y.parent != NIL {
                    a.code = y.code;
                    a.parent = map[y.parent as usize];
                    ensure!(a.parent < map[i]);
                }
            }
            let score = |e: Edge| utility(b.nodes[e.child as usize].cp, w);
            let best = x
                .range()
                .map(|j| score(b.edges[j]))
                .fold(f64::NEG_INFINITY, f64::max);
            let floor = threshold - if best + 1e-12 < threshold { 0.02 } else { 0. };
            for j in x.range() {
                let e = b.edges[j];
                let q = score(e);
                assert!((best - q - e.p).abs() < 1e-12 && e.n >= 10);
                if q + 1e-12 < floor || e.p > rel + 1e-12 {
                    continue;
                }
                g.a.push(Action {
                    tier: b.nodes[e.child as usize].cp,
                    group: map[e.child as usize],
                    cost: e.p,
                    code: e.code,
                    n: e.n,
                    mask: e.white2,
                    cut: 0,
                });
                a.len += 1;
            }
            if a.len > 0 {
                active += 1;
                fallback_count += (floor < threshold) as u64;
                assert!(a.range().any(|j| g.a[j].cost == 0.));
            }
            assert_eq!(g.d.len(), map[i] as usize);
            g.d.push(a);
        }
    }
    eprintln!(
        "decisions {active}, using fallback {fallback_count}, actions {} {:.1}s",
        g.a.len(),
        t.elapsed().as_secs_f64()
    );
    let policy = reply_policy()?;
    let clock = clock_name()?;
    let mut filtering = if policy != "ordinary" {
        Some(DirectHangs::new(
            &g,
            ng as usize,
            &recipes(c)?,
            c,
            policy,
            b.edges.len(),
        )?)
    } else {
        None
    };
    if let Some(f) = &mut filtering {
        if f.mode == ReplyMode::Selective {
            f.parents = b
                .nodes
                .iter()
                .enumerate()
                .filter(|(_, x)| ours(w, x.all.trailing_zeros() as usize) && x.len > 0)
                .map(|(i, _)| i as u32)
                .collect();
            ensure!(f.parents.len() == g.d.len());
        }
    }
    let mut mark = [0; 5];
    for i in 0..b.nodes.len() {
        let x = b.nodes[i];
        if !ours(w, x.all.trailing_zeros() as usize) {
            assert_eq!(g.g.len(), map[i] as usize);
            if let Some(f) = &mut filtering {
                f.adjust_clock(i, &mut b)?;
            }
            let group = estimate(
                &b, i, &pend, &map, &g.d, &mut g.l, &arr, &mut mark, consistent, strict, prior,
            );
            g.g.push(group);
            if let Some(filter) = &mut filtering {
                filter.process(
                    i, &mut b, &mut g, &pend, &map, &arr, consistent, strict, prior,
                )?;
            }
        }
    }
    let stats = filtering.map(|filter| filter.finish(&mut g)).transpose()?;
    let mut audit = json!({"side":c,"reply_policy":policy,"clock_target":clock,"direct_hangs":stats,"decisions":g.d.len(),"actions":g.a.len(),"groups":g.g.len(),"links":g.l.len(),"base":g.root(),"eval_weight":r_weight,"prior_games":prior,"floor":floor,"no_stats":mark[0],"no_value":mark[1],"raw_stops":if consistent {0} else {mark[2]},"unlinked_stops":mark[2],"consistent_exits":consistent,"bookable":mark[3],"empty":mark[4],"seconds":t.elapsed().as_secs_f64()});
    if strict {
        audit["exit_policy"] = json!(GATED);
    }
    audit["active"] = json!(active);
    audit["fallback_count"] = json!(fallback_count);
    audit["abs"] = json!(abs);
    audit["rel"] = json!(rel);
    audit["format"] = json!("arrival-v1");
    eprintln!("{audit}");
    drop((map, pend, b, arr));
    g.save(c)?;
    save(
        format!("{}/{c}-clean-compact.json", std::env::var("PRIOR_ID")?),
        audit,
    )?;
    Ok(())
}
fn main() -> Result<()> {
    for c in std::env::args().skip(1) {
        make(&c)?
    }
    Ok(())
}

#[test]
fn no_double_weight() {
    assert_eq!(observed_or_engine(1., 0.2), 1.);
    assert_eq!(observed_or_engine(0., 0.8), 0.);
    assert_eq!(observed_or_engine(0.3, f64::NAN), 0.3);
    assert_eq!(observed_or_engine(f64::NAN, 0.61), 0.61);
    assert!(observed_or_engine(f64::NAN, f64::NAN).is_nan());
    assert_eq!(post(1., 0.5, weight(var(49), 0.5, 50.)), 0.75);
    assert_eq!(post(0.3, f64::NAN, weight(var(2), f64::NAN, 50.)), 0.3);
}

#[test]
fn stop_is_independent_of_candidate_coverage() {
    for w in [false, true] {
        for cp in [0., f64::NAN] {
            let z = Node {
                cp,
                n: 1,
                white2: 2,
                result: f64::NAN,
                ..Node::default()
            };
            let parent = Node {
                cp: 0.,
                len: 1,
                parent: NIL,
                result: f64::NAN,
                ..Node::default()
            };
            let b = Base {
                w,
                nodes: vec![parent, z],
                edges: vec![Edge {
                    child: 1,
                    p: 1.,
                    n: 1,
                    white2: 2,
                    ..Edge::default()
                }],
            };
            let mut d = Decision::default();
            d.stop = stop(z, w, 100.);
            let linked = |q, consistent| {
                let mut links = vec![];
                let group = estimate(
                    &b,
                    0,
                    &[],
                    &[NIL, q],
                    std::slice::from_ref(&d),
                    &mut links,
                    &[(0, 0.); 2],
                    &mut [0; 5],
                    consistent,
                    false,
                    100.,
                );
                assert_eq!(links.len(), usize::from(q != NIL));
                (group.base, group.last)
            };
            assert_eq!(linked(0, true), linked(NIL, true));
            assert_eq!(linked(0, true), linked(0, false));
            assert_eq!(linked(NIL, false).0, own(1, 2, w));
            if cp.is_finite() {
                assert_ne!(linked(NIL, true).0, linked(NIL, false).0);
            } else {
                assert_eq!(linked(NIL, true), linked(NIL, false));
            }
        }
    }
}

#[test]
fn excluded_results_can_only_lower_stopping() {
    let mut b = Base {
        w: true,
        nodes: vec![],
        edges: vec![
            Edge {
                n: 10,
                white2: 18,
                p: 0.,
                ..Default::default()
            },
            Edge {
                n: 90,
                white2: 180,
                p: 0.04,
                ..Default::default()
            },
        ],
    };
    let mut x = Node {
        len: 2,
        n: 200,
        white2: 398,
        cp: 0.,
        ..Default::default()
    };
    let v = allowed_stop(x, &b, 100., 0.01);
    assert!((v - (0.5 + 0.4 * 0.05 * 201. / 301.)).abs() < 1e-12);
    let y = allowed_stop(x, &b, 100., 0.04);
    x.white2 = 198;
    assert!(allowed_stop(x, &b, 100., 0.04) < y);
    assert_eq!(allowed_stop(x, &b, 100., 0.04), stop(x, true, 100.));
    x.white2 = 218;
    b.edges[1].white2 = 0;
    assert_eq!(allowed_stop(x, &b, 100., 0.01), v);
    assert!(allowed_stop(x, &b, 100., 0.04) < y);
    x.white2 = 18;
    assert_eq!(allowed_stop(x, &b, 100., 0.01), stop(x, true, 100.));
    b.w = false;
    assert!((allowed_stop(x, &b, 100., 0.01) + v - 1.).abs() < 1e-12);
    x.len = 0;
    x.cp = f64::NAN;
    assert_eq!(allowed_stop(x, &b, 100., 0.), 0.5);
}
#[test]
fn gate_cache_version_is_mandatory() {
    let old = json!({"consistent_exits":true});
    let new = json!({"consistent_exits":true,"exit_policy":GATED});
    assert!(!exits_match(&old, "gated"));
    assert!(!exits_match(
        &json!({"consistent_exits":true,"exit_policy":"gate-stop-v2"}),
        "gated"
    ));
    assert!(exits_match(&new, "gated"));
    assert!(!exits_match(&new, "consistent"));
    assert!(!exits_match(&new, ""));
}
