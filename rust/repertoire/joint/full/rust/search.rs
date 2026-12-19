include!("bands.rs");
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

// A target consists of a connected route, one forced choice per own turn.
// The free search has no such route. We reuse subproblems only at the same price.
#[derive(Clone, Copy, Debug)]
struct Step {
    u: usize,
    j: usize,
}
fn san(g: &Graph, u: usize, j: usize) -> String {
    let b = g.board(u);
    San::from_move(&b, move_from_code(&b, g.a[j].code).unwrap()).to_string()
}
fn ep(g: &Graph, u: usize) -> String {
    chess_core::maia_epd(&g.board(u))
}
fn targets(g: &Graph, cap: f64, positions: &[String]) -> Result<Vec<(String, Vec<Step>)>> {
    let mut out = vec![("free".to_owned(), vec![])];
    for s in positions {
        let mut b = Chess::default();
        let mut trail = vec![];
        let mut h = ZERO;
        let mut children = g.roots(false);
        let mut available = true;
        for mv in s.split_whitespace() {
            let m = parse_san(&b, mv.as_bytes()).context("illegal route")?;
            if (b.turn() == Color::White) == g.w {
                let Some(&(i, _)) = children.iter().find(|x| g.d[x.0].key == key(&b)) else {
                    available = false;
                    break;
                };
                let Some(j) = g.d[i].range().find(|&j| g.a[j].code == move_code(m)) else {
                    available = false;
                    break;
                };
                let a = g.a[j];
                if h.iter().sum::<f64>() + a.cost > cap + EPS {
                    available = false;
                    break;
                }
                trail.push(Step { u: i, j });
                h = shift(h, a.cost);
                children = g.g[a.group as usize]
                    .range()
                    .map(|k| {
                        let x = g.l[k];
                        (x.q as usize, x.p)
                    })
                    .collect();
            }
            b = play(&b, m);
        }
        if !available {
            eprintln!("route outside gates {s}");
            continue;
        }
        ensure!((b.turn() == Color::White) == g.w);
        let Some(&(u, _)) = children.iter().find(|x| g.d[x.0].key == key(&b)) else {
            eprintln!("not linked {s}");
            continue;
        };
        for j in g.d[u].range() {
            let name = format!("{} {}", s, san(g, u, j)).trim().to_owned();
            if h.iter().sum::<f64>() + g.a[j].cost > cap + EPS {
                eprintln!("rolling exclusion {name}");
                continue;
            }
            let mut t = trail.clone();
            t.push(Step { u, j });
            out.push((name, t));
        }
    }
    Ok(out)
}
fn path_bound(g: &Graph, t: &[Step], y: &[Vec<f64>], reach: &[f64], lambda: f64) -> f64 {
    let mut val = None;
    for (l, &Step { u, j }) in t.iter().enumerate().rev() {
        let q = after(g, g.a[j], l, |k| {
            if t.get(l + 1).is_some_and(|s| s.u == k) {
                val.unwrap()
            } else {
                y[l + 1][k]
            }
        });
        val = Some(if lambda == 0. {
            q
        } else {
            q - lambda / reach[u]
        });
    }
    let base = if g.w { 0. } else { g.g[0].base };
    base + 2000. * lambda
        + g.roots(false)
            .into_iter()
            .map(|(i, w)| {
                w * if t.first().is_some_and(|s| s.u == i) {
                    val.unwrap()
                } else {
                    y[0][i]
                }
            })
            .sum::<f64>()
}

#[derive(Clone, Copy, Debug)]
struct Pick {
    u: usize,
    j: usize,
    credit: f64,
}
#[derive(Default)]
struct Tree {
    value: f64,
    picks: Vec<Pick>,
}
struct Draft<'a, 'b> {
    e: &'a mut Pricing<'b>,
    free: &'a [Vec<f64>],
    fee: f64,
    visits: u64,
    // The map caches the profitable unconstrained subtree on the way to
    // each challenger, including the previously unprepared alternatives.
    cache: HashMap<(usize, usize, u64, [u64; 4]), Tree>,
    watched: HashSet<usize>,
}
impl Draft<'_, '_> {
    fn visit(&mut self, u: usize, l: usize, h: H, w: f64, t: &[Step], out: &mut Vec<Pick>) -> f64 {
        let g = self.e.g;
        if t.is_empty() && w * self.free[l][u] <= self.fee {
            return 0.;
        }
        let key = (u, l, w.to_bits(), h.map(f64::to_bits));
        let keep = l < 3 || self.watched.contains(&u);
        if t.is_empty() && keep {
            if let Some(x) = self.cache.get(&key) {
                out.extend(&x.picks);
                return x.value;
            }
        }
        let stop = self.e.stop(u, l, h);
        if t.is_empty() && w * (self.free[l][u] - stop) <= self.fee {
            return 0.;
        }
        self.visits += 1;
        if self.visits % 100000000 == 0 {
            eprintln!("visits {}", self.visits)
        }
        let mut best = if t.is_empty() { 0. } else { f64::NEG_INFINITY };
        let start = out.len();
        let mut end = start;
        let room = self.e.cap - h.iter().sum::<f64>();
        for j in g.d[u].range() {
            if t.first().is_some_and(|s| s.j != j) {
                continue;
            }
            let a = g.a[j];
            if a.cost > room + EPS {
                continue;
            }
            let ceiling = (after(g, a, l, |v| self.free[l + 1][v]) - stop) * w - self.fee;
            if ceiling <= best {
                continue;
            }
            let next = shift(h, a.cost);
            if self.e.depth == 0 && t.is_empty() && l < 14 {
                let group = g.g[a.group as usize];
                let mut lim = w * (group.base - stop) - self.fee;
                for k in group.range() {
                    let r = g.l[k];
                    let v = r.q as usize;
                    lim += (w * r.p * self.e.bands[l + 1][v][0])
                        .max(w * r.p * self.free[l + 1][v] - self.fee);
                }
                if lim < best - 1e-14 {
                    continue;
                }
            }
            let mut net = w * (after(g, a, l, |v| self.e.stop(v, l + 1, next)) - stop) - self.fee;
            if l < 14 {
                for k in g.g[a.group as usize].range() {
                    let r = g.l[k];
                    let v = r.q as usize;
                    let route = if t.get(1).is_some_and(|s| s.u == v) {
                        &t[1..]
                    } else {
                        &[]
                    };
                    net += self.visit(v, l + 1, next, w * r.p, route, out);
                }
            }
            if net > best {
                best = net;
                out.push(Pick { u, j, credit: net });
                let len = out.len() - end;
                out.copy_within(end.., start);
                end = start + len;
            }
            out.truncate(end);
        }
        assert!(best.is_finite());
        if keep && t.is_empty() {
            self.cache.insert(
                key,
                Tree {
                    value: best,
                    picks: out[start..].to_vec(),
                },
            );
        }
        best
    }
    fn run(&mut self, t: &[Step]) -> Tree {
        let mut plan = Tree::default();
        for (i, w) in self.e.g.roots(false) {
            let route = if t.first().is_some_and(|z| z.u == i) {
                t
            } else {
                &[]
            };
            plan.value += self.visit(i, 0, ZERO, w, route, &mut plan.picks);
        }
        plan
    }
}
type Pool = BTreeMap<usize, BTreeSet<usize>>;
fn enroll(p: &mut Pool, t: &Tree) {
    for v in &t.picks {
        p.entry(v.u).or_default().insert(v.j);
    }
}
fn cover(e: &mut Pricing, ts: &[(String, Vec<Step>)], pool: &mut Pool) -> Result<Vec<Value>> {
    // Ensure every qualifying first reply can actually continue with a payable
    // move, including replies on which stopping is optimal in the priced draft.
    let g = e.g;
    let mut report = vec![];
    for (label, trail) in ts.iter().skip(1) {
        let mut h = ZERO;
        let l = trail.len();
        for &Step { u, j } in trail {
            pool.entry(u).or_default().insert(j);
            h = shift(h, g.a[j].cost);
        }
        let a = g.a[trail.last().unwrap().j];
        let mut replies = vec![];
        for k in g.g[a.group as usize].range() {
            let r = g.l[k];
            let i = r.q as usize;
            if r.p <= 0. || l >= 15 {
                continue;
            }
            let mut top = None;
            let mut count = 0;
            for j in g.d[i].range() {
                let x = g.a[j];
                if x.cost + h.iter().sum::<f64>() > e.cap + EPS {
                    continue;
                }
                let v = after(g, x, l, |u| e.stop(u, l + 1, shift(h, x.cost)));
                if top.is_none_or(|(score, _)| v > score) {
                    top = Some((v, j))
                }
                count += 1;
            }
            let (_, j) = top.context("no zero-cost sibling")?;
            let old = pool.entry(i).or_default();
            let prepared = old
                .iter()
                .any(|&a| g.a[a].cost + h.iter().sum::<f64>() <= e.cap + EPS);
            old.insert(j);
            replies.push(json!([i, r.p, count, prepared]));
        }
        report.push(json!({"line":label,"replies":replies,"route":trail.iter().map(|s|(s.u,s.j)).collect::<Vec<_>>()}));
    }
    Ok(report)
}
// Export the state graph with gains computed before the shortlist was made.
fn export(e: &mut Pricing, base: f64, pool: &Pool, dir: &Path) -> Result<()> {
    let g = e.g;
    let mut ids = HashMap::new();
    let mut levels = vec![vec![]; 15];
    let mut state = |u: usize, l: usize, h: H, levels: &mut Vec<Vec<(usize, H)>>, e: &Pricing| {
        let h = canonical(h, e.mx[u], l, e.cap);
        let id = ids.len() + 1;
        *ids.entry((u, l, h.map(f64::to_bits))).or_insert_with(|| {
            levels[l].push((u, h));
            id
        })
    };
    let root: Vec<_> = g
        .roots(false)
        .into_iter()
        .filter(|(i, _)| pool.contains_key(i))
        .map(|(i, w)| (state(i, 0, ZERO, &mut levels, e), w))
        .collect();
    let mut f = BufWriter::new(fs::File::create(dir.join("states.jsonl"))?);
    let mut n = 0;
    for l in 0..15 {
        for (i, h) in std::mem::take(&mut levels[l]) {
            let s = e.stop(i, l, h);
            let mut opts = vec![];
            for &j in &pool[&i] {
                let a = g.a[j];
                let mut kids = vec![];
                let mut delta = 0.;
                if a.cost + h.iter().sum::<f64>() <= e.cap + EPS {
                    let hh = shift(h, a.cost);
                    delta = after(g, a, l, |v| e.stop(v, l + 1, hh)) - s;
                    if l < 14 {
                        for k in g.g[a.group as usize].range() {
                            let r = g.l[k];
                            let u = r.q as usize;
                            if r.p > 0. && pool.contains_key(&u) {
                                kids.push((state(u, l + 1, hh, &mut levels, e), r.p));
                            }
                        }
                    }
                }
                opts.push((j, delta, kids));
            }
            n += 1;
            serde_json::to_writer(&mut f, &(i, l, s, opts))?;
            writeln!(f)?;
        }
        eprintln!("export level {l} states {n}");
    }
    f.flush()?;
    assert_eq!(n, ids.len());
    let mut rows = BufWriter::new(fs::File::create(dir.join("moves.jsonl"))?);
    for (&i, ms) in pool {
        let choices: Vec<_> = ms
            .iter()
            .map(|&j| {
                let a = g.a[j];
                (j, san(g, i, j), a.cost, a.n, a.tier, utility(a.tier, g.w))
            })
            .collect();
        serde_json::to_writer(&mut rows, &(i, ep(g, i), choices))?;
        writeln!(rows)?;
    }
    rows.flush()?;
    save(
        dir.join("model.json"),
        json!({"base":base,"states":n,"roots":root,"cap":e.cap,"nominations":pool.values().map(|s|s.len()).sum::<usize>(),"boards":pool.len()}),
    )?;
    Ok(())
}
