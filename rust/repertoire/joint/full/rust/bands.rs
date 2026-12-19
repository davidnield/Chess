// State is board, remaining level and the four most recent engine concessions.
// A suffix is irrelevant if even the most expensive continuation cannot make it binding.
include!("compact.rs");
type H = [f64; 4];
const ZERO: H = [0.; 4];
const EPS: f64 = 1e-12;
fn shift(h: H, c: f64) -> H {
    [h[1], h[2], h[3], c]
}
fn pts(w: bool, n: u32, x: u32) -> f64 {
    if w {
        x as f64 / 2.
    } else {
        n as f64 - x as f64 / 2.
    }
}
fn after(g: &Graph, a: Action, l: usize, mut f: impl FnMut(usize) -> f64) -> f64 {
    let t = g.g[a.group as usize];
    if l == 14 {
        return t.last;
    }
    t.base
        + t.range()
            .map(|k| {
                let z = g.l[k];
                z.p * f(z.q as usize)
            })
            .sum::<f64>()
}
fn price(
    d: Decision,
    white: bool,
    prior: f64,
    entries: impl Iterator<Item = (Action, f64)>,
) -> f64 {
    let n = d.mask as f64;
    let u = d.stop;
    let mut qualified = 0.;
    let mut premium = 0.;
    let mut remove = 0.;
    let mut best = -1f64;
    for (a, x) in entries {
        let v = pts(white, a.n, a.mask);
        let count = a.n as f64;
        qualified += count;
        premium += v - count * u;
        remove += (v - count * x).max(0.);
        best = best.max(x);
    }
    assert!(best >= 0. && qualified <= n && n > 0.);
    let total = pts(white, d.mask, d.cut) - n * u;
    let res = best.min(u + (total.min(premium) - remove) * ((n + 1.) / (n * (n + 1. + prior))));
    assert!(res.is_finite() && res >= -EPS && res <= 1. + EPS);
    res.clamp(0., 1.)
}
fn dependency(g: &Graph) -> Vec<[f32; 4]> {
    let mut mx = vec![[0f32; 4]; g.d.len()];
    for s in 0..4 {
        let z: Vec<f32> =
            g.d.par_iter()
                .map(|d| {
                    let mut high = 0.0f64;
                    for j in d.range() {
                        let a = g.a[j];
                        let mut tail = 0f32;
                        if s > 0 {
                            for k in g.g[a.group as usize].range() {
                                tail = tail.max(mx[g.l[k].q as usize][s - 1]);
                            }
                        }
                        high = high.max(a.cost + tail as f64);
                    }
                    if high > 0. {
                        (high + 1e-7) as f32
                    } else {
                        0.
                    }
                })
                .collect();
        for (a, k) in mx.iter_mut().zip(z) {
            a[s] = k
        }
    }
    mx
}
fn canonical(mut h: H, mx: [f32; 4], l: usize, cap: f64) -> H {
    // Erase the oldest cost when its suffix constraint cannot bind. It expires
    // before the next suffix constraint. Later costs must stay if this one binds.
    for j in 0..4 {
        if l + j < 15 && h[j..].iter().sum::<f64>() + mx[j] as f64 > cap + EPS {
            break;
        }
        h[j] = 0.;
    }
    h
}
// A payoff is monotone in each continuation at a fixed payable prefix.
// Min and max over the nested prefixes bound all histories. Each child
// interval may be evaluated independently, even across transpositions.
type Band = [f64; 2];
fn window(g: &Graph, i: usize, prior: f64, mut child: impl FnMut(Action) -> Band) -> Band {
    let d = g.d[i];
    if d.len == 0 {
        return [d.stop; 2];
    }
    if d.len == 1 {
        let a = g.a[d.start as usize];
        let b = child(a);
        return b.map(|x| price(d, g.w, prior, std::iter::once((a, x))));
    }
    let n = d.mask as f64;
    let u = d.stop;
    let total = pts(g.w, d.mask, d.cut) - n * u;
    let f = (n + 1.) / (n * (n + 1. + prior));
    let mut premium = 0.;
    let mut rem = [0.; 2];
    let mut best = [0.0f64; 2];
    let mut order = [(0.0f64, 0usize); 256];
    let v = &mut order[..d.len as usize];
    for (p, j) in v.iter_mut().zip(d.range()) {
        *p = (g.a[j].cost, j)
    }
    v.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    let mut result = [1.0f64, 0.0];
    for (k, &(cost, j)) in v.iter().enumerate() {
        let a = g.a[j];
        let z = child(a);
        let s = pts(g.w, a.n, a.mask);
        premium += s - a.n as f64 * u;
        for t in 0..2 {
            rem[t] += (s - a.n as f64 * z[t]).max(0.);
            best[t] = best[t].max(z[t]);
        }
        if k + 1 < v.len() && v[k + 1].0 == cost {
            continue;
        }
        for t in 0..2 {
            let val = best[t].min(u + (total.min(premium) - rem[t]) * f);
            if t == 0 {
                result[0] = result[0].min(val)
            } else {
                result[1] = result[1].max(val)
            }
        }
    }
    result
}
fn pass(g: &Graph, prior: f64) -> Vec<Vec<Band>> {
    let mut b = vec![vec![]; 15];
    for l in (0..15).rev() {
        let next = &b[(l + 1).min(14)];
        let z =
            g.d.par_iter()
                .enumerate()
                .map(|(i, _)| {
                    window(g, i, prior, |a| {
                        let t = g.g[a.group as usize];
                        if l == 14 {
                            return [t.last; 2];
                        }
                        let mut result = [t.base; 2];
                        for k in t.range() {
                            let r = g.l[k];
                            let child: Band = next[r.q as usize];
                            for p in 0..2 {
                                result[p] += r.p * child[p];
                            }
                        }
                        result
                    })
                })
                .collect::<Vec<Band>>();
        b[l] = z;
    }
    b
}
struct Pricing<'a> {
    g: &'a Graph,
    cap: f64,
    prior: f64,
    mx: Vec<[f32; 4]>,
    bands: Vec<Vec<Band>>,
    memo: HashMap<(usize, [u64; 4], usize), Band>,
    calls: u64,
    depth: usize,
    side: usize,
}
impl<'a> Pricing<'a> {
    fn new(g: &'a Graph, cap: f64, prior: f64) -> Self {
        Self {
            g,
            cap,
            prior,
            mx: dependency(g),
            bands: pass(g, prior),
            memo: HashMap::new(),
            calls: 0,
            depth: if cfg!(test) {
                15
            } else {
                std::env::var("REFINE")
                    .unwrap_or("2".to_string())
                    .parse()
                    .unwrap()
            },
            side: 0,
        }
    }
    fn rec(&mut self, i: usize, l: usize, h: H, k: usize) -> Band {
        let span = self.bands[l][i];
        if k == 0 || span[1] - span[0] < 1e-13 {
            return span;
        }
        let h = canonical(h, self.mx[i], l, self.cap);
        let id = (i * 16 + l, h.map(f64::to_bits), k);
        let save = k >= 2 || l <= 4;
        if save {
            if let Some(x) = self.memo.get(&id) {
                return *x;
            }
        }
        let g = self.g;
        let d = g.d[i];
        let room = (self.cap - h.iter().sum::<f64>()).max(0.);
        self.calls += 1;
        if self.calls % 50_000_000 == 0 {
            eprintln!("refined {}M memo {}", self.calls / 1000000, self.memo.len());
        }
        let mut opts = Vec::with_capacity(d.len as usize);
        for j in d.range() {
            let a = g.a[j];
            if a.cost > room + EPS {
                continue;
            }
            let t = g.g[a.group as usize];
            let mut r = [t.base; 2];
            if l == 14 {
                r = [t.last; 2]
            } else {
                let hh = shift(h, a.cost);
                for z in t.range() {
                    let v = g.l[z];
                    let b = self.rec(v.q as usize, l + 1, hh, k - 1);
                    for p in 0..2 {
                        r[p] += v.p * b[p];
                    }
                }
            }
            opts.push((a, r));
        }
        let ans = [0, 1].map(|t| price(d, g.w, self.prior, opts.iter().map(|(a, x)| (*a, x[t]))));
        assert!(ans[0] >= span[0] - EPS && ans[1] <= span[1] + EPS);
        if save && self.memo.len() < 16_000_000 {
            self.memo.insert(id, ans);
        }
        ans
    }
    fn stop(&mut self, i: usize, l: usize, h: H) -> f64 {
        self.rec(i, l, h, self.depth)[self.side]
    }
    fn base(&mut self) -> f64 {
        let g = self.g;
        let mut b = if g.w { 0. } else { g.g[0].base };
        for (i, w) in g.roots(false) {
            b += w * self.stop(i, 0, ZERO)
        }
        b
    }
}
#[cfg(test)]
#[test]
fn price_pruning_preserves_unpruned_value() {
    // Exhaustively compare the production draft's depth-zero shortcut with
    // the unrestricted fee recursion, including two transposing arrivals.
    fn all(
        e: &mut Pricing,
        i: usize,
        l: usize,
        h: H,
        w: f64,
        fee: f64,
        force: Option<usize>,
    ) -> f64 {
        let g = e.g;
        let mut v = if force.is_none() {
            w * e.bands[l][i][0]
        } else {
            f64::NEG_INFINITY
        };
        for j in g.d[i].range() {
            let a = g.a[j];
            if force.is_some_and(|x| x != j) || a.cost + h.iter().sum::<f64>() > e.cap + EPS {
                continue;
            }
            let t = g.g[a.group as usize];
            let mut q = w * t.base - fee;
            for z in t.range() {
                let r = g.l[z];
                q += all(e, r.q as usize, l + 1, shift(h, a.cost), w * r.p, fee, None);
            }
            v = v.max(q);
        }
        v
    }
    let g = toy();
    let free = bound(&g, 100., 0., &[]);
    for cap in [0.10, 0.12] {
        let mut e = Pricing::new(&g, cap, 100.);
        e.depth = 0;
        let base = e.base();
        for fee in [0.0, 0.000008, 0.02, 0.09, 0.23, 0.61] {
            for choice in [None, Some(0), Some(1)] {
                let expected = all(&mut e, 0, 0, ZERO, 1., fee, choice);
                let mut d = Draft {
                    e: &mut e,
                    free: &free,
                    fee,
                    visits: 0,
                    cache: HashMap::new(),
                    watched: HashSet::new(),
                };
                let t: Vec<_> = choice.into_iter().map(|j| Step { u: 0, j }).collect();
                assert!((base + d.run(&t).value - expected).abs() < EPS);
            }
        }
    }
}
#[cfg(test)]
#[test]
fn nested_prefix_bounds() {
    let mut g = toy();
    g.g[5].base = 0.4;
    g.g[5].len = 1;
    g.l.push(Link {
        q: 0,
        p: 0.5,
        cut: 0,
    });
    let mut e = Pricing::new(&g, 0.1, 100.);
    for l in 0..15 {
        for i in 0..4 {
            for j in 0..11 {
                let h = [0., j as f64 / 100., 0., 0.];
                let mut r = e.bands[l][i];
                for k in 1..=15 {
                    let b = e.rec(i, l, h, k);
                    assert!(b[0] + EPS >= r[0] && b[1] <= r[1] + EPS && b[0] <= b[1] + EPS);
                    r = b;
                }
                assert!((r[0] - r[1]).abs() < EPS);
            }
        }
    }
}
// Two relaxations. Free play can choose any qualifying move and ignores both
// rolling and budget. A second, priced bound allows stopping at the highest
// possible capped stop and charges visits / maximum visits for the same board.
fn bound(g: &Graph, prior: f64, lambda: f64, reach: &[f64]) -> Vec<Vec<f64>> {
    let mut values: Vec<Vec<f64>> = (0..15).map(|_| vec![]).collect();
    for l in (0..15).rev() {
        let next = &values[(l + 1).min(14)];
        let v: Vec<_> =
            g.d.par_iter()
                .enumerate()
                .map(|(i, d)| {
                    if d.len == 0 {
                        return d.stop;
                    }
                    let mut best = 0f64;
                    for j in d.range() {
                        best = best.max(after(g, g.a[j], l, |k| next[k]));
                    }
                    if lambda == 0. {
                        return best;
                    }
                    // Any payable set is a prefix by loss. Downside and removal can only lower it.
                    let n = d.mask as f64;
                    let u = d.stop;
                    let total = pts(g.w, d.mask, d.cut) - n * u;
                    let mut pos = 0.;
                    for j in d.range() {
                        let a = g.a[j];
                        pos += (pts(g.w, a.n, a.mask) - a.n as f64 * u).max(0.);
                    }
                    let cap = u + total.min(pos) * (n + 1.) / (n * (n + 1. + prior));
                    let quit = cap.min(best_free(g, *d, l));
                    (best - lambda / reach[i]).max(quit)
                })
                .collect();
        values[l] = v;
    }
    values
}
// For a payable action the continuation is a probability, hence at most one.
fn best_free(_g: &Graph, _d: Decision, _l: usize) -> f64 {
    1.
}
fn max_visits(g: &Graph) -> Vec<f64> {
    let n = g.d.len();
    let mut now = vec![0f64; n];
    let mut next = now.clone();
    let mut visits = now.clone();
    for (i, w) in g.roots(false) {
        now[i] += w
    }
    let mut touched = vec![];
    let mut weights = vec![0f64; n];
    for l in 0..15 {
        let mut cnt = 0;
        let mut choices = 0u64;
        for (i, d) in g.d.iter().enumerate() {
            if now[i] <= 0. {
                continue;
            }
            cnt += 1;
            choices += d.len as u64;
            let w = now[i].min(1.);
            visits[i] += w;
            if l == 14 {
                continue;
            }
            for j in d.range() {
                for k in g.g[g.a[j].group as usize].range() {
                    let t = g.l[k];
                    let q = t.q as usize;
                    assert!(t.p > 0.);
                    if weights[q] == 0. {
                        touched.push(q)
                    }
                    weights[q] = weights[q].max(t.p);
                }
            }
            for q in touched.drain(..) {
                next[q] += weights[q] * w;
                weights[q] = 0.;
            }
        }
        eprintln!("turn {} live {cnt} choices {choices}", l + 1);
        std::mem::swap(&mut now, &mut next);
        next.fill(0.);
    }
    for v in &mut visits {
        *v = *v * (1. + 1e-9) + 1e-15;
    }
    visits
}
