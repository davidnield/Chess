// Re-read the complete compiled graph, including positions outside the solver.
// The same objective and unrounded reach probabilities are used as in training.
include!("bands.rs");
use std::io::BufRead;
type Menu = HashMap<usize, HashSet<usize>>;
struct Check<'a> {
    offered: &'a Menu,
    policy: &'a HashMap<usize, usize>,
    seen: HashSet<usize>,
    exits: Vec<Value>,
    routes: usize,
    peak: f64,
    extra: usize,
    over: f64,
}
fn walk(
    e: &mut Pricing,
    check: &mut Check,
    i: usize,
    l: usize,
    h: H,
    p: f64,
    path: &mut Vec<String>,
    b: Chess,
) -> Band {
    let g = e.g;
    assert!(g.d[i].key == key(&b) && p > 0. && l < 15);
    let paid = h.iter().sum::<f64>();
    if let Some(&j) = check.policy.get(&i) {
        let a = g.a[j];
        assert!(a.cost + paid <= e.cap + EPS);
        check.peak = check.peak.max(a.cost + paid);
        if a.cost + paid > 0.11 + EPS && !g.w || a.cost > 0.06 + EPS && g.w {
            check.extra += 1;
            check.over += p;
        }
        check.seen.insert(i);
        check.routes += 1;
        let t = g.g[a.group as usize];
        if l == 14 {
            return [t.last; 2];
        }
        let mv = move_from_code(&b, a.code).unwrap();
        let child = play(&b, mv);
        path.push(San::from_move(&b, mv).to_string());
        let replies = child
            .legal_moves()
            .into_iter()
            .map(|m| (key(&play(&child, m)), m))
            .collect::<HashMap<_, _>>();
        let mut score = [t.base; 2];
        for k in t.range() {
            let z = g.l[k];
            let q = z.q as usize;
            if z.p == 0. {
                continue;
            }
            let m = replies[&g.d[q].key];
            path.push(San::from_move(&child, m).to_string());
            let s = walk(
                e,
                check,
                q,
                l + 1,
                shift(h, a.cost),
                p * z.p,
                path,
                play(&child, m),
            );
            for j in 0..2 {
                score[j] += z.p * s[j];
            }
            path.pop();
        }
        path.pop();
        return score;
    }
    let s = e.rec(i, l, h, 3);
    let mut best = -1.;
    let mut name = String::new();
    let mut n = 0;
    let mut count = 0;
    for j in g.d[i].range() {
        let a = g.a[j];
        if a.cost + paid > e.cap + EPS {
            continue;
        }
        count += 1;
        if check.offered.get(&i).is_some_and(|m| m.contains(&j)) {
            n += 1;
        }
        let y = after(g, a, l, |u| e.rec(u, l + 1, shift(h, a.cost), 3)[0]);
        if y > best {
            best = y;
            name = San::from_move(&b, move_from_code(&b, a.code).unwrap()).to_string();
        }
    }
    assert!(count > 0);
    check.exits.push(json!([
        i,
        path.join(" "),
        100. * p,
        count,
        n,
        name,
        100. * p * (best - s[0]),
        chess_core::maia_epd(&b)
    ]));
    s
}
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let c = &args[1];
    let g = Graph::open(c)?;
    let mut pricing = Pricing::new(&g, 0.12, recipes(c)?.prior_games);
    for dir in &args[2..] {
        let p = Path::new(dir);
        let info = readjson(p.join("model.json"))?;
        pricing.cap = info["cap"].as_f64().unwrap();
        pricing.memo.clear();
        let mut ids = HashMap::new();
        let mut offered = Menu::new();
        for line in BufReader::new(fs::File::open(p.join("moves.jsonl"))?).lines() {
            let row: Value = serde_json::from_str(&line?)?;
            let i = row[0].as_u64().unwrap() as usize;
            ids.insert(g.d[i].key, i);
            for item in row[2].as_array().unwrap() {
                let j = item[0].as_u64().unwrap() as usize;
                assert!(g.d[i].range().contains(&j));
                offered.entry(i).or_default().insert(j);
            }
        }
        ensure!(ids.len() as u64 == info["boards"].as_u64().unwrap());
        let mut policy = HashMap::new();
        for (k, code) in readmoves(p.join("reduced.book.json"))? {
            let i = ids[&k];
            let j = g.d[i].range().find(|&j| g.a[j].code == code).unwrap();
            ensure!(offered[&i].contains(&j) && policy.insert(i, j).is_none());
        }
        let mut chk = Check {
            offered: &offered,
            policy: &policy,
            seen: HashSet::new(),
            exits: vec![],
            routes: 0,
            peak: 0.,
            extra: 0,
            over: 0.,
        };
        let mut val = if g.w { [0.; 2] } else { [g.g[0].base; 2] };
        for (i, p) in g.roots(false) {
            if p <= 0. {
                continue;
            }
            let mut path = vec![];
            let mut b = Chess::default();
            if !g.w {
                let m = b
                    .legal_moves()
                    .into_iter()
                    .find(|&m| key(&play(&b, m)) == g.d[i].key)
                    .unwrap();
                path.push(San::from_move(&b, m).to_string());
                b = play(&b, m);
            }
            let v = walk(&mut pricing, &mut chk, i, 0, ZERO, p, &mut path, b);
            for j in 0..2 {
                val[j] += p * v[j]
            }
        }
        let audit = readjson(Path::new(dir).join("reduced.audit.json"))?;
        ensure!(chk.seen.len() == 2000 && policy.len() == 2000);
        ensure!(
            (val[0] - audit["training"].as_f64().unwrap()).abs() < 1e-10
                && (val[1] - audit["training_high"].as_f64().unwrap()).abs() < 1e-10
        );
        let stats = json!({"score":val,"traversals":chk.routes,"peak":chk.peak,"extra_visits":chk.extra,"extra_per100":chk.over*100.,"paths":chk.exits.len()});
        eprintln!("{dir} {stats}");
        save(p.join("boundary.json"), json!([stats, chk.exits]))?;
    }
    Ok(())
}
