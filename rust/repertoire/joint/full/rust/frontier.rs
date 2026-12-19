include!("search.rs");
// Reuse the existing union and all full-graph prices. Enlarge the decision
// set at *every* reached board and first linked exit of a verified fresh fit.
use std::io::BufRead;
struct Expand<'a, 'b, 'c> {
    engine: Draft<'a, 'b>,
    pool: &'c mut Pool,
    policy: HashMap<usize, usize>,
    seen: HashSet<usize>,
    ends: HashSet<usize>,
    calls: usize,
    probes: usize,
    arrivals: Vec<Value>,
    threshold: f64,
}
impl Expand<'_, '_, '_> {
    fn visit(&mut self, i: usize, l: usize, h: H, w: f64, b: Chess, path: &mut Vec<String>) {
        let g = self.engine.e.g;
        assert!(key(&b) == g.d[i].key && l < 15 && w > 0.);
        let selected = self.policy.get(&i).copied();
        let room = self.engine.e.cap - h.iter().sum::<f64>();
        let mut n = 0;
        for j in g.d[i].range() {
            let a = g.a[j];
            if a.cost > room + EPS {
                continue;
            }
            n += 1;
            let novel = self.pool.entry(i).or_default().insert(j);
            // Give alternatives a continuation, even if their immediate
            // score is low. Never change the price when adding options.
            if l < 14
                && w >= self.threshold
                && (novel || (l >= 3 && w >= 0.001 && selected != Some(j)))
            {
                let mut picks = vec![];
                self.engine
                    .visit(i, l, h, w, &[Step { u: i, j }], &mut picks);
                assert!(picks.iter().any(|x| x.u == i && x.j == j));
                for x in picks {
                    self.pool.entry(x.u).or_default().insert(x.j);
                }
                self.probes += 1;
            }
        }
        assert!(n > 0);
        let Some(j) = selected else {
            self.ends.insert(i);
            return;
        };
        self.seen.insert(i);
        let a = g.a[j];
        assert!(a.cost <= room + EPS);
        self.calls += 1;
        self.arrivals.push(json!([
            i,
            path.join(" "),
            w,
            n,
            san(g, i, j),
            a.cost,
            0.0_f64.max(self.engine.e.cap - room + a.cost)
        ]));
        if l == 14 {
            return;
        }
        let child = play(&b, move_from_code(&b, a.code).unwrap());
        path.push(san(g, i, j));
        let replies = child
            .legal_moves()
            .into_iter()
            .map(|m| (key(&play(&child, m)), m))
            .collect::<HashMap<_, _>>();
        for k in g.g[a.group as usize].range() {
            let z = g.l[k];
            let q = z.q as usize;
            if z.p <= 0. {
                continue;
            }
            let m = replies[&g.d[q].key];
            path.push(San::from_move(&child, m).to_string());
            self.visit(q, l + 1, shift(h, a.cost), w * z.p, play(&child, m), path);
            path.pop();
        }
        path.pop();
    }
}
fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let c = &args[1];
    let src = Path::new(&args[2]);
    let dst = Path::new(&args[3]);
    let threshold = args[4].parse::<f64>()?;
    fs::create_dir_all(dst)?;
    let g = Graph::open(c)?;
    let prior = recipes(c)?.prior_games;
    let cap = readjson(src.join("model.json"))?["cap"].as_f64().unwrap();
    let mut pool = Pool::new();
    let mut ids = HashMap::new();
    for line in BufReader::new(fs::File::open(src.join("moves.jsonl"))?).lines() {
        let row: Value = serde_json::from_str(&line?)?;
        let i = row[0].as_u64().unwrap() as usize;
        assert!(key(&from_epd(row[1].as_str().unwrap()).unwrap()) == g.d[i].key);
        ids.insert(g.d[i].key, i);
        for item in row[2].as_array().unwrap() {
            let j = item[0].as_u64().unwrap() as usize;
            assert!(g.d[i].range().contains(&j));
            pool.entry(i).or_default().insert(j);
        }
    }
    let mut policy = HashMap::new();
    for (k, code) in readmoves(src.join("reduced.book.json"))? {
        let i = ids[&k];
        let j = g.d[i].range().find(|&j| g.a[j].code == code).unwrap();
        assert!(pool[&i].contains(&j) && policy.insert(i, j).is_none());
    }
    assert_eq!(policy.len(), 2000);
    let free = bound(&g, prior, 0., &[]);
    let mut e = Pricing::new(&g, cap, prior);
    e.depth = 0;
    let engine = Draft {
        e: &mut e,
        free: &free,
        fee: 5e-6,
        visits: 0,
        cache: HashMap::new(),
        watched: HashSet::new(),
    };
    let mut a = Expand {
        engine,
        pool: &mut pool,
        policy,
        seen: HashSet::new(),
        ends: HashSet::new(),
        calls: 0,
        probes: 0,
        arrivals: vec![],
        threshold,
    };
    for (i, w) in g.roots(false) {
        if w <= 0. {
            continue;
        }
        let mut b = Chess::default();
        let mut path = vec![];
        if !g.w {
            let m = b
                .legal_moves()
                .into_iter()
                .find(|&m| key(&play(&b, m)) == g.d[i].key)
                .unwrap();
            path.push(San::from_move(&b, m).to_string());
            b = play(&b, m);
        }
        a.visit(i, 0, ZERO, w, b, &mut path);
    }
    assert_eq!(a.seen.len(), 2000);
    let info = json!({"visits":a.calls,"exits":a.ends.len(),"probes":a.probes,"threshold":threshold,
        "boards":a.pool.len(),"moves":a.pool.values().map(|x|x.len()).sum::<usize>()});
    eprintln!("{info}");
    save(dst.join("expansion.json"), info)?;
    save(dst.join("arrivals.json"), json!(a.arrivals))?;
    drop(a);
    drop(free);
    if src == dst || threshold > 1. {
        return Ok(());
    }
    e.depth = 3;
    for side in 0..2 {
        e.side = side;
        let folder = if side == 0 {
            dst.to_owned()
        } else {
            dst.join("upper")
        };
        fs::create_dir_all(&folder)?;
        let val = e.base();
        export(&mut e, val, &pool, &folder)?;
    }
    Ok(())
}
