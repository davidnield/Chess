// Independent of the nomination files and optimization model. Follow a book
// until its first missing or unaffordable instruction on each linked path.
// Invalidated paths count as stops and never silently get a replacement move.
include!("bands.rs");

struct Policy {
    plan: HashMap<Key, u16>,
    seen: HashSet<Key>,
    blocked: Vec<Value>,
    routes: Vec<Value>,
    depth: usize,
    peak: f64,
}

fn visit(
    e: &mut Pricing,
    x: &mut Policy,
    i: usize,
    l: usize,
    h: H,
    mass: f64,
    freq: f64,
    path: &mut Vec<String>,
    b: Chess,
) -> Band {
    let g = e.g;
    let d = g.d[i];
    assert!(l < END / 2 && mass > 0. && d.key == key(&b));
    let Some(&code) = x.plan.get(&d.key) else {
        return e.rec(i, l, h, x.depth);
    };
    let m = move_from_code(&b, code).unwrap();
    let name = San::from_move(&b, m).to_string();
    let paid = h.iter().sum::<f64>();
    let a = d.range().map(|j| g.a[j]).find(|a| a.code == code);
    if a.is_none() || a.unwrap().cost + paid > e.cap + EPS {
        x.blocked.push(json!({"epd":chess_core::maia_epd(&b),"before":path.join(" "),"move":name,"objective_mass":mass,"frequency":freq,"reason":if a.is_none() {"outside compiled menu"} else {"rolling gate"},"paid":paid,"cost":a.map(|a|a.cost)}));
        return e.rec(i, l, h, x.depth);
    }
    let a = a.unwrap();
    x.seen.insert(d.key);
    x.peak = x.peak.max(paid + a.cost);
    let t = g.g[a.group as usize];
    let mut val = [t.last; 2];
    if l + 1 < END / 2 {
        let child = play(&b, m);
        path.push(name.clone());
        let replies = child
            .legal_moves()
            .into_iter()
            .map(|r| (key(&play(&child, r)), r))
            .collect::<HashMap<_, _>>();
        val = [t.base; 2];
        for k in t.range() {
            let z = g.l[k];
            if z.p <= 0. {
                continue;
            }
            assert!(t.a > 0.);
            let q = z.q as usize;
            let r = replies[&g.d[q].key];
            path.push(San::from_move(&child, r).to_string());
            let v = visit(
                e,
                x,
                q,
                l + 1,
                shift(h, a.cost),
                mass * z.p,
                freq * z.p / t.a,
                path,
                play(&child, r),
            );
            for j in 0..2 {
                val[j] += z.p * v[j];
            }
            path.pop();
        }
        path.pop();
    }
    let choices = d
        .range()
        .filter(|&j| g.a[j].cost + paid <= e.cap + EPS)
        .count();
    x.routes.push(json!({"id":i,"before":path.join(" "),"epd":chess_core::maia_epd(&b),"move":name,"objective_mass":mass,"frequency":freq,"choices":choices,"games":a.n,"relative":a.cost,"rolling":paid+a.cost,"value":val}));
    val
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    ensure!(
        args.len() >= 6 && args.len() % 2 == 0,
        "replay COLOR CAP_PTS DEPTH BOOK OUT [BOOK OUT ...]"
    );
    let c = &args[1];
    let g = Graph::open(c)?;
    let mut e = Pricing::new(&g, args[2].parse::<f64>()? / 100., recipes(c)?.prior_games);
    let depth = args[3].parse::<usize>()?;
    ensure!(depth <= 15);
    for pair in args[4..].chunks_exact(2) {
        let book = readjson(&pair[0])?;
        let plan = readmoves(&pair[0])?.into_iter().collect::<HashMap<_, _>>();
        ensure!(
            plan.len() == book["moves"].as_array().unwrap().len(),
            "repeated decision"
        );
        let mut x = Policy {
            plan,
            seen: HashSet::new(),
            blocked: Vec::new(),
            routes: Vec::new(),
            peak: 0.,
            depth,
        };
        let mut val = if g.w { [0.; 2] } else { [g.g[0].base; 2] };
        for (i, mass) in g.roots(false) {
            if mass <= 0. {
                continue;
            }
            let mut path = vec![];
            let mut b = Chess::default();
            let mut freq = mass;
            if !g.w {
                let m = b
                    .legal_moves()
                    .into_iter()
                    .find(|&m| key(&play(&b, m)) == g.d[i].key)
                    .unwrap();
                path.push(San::from_move(&b, m).to_string());
                b = play(&b, m);
                freq /= g.g[0].a;
            }
            let v = visit(&mut e, &mut x, i, 0, ZERO, mass, freq, &mut path, b);
            for j in 0..2 {
                val[j] += mass * v[j];
            }
        }
        let summary = json!({"side":c,"book":pair[0],"score":val,"depth":depth,"peak":x.peak,"booked":x.plan.len(),"visited":x.seen.len(),"traversals":x.routes.len(),"blocked_routes":x.blocked.len()});
        eprintln!("{}", summary);
        save(
            &pair[1],
            json!({"summary":summary,"blocked":x.blocked,"routes":x.routes}),
        )?;
    }
    Ok(())
}
