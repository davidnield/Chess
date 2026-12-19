include!("search.rs");
fn main() -> Result<()> {
    let start = Instant::now();
    let args: Vec<String> = std::env::args().collect();
    let c = &args[1];
    let cap = args[2].parse::<f64>()? / 100.;
    let dir = PathBuf::from(&args[3]);
    fs::create_dir_all(&dir)?;
    let g = Graph::open(c)?;
    let prior = recipes(c)?.prior_games;
    let positions: Vec<String> = serde_json::from_value(readjson(&args[4])?)?;
    let mut initial = targets(&g, cap, &positions)?;
    let targets = &mut initial;
    eprintln!(
        "loaded {} boards {} challengers {:.1}s",
        g.d.len(),
        targets.len(),
        start.elapsed().as_secs_f64()
    );
    let free = bound(&g, prior, 0., &[]);
    let mut ceilings: Vec<_> = targets
        .iter()
        .map(|(_, t)| path_bound(&g, t, &free, &[], 0.))
        .collect();
    eprintln!(
        "unlimited bound {} {:.1}s",
        ceilings[0],
        start.elapsed().as_secs_f64()
    );
    let visits = max_visits(&g);
    for price in [0.000004, 0.000008] {
        let paid = bound(&g, prior, price, &visits);
        for ((_, t), v) in targets.iter().zip(ceilings.iter_mut()) {
            *v = v.min(path_bound(&g, t, &paid, &visits, price));
        }
        eprintln!(
            "priced bound {} {:.1}s",
            ceilings[0],
            start.elapsed().as_secs_f64()
        );
    }
    // Add every linked second decision after a competitive first move.
    // The floor is a workload hint only. The launcher must verify a legal
    // 2,000-position book beats it before accepting these opportunity checks.
    if g.w {
        let floor: f64 = std::env::var("MENU_FLOOR")
            .unwrap_or("0".to_owned())
            .parse()?;
        let mut paths = vec![];
        let mut done = positions.iter().cloned().collect::<HashSet<_>>();
        for ((label, t), &v) in targets.iter().zip(&ceilings) {
            if t.len() != 1 || v < floor {
                continue;
            }
            let a = g.a[t[0].j];
            let b = Chess::default();
            let start = play(&b, move_from_code(&b, a.code).unwrap());
            let ms = start
                .legal_moves()
                .into_iter()
                .map(|m| (key(&play(&start, m)), m))
                .collect::<HashMap<_, _>>();
            for k in g.g[a.group as usize].range() {
                let d = g.d[g.l[k].q as usize];
                let line = format!("{} {}", label, San::from_move(&start, ms[&d.key]));
                if done.insert(line.clone()) {
                    paths.push(line);
                }
            }
        }
        let more = crate::targets(&g, cap, &paths)?;
        let first = targets.len();
        targets.extend(more.into_iter().skip(1));
        ceilings.extend(
            targets[first..]
                .iter()
                .map(|(_, t)| path_bound(&g, t, &free, &[], 0.)),
        );
        for price in [0.000004, 0.000008] {
            let paid = bound(&g, prior, price, &visits);
            for ((_, t), v) in targets[first..].iter().zip(ceilings[first..].iter_mut()) {
                *v = v.min(path_bound(&g, t, &paid, &visits, price));
            }
        }
        save(dir.join("menus.json"), json!({"floor":floor,"added":paths}))?;
        eprintln!(
            "expanded to {} challengers {:.1}s",
            targets.len(),
            start.elapsed().as_secs_f64()
        );
    }
    drop(visits);
    let targets = initial;
    save(
        dir.join("bounds.json"),
        json!(targets
            .iter()
            .zip(ceilings)
            .map(|((s, _), v)| (s, v))
            .collect::<BTreeMap<_, _>>()),
    )?;
    let mut e = Pricing::new(&g, cap, prior);
    let base = e.base();
    eprintln!(
        "unrestricted interval base {base} calls {} {:.1}s",
        e.calls,
        start.elapsed().as_secs_f64()
    );
    let mut pool = Pool::new();
    let watched = targets
        .iter()
        .flat_map(|(_, t)| t.iter().map(|x| x.u))
        .collect::<HashSet<_>>();
    for fee in [8., 5., 12.] {
        let mut engine = Draft {
            e: &mut e,
            free: &free,
            fee: fee * 1e-6,
            visits: 0,
            cache: HashMap::new(),
            watched: watched.clone(),
        };
        let mut f = BufWriter::new(fs::File::create(dir.join(format!("draft-{fee}.jsonl")))?);
        for (label, trail) in &targets {
            let q = engine.run(trail);
            enroll(&mut pool, &q);
            let picks = q
                .picks
                .iter()
                .map(|x| (x.u, x.j, x.credit))
                .collect::<Vec<_>>();
            serde_json::to_writer(&mut f, &(label, q.value, &picks))?;
            writeln!(f)?;
            if label == "free" {
                eprintln!(
                    "draft fee {fee} slots {} visits {} {:.1}s",
                    picks.len(),
                    engine.visits,
                    start.elapsed().as_secs_f64()
                );
            }
        }
        f.flush()?;
        eprintln!(
            "fee {fee} visits {} pool {} {:.1}s",
            engine.visits,
            pool.len(),
            start.elapsed().as_secs_f64()
        );
    }
    e.depth = 1;
    let coverage = cover(&mut e, &targets, &mut pool)?;
    save(dir.join("replies.json"), json!(coverage))?;
    e.depth = std::env::var("EXPORT").unwrap_or("3".to_string()).parse()?;
    for side in 0..2 {
        e.side = side;
        let folder = if side == 0 {
            dir.clone()
        } else {
            dir.join("upper")
        };
        fs::create_dir_all(&folder)?;
        let val = e.base();
        eprintln!("exporting {side} {val}");
        export(&mut e, val, &pool, &folder)?;
    }
    eprintln!("complete {:.1}s", start.elapsed().as_secs_f64());
    Ok(())
}
#[cfg(test)]
include!("search_tests.rs");
