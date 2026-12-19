const FLOOR: u32 = 10;
include!("io.rs");
include!("db.rs");
#[path = "mapped.rs"]
mod subtract;
use book_builder_rs::gates::{gate_candidates, Cand, GateParams, Ref};
use builder::packed::Packed;
type Ex = HashSet<(Key, u16)>;
#[derive(Clone)]
struct Pending {
    key: Key,
    b: Packed,
    cp: Option<f64>,
    e: Edge,
}
struct Batch {
    node: Node,
    children: Vec<Pending>,
    tried: usize,
    missing: usize,
    banned: usize,
}
struct Settings {
    w: bool,
    ex: Ex,
    gp: GateParams,
}
impl Settings {
    fn open(c: &str) -> Result<Self> {
        let r = recipes(c)?;
        let w = r.our_white();
        assert_eq!(w, c == "w");
        assert_eq!(r.max_ply, 30);
        assert_eq!(
            (
                r.min_cand_games,
                r.gate.rare_trust,
                r.share_floor,
                r.epsilon
            ),
            (10, 10, 0.002, 0.)
        );
        let gp = GateParams {
            our_white: w,
            slice_prior: r.gate.slice_prior,
            robustness_floor: r.gate.robustness_floor,
            gate_rel_floor: 1.,
            gate_rel_own_margin: 0.,
            require_eval: true,
            gates: true,
            max_eval_loss: None,
            max_score_loss: Some(r.gate.max_score_loss),
            rare_floor: Some(10),
            strict_source: false,
        };
        Ok(Self {
            w,
            ex: readmoves(format!("{c}-exclude.json"))?,
            gp,
        })
    }

    fn gate(&self, x: &mut Batch) {
        let k = x.node.key;
        let threshold = (if self.w {
            self.gp.slice_prior
        } else {
            1. - self.gp.slice_prior
        }) - self.gp.robustness_floor;
        x.tried = x.children.len();
        x.children.retain(|ch| {
            assert!(ch.e.n >= FLOOR);
            let v = ch.cp.unwrap();
            if !v.is_finite() {
                x.missing += 1;
                return false;
            }
            if self.ex.contains(&(k, ch.e.code)) {
                x.banned += 1;
                return false;
            }
            utility(v, self.w) + 1e-12 >= threshold
        });
        if x.children.is_empty() {
            return;
        }
        let best = x
            .children
            .iter()
            .map(|ch| utility(ch.cp.unwrap(), self.w))
            .fold(f64::NEG_INFINITY, f64::max);
        x.children.retain_mut(|ch| {
            ch.e.p = (best - utility(ch.cp.unwrap(), self.w)).max(0.);
            ch.e.p <= self.gp.max_score_loss.unwrap() + 1e-12
        });
        assert!(x.children.iter().any(|ch| ch.e.p == 0.));
    }
}
fn stats(x: &mut Node, r: &PosRec) {
    let mut ext = [0u64; 3];
    if let Some(a) = &r.aux {
        for t in a.counts.chunks_exact(4) {
            for j in 0..3 {
                ext[j] += t[j + 1]
            }
        }
    }
    x.extra = ext.iter().sum::<u64>().try_into().unwrap();
    x.ext2 = (2 * ext[0] + ext[1]).try_into().unwrap();
    x.n = x.extra + r.moves.iter().map(|m| m.total()).sum::<u64>() as u32;
    x.white2 = x.ext2
        + r.moves
            .iter()
            .map(|m| 2 * m.white_wins + m.draws)
            .sum::<u64>() as u32;
}
fn expand(
    d: &Db,
    g: &Settings,
    mut x: Node,
    b: Packed,
    our: bool,
    cold: &HashMap<Key, PosRec>,
) -> Batch {
    let k = x.key;
    let j = k.bucket();
    let part = &d.parts[j as usize];
    let mut out = Batch {
        node: x,
        children: vec![],
        tried: 0,
        missing: 0,
        banned: 0,
    };
    let found = part.find(k);
    if found.is_none() && our && !cold.contains_key(&k) {
        return out;
    }
    let row = found.map(|i| part.rec(i));
    let row = row.as_ref().or_else(|| cold.get(&k));
    let b = b.unpack();
    assert_eq!(key(&b), k);
    if let Some(z) = b.outcome().known() {
        out.node.result = match z {
            KnownOutcome::Decisive { winner } => {
                if (winner == Color::White) == g.w {
                    1.
                } else {
                    0.
                }
            }
            KnownOutcome::Draw => 0.5,
        };
        return out;
    }
    let mut mvs: Vec<(u16, u32, u32, u32)> = vec![];
    if let Some(r) = row {
        stats(&mut x, r);
        out.node = x;
        let bucket = d.pop.bucket(j).unwrap();
        for m in &r.moves {
            let san = bucket.san(m.san);
            let mv = parse_san(&b, san).unwrap();
            let code = move_code(mv);
            let (n, s) = (m.total() as u32, (2 * m.white_wins + m.draws) as u32);
            if let Some(e) = mvs.iter_mut().find(|e| e.0 == code) {
                e.1 += n;
                e.2 += s
            } else {
                mvs.push((code, n, s, 0))
            }
        }
    }
    subtract::reduce(k, &mut x, &mut mvs);
    if k == chess_core::START_KEY {
        assert_eq!((x.n, x.extra, x.white2), (1388071932, 637, 1438978603));
        eprintln!("root visits {} extra {} white2 {}", x.n, x.extra, x.white2);
    }
    out.node = x;
    if our && (x.n - x.extra < FLOOR || !mvs.iter().any(|e| e.1 >= FLOOR)) {
        return out;
    }
    if !our {
        if let Some(r) = part.otb(k) {
            let bucket = d.otb.bucket(j).unwrap();
            for m in &r.moves {
                let code = move_code(parse_san(&b, bucket.san(m.san)).unwrap());
                let n = m.white_wins as u32;
                if let Some(e) = mvs.iter_mut().find(|e| e.0 == code) {
                    e.3 += n
                } else {
                    mvs.push((code, 0, 0, n))
                }
            }
        }
    }
    mvs.sort_unstable_by_key(|e| e.0);
    let shares = if our {
        vec![]
    } else {
        let online: Vec<_> = mvs.iter().map(|e| e.1 as f64).collect();
        let otb: Vec<_> = mvs.iter().map(|e| e.3 as f64).collect();
        mix_shares(&online, &otb, 0.5, 50.)
    };
    let frac = if x.n > 0 {
        (x.n - x.extra) as f64 / x.n as f64
    } else {
        1.
    };
    for (i, (code, n, white2, _)) in mvs.into_iter().enumerate() {
        if our && n < FLOOR {
            continue;
        }
        let p = if our { 0. } else { shares[i] * frac };
        if !our && p == 0. {
            continue;
        }
        let child = play(&b, move_from_code(&b, code).unwrap());
        let key = key(&child);
        let cp = d.cp(key);
        out.children.push(Pending {
            key,
            b: Packed::pack(&child).unwrap(),
            cp,
            e: Edge {
                code,
                n,
                white2,
                p,
                child: NIL,
                cut: 0,
            },
        });
    }
    out
}
fn walk(c: &str, d: &Db, t: Instant) -> Result<()> {
    let g = Settings::open(c)?;
    let b = Chess::default();
    let k = key(&b);
    let mut graph = Base {
        nodes: vec![Node {
            key: k,
            cp: d.cp(k).unwrap(),
            parent: NIL,
            result: f64::NAN,
            all: 1,
            cut: 1,
            ..Node::default()
        }],
        edges: vec![],
        w: g.w,
    };
    let mut ids = vec![NIL; 1 << 30];
    let mask = ids.len() - 1;
    ids[(k.hi as usize) & mask] = 0;
    graph.nodes.reserve_exact(379999999);
    graph.edges.reserve_exact(480000000);
    let mut boards = Vec::new();
    boards.push(Packed::pack(&b)?);

    let mut layer = vec![0u32];
    let mut rows = vec![];
    let mut expanded = 0usize;
    let mut tot = [0usize; 6];
    for p in 0..=END {
        let our = ours(g.w, p);
        let mut next = Vec::new();
        let mut upcoming = Vec::new();
        let prev = expanded;
        expanded = graph.nodes.len();
        let mut tried = 0;
        let mut missing = 0;
        let mut banned = 0;
        let mut fallback = 0;
        let mut low = 0;
        if p < END {
            for start in (prev..expanded).step_by(120000) {
                let stop = (start + 120000).min(expanded);
                let mut cold = HashMap::new();
                {
                    let needs: Vec<_> = graph.nodes[start..stop]
                        .par_iter()
                        .filter(|x| d.cp(x.key).is_none() && (!our || subtract::need(x.key)))
                        .map(|x| x.key)
                        .collect();
                    if !needs.is_empty() {
                        low += needs.len();
                        for (k, r) in needs.iter().copied().zip(d.pop.lookup(&needs)?.0) {
                            cold.insert(k, r.unwrap_or_else(PosRec::empty));
                        }
                    }
                }
                let mut batch: Vec<_> = (start..stop)
                    .into_par_iter()
                    .map(|i| expand(d, &g, graph.nodes[i], boards[i - prev], our, &cold))
                    .collect();
                if our {
                    for x in batch.iter_mut() {
                        if !x.children.iter().any(|ch| {
                            ch.e.n >= FLOOR
                                && !g.ex.contains(&(x.node.key, ch.e.code))
                                && ch.cp.map_or(true, |v| {
                                    v.is_finite()
                                        && utility(v, g.w) + 1e-11
                                            >= if g.w {
                                                g.gp.slice_prior - g.gp.robustness_floor
                                            } else {
                                                1. - g.gp.slice_prior - g.gp.robustness_floor
                                            }
                                })
                        }) {
                            x.children.clear()
                        }
                    }
                    let needs: Vec<_> = batch
                        .iter()
                        .flat_map(|x| &x.children)
                        .filter(|e| e.cp.is_none())
                        .map(|e| e.key)
                        .collect();
                    if !needs.is_empty() {
                        fallback += needs.len();
                        let mut vals = d.ev.lookup(&needs)?.into_iter();
                        for e in batch
                            .iter_mut()
                            .flat_map(|x| &mut x.children)
                            .filter(|e| e.cp.is_none())
                        {
                            e.cp = Some(
                                vals.next()
                                    .unwrap()
                                    .map_or(f64::NAN, |x| patched(e.key, x.cp)),
                            );
                        }
                    }
                    batch.par_iter_mut().for_each(|x| g.gate(x));
                    let check: Vec<_> = batch
                        .iter()
                        .filter(|x| {
                            x.node.cp.is_nan() && x.node.n > 0 && d.cp(x.node.key).is_none()
                        })
                        .map(|x| x.node.key)
                        .collect();
                    if !check.is_empty() {
                        let mut q = d.ev.lookup(&check)?.into_iter();
                        for x in batch.iter_mut().filter(|x| {
                            x.node.cp.is_nan() && x.node.n > 0 && d.cp(x.node.key).is_none()
                        }) {
                            x.node.cp = q
                                .next()
                                .unwrap()
                                .map_or(f64::NAN, |e| patched(x.node.key, e.cp));
                        }
                    }
                }
                for (i, a) in (start..stop).zip(batch) {
                    tried += a.tried;
                    missing += a.missing;
                    banned += a.banned;
                    let mut x = a.node;
                    x.start = graph.edges.len().try_into()?;
                    x.len = a.children.len().try_into()?;
                    for mut ch in a.children {
                        if our || ch.e.p >= 0.002 {
                            let mut slot = (ch.key.hi as usize) & mask;
                            while ids[slot] != NIL && graph.nodes[ids[slot] as usize].key != ch.key
                            {
                                slot = (slot + 1) & mask;
                            }
                            if ids[slot] == NIL {
                                ensure!(
                                    graph.nodes.len() < 380000000 && graph.edges.len() < 480000000
                                );

                                let u = graph.nodes.len() as u32;
                                upcoming.push(ch.b);
                                graph.nodes.push(Node {
                                    key: ch.key,
                                    cp: ch.cp.unwrap_or(f64::NAN),
                                    parent: i as u32,
                                    code: ch.e.code,
                                    result: f64::NAN,
                                    ..Node::default()
                                });
                                ids[slot] = u;
                            }
                            ch.e.child = ids[slot];
                        }
                        graph.edges.push(ch.e);
                    }
                    graph.nodes[i] = x;
                }
            }
        }
        let (mut live, mut active, mut activecut, mut arcs, mut kept, mut count, mut fifty) =
            (0, 0, 0, 0, 0, 0, 0);
        let bit = 1u32 << p;
        for &u in &layer {
            let i = u as usize;
            let x = graph.nodes[i];
            assert_ne!(x.all & bit, 0);
            let on = x.cut & bit != 0;
            assert!(on);
            live += on as usize;
            if p == END {
                continue;
            }
            if our && x.len > 0 {
                active += 1;
                activecut += on as usize;
            }
            for e in &mut graph.edges[x.range()] {
                if e.child == NIL {
                    continue;
                }
                arcs += 1;
                if our {
                    count += (e.n < 20) as usize;
                    fifty += (e.n < 50) as usize;
                }
                let y = e.child as usize;
                if graph.nodes[y].all & (bit << 1) == 0 {
                    graph.nodes[y].all |= bit << 1;
                    next.push(e.child);
                }
                assert!(our || e.p > 0.);
                if on {
                    kept += 1;
                    e.cut |= bit;
                    graph.nodes[y].cut |= bit << 1;
                }
            }
        }
        tot[0] += tried;
        tot[1] += missing;
        tot[2] += banned;
        tot[3] += fallback;
        tot[4] += low;
        tot[5] += fifty;
        rows.push(json!({"ply":p,"our":our,"occurrences":layer.len(),"with_cut":live,"new":expanded-prev,"decisions":active,"cut_decisions":activecut,"arcs":arcs,"cut_arcs":kept,"tried":tried,"missing":missing,"excluded":banned,"direct_cp":fallback,"cold_replies":low,"below20_children":count,"admitted_under50":fifty}));
        eprintln!("{c} p {p} occ {} cut {live} new {} decisions {active} arcs {arcs} cut {kept} low {count} cp {fallback} miss {missing} boards {} edges {} {:.1}s",layer.len(),expanded-prev,graph.nodes.len(),graph.edges.len(),t.elapsed().as_secs_f64());
        layer = next;
        boards = upcoming;
    }
    drop((boards, ids));
    let full = graph
        .nodes
        .iter()
        .filter(|x| ours(g.w, x.all.trailing_zeros() as usize) && x.len > 0)
        .count();
    let cut = graph
        .nodes
        .iter()
        .filter(|x| {
            ours(g.w, x.all.trailing_zeros() as usize) && x.len > 0 && x.cut & ((1 << END) - 1) != 0
        })
        .count();
    let moves: usize = graph
        .nodes
        .iter()
        .filter(|x| ours(g.w, x.all.trailing_zeros() as usize))
        .map(|x| x.len as usize)
        .sum();
    let all = json!({"color":c,"tried":tot[0],"missing":tot[1],"excluded":tot[2],"directcp":tot[3],"cold":tot[4],"boards":graph.nodes.len(),"boards_cut":graph.nodes.iter().filter(|x|x.cut!=0).count(),"edges":graph.edges.len(),"unique_decisions":full,"unique_cut_decisions":cut,"unique_admitted":moves,"layers":rows});
    let path = format!("{c}-keys");
    fs::create_dir_all(&path)?;
    let mut files: Vec<_> = (0..512)
        .map(|j| BufWriter::new(fs::File::create(format!("{path}/{j:03}.bin")).unwrap()))
        .collect();
    let mut n = 0;
    for (i, x) in graph.nodes.iter().enumerate() {
        if ours(g.w, x.all.trailing_zeros() as usize)
            || x.len < 2
            || graph.edges[x.range()]
                .iter()
                .filter(|v| v.n > 0)
                .take(2)
                .count()
                < 2
        {
            continue;
        }
        let k = x.key;
        let out = &mut files[k.bucket() as usize];
        put!(out, k.lo, k.hi, i as u32);
        n += 1;
    }
    for out in &mut files {
        out.flush()?;
    }
    save(format!("{path}/done.json"), json!({"keys":n}))?;
    graph.save(c)?;
    save(format!("{c}-census.json"), all)?;
    eprintln!("{c} saved {:.1}s", t.elapsed().as_secs_f64());
    Ok(())
}
fn main() -> Result<()> {
    subtract::load()?;
    let t = Instant::now();
    let r = recipes("w")?;
    let d = Db::open(&r)?;
    eprintln!("loaded {:.2}s", t.elapsed().as_secs_f64());
    for c in std::env::args().skip(1) {
        walk(&c, &d, t)?
    }
    Ok(())
}
