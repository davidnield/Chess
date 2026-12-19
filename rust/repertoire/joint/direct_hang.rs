// Database evaluations are in White centipawns. Convert to the book side
// before looking for mistakes. Reference and gate calculations stay intact.
fn hang_eval(cp: f64, best: f64) -> bool {
    cp.is_finite() && best.is_finite() && cp >= 150. && cp - best >= 200.
}

// Return the origins of pieces which could take the same stationary target
// before and after this quiet reply. The caller intersects with the destination
// of the booked move, separately for each incoming action.
fn ignored_capture(board: &Chess, before: &Chess, code: u16) -> Result<u64> {
    let played = move_from_code(board, code).context("invalid reply in graph")?;
    if board.is_check()
        || played.capture().is_some()
        || played.is_castle()
        || played.promotion().is_some()
    {
        return Ok(0);
    }
    let after = play(board, played);
    if after.is_check() {
        return Ok(0);
    }
    let price = [0, 1, 3, 3, 5, 9, 100];
    let mut origins = 0;
    for mv in after.capture_moves() {
        let Some(role) = mv.capture() else { continue };
        if !(2..=5).contains(&(role as usize)) || mv.to() == played.to() {
            continue;
        }
        if !before.is_legal(mv) || before.board().role_at(mv.to()) != Some(role) {
            continue;
        }
        let response = play(&after, mv);
        let cost = if response.capture_moves().iter().any(|t| t.to() == mv.to()) {
            price[mv.role() as usize]
        } else {
            0
        };
        if price[role as usize] - cost >= 3 {
            origins |= 1u64 << (mv.from().unwrap() as usize);
        }
    }
    Ok(origins)
}

// A fork is a decision about two attacked pieces. Only consider the
// just-moved piece, and count legal captures on distinct N/B/R/Q squares.
fn double_attack(before: &Chess, origin: u64) -> bool {
    let mut squares = 0u64;
    for mv in before.capture_moves() {
        if mv
            .from()
            .is_some_and(|s| origin & (1u64 << s as usize) != 0)
            && mv
                .capture()
                .is_some_and(|r| (2..=5).contains(&(r as usize)))
        {
            squares |= 1u64 << mv.to() as usize;
        }
    }
    squares.count_ones() > 1
}

// Reconstruct the empirical part of the OTB blend before changing any
// probabilities. Validate against the immutable edges, including terminal mass.
struct OtbCounts {
    source: keyed_store::Store,
    parts: Vec<(Vec<Key>, Vec<u32>, Vec<u8>)>,
    weight: f64,
    strength: f64,
}
impl OtbCounts {
    fn open(r: &Recipe) -> Result<Self> {
        let m = r.opponent_mix.as_ref().context("missing opponent mix")?;
        let source = keyed_store::Store::open(m.otb.store.as_ref().context("missing OTB store")?)?;
        let mut parts = vec![];
        for j in 0..512 {
            let (mut k, mut off, mut buf) = (vec![], vec![], vec![]);
            if source.has_bucket(j) {
                source.bucket(j)?.for_each(|r| {
                    k.push(r.key);
                    off.push(buf.len() as u32);
                    keyed_store::format::encode_pos(&mut buf, r, None);
                    Ok(())
                })?;
            }
            parts.push((k, off, buf));
        }
        ensure!(m.weight == 0.5 && m.strength == 50.);
        Ok(Self {
            source,
            parts,
            weight: m.weight,
            strength: m.strength,
        })
    }
    fn component(&self, b: &Base, i: usize, edges: &[Edge], validate: bool) -> Result<Vec<f64>> {
        let x = b.nodes[i];
        let j = x.key.bucket();
        let (keys, offs, data) = &self.parts[j as usize];
        let mut counts = vec![0.; edges.len()];
        if let Ok(at) = keys.binary_search(&x.key) {
            let mut r = keyed_store::PosRec::empty();
            keyed_store::format::decode_pos(data, &mut (offs[at] as usize), None, &mut r)?;
            ensure!(x.key == r.key);
            let board = b.board(i);
            let bucket = self.source.bucket(j)?;
            for mv in r.moves {
                let code =
                    move_code(parse_san(&board, bucket.san(mv.san)).context("invalid OTB move")?);
                let t = edges
                    .iter()
                    .position(|v| v.code == code)
                    .context("OTB move absent from base")?;
                counts[t] += mv.white_wins as f64;
            }
        }
        let n = edges.iter().map(|e| e.n as f64).sum::<f64>();
        let o = counts.iter().sum::<f64>();
        let mass = edges.iter().map(|e| e.p).sum::<f64>();
        let coeff = if n == 0. {
            1. / o
        } else {
            self.weight / (o + self.strength)
        };
        for (e, z) in edges.iter().zip(&mut counts) {
            *z *= coeff * mass;
            let pop = if n > 0. {
                (1. - coeff * o) * mass * e.n as f64 / n
            } else {
                0.
            };
            ensure!(
                !validate || (e.p - *z - pop).abs() < 1e-10,
                "reply source mismatch at node {i}"
            );
        }
        Ok(counts)
    }
}

// Preserve the measured OTB contribution, rescale only online probability,
// including the online pseudo-observations in the OTB smoother.
fn reblend(edges: &mut [Edge], otb: &[f64], online: &[f64]) -> bool {
    let total = online.iter().sum::<f64>();
    if total <= 0. {
        return false;
    }
    let raw = edges.iter().map(|e| e.p).sum::<f64>();
    let mass = raw - otb.iter().sum::<f64>();
    if mass <= 0. {
        return false;
    }
    for ((e, &x), &o) in edges.iter_mut().zip(online).zip(otb) {
        e.p = o + mass * (x / total);
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum ReplyMode {
    Hard,
    Selective,
}
#[derive(Default)]
struct ClockData {
    slow: Vec<u32>,
    target: Option<f64>,
    hits: Vec<Value>,
}
impl ClockData {
    fn load(c: &str, n: usize, mode: ReplyMode) -> Result<Self> {
        if mode == ReplyMode::Hard {
            return Ok(Self::default());
        }
        let dir = std::path::PathBuf::from(std::env::var("JOINT_CLOCKS")?);
        let path = dir.join(format!("{c}.slow"));
        let data = fs::read(path)?;
        let meta = readjson(dir.join("clock-inputs.json"))?;
        let info = &meta["side"][c];
        ensure!(
            info["edges"].as_u64() == Some(n as u64),
            "clock metadata mismatch"
        );
        ensure!(
            info["graph_sha256"].as_str() == Some(std::env::var("JOINT_VERIFIED_GRAPH")?.as_str())
                && info["clock_sha256"].as_str()
                    == Some(std::env::var("JOINT_VERIFIED_CLOCKS")?.as_str()),
            "clock inputs must be checked against the raw graph during graph compilation"
        );
        ensure!(data.len() == 4 * n, "wrong clock file length");
        let slow = data
            .chunks_exact(4)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()))
            .collect();
        let target = Some(0.5);
        Ok(Self {
            slow,
            target,
            hits: vec![],
        })
    }
}
// y = slower clock rate. The other side of the split is Blitz. At sparse
// boards shrink each distribution toward the local online mix by 50 games.
fn online_weights(edges: &[Edge], slow: &[u32], target: Option<f64>) -> Vec<f64> {
    let n = edges.iter().map(|e| e.n as f64).sum::<f64>();
    let s = slow.iter().map(|&v| v as f64).sum::<f64>();
    assert!(n > 0. && s <= n);
    let b = n - s;
    edges
        .iter()
        .enumerate()
        .map(|(t, e)| {
            let p = e.n as f64 / n;
            if let Some(w) = target {
                let y = slow[t] as f64;
                w * (y + 50. * p) / (s + 50.) + (1. - w) * (e.n as f64 - y + 50. * p) / (b + 50.)
            } else {
                p
            }
        })
        .collect()
}
// A possible anticipated move must be more common than our move and at
// least 10% of the observed eligible menu. The identical reply (from/to)
// must be at least 5% of that alternative board's observed replies.
fn expected_reply(
    b: &Base,
    g: &Graph,
    u: usize,
    parent: usize,
    j: usize,
    code: u16,
) -> Option<u16> {
    let d = g.d[u];
    let n = d.range().map(|a| g.a[a].n as f64).sum::<f64>();
    let mut best = None;
    for a in d.range() {
        let m = g.a[a];
        if a == j || m.n <= g.a[j].n || (m.n as f64) < 0.10 * n {
            continue;
        }
        if best.map_or(false, |(v, _)| v >= m.n) {
            continue;
        }
        let p = b.nodes[parent];
        let Some(e) = p.range().map(|r| b.edges[r]).find(|e| e.code == m.code) else {
            continue;
        };
        if e.child == NIL {
            continue;
        }
        let q = b.nodes[e.child as usize];
        let count = (q.n - q.extra) as f64;
        if count < 100. {
            continue;
        }
        if q.range()
            .any(|k| b.edges[k].code == code && b.edges[k].n as f64 >= 0.05 * count)
        {
            best = Some((m.n, m.code));
        }
    }
    best.map(|v| v.1)
}
// Compare two independent reply proportions. This is a conservative screen,
// not a claim of statistical significance across a sweep of many positions.
fn excess(nb: f64, ns: f64, kb: f64, ks: f64) -> bool {
    if nb < 100. || ns < 50. || kb < 10. {
        return false;
    }
    let p = (kb + ks) / (nb + ns);
    let d = kb / nb - ks / ns;
    d >= 0.02 && d >= 3. * (p * (1. - p) * (1. / nb + 1. / ns)).sqrt()
}
fn cap_excess(weights: &mut [f64], caps: &[(usize, f64)]) {
    let mut mass = 0.;
    let mut released = 0.;
    for (t, w) in weights.iter().enumerate() {
        if let Some((_, limit)) = caps.iter().find(|(k, _)| *k == t) {
            released += (*w - limit).max(0.);
        } else {
            mass += w;
        }
    }
    if mass <= 0. {
        return;
    }
    for (t, w) in weights.iter_mut().enumerate() {
        if let Some((_, limit)) = caps.iter().find(|(k, _)| *k == t) {
            *w = w.min(*limit);
        } else {
            *w *= 1. + released / mass;
        }
    }
}

struct DirectHangs {
    parents: Vec<u32>,
    mode: ReplyMode,
    otb: OtbCounts,
    clocks: ClockData,
    forks: usize,
    protected: usize,
    clocked: usize,
    heads: Vec<u32>,
    incoming: Vec<(u32, u32)>,
    extra: Vec<Group>,
    added_links: usize,
    dropped: usize,
    unchanged: usize,
}
impl DirectHangs {
    fn new(
        g: &Graph,
        groups: usize,
        r: &Recipe,
        c: &str,
        policy: &str,
        edges: usize,
    ) -> Result<Self> {
        let mode = match policy {
            DIRECT_HANG => ReplyMode::Hard,
            SELECTIVE => ReplyMode::Selective,
            _ => anyhow::bail!("bad policy"),
        };
        let clocks = ClockData::load(c, edges, mode)?;
        let otb = OtbCounts::open(r)?;
        let mut heads = vec![NIL; groups];
        let mut incoming = vec![(NIL, NIL); g.a.len()];
        for (u, d) in g.d.iter().enumerate() {
            for j in d.range() {
                let q = g.a[j].group as usize;
                incoming[j] = (heads[q], u as u32);
                heads[q] = j as u32;
            }
        }
        Ok(Self {
            mode,
            clocks,
            otb,
            parents: vec![],
            forks: 0,
            protected: 0,
            clocked: 0,
            heads,
            incoming,
            extra: vec![],
            added_links: 0,
            dropped: 0,
            unchanged: 0,
        })
    }
    fn adjust_clock(&mut self, i: usize, b: &mut Base) -> Result<()> {
        let Some(w) = self.clocks.target else {
            return Ok(());
        };
        let x = b.nodes[i];
        if x.len < 2 || x.result.is_finite() {
            return Ok(());
        }
        let edges = &b.edges[x.range()];
        let slow = &self.clocks.slow[x.range()];
        let ns = slow.iter().map(|&n| n as u64).sum::<u64>();
        if ns == 0 {
            return Ok(());
        }
        let n = edges.iter().map(|e| e.n as u64).sum::<u64>();
        ensure!(
            ns <= n && slow.iter().zip(edges).all(|(s, e)| *s <= e.n),
            "invalid clock counts at board {i}"
        );
        if ns == n {
            return Ok(());
        }
        let probs = online_weights(edges, slow, Some(w));
        let otb = self.otb.component(b, i, edges, true)?;
        reblend(&mut b.edges[x.range()], &otb, &probs);
        self.clocked += 1;
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn process(
        &mut self,
        i: usize,
        b: &mut Base,
        g: &mut Graph,
        pend: &[f64],
        map: &[u32],
        arr: &[(u64, f64)],
        consistent: bool,
        strict: bool,
        prior: f64,
    ) -> Result<()> {
        let x = b.nodes[i];
        let mut idx = self.heads[map[i] as usize];
        // The initial White move in a Black repertoire has no incoming action.
        if idx == NIL || x.len < 2 || x.result.is_finite() {
            return Ok(());
        }
        let ev = |k: usize| {
            let e = b.edges[k];
            let cp = if e.child == NIL {
                pend[k]
            } else {
                b.nodes[e.child as usize].cp
            };
            if b.w {
                cp
            } else {
                -cp
            }
        };
        let mut best = f64::INFINITY;
        let mut worst = f64::NEG_INFINITY;
        for k in x.range() {
            let cp = ev(k);
            if cp.is_finite() {
                if b.edges[k].n > 0 {
                    best = best.min(cp);
                }
                worst = worst.max(cp);
            }
        }
        if !hang_eval(worst, best) {
            return Ok(());
        }
        let board = b.board(i);
        if board.is_check() {
            return Ok(());
        }
        let before = board
            .clone()
            .swap_turn()
            .context("cannot swap turn for direct capture")?;
        let mut suspicious = vec![];
        for (pos, k) in x.range().enumerate() {
            if !hang_eval(ev(k), best) {
                continue;
            }
            let from = ignored_capture(&board, &before, b.edges[k].code)?;
            if from != 0 {
                suspicious.push((pos, from));
            }
        }
        if suspicious.is_empty() {
            return Ok(());
        }
        let raw = b.edges[x.range()].to_vec();
        let n = raw.iter().map(|e| e.n as f64).sum::<f64>();
        if n == 0. {
            return Ok(());
        }
        let slow = if self.clocks.slow.is_empty() {
            &[][..]
        } else {
            &self.clocks.slow[x.range()]
        };
        let ns = slow.iter().map(|&z| z as f64).sum::<f64>();
        let online = online_weights(&raw, slow, self.clocks.target);
        // A clock-adjusted board already has new weights. Recover empirical
        // counts against the untouched blend, which depends only on counts.
        let otb = self
            .otb
            .component(b, i, &raw, self.clocks.target.is_none())?;
        while idx != NIL {
            let j = idx as usize;
            let (next, u) = self.incoming[j];
            idx = next;
            let parent = g.board(u as usize);
            let mv = move_from_code(&parent, g.a[j].code).context("invalid incoming action")?;
            let dest = 1u64 << (mv.to() as usize);
            let mut dropped: Vec<_> = suspicious
                .iter()
                .filter(|z| z.1 & dest != 0)
                .map(|z| z.0)
                .collect();
            if dropped.is_empty() {
                continue;
            }
            if double_attack(&before, dest) {
                self.forks += dropped.len();
                continue;
            }
            let mut changed = online.clone();
            if self.mode == ReplyMode::Hard {
                for &k in &dropped {
                    changed[k] = 0.;
                }
            } else {
                let mut caps = vec![];
                for &k in &dropped {
                    let y = slow[k] as f64;
                    let h = raw[k].n as f64 - y;
                    if !excess(n - ns, ns, h, y) {
                        continue;
                    }
                    let Some(alt) = expected_reply(
                        b,
                        g,
                        u as usize,
                        self.parents[u as usize] as usize,
                        j,
                        raw[k].code,
                    ) else {
                        continue;
                    };
                    let cap = (y + 0.5) / (ns + 1.);
                    if online[k] <= cap {
                        continue;
                    }
                    caps.push((k, cap));
                    self.clocks.hits.push(json!([
                        chess_core::maia_epd(&parent),
                        g.a[j].code,
                        raw[k].code,
                        alt,
                        h,
                        n - ns,
                        y,
                        ns,
                        online[k],
                        cap,
                        otb[k]
                    ]));
                }
                if caps.is_empty() {
                    continue;
                }
                cap_excess(&mut changed, &caps);
                dropped.retain(|&k| caps.iter().any(|&(z, _)| k == z));
            }
            if !reblend(&mut b.edges[x.range()], &otb, &changed) {
                self.unchanged += 1;
                continue;
            }
            self.protected += dropped.iter().filter(|&&k| otb[k] > 0.).count();
            let mut links = vec![];
            let mut q = estimate(
                b,
                i,
                pend,
                map,
                &g.d,
                &mut links,
                arr,
                &mut [0; 5],
                consistent,
                strict,
                prior,
            );
            b.edges[x.range()].copy_from_slice(&raw);
            let start = g.l.len();
            g.l.extend(links.into_iter().filter(|l| l.p > 0.));
            q.start = start.try_into()?;
            q.len = (g.l.len() - start).try_into()?;
            g.a[j].group = (self.heads.len() + self.extra.len()).try_into()?;
            self.extra.push(q);
            self.dropped += dropped.len();
            self.added_links += g.l.len() - start;
        }
        Ok(())
    }
    fn finish(self, g: &mut Graph) -> Result<Value> {
        if self.mode == ReplyMode::Selective {
            save(
                format!("{}-screened.json", if g.w { "w" } else { "b" }),
                Value::Array(self.clocks.hits),
            )?;
        }
        let stats = json!({"fork_pairs_kept":self.forks,"pairs_with_otb":self.protected,"clock_groups":self.clocked,"added_groups":self.extra.len(),"added_links":self.added_links,"adjusted_pairs":self.dropped,"unchanged":self.unchanged});
        g.g.extend(self.extra);
        Ok(stats)
    }
}
