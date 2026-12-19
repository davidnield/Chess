include!("io.rs");

// Part of the training objective. Old compact graphs have no version tag.
const GATED: &str = "gate-stop-v3";
fn gated() -> bool {
    std::env::var("JOINT_EXIT_MODE").as_deref() == Ok("gated")
}
fn exits_match(meta: &Value, mode: &str) -> bool {
    match mode {
        "gated" => meta["exit_policy"] == GATED && meta["consistent_exits"] == true,
        "consistent" => meta.get("exit_policy").is_none() && meta["consistent_exits"] == true,
        "legacy" => meta.get("exit_policy").is_none() && meta["consistent_exits"] != true,
        "" => meta.get("exit_policy").is_none(),
        _ => false,
    }
}
const DIRECT_HANG: &str = "direct-hang-v2";
const SELECTIVE: &str = "selective-premove-v1";
fn reply_policy() -> Result<&'static str> {
    match std::env::var("JOINT_DIRECT_HANG").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("selective") => Ok(SELECTIVE),
        Ok("on") => Ok(DIRECT_HANG),
        Ok("off") => Ok("ordinary"),
        _ => anyhow::bail!("JOINT_DIRECT_HANG must be selective, on or off"),
    }
}
fn clock_name() -> Result<&'static str> {
    let wanted = if reply_policy()? == SELECTIVE {
        "half"
    } else {
        "pooled"
    };
    if let Ok(value) = std::env::var("JOINT_CLOCK_TARGET") {
        ensure!(value == wanted, "reply policy and clock target disagree");
    }
    Ok(wanted)
}
fn clock_matches(meta: &Value, expected: &str) -> bool {
    match meta.get("clock_target") {
        Some(v) => v == expected,
        None => expected == "pooled",
    }
}
fn policy_matches(meta: &Value, expected: &str) -> bool {
    match meta.get("reply_policy") {
        Some(v) => v == expected,
        None => expected == "ordinary",
    }
}

#[derive(Clone, Copy, Default)]
struct Decision {
    key: Key,
    stop: f64,
    start: u32,
    len: u16,
    code: u16,
    parent: u32,
    reply: u16,
    mask: u32,
    cut: u32,
}
impl Decision {
    fn range(&self) -> std::ops::Range<usize> {
        self.start as usize..self.start as usize + self.len as usize
    }
}
#[derive(Clone, Copy, Default)]
struct Action {
    // Child evaluation in centipawns. Decision.mask/cut hold games/white2. Action.mask holds white2.
    tier: f64,
    group: u32,
    code: u16,
    n: u32,
    cost: f64,
    mask: u32,
    cut: u32,
}
#[derive(Clone, Copy, Default)]
struct Group {
    base: f64,
    last: f64,
    a: f64,
    start: u32,
    len: u16,
    code: u16,
    parent: u32,
}
impl Group {
    fn range(&self) -> std::ops::Range<usize> {
        self.start as usize..self.start as usize + self.len as usize
    }
}
#[derive(Clone, Copy, Default)]
struct Link {
    q: u32,
    cut: u32,
    p: f64,
}
struct Graph {
    w: bool,
    d: Vec<Decision>,
    a: Vec<Action>,
    g: Vec<Group>,
    l: Vec<Link>,
}
impl Graph {
    fn save(&self, c: &str) -> Result<()> {
        let mut f = BufWriter::with_capacity(
            1 << 20,
            zstd::stream::Encoder::new(
                fs::File::create(format!(
                    "{}/{c}-clean.compact.part",
                    std::env::var("PRIOR_ID")?
                ))?,
                1,
            )?,
        );
        put!(f, self.d.len(), self.a.len(), self.g.len(), self.l.len());
        for x in &self.d {
            put!(
                f, x.key.lo, x.key.hi, x.stop, x.start, x.len, x.code, x.parent, x.reply, x.mask,
                x.cut
            );
        }
        let write_tiers = gated();
        for x in &self.a {
            if write_tiers {
                put!(f, x.tier);
            }
            put!(f, x.group, x.code, x.n, x.cost, x.mask, x.cut);
        }
        for x in &self.g {
            put!(f, x.base, x.last, x.a, x.start, x.len, x.code, x.parent);
        }
        for x in &self.l {
            put!(f, x.q, x.cut, x.p);
        }
        f.into_inner().map_err(|e| e.into_error())?.finish()?;
        fs::rename(
            format!("{}/{c}-clean.compact.part", std::env::var("PRIOR_ID")?),
            format!("{}/{c}-clean.compact", std::env::var("PRIOR_ID")?),
        )?;
        Ok(())
    }
    fn open(c: &str) -> Result<Self> {
        let id = std::env::var("PRIOR_ID")?;
        let meta = readjson(format!("{id}/{c}-clean-compact.json"))?;
        let r = recipes(c)?;
        ensure!(
            meta["format"] == "arrival-v1"
                && meta["side"] == c
                && meta["eval_weight"] == 0.0
                && r.eval_weight == 0.0
                && meta["prior_games"] == r.prior_games
                && meta["floor"] == r.min_cand_games
                && r.min_cand_games == std::env::var("BOOKING_FLOOR")?.parse::<u64>()?,
            "mismatched graph settings or pre-zero cache"
        );
        ensure!(
            policy_matches(&meta, reply_policy()?) && clock_matches(&meta, clock_name()?),
            "reply policy mismatch, rebuild the compact graph in a fresh directory"
        );
        ensure!(
            exits_match(&meta, &std::env::var("JOINT_EXIT_MODE").unwrap_or_default()),
            "exit policy mismatch, rebuild the compact graph"
        );
        let read_tiers = gated();
        let mut f = BufReader::with_capacity(
            1 << 20,
            zstd::stream::Decoder::new(fs::File::open(format!(
                "{}/{c}-clean.compact",
                std::env::var("PRIOR_ID")?
            ))?)?,
        );
        let mut d = vec![Decision::default(); get!(f, usize)];
        let mut a = vec![Action::default(); get!(f, usize)];
        let mut g = vec![Group::default(); get!(f, usize)];
        let mut l = vec![Link::default(); get!(f, usize)];
        for x in &mut d {
            x.key = Key {
                lo: get!(f, i64),
                hi: get!(f, i64),
            };
            unpack!(f,x,stop:f64,start:u32,len:u16,code:u16,parent:u32,reply:u16,mask:u32,cut:u32);
        }
        for x in &mut a {
            if read_tiers {
                x.tier = get!(f, f64);
            }
            unpack!(f,x,group:u32,code:u16,n:u32,cost:f64,mask:u32,cut:u32);
        }
        for x in &mut g {
            unpack!(f,x,base:f64,last:f64,a:f64,start:u32,len:u16,code:u16,parent:u32);
        }
        for x in &mut l {
            unpack!(f,x,q:u32,cut:u32,p:f64);
        }
        assert_eq!(f.read(&mut [0])?, 0);
        Ok(Self {
            w: c == "w",
            d,
            a,
            g,
            l,
        })
    }
    fn board(&self, i: usize) -> Chess {
        let x = self.d[i];
        let mut b = if x.parent == NIL {
            Chess::default()
        } else {
            let b = self.board(x.parent as usize);
            play(&b, move_from_code(&b, x.code).unwrap())
        };
        if x.reply != 0 {
            b = play(&b, move_from_code(&b, x.reply).unwrap());
        }
        assert_eq!(key(&b), x.key);
        b
    }
    fn root(&self) -> f64 {
        if self.w {
            self.d[0].stop
        } else {
            self.g[0].base
        }
    }
    fn roots(&self, cut: bool) -> Vec<(usize, f64)> {
        if self.w {
            vec![(0, 1.)]
        } else {
            self.g[0]
                .range()
                .filter_map(|j| {
                    let l = self.l[j];
                    (!cut || l.cut & 1 != 0).then_some((l.q as usize, l.p))
                })
                .collect()
        }
    }
}
