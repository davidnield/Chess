use keyed_store::{
    eval::EvalLookup,
    format::{decode_pos, encode_pos},
    PosRec, Store,
};
struct Part {
    keys: Vec<Key>,
    map: Vec<u32>,
    offs: Vec<u32>,
    data: memmap2::Mmap,
    cps: Vec<f64>,
    ok: Vec<Key>,
    oo: Vec<u32>,
    od: Vec<u8>,
}
fn slot(k: Key, mask: usize) -> usize {
    (k.hi as usize) & mask
}
impl Part {
    fn find(&self, k: Key) -> Option<usize> {
        let m = self.map.len() - 1;
        let mut h = slot(k, m);
        loop {
            let i = self.map[h];
            if i == NIL {
                return None;
            }
            if self.keys[i as usize] == k {
                return Some(i as usize);
            }
            h = (h + 1) & m
        }
    }
    fn rec(&self, id: usize) -> PosRec {
        let mut r = PosRec::empty();
        let mut i = self.offs[id] as usize;
        decode_pos(&self.data, &mut i, None, &mut r).unwrap();
        r
    }
    fn otb(&self, k: Key) -> Option<PosRec> {
        self.ok.binary_search(&k).ok().map(|i| {
            let mut r = PosRec::empty();
            let mut p = self.oo[i] as usize;
            decode_pos(&self.od, &mut p, None, &mut r).unwrap();
            r
        })
    }
    fn load(j: u32, o: &Store) -> Result<Self> {
        let f = format!("{}/{j:03}", std::env::var("CHESS_REPLY_INDEX")?);
        let h = readjson(format!("{f}.json"))?;
        let raw = h["raw"].as_u64().unwrap() as usize;
        let n = h["kept"].as_u64().unwrap() as usize;
        let path = format!("{f}.raw");
        if !Path::new(&path).exists() {
            let bytes = zstd::bulk::decompress(&fs::read(format!("{f}.zst"))?, raw)?;
            fs::write(format!("{f}.rawpart"), bytes)?;
            fs::rename(format!("{f}.rawpart"), &path)?;
        }
        let data = unsafe { memmap2::Mmap::map(&fs::File::open(path)?)? };
        ensure!(data.len() == raw);
        let mut keys = Vec::with_capacity(n);
        let mut offs = Vec::with_capacity(n);
        let mut p = 0;
        let mut r = PosRec::empty();
        let mut map = vec![NIL; (n + n / 3).next_power_of_two()];
        let mask = map.len() - 1;
        while p < raw {
            offs.push(p as u32);
            decode_pos(&data, &mut p, None, &mut r)?;
            let k = r.key;
            let mut h = slot(k, mask);
            while map[h] != NIL {
                h = (h + 1) & mask
            }
            map[h] = keys.len() as u32;
            keys.push(k);
        }
        let cps: Vec<_> = fs::read(format!("{f}.cp"))?
            .chunks_exact(8)
            .map(|b| f64::from_le_bytes(b.try_into().unwrap()))
            .collect();
        ensure!(cps.len() == n && keys.len() == n && p == raw);
        let (mut ok, mut oo, mut od) = (vec![], vec![], vec![]);
        if o.has_bucket(j) {
            o.bucket(j)?.for_each(|r| {
                ok.push(r.key);
                oo.push(od.len() as u32);
                encode_pos(&mut od, r, None);
                Ok(())
            })?
        }
        Ok(Part {
            keys,
            map,
            offs,
            data,
            cps,
            ok,
            oo,
            od,
        })
    }
}
struct Db {
    parts: Vec<Part>,
    pop: Store,
    otb: Store,
    ev: EvalLookup,
}
impl Db {
    fn open(r: &Recipe) -> Result<Self> {
        let pop = Store::open(r.population.store.as_ref().unwrap())?;
        let otb = Store::open(r.opponent_mix.as_ref().unwrap().otb.store.as_ref().unwrap())?;
        let ev = EvalLookup::open(&r.eval)?;
        let parts = (0..512u32)
            .into_par_iter()
            .map(|j| {
                pop.bucket(j)?;
                Part::load(j, &otb)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Db {
            parts,
            pop,
            otb,
            ev,
        })
    }
    fn cp(&self, k: Key) -> Option<f64> {
        let d = &self.parts[k.bucket() as usize];
        d.find(k).map(|i| patched(k, d.cps[i]))
    }
}
