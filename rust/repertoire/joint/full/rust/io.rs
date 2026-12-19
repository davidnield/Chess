use anyhow::{ensure, Context, Result};
use builder::collect::{games_score, mix_shares, utility, utility_k, Recipe};
use chess_core::{
    from_epd, key, move_code, move_from_code, parse_san, play,
    shakmaty::{san::San, Chess, Color, KnownOutcome, Position},
    Key,
};
use rayon::prelude::*;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
    time::Instant,
};
fn readjson(f: impl AsRef<Path>) -> Result<Value> {
    Ok(serde_json::from_slice(&fs::read(f)?)?)
}
fn save(f: impl AsRef<Path>, v: Value) -> Result<()> {
    fs::write(f, serde_json::to_vec_pretty(&v)?)?;
    Ok(())
}
fn recipes(c: &str) -> Result<Recipe> {
    Ok(serde_json::from_slice(&fs::read(format!("{c}.json"))?)?)
}
fn readmoves(f: impl AsRef<Path>) -> Result<HashSet<(Key, u16)>> {
    let mut r = HashSet::new();
    for row in readjson(f)?["moves"].as_array().unwrap() {
        let b = from_epd(row["epd"].as_str().unwrap()).unwrap();
        let m = parse_san(&b, row["san"].as_str().unwrap().as_bytes()).unwrap();
        r.insert((key(&b), move_code(m)));
    }
    Ok(r)
}
fn ours(w: bool, p: usize) -> bool {
    (p % 2 == 0) == w
}
const NIL: u32 = u32::MAX;
const END: usize = 30;
#[derive(Default, Clone, Copy)]
struct Node {
    key: Key,
    cp: f64,
    parent: u32,
    code: u16,
    start: u32,
    len: u16,
    all: u32,
    cut: u32,
    n: u32,
    white2: u32,
    extra: u32,
    ext2: u32,
    result: f64,
}
impl Node {
    fn end(self) -> usize {
        self.start as usize + self.len as usize
    }
    fn range(self) -> std::ops::Range<usize> {
        self.start as usize..self.end()
    }
}
#[derive(Default, Clone, Copy)]
struct Edge {
    child: u32,
    code: u16,
    n: u32,
    white2: u32,
    p: f64,
    cut: u32,
}
#[derive(Default)]
struct Base {
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    w: bool,
}
macro_rules! put {($f:expr,$($x:expr),+)=>{$($f.write_all(&$x.to_le_bytes())?;)+}}
macro_rules! get {
    ($f:expr,$typ:ty) => {{
        let mut buf = [0; std::mem::size_of::<$typ>()];
        $f.read_exact(&mut buf)?;
        <$typ>::from_le_bytes(buf)
    }};
}
macro_rules! unpack {($f:expr,$obj:ident,$($k:ident:$typ:ty),+)=>{$($obj.$k=get!($f,$typ);)+}}
impl Base {
    fn save(&self, c: &str) -> Result<()> {
        let mut f = BufWriter::with_capacity(
            1 << 20,
            zstd::stream::Encoder::new(fs::File::create(format!("{c}.dat.part"))?, 1)?,
        );
        put!(f, self.nodes.len(), self.edges.len());
        for x in &self.nodes {
            put!(
                f, x.key.lo, x.key.hi, x.cp, x.parent, x.code, x.start, x.len, x.all, x.cut, x.n,
                x.white2, x.extra, x.ext2, x.result
            );
        }
        for x in &self.edges {
            put!(f, x.child, x.code, x.n, x.white2, x.p, x.cut);
        }
        f.into_inner().map_err(|e| e.into_error())?.finish()?;
        fs::rename(format!("{c}.dat.part"), format!("{c}.dat"))?;
        Ok(())
    }
    fn open(c: &str) -> Result<Base> {
        let path = format!("{c}.dat");
        let mut f =
            BufReader::with_capacity(1 << 20, zstd::stream::Decoder::new(fs::File::open(path)?)?);
        let mut nodes = vec![Node::default(); get!(f, usize)];
        let mut edges = vec![Edge::default(); get!(f, usize)];
        for x in &mut nodes {
            x.key = Key {
                lo: get!(f, i64),
                hi: get!(f, i64),
            };
            unpack!(f,x,cp:f64,parent:u32,code:u16,start:u32,len:u16,all:u32,cut:u32,n:u32,white2:u32,extra:u32,ext2:u32,result:f64);
        }
        for x in &mut edges {
            unpack!(f,x,child:u32,code:u16,n:u32,white2:u32,p:f64,cut:u32);
        }
        assert_eq!(f.read(&mut [0])?, 0);
        Ok(Base {
            nodes,
            edges,
            w: c == "w",
        })
    }
    fn board(&self, i: usize) -> Chess {
        let x = self.nodes[i];
        if x.parent == NIL {
            return Chess::default();
        }
        let b = self.board(x.parent as usize);
        let child = play(&b, move_from_code(&b, x.code).unwrap());
        debug_assert_eq!(x.key, key(&child));
        child
    }
}

fn patched(k: Key, v: f64) -> f64 {
    static P: std::sync::OnceLock<HashMap<Key, (f64, f64)>> = std::sync::OnceLock::new();
    let p = P.get_or_init(|| {
        let mut m = HashMap::new();
        for x in readjson("patch.json").unwrap().as_array().unwrap() {
            let b = from_epd(x["epd"].as_str().unwrap()).unwrap();
            assert!(m
                .insert(
                    key(&b),
                    (x["expected"].as_f64().unwrap(), x["cp"].as_f64().unwrap())
                )
                .is_none());
        }
        assert_eq!(m.len(), 19);
        m
    });
    match p.get(&k) {
        Some(&(a, b)) => {
            assert_eq!(a, v);
            b
        }
        None => v,
    }
}
