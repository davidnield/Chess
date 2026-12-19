//! The build trace: what a build explored and how it valued each option, for
//! the repertoire explorer. One row per move at every expanded position reached at least
//! `min_reach` often (the graph's optimistic reach): its followed moves (`kind` "edge") and those
//! it did not follow ("pending"), with the position's own values repeated on each row.
//!
//! Values are our score (the book's side), on all the games and on each half (`fold`). In cross
//! mode `value_a` / `value_b` are what the halves carried up (half A's value of the line half B
//! chose, and the reverse), `key*` the selection keys the choices compared (an option with no key
//! was not comparable: not a candidate, or no value on one half), and `choice*` each half's pick
//! and the move the optimiser could book. `book_move` is the move the book plays there. Outside
//! cross mode the half columns and keys are null.

use crate::collect::{side_score, utility_k, Graph, State, CAND, DUBIOUS, FULL};
use crate::fold::{at, Fold};
use crate::optimise::BookMove;
use crate::values::{cross_options, Cross, Values, NO_CHOICE, STOP};
use anyhow::Result;
use arrow::array::{ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chess_core::shakmaty::san::San;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

#[derive(Default)]
struct Cols {
    position_hash: Vec<i64>,
    position_hash_hi: Vec<i64>,
    epd: Vec<String>,
    ply: Vec<i32>,
    ours: Vec<bool>,
    reach: Vec<f64>,
    node_games: Vec<i64>,
    stop: Vec<Option<f64>>,
    stop_a: Vec<Option<f64>>,
    stop_b: Vec<Option<f64>>,
    stop_key: Vec<Option<f64>>,
    stop_key_a: Vec<Option<f64>>,
    stop_key_b: Vec<Option<f64>>,
    value: Vec<Option<f64>>,
    value_a: Vec<Option<f64>>,
    value_b: Vec<Option<f64>>,
    engine: Vec<Option<f64>>,
    extra_mass: Vec<f64>,
    extra_value: Vec<Option<f64>>,
    rest_mass: Vec<f64>,
    choice: Vec<Option<String>>,
    choice_a: Vec<Option<String>>,
    choice_b: Vec<Option<String>>,
    book_move: Vec<Option<String>>,
    move_san: Vec<String>,
    kind: Vec<&'static str>,
    share: Vec<f64>,
    games: Vec<i64>,
    score: Vec<Option<f64>>,
    games_a: Vec<i64>,
    score_a: Vec<Option<f64>>,
    games_b: Vec<i64>,
    score_b: Vec<Option<f64>>,
    cand: Vec<bool>,
    opened: Vec<bool>,
    dubious: Vec<bool>,
    choice_share: Vec<Option<f64>>,
    child_state: Vec<Option<&'static str>>,
    child_games: Vec<Option<i64>>,
    child_stop: Vec<Option<f64>>,
    child_value: Vec<Option<f64>>,
    child_value_a: Vec<Option<f64>>,
    child_value_b: Vec<Option<f64>>,
    child_engine: Vec<Option<f64>>,
    key: Vec<Option<f64>>,
    key_a: Vec<Option<f64>>,
    local_charge: Vec<Option<f64>>,
    net_key: Vec<Option<f64>>,
    key_b: Vec<Option<f64>>,
}

fn fin(x: f64) -> Option<f64> {
    x.is_finite().then_some(x)
}

fn state_name(s: State) -> &'static str {
    match s {
        State::Open => "open",
        State::Expanded => "expanded",
        State::Horizon => "horizon",
        State::Over => "over",
    }
}

/// Games and our score in (white wins, draws, black wins) counts (score None with no games).
fn games_score(wdb: [u64; 3], our_white: bool) -> (i64, Option<f64>) {
    let n = wdb[0] + wdb[1] + wdb[2];
    if n == 0 {
        return (0, None);
    }
    let w = (wdb[0] as f64 + 0.5 * wdb[1] as f64) / n as f64;
    (n as i64, Some(side_score(w, our_white)))
}

fn wdb64(w: [u32; 3]) -> [u64; 3] {
    [w[0] as u64, w[1] as u64, w[2] as u64]
}

/// Write the trace of graph `g` (values `v`, cross-fitted detail `cross` in cross mode, booked
/// `book`) to `out` as parquet. Returns the rows written.
pub fn write_trace(g: &Graph, v: &Values, cross: Option<&Cross>, book: &[BookMove], min_reach: f64, out: &Path) -> Result<usize> {
    let ow = g.our_white;
    let booked: HashMap<u32, u16> = book.iter().map(|m| (m.node, m.code)).collect();
    let mut c = Cols::default();
    for (i, x) in g.nodes.iter().enumerate() {
        if x.state != State::Expanded || (x.reach < min_reach && !booked.contains_key(&(i as u32))) {
            continue;
        }
        let b = g.board(i as u32);
        let san_of = |code: u16| -> String {
            chess_core::move_from_code(&b, code).map(|m| San::from_move(&b, m).to_string()).unwrap_or_else(|| format!("?{code}"))
        };
        let name = |id: i32| -> Option<String> {
            match id {
                STOP => Some("stop".into()),
                NO_CHOICE => None,
                j if j >= 0 => Some(san_of(x.edges[j as usize].code)),
                _ => None,
            }
        };
        let epd = chess_core::maia_epd(&b);
        // our options' keys (cross mode): STOP and each comparable candidate edge
        let mut keys: HashMap<i32, (f64, f64, f64)> = HashMap::new();
        if let (Some(cr), true) = (cross, x.ours) {
            for o in cross_options(g, i, &cr.va, &cr.vb, &v.util, &cr.qa, &cr.qb) {
                let (ca, cb) = if o.id == STOP || cr.cost_a.is_empty() {
                    (0., 0.)
                } else {
                    let child = x.edges[o.id as usize].child as usize;
                    (cr.cost_a[child], cr.cost_b[child])
                };
                keys.insert(o.id, o.priced_keys(&cr.va, &cr.vb, v, ca, cb));
            }
        }
        let stop_keys = keys.get(&STOP).copied();
        let rows = x.edges.len() + x.pending.len();
        for r in 0..rows {
            c.position_hash.push(x.key.lo);
            c.position_hash_hi.push(x.key.hi);
            c.epd.push(epd.clone());
            c.ply.push(x.ply as i32);
            c.ours.push(x.ours);
            c.reach.push(x.reach);
            c.node_games.push(x.games as i64);
            c.stop.push(fin(v.off[i]));
            c.stop_a.push(cross.and_then(|cr| fin(cr.va.off[i])));
            c.stop_b.push(cross.and_then(|cr| fin(cr.vb.off[i])));
            c.stop_key.push(stop_keys.and_then(|k| fin(k.2)));
            c.stop_key_a.push(stop_keys.and_then(|k| fin(k.0)));
            c.stop_key_b.push(stop_keys.and_then(|k| fin(k.1)));
            c.value.push(fin(v.attain[i]));
            c.value_a.push(cross.and_then(|cr| fin(cr.qa[i])));
            c.value_b.push(cross.and_then(|cr| fin(cr.qb[i])));
            c.engine.push(fin(v.util[i]));
            c.extra_mass.push(x.extra_mass);
            c.extra_value.push(fin(x.extra_value));
            c.rest_mass.push(x.rest_mass);
            c.choice.push(if x.ours { name(v.choice[i]) } else { None });
            c.choice_a.push(if x.ours { cross.and_then(|cr| name(cr.choice_a[i])) } else { None });
            c.choice_b.push(if x.ours { cross.and_then(|cr| name(cr.choice_b[i])) } else { None });
            c.book_move.push(booked.get(&(i as u32)).map(|&code| san_of(code)));
            if r < x.edges.len() {
                let e = &x.edges[r];
                let ch = e.child as usize;
                let y = &g.nodes[ch];
                let w = wdb64(e.wdb);
                let (ga, sa) = games_score(at(x, e.code, w, Fold::A), ow);
                let (gb, sb) = games_score(at(x, e.code, w, Fold::B), ow);
                let k = keys.get(&(r as i32)).copied();
                c.move_san.push(san_of(e.code));
                c.kind.push("edge");
                c.share.push(e.p);
                c.games.push(e.games as i64);
                c.score.push(if e.games > 0 { fin(side_score(e.score as f64, ow)) } else { None });
                c.games_a.push(ga);
                c.score_a.push(sa);
                c.games_b.push(gb);
                c.score_b.push(sb);
                c.cand.push(e.flags & CAND != 0);
                c.opened.push(e.flags & FULL != 0);
                c.dubious.push(e.flags & DUBIOUS != 0);
                c.choice_share.push(if x.ours { fin(e.q as f64) } else { None });
                c.child_state.push(Some(state_name(y.state)));
                c.child_games.push(Some(y.games as i64));
                c.child_stop.push(fin(v.off[ch]));
                c.child_value.push(fin(v.attain[ch]));
                c.child_value_a.push(cross.and_then(|cr| fin(cr.qa[ch])));
                c.child_value_b.push(cross.and_then(|cr| fin(cr.qb[ch])));
                c.child_engine.push(fin(v.util[ch]));
                let charge = cross.and_then(|cr| cr.charges.get(i)).copied().unwrap_or(0.);
                c.local_charge.push(k.map(|_| charge));
                c.net_key.push(k.and_then(|k| fin(k.2 - charge)));
                c.key.push(k.and_then(|k| fin(k.2)));
                c.key_a.push(k.and_then(|k| fin(k.0)));
                c.key_b.push(k.and_then(|k| fin(k.1)));
            } else {
                let p = &x.pending[r - x.edges.len()];
                let w = wdb64(p.wdb);
                let (ga, sa) = games_score(at(x, p.code, w, Fold::A), ow);
                let (gb, sb) = games_score(at(x, p.code, w, Fold::B), ow);
                c.move_san.push(san_of(p.code));
                c.kind.push("pending");
                c.share.push(p.p);
                c.games.push(p.games as i64);
                c.score.push(if p.games > 0 { fin(side_score(p.score as f64, ow)) } else { None });
                c.games_a.push(ga);
                c.score_a.push(sa);
                c.games_b.push(gb);
                c.score_b.push(sb);
                c.cand.push(false);
                c.opened.push(false);
                c.dubious.push(p.flags & DUBIOUS != 0);
                c.choice_share.push(None);
                c.child_state.push(None);
                c.child_games.push(None);
                c.child_stop.push(None);
                c.child_value.push(None);
                c.child_value_a.push(None);
                c.child_value_b.push(None);
                c.child_engine.push(if p.cp.is_nan() { None } else { fin(utility_k(p.cp as f64, ow, g.prior_k)) });
                c.key.push(None);
                c.local_charge.push(None);
                c.net_key.push(None);
                c.key_a.push(None);
                c.key_b.push(None);
            }
        }
    }
    let n = c.move_san.len();
    let f64s = |x: Vec<Option<f64>>| Arc::new(Float64Array::from(x)) as ArrayRef;
    let f64v = |x: Vec<f64>| Arc::new(Float64Array::from(x)) as ArrayRef;
    let i64v = |x: Vec<i64>| Arc::new(Int64Array::from(x)) as ArrayRef;
    let strs = |x: Vec<Option<String>>| Arc::new(StringArray::from(x)) as ArrayRef;
    let bools = |x: Vec<bool>| Arc::new(BooleanArray::from(x)) as ArrayRef;
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("position_hash", i64v(c.position_hash)),
        ("position_hash_hi", i64v(c.position_hash_hi)),
        ("epd", Arc::new(StringArray::from(c.epd)) as ArrayRef),
        ("ply", Arc::new(Int32Array::from(c.ply)) as ArrayRef),
        ("ours", bools(c.ours)),
        ("reach", f64v(c.reach)),
        ("node_games", i64v(c.node_games)),
        ("stop", f64s(c.stop)),
        ("stop_a", f64s(c.stop_a)),
        ("stop_b", f64s(c.stop_b)),
        ("stop_key", f64s(c.stop_key)),
        ("stop_key_a", f64s(c.stop_key_a)),
        ("stop_key_b", f64s(c.stop_key_b)),
        ("value", f64s(c.value)),
        ("value_a", f64s(c.value_a)),
        ("value_b", f64s(c.value_b)),
        ("engine", f64s(c.engine)),
        ("extra_mass", f64v(c.extra_mass)),
        ("extra_value", f64s(c.extra_value)),
        ("rest_mass", f64v(c.rest_mass)),
        ("choice", strs(c.choice)),
        ("choice_a", strs(c.choice_a)),
        ("choice_b", strs(c.choice_b)),
        ("book_move", strs(c.book_move)),
        ("move_san", Arc::new(StringArray::from(c.move_san)) as ArrayRef),
        ("kind", Arc::new(StringArray::from(c.kind)) as ArrayRef),
        ("share", f64v(c.share)),
        ("games", i64v(c.games)),
        ("score", f64s(c.score)),
        ("games_a", i64v(c.games_a)),
        ("score_a", f64s(c.score_a)),
        ("games_b", i64v(c.games_b)),
        ("score_b", f64s(c.score_b)),
        ("cand", bools(c.cand)),
        ("opened", bools(c.opened)),
        ("dubious", bools(c.dubious)),
        ("choice_share", f64s(c.choice_share)),
        ("child_state", Arc::new(StringArray::from(c.child_state)) as ArrayRef),
        ("child_games", Arc::new(Int64Array::from(c.child_games)) as ArrayRef),
        ("child_stop", f64s(c.child_stop)),
        ("child_value", f64s(c.child_value)),
        ("child_value_a", f64s(c.child_value_a)),
        ("child_value_b", f64s(c.child_value_b)),
        ("child_engine", f64s(c.child_engine)),
        ("key", f64s(c.key)),
        ("local_charge", f64s(c.local_charge)),
        ("net_key", f64s(c.net_key)),
        ("key_a", f64s(c.key_a)),
        ("key_b", f64s(c.key_b)),
    ];
    let schema = Arc::new(Schema::new(cols.iter().map(|(name, a)| Field::new(*name, a.data_type().clone(), a.null_count() > 0 || matches!(a.data_type(), DataType::Float64 | DataType::Utf8))).collect::<Vec<_>>()));
    let batch = RecordBatch::try_new(schema.clone(), cols.into_iter().map(|(_, a)| a).collect())?;
    let tmp = out.with_extension("parquet.tmp");
    let props = WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?)).build();
    let mut w = ArrowWriter::try_new(std::fs::File::create(&tmp)?, schema, Some(props))?;
    w.write(&batch)?;
    w.close()?;
    std::fs::rename(&tmp, out)?;
    Ok(n)
}
