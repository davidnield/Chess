//! Collection: the graph the book is chosen on, grown from the start position.
//!
//! The book uses empirical game outcomes.
//! Whatever the book does not decide, both sides play as the population played: a position's stop
//! value is the population's own result from there.
//!
//! A node is a (position, ply) pair, so the graph is a DAG by construction (a position reached at
//! two plies is two nodes). Every edge goes from ply p to p + 1 and always has a child node.
//!
//! * **Our nodes.** The candidates are the population's moves here that pass the score gates
//!   (`book_builder::gates`: max score loss / robustness floor; moves below `rare_trust` games do
//!   not set the reference). Every admitted candidate gets an edge (`CAND`) with the population's
//!   share, but only the **opened** ones (`FULL`) pass on the node's reach: at first the engine's
//!   best, later those the build opens (`driver`). An admitted candidate not opened ends at an
//!   unexpanded child (`State::Open`): booking it means playing it and leaving the book, worth the
//!   results of the games that played it. The population's other moves are never followed (the
//!   book cannot play them); they enter the stop value at their own results (`pending`, `rest`).
//!   A move the gates reject although it has an engine verdict is **dubious**: in the stop value
//!   it counts at no more than its engine value, so a trap the population plays well is not
//!   credited to a book that refuses to book it; a plain bad move keeps its (bad) results.
//! * **Opponent nodes.** Every reply with share >= `share_floor` and reach * share >= `epsilon` is
//!   followed (`POLICY`); the others are `pending` (at or above the share floor, followed later if
//!   the node's reach grows) or pooled in `rest`, each at its own results.
//! * **Games with no next move here** (ended at the position, reached it at the pool's ply cap and
//!   played on, or played a move the pool does not list: the sidecar's term / horizon / other
//!   buckets) keep their share of the node and their results (`extra_*`).
//! * **Leaves.** Ply `horizon` and unexpanded nodes are worth the results of the games that
//!   arrived there; finished boards their result.
//!
//! Values are the games' raw results; every **choice** compares them shrunk toward the engine's
//! utility by their sampling noise (`values`: selection keys), so a thin position cannot win a
//! comparison on a lucky sample.
//!
//! Collection is incremental: `sweep` recomputes every reach from the root (an opened candidate
//! passes the whole reach, a followed reply its share) and expands, ply by ply, what the new
//! reaches call for. Reach only grows between sweeps, so nothing collected is ever withdrawn.
//!
//! Data access sits behind `Expander`: `DataExpander` reads the population and the eval lookup;
//! tests supply small synthetic worlds.

use crate::packed::Packed;
use crate::sources::{vectors, Kind, Source, SourceSpec, SrcPos};
use anyhow::{ensure, Context, Result};
use book_builder_rs::gates::{gate_candidates, Cand, GateParams, Ref};
use book_builder_rs::human_policy;
use chess_core::{key, legal_sorted, move_code, move_from_code, play, shakmaty::{Chess, Color, KnownOutcome, Position}, Key};
use keyed_store::eval::EvalLookup;
use rayon::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Instant;

/// New builds compare trusted moves only. Old serialized graphs predate this switch.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RelativeReference {
    #[default]
    Moves,
    ParentAndMoves,
}
impl RelativeReference {
    pub fn parent(self, cp: f64) -> f64 {
        match self {
            Self::ParentAndMoves if cp.is_finite() => utility(cp, true),
            _ => f64::NAN,
        }
    }
}
fn legacy_costs() -> bool { true }
fn legacy_reference() -> RelativeReference { RelativeReference::ParentAndMoves }

#[cfg(test)]
mod relative_tests {
    use super::*;
    #[test]
    fn moves_default_never_uses_parent_and_legacy_is_explicit() {
        let r: GateRecipe = serde_json::from_str(r#"{"slice_prior":0.52,"robustness_floor":0.05,"max_score_loss":0.06,"rare_trust":20}"#).unwrap();
        assert_eq!(r.relative_reference, RelativeReference::Moves);
        for our_white in [true, false] {
            let p = GateParams { our_white, slice_prior:0.52, robustness_floor:0.05, gate_rel_floor:1., gate_rel_own_margin:0., require_eval:true, gates:true, max_eval_loss:None, max_score_loss:Some(0.06), rare_floor:Some(20), strict_source:false };
            let cand = |id:usize, s:f64, total| Cand { r:Ref::Edge(id), san:id as i64, bare:id as i64, eval:if our_white{s}else{1.-s}, total, engine:false };
            let menu = [cand(0,0.55,50),cand(1,0.49,50),cand(2,0.80,19),cand(3,0.35,50),cand(4,f64::NAN,50)];
            let cp = if our_white {300.} else {-300.};
            let run = |mode:RelativeReference|gate_candidates(&menu,None,mode.parent(cp),&[],&p,false).0.into_iter().map(|m|m.san).collect::<Vec<_>>();
            assert_eq!(run(r.relative_reference),vec![0,1,2]);
            assert_eq!(run(legacy_reference()),vec![2]);
            let trusted = [cand(0,0.55,50),cand(1,0.80,20)];
            let eligible = gate_candidates(&trusted,None,r.relative_reference.parent(cp),&[],&p,false).0;
            assert_eq!(eligible.len(),1);
            assert_eq!(eligible[0].total,20);
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateRecipe {
    #[serde(default)]
    pub relative_reference: RelativeReference,
    pub slice_prior: f64,
    pub robustness_floor: f64,
    pub max_score_loss: f64,
    pub rare_trust: i64,
}

/// Divisors putting stored evals on Cloud's scale, by source.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvalScale {
    pub fishnet: f64,
    pub auxiliary: f64,
}

impl EvalScale {
    /// `cp` from `source` on Cloud's scale (Cloud, terminal mates and fresh searches as stored).
    pub fn apply(&self, cp: f64, source: u8) -> f64 {
        match source {
            2 if self.fishnet > 0. => cp / self.fishnet,
            4 | 5 if self.auxiliary > 0. => cp / self.auxiliary,
            _ => cp,
        }
    }
}

/// Which candidates the build explores (`driver`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExploreRecipe {
    /// open an admitted candidate at a reached node of ours when its selection key is within this
    /// of the node's best option's (stopping included)
    #[serde(default = "margin_default")]
    pub margin: f64,
    /// ... at nodes reached at least this often (a 2,000-move book books ~93% of its moves at
    /// reach >= 1e-4)
    #[serde(default = "open_reach_default")]
    pub min_reach: f64,
    /// ... and only when reach * (margin - gap) is at least this (0: any gap within the margin):
    /// a busy position explores near-ties, a rare one only ties
    #[serde(default)]
    pub threshold: f64,
    /// the trunk: at our positions reached at least this often every admitted candidate is
    /// opened, whatever its gap, and passes at least `trunk_q` of the reach, so a line that first
    /// looks worse is explored deeply enough to show what booking it gains (0: off)
    #[serde(default)]
    pub trunk_reach: f64,
    #[serde(default = "trunk_q_default")]
    pub trunk_q: f64,
    /// ... only at plies up to this (the opening proper; 0: any ply)
    #[serde(default)]
    pub trunk_max_ply: u8,
    #[serde(default = "max_rounds_default")]
    pub max_rounds: usize,
}

fn margin_default() -> f64 {
    0.02
}

fn max_rounds_default() -> usize {
    100
}

fn open_reach_default() -> f64 {
    5e-5
}

fn trunk_q_default() -> f64 {
    0.25
}

impl Default for ExploreRecipe {
    fn default() -> Self {
        ExploreRecipe { margin: margin_default(), min_reach: open_reach_default(), threshold: 0., trunk_reach: 0., trunk_q: trunk_q_default(), trunk_max_ply: 0, max_rounds: max_rounds_default() }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recipe {
    #[serde(default)]
    pub stop_model: crate::stop::StopModel,
    pub colour: String,
    pub max_ply: u8,
    pub epsilon: f64,
    pub share_floor: f64,
    /// the population: an outcome store (per-move results and the sidecar)
    pub population: SourceSpec,
    /// an eval-lookup directory (base or overlay)
    pub eval: PathBuf,
    pub gate: GateRecipe,
    /// the engine prior's weight, in games: the selection keys' tau^2 = 1 / (4 * prior_games)
    /// (`values`; `builder prior` measures it)
    pub prior_games: f64,
    /// the slope of the curve that turns the engine's eval into the prior's expected score
    /// (`utility_k`; absent: the Lichess curve, which overstates how often this population
    /// converts an advantage: `builder prior` fits it on well-sampled moves)
    #[serde(default)]
    pub prior_k: Option<f64>,
    /// the seed of the two halves of the games (`fold::set_seed`; absent: the default salt)
    #[serde(default)]
    pub fold_seed: Option<u64>,
    /// the engine's weight in the results the builder carries: every leaf and every move not followed is worth (1 - w) * its games' result +
    /// w * its engine utility (through the prior's curve). 0: results only. The referee (`score`)
    /// ignores it: it measures books on results.
    #[serde(default)]
    pub eval_weight: f64,
    #[serde(default)]
    pub explore: ExploreRecipe,
    /// the honest build (`values` module notes): choose on half A of the games, value on half B
    /// (the same as `mode: "honest"`)
    #[serde(default)]
    pub honest: bool,
    /// how choices are made and valued (`driver::Mode`; absent: `raw`, or `honest` with `honest`)
    #[serde(default)]
    pub mode: Option<crate::driver::Mode>,
    /// a move of ours is a candidate (may be booked) only with at least this many games; fewer, and it only counts in stop values
    /// (0: any admitted move)
    #[serde(default)]
    pub min_cand_games: u64,
    /// Optional source-specific divisors for converting centipawn values to a common scale.
    #[serde(default)]
    pub eval_scale: Option<EvalScale>,
    /// cross mode: choose each move at the price per move that books the budget, so a small book
    /// prefers lines that pay off early; off: the choices assume the book
    /// continues as deep as the graph, the same at every budget (the books nest)
    #[serde(default)]
    pub priced_choice: bool,
    /// Historical replay only. Shrink downstream study costs with uncertain game scores.
    #[serde(default)]
    pub discount_future_costs: bool,
    /// When offers are fixed, use the raw expected score throughout coverage optimization.
    #[serde(default)]
    pub raw_coverage: bool,
    /// pessimism: every selection key is lowered by this many posterior standard
    /// deviations, so an option whose value rests on the prior pays for it (0: posterior means)
    #[serde(default)]
    pub pessimism: f64,
    /// stop after this many levels (testing): the horizon moves to this ply
    #[serde(default)]
    pub max_levels: Option<u8>,
    /// book no move at a position the population has fewer games at (0: off); the build also
    /// leaves those positions' candidates unexplored
    #[serde(default)]
    pub book_min_games: u64,
    /// forced lines: SAN move lists from the start; at each of our positions on
    /// a line only the line's move may be explored or booked
    #[serde(default)]
    pub force_lines: Vec<String>,
    /// a directory for the lookups' cache (`lookup_cache`): what the population and the eval
    /// lookup return per position, kept across builds on the same stores (absent: no cache)
    #[serde(default)]
    pub lookup_cache: Option<PathBuf>,
    /// Verified terminal records for a store converted from edges only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcomes: Option<PathBuf>,
    /// the opponent's replies as a mix of the population and over-the-board players (absent:
    /// the population's shares): OTB has move counts only, so it shapes which replies the book
    /// meets and how often, never a value
    #[serde(default)]
    pub opponent_mix: Option<OpponentMix>,
}

/// The opponent's reply shares at their positions: weight * OTB + (1 - weight) * population, the
/// OTB shares pulled toward the population's by `strength` games ((otb_i + strength * pop_i) /
/// (otb_total + strength)).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpponentMix {
    /// a totals store (OTB move counts)
    pub otb: SourceSpec,
    pub weight: f64,
    pub strength: f64,
}

/// The mixed reply shares over a position's legal moves from the population's and OTB's counts
/// (`OpponentMix`); sums to 1 when either has a move.
pub fn mix_shares(pop: &[f64], otb: &[f64], weight: f64, strength: f64) -> Vec<f64> {
    let (pt, ot): (f64, f64) = (pop.iter().sum(), otb.iter().sum());
    if pt <= 0. {
        return if ot > 0. { otb.iter().map(|o| o / ot).collect() } else { vec![0.; pop.len()] };
    }
    pop.iter()
        .zip(otb)
        .map(|(&p, &o)| {
            let pre = p / pt;
            let o_share = (o + strength * pre) / (ot + strength);
            weight * o_share + (1. - weight) * pre
        })
        .collect()
}

/// `Recipe::force_lines` as (our position's key -> move code); a move that is not legal is an error.
pub fn resolve_force_lines(lines: &[String], our_white: bool) -> Result<HashMap<Key, u16>> {
    let mut out = HashMap::new();
    for line in lines {
        let mut pos = Chess::default();
        for san in line.split_whitespace() {
            let m = chess_core::parse_san(&pos, san.as_bytes()).with_context(|| format!("force line {line:?}: {san} is not legal"))?;
            if (pos.turn() == Color::White) == our_white {
                let k = key(&pos);
                if let Some(&c) = out.get(&k) {
                    ensure!(c == move_code(m), "force lines disagree at a position ({line:?})");
                }
                out.insert(k, move_code(m));
            }
            pos = play(&pos, m);
        }
    }
    Ok(out)
}

impl Recipe {
    pub fn our_white(&self) -> bool {
        self.colour == "white"
    }
    pub fn horizon(&self) -> u8 {
        self.max_levels.map_or(self.max_ply, |l| l.min(self.max_ply))
    }
}

/// f64 fields that may be NaN, saved as JSON null.
pub(crate) mod nan {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &f64, s: S) -> Result<S::Ok, S::Error> {
        if v.is_nan() { s.serialize_none() } else { s.serialize_some(v) }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
        Ok(Option::<f64>::deserialize(d)?.unwrap_or(f64::NAN))
    }
}

mod nan2 {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    pub fn serialize<S: Serializer>(v: &[f64; 2], s: S) -> Result<S::Ok, S::Error> {
        v.map(|x| if x.is_nan() { None } else { Some(x) }).serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<[f64; 2], D::Error> {
        Ok(<[Option<f64>; 2]>::deserialize(d)?.map(|x| x.unwrap_or(f64::NAN)))
    }
}

mod nan32 {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &f32, s: S) -> Result<S::Ok, S::Error> {
        if v.is_nan() { s.serialize_none() } else { s.serialize_some(v) }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<f32, D::Error> {
        Ok(Option::<f32>::deserialize(d)?.unwrap_or(f32::NAN))
    }
}

/// an admitted candidate (the book may play it)
pub const CAND: u8 = 1;
/// a followed reply (opponent nodes)
pub const POLICY: u8 = 2;
/// an opened candidate: passes on its node's whole reach
pub const FULL: u8 = 4;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Edge {
    pub child: u32,
    pub code: u16,
    pub flags: u8,
    /// the population's share of the node's games that played this move
    pub p: f64,
    /// the population's games with this move, and White's score in them
    pub games: u32,
    /// NaN with no games (saved as null)
    #[serde(with = "nan32")]
    pub score: f32,
    /// ... as (white wins, draws, black wins), for the halves of the honest build (`fold`)
    #[serde(default)]
    pub wdb: [u32; 3],
    /// an opened candidate's share of its node's reach (`driver::set_choice_reach`): 1 for the
    /// node's best option, less for an alternative the further it trails
    #[serde(default = "one32", with = "nan32")]
    pub q: f32,
}

fn one32() -> f32 {
    1.0
}

fn wdb32(w: [u64; 3]) -> [u32; 3] {
    [w[0].min(u32::MAX as u64) as u32, w[1].min(u32::MAX as u64) as u32, w[2].min(u32::MAX as u64) as u32]
}

/// Games and White's score (wins + half the draws, per game) from (white wins, draws, black wins).
pub fn games_score(wdb: [u64; 3]) -> (u32, f32) {
    let n = wdb[0] + wdb[1] + wdb[2];
    if n == 0 {
        return (0, f32::NAN);
    }
    (n.min(u32::MAX as u64) as u32, ((wdb[0] as f64 + 0.5 * wdb[1] as f64) / n as f64) as f32)
}

/// A side's score from White's.
pub fn side_score(white_score: f64, our_white: bool) -> f64 {
    if our_white { white_score } else { 1. - white_score }
}

/// The Lichess curve's slope (`book_builder::value`): the gates' scale and the prior's default.
pub const LICHESS_K: f64 = 0.00368208;

fn lichess_k() -> f64 {
    LICHESS_K
}

/// Our expected score from a White-view eval through a logistic curve of slope `k` per centipawn
/// (the eval clamped to +-2000, as the Lichess curve's).
pub fn utility_k(cp: f64, our_white: bool, k: f64) -> f64 {
    let c = cp.clamp(-2000., 2000.) * if our_white { 1. } else { -1. };
    1. / (1. + (-k * c).exp())
}

/// An empirical score (`games` games, our score `s`) pulled toward the engine utility `u` by `m`
/// games: the posterior mean under a prior worth `m` games at `u`. With no utility the raw score;
/// with no games the utility.
pub fn shrunk(games: f64, s: f64, u: f64, m: f64) -> f64 {
    if !(games > 0.) || s.is_nan() {
        return u;
    }
    if u.is_nan() || !(m > 0.) {
        return s;
    }
    (games * s + m * u) / (games + m)
}

/// A move's value (our view) where the book does not continue: its games' results pulled toward
/// its child's utility (the prior's curve, slope `k`); a dubious move (rejected by the gates
/// although it has an engine verdict) no higher than that utility.
pub fn move_value(games: u32, white_score: f32, cp: f64, dubious: bool, our_white: bool, m: f64, k: f64) -> f64 {
    let u = if cp.is_nan() { f64::NAN } else { utility_k(cp, our_white, k) };
    let v = shrunk(games as f64, side_score(white_score as f64, our_white), u, m);
    if dubious && !u.is_nan() { v.min(u) } else { v }
}

/// Edge and pending flag: a move of ours the gates reject although it has an engine verdict.
pub const DUBIOUS: u8 = 8;

/// A move not followed (yet), with its share, its child's White-view eval and its games.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Pending {
    pub code: u16,
    pub p: f64,
    #[serde(with = "nan32")]
    pub cp: f32,
    pub games: u32,
    #[serde(with = "nan32")]
    pub score: f32,
    /// `DUBIOUS` or 0
    #[serde(default)]
    pub flags: u8,
    #[serde(default)]
    pub wdb: [u32; 3],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum State {
    /// not expanded
    Open,
    Expanded,
    Horizon,
    /// no legal move: the result for us (1, 0.5, 0)
    Over,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Node {
    pub key: Key,
    pub ply: u8,
    pub ours: bool,
    pub reach: f64,
    /// White-view centipawns; NaN = no eval
    #[serde(with = "nan")]
    pub cp: f64,
    pub state: State,
    #[serde(with = "nan")]
    pub result: f64,
    pub edges: Vec<Edge>,
    pub pending: Vec<Pending>,
    /// Legacy pooled fields. New graphs keep individual replies in pending.
    pub rest_mass: f64,
    #[serde(with = "nan")]
    pub rest_value: f64,
    /// ... and the share of those with no value (no games and no eval): unknown, as a pending
    /// move with none (summed in, one NaN made the node's whole value NaN)
    #[serde(default)]
    pub rest_unknown: f64,
    /// ... on each half of the games (`fold`)
    #[serde(default, with = "nan2")]
    pub rest_value_ab: [f64; 2],
    /// games with no next move here (ended, at the cap, or a move the pool does not list): their
    /// share and our score in them (NaN with none)
    pub extra_mass: f64,
    #[serde(with = "nan")]
    pub extra_value: f64,
    /// ... as (white wins, draws, black wins)
    #[serde(default)]
    pub extra_wdb: [u64; 3],
    /// Training half A as assigned by game ID, including terminal observations.
    /// None uses the historical aggregate split. Some(empty) denotes zero A mass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub game_a: Option<crate::grouped::First>,
    /// the population's games at the position (every ply), moves and extra
    pub games: u64,
    /// candidates recorded / admitted by the gates
    pub cands: u16,
    pub admitted: u16,
}

// JSON object keys cannot hold a 128-bit position tuple.
mod force_serde {
    use super::*;
    pub fn serialize<S: serde::Serializer>(map: &HashMap<Key,u16>, s: S) -> Result<S::Ok,S::Error> {
        let mut pairs: Vec<_> = map.iter().collect();
        pairs.sort_unstable_by_key(|(&k,_)| k);
        pairs.serialize(s)
    }
    pub fn deserialize<'de,D: serde::Deserializer<'de>>(d: D) -> Result<HashMap<Key,u16>,D::Error> {
        let rows = Vec::<(Key,u16)>::deserialize(d)?;
        let mut map = HashMap::new();
        for (k,c) in rows {
            if map.insert(k,c).is_some() { return Err(serde::de::Error::custom("duplicate forced position")); }
        }
        Ok(map)
    }
}
impl Node {
    /// OTB-only reply menus still have observations. An empty online menu at
    /// one of our own decisions stays a leaf, with no invented outcomes.
    pub fn has_evidence(&self) -> bool {
        self.games > 0 || (!self.ours && (!self.edges.is_empty() || !self.pending.is_empty() || self.rest_mass > 0.))
    }
    pub fn new(key: Key, ply: u8, ours: bool, cp: f64, state: State, result: f64) -> Node {
        Node {
            key, ply, ours, reach: 0., cp, state, result, edges: Vec::new(), pending: Vec::new(),
            rest_mass: 0., rest_value: 0., rest_unknown: 0., rest_value_ab: [0.; 2], extra_mass: 0., extra_value: f64::NAN, extra_wdb: [0; 3], game_a: None, games: 0, cands: 0, admitted: 0,
        }
    }
}

#[derive(Default, Debug, Serialize, Deserialize, Clone)]
pub struct SweepStats {
    pub expanded: u64,
    pub new_nodes: u64,
    /// pending replies followed because a reach grew
    pub followed_later: u64,
    pub nodes: u64,
    pub reached: u64,
    pub seconds: f64,
    pub seconds_expander: f64,
}

#[derive(Serialize, Deserialize)]
pub struct Graph {
    #[serde(default)]
    pub stop_model: crate::stop::StopModel,
    // Graphs saved before the pricing correction used the discounted formula.
    #[serde(default = "legacy_costs")]
    pub discount_future_costs: bool,
    #[serde(default)]
    pub raw_coverage: bool,
    #[serde(default = "legacy_reference")]
    pub relative_reference: RelativeReference,
    pub nodes: Vec<Node>,
    pub our_white: bool,
    pub horizon: u8,
    pub epsilon: f64,
    pub share_floor: f64,
    /// `Recipe::prior_games`
    pub prior_games: f64,
    /// `Recipe::prior_k` (the Lichess slope when absent)
    #[serde(default = "lichess_k")]
    pub prior_k: f64,
    /// `Recipe::fold_seed`: the halves this graph's values are split by
    #[serde(default)]
    pub fold_seed: Option<u64>,
    /// `Recipe::eval_weight` (the build's; 0 when scoring)
    #[serde(default)]
    pub eval_weight: f64,
    /// `Recipe::min_cand_games` (the build's; 0 when scoring)
    #[serde(default)]
    pub min_cand_games: u64,
    /// `Recipe::pessimism`
    #[serde(default)]
    pub pessimism: f64,
    pub sweeps: Vec<SweepStats>,
    /// every node's position, packed (`packed::Packed`; `board(i)` unpacks one)
    #[serde(skip)]
    pub boards: Vec<Packed>,
    #[serde(skip)]
    index: HashMap<(Key, u8), u32>,
    #[serde(skip)]
    pub by_ply: Vec<Vec<u32>>,
    /// `Recipe::book_min_games` (set by the driver; 0: off)
    #[serde(default)]
    pub book_min_games: u64,
    /// `Recipe::force_lines` resolved: our position's key -> the only move allowed there
    #[serde(default, with = "force_serde")]
    pub forced: HashMap<Key, u16>,
    /// open nodes per expander call (`EXPAND_CHUNK`; tests set it small)
    #[serde(skip, default = "default_chunk")]
    pub expand_chunk: usize,
    /// scoring books (`Graph::score_books`): at our positions only these moves are opened, each
    /// whether or not the gates admit it there and however few games it has; nothing else is
    #[serde(skip)]
    pub scoring: Option<BookMoves>,
}

/// Books' moves by position: at a (key, ply) first, else at the key (rows with no ply).
#[derive(Default, Clone, Debug)]
pub struct BookMoves {
    pub at: HashMap<(Key, u8), Vec<u16>>,
    pub any: HashMap<Key, Vec<u16>>,
}

impl BookMoves {
    pub fn add(&mut self, k: Key, ply: Option<u8>, code: u16) {
        let v = match ply {
            Some(p) => self.at.entry((k, p)).or_default(),
            None => self.any.entry(k).or_default(),
        };
        if !v.contains(&code) {
            v.push(code);
        }
    }
    /// Every move recorded for the position at this ply and for it at any ply (several books
    /// together: each book's own lookup is by `first_at`).
    pub fn get(&self, k: Key, ply: u8) -> Vec<u16> {
        let mut v: Vec<u16> = self.at.get(&(k, ply)).cloned().unwrap_or_default();
        for &c in self.any.get(&k).map_or(&[][..], |x| x.as_slice()) {
            if !v.contains(&c) {
                v.push(c);
            }
        }
        v
    }
    /// One book's move here: at this ply if it has a row with a ply, else its row with none.
    pub fn first_at(&self, k: Key, ply: u8) -> Option<u16> {
        self.at.get(&(k, ply)).or_else(|| self.any.get(&k)).and_then(|v| v.first().copied())
    }
}

fn default_chunk() -> usize {
    EXPAND_CHUNK
}

impl Graph {
    /// Node `i`'s position.
    pub fn board(&self, i: u32) -> Chess {
        self.boards[i as usize].unpack()
    }

    /// The node at (key, ply), if collected.
    pub fn node_at(&self, k: Key, ply: u8) -> Option<u32> {
        self.index.get(&(k, ply)).copied()
    }

    /// Bytes held by the graph's main parts (by capacity), for sizing builds.
    pub fn mem_report(&self) -> serde_json::Value {
        use std::mem::size_of;
        let e_cap: usize = self.nodes.iter().map(|n| n.edges.capacity()).sum();
        let p_cap: usize = self.nodes.iter().map(|n| n.pending.capacity()).sum();
        let mut states = [0usize; 4];
        for n in &self.nodes {
            states[match n.state { State::Open => 0, State::Expanded => 1, State::Horizon => 2, State::Over => 3 }] += 1;
        }
        let gb = |b: usize| (b as f64 / 1e9 * 1000.).round() / 1000.;
        serde_json::json!({
            "nodes": self.nodes.len(), "open": states[0], "expanded": states[1], "horizon": states[2], "over": states[3],
            "gb": {"nodes": gb(self.nodes.capacity() * size_of::<Node>()), "edges": gb(e_cap * size_of::<Edge>()),
                   "pending": gb(p_cap * size_of::<Pending>()), "boards": gb(self.boards.capacity() * size_of::<Packed>())},
        })
    }
}

/// Open nodes expanded per expander call: bounds the transient lookups at about a gigabyte.
pub const EXPAND_CHUNK: usize = 100_000;

/// Our expected score from a White-view eval.
pub fn utility(cp: f64, our_white: bool) -> f64 {
    human_policy::utility(cp, our_white)
}

/// One open node, as the expander sees it.
pub struct Query<'a> {
    pub key: Key,
    pub board: &'a Chess,
    pub ours: bool,
    /// the node's own White-view eval (NaN if none)
    pub cp: f64,
}

/// One legal move of an expanded node.
#[derive(Clone, Debug)]
pub struct MoveInfo {
    pub code: u16,
    /// the population's share of the position's games that played it
    pub p: f64,
    /// an admitted candidate (ours only)
    pub admitted: bool,
    /// rejected by the gates although it has an engine verdict (ours only)
    pub dubious: bool,
    /// the child's White-view eval (NaN if none)
    pub cp: f64,
    pub wdb: [u64; 3],
}

pub struct Menu {
    /// every legal move
    pub moves: Vec<MoveInfo>,
    pub cands: u16,
    /// the admitted candidate opened first (the engine's best)
    pub best: Option<usize>,
    /// games with no next move here, (white wins, draws, black wins)
    pub extra: [u64; 3],
}

pub trait Expander {
    fn assigned_first(&self, _key: Key) -> Option<crate::grouped::First> { None }
    /// Used for saved-graph provenance. Synthetic menus have no database gate.
    fn reference_mode(&self) -> Option<RelativeReference> { None }
    /// White-view evals (NaN where none).
    fn evals(&mut self, keys: &[Key]) -> Result<Vec<f64>>;
    /// The menus of a batch of open nodes (all at one ply).
    fn menus(&mut self, q: &[Query]) -> Result<Vec<Menu>>;
    /// Where the expander's time has gone so far.
    fn stats(&self) -> ExpanderStats {
        ExpanderStats::default()
    }
}

impl Graph {
    pub fn new(exp: &mut dyn Expander, our_white: bool, horizon: u8, epsilon: f64, share_floor: f64, prior_games: f64) -> Result<Graph> {
        let start = Chess::default();
        let k = key(&start);
        let cp = exp.evals(&[k])?[0];
        let mut g = Graph {
            nodes: Vec::new(), our_white, horizon, epsilon, share_floor, prior_games, prior_k: LICHESS_K, fold_seed: None, eval_weight: 0., min_cand_games: 0, pessimism: 0., sweeps: Vec::new(),
            boards: Vec::new(), index: HashMap::new(), by_ply: Vec::new(), book_min_games: 0, forced: HashMap::new(), expand_chunk: EXPAND_CHUNK,
            stop_model: Default::default(), discount_future_costs: false, raw_coverage: false, relative_reference: exp.reference_mode().unwrap_or_default(), scoring: None,
        };
        g.add_node(k, 0, start, cp);
        Ok(g)
    }

    /// A graph from hand-built nodes (tests): no boards, so it cannot be swept.
    pub fn from_nodes(nodes: Vec<Node>, our_white: bool, horizon: u8, prior_games: f64) -> Graph {
        let mut g = Graph {
            nodes, our_white, horizon, epsilon: 0., share_floor: 0., prior_games, prior_k: LICHESS_K, fold_seed: None, eval_weight: 0., min_cand_games: 0, pessimism: 0., sweeps: Vec::new(),
            boards: Vec::new(), index: HashMap::new(), by_ply: Vec::new(), book_min_games: 0, forced: HashMap::new(), expand_chunk: EXPAND_CHUNK,
            stop_model: Default::default(), discount_future_costs: false, raw_coverage: false, relative_reference: RelativeReference::default(), scoring: None,
        };
        g.index = g.nodes.iter().enumerate().map(|(i, n)| ((n.key, n.ply), i as u32)).collect();
        g
    }

    fn us(&self) -> Color {
        if self.our_white { Color::White } else { Color::Black }
    }

    /// The node for (key, ply), created (with its terminal state) if new.
    fn add_node(&mut self, k: Key, ply: u8, board: Chess, cp: f64) -> u32 {
        if let Some(&i) = self.index.get(&(k, ply)) {
            return i;
        }
        let us = self.us();
        let (state, result) = match board.outcome().known() {
            Some(KnownOutcome::Decisive { winner }) => (State::Over, if winner == us { 1.0 } else { 0.0 }),
            Some(KnownOutcome::Draw) => (State::Over, 0.5),
            None if ply >= self.horizon => (State::Horizon, f64::NAN),
            None => (State::Open, f64::NAN),
        };
        let i = self.nodes.len() as u32;
        self.nodes.push(Node::new(k, ply, board.turn() == us, cp, state, result));
        self.boards.push(Packed::pack(&board).expect("a position reached by legal play packs"));
        self.index.insert((k, ply), i);
        while self.by_ply.len() <= ply as usize {
            self.by_ply.push(Vec::new());
        }
        self.by_ply[ply as usize].push(i);
        i
    }

    /// The child of node `i` by move `code`, created if new.
    fn child(&mut self, i: u32, code: u16, cp: f64) -> u32 {
        let b = self.board(i);
        let m = move_from_code(&b, code).expect("menu move is legal");
        let cb = play(&b, m);
        let ck = key(&cb);
        let ply = self.nodes[i as usize].ply + 1;
        self.add_node(ck, ply, cb, cp)
    }

    pub(crate) fn follows(&self, reach: f64, p: f64) -> bool {
        p >= self.share_floor && reach * p >= self.epsilon
    }

    /// Turn a menu into node `i`'s edges, pending moves, rest and extra.
    fn install(&mut self, i: u32, menu: Menu) {
        let reach = self.nodes[i as usize].reach;
        let ours = self.nodes[i as usize].ours;
        let our_white = self.our_white;
        // scoring: the books' moves here (opened whatever the gates say), and nothing else opened
        let booked: Vec<u16> = match (&self.scoring, ours) {
            (Some(b), true) => b.get(self.nodes[i as usize].key, self.nodes[i as usize].ply),
            _ => Vec::new(),
        };
        let open_best = self.scoring.is_none();
        let mut edges = Vec::new();
        let mut pending = Vec::new();
        // Gate references still use the whole menu. Apply the booking floor
        // and preferences only to the moves that we may choose or explore.
        let forced = self.forced.get(&self.nodes[i as usize].key).copied();
        let floor = self.min_cand_games;
        let eligible = |m: &MoveInfo| ours && m.p > 0. && m.admitted
            && m.wdb.iter().sum::<u64>() >= floor
            && forced.is_none_or(|code| code == m.code);
        let best = menu.best.filter(|&j| eligible(&menu.moves[j])).or_else(|| {
            let mut top: Option<(f64, u64, usize)> = None;
            for (j,m) in menu.moves.iter().enumerate().filter(|(_,m)| eligible(m)) {
                let k = (utility(m.cp, our_white), m.wdb.iter().sum(), j);
                if top.is_none_or(|t| (k.0,k.1) > (t.0,t.1)) { top = Some(k); }
            }
            top.map(|k| k.2)
        });
        for (j, mv) in menu.moves.iter().enumerate() {
            let in_book = booked.contains(&mv.code);
            if !(mv.p > 0.) && !in_book {
                continue;
            }
            let (games, score) = games_score(mv.wdb);
            if in_book {
                let child = self.child(i, mv.code, mv.cp);
                edges.push(Edge { child, code: mv.code, flags: CAND | FULL, p: mv.p, games, score, wdb: wdb32(mv.wdb), q: 1.0 });
                continue;
            }
            let cand = eligible(mv);
            let follow = !ours && self.follows(reach, mv.p);
            let dub = if ours && mv.dubious { DUBIOUS } else { 0 };
            if cand || follow {
                let flags = if cand { CAND } else { 0 } | if follow { POLICY } else { 0 } | if cand && open_best && best == Some(j) { FULL } else { 0 };
                let child = self.child(i, mv.code, mv.cp);
                edges.push(Edge { child, code: mv.code, flags, p: mv.p, games, score, wdb: wdb32(mv.wdb), q: 1.0 });
            } else {
                // Keep small replies until valuation. Their known mass, variance
                // and engine blend depend on the fold. upgrade() enforces the floor.
                pending.push(Pending { code: mv.code, p: mv.p, cp: mv.cp as f32, games, score, flags: dub, wdb: wdb32(mv.wdb) });
            }
        }
        let moves_games: u64 = menu.moves.iter().map(|x| x.wdb.iter().sum::<u64>()).sum();
        let extra_games: u64 = menu.extra.iter().sum();
        let total = moves_games + extra_games;
        let n = &mut self.nodes[i as usize];
        n.state = State::Expanded;
        n.edges = edges;
        pending.shrink_to_fit();
        n.pending = pending;
        n.extra_wdb = menu.extra;
        n.games = total;
        n.extra_mass = if total > 0 { extra_games as f64 / total as f64 } else { 0. };
        n.extra_value = if extra_games > 0 {
            side_score((menu.extra[0] as f64 + 0.5 * menu.extra[1] as f64) / extra_games as f64, our_white)
        } else {
            f64::NAN
        };
        n.cands = menu.cands;
        n.admitted = menu.moves.iter().filter(|x| x.admitted).count() as u16;
    }

    /// Follow the pending replies node `i`'s (grown) reach now calls for (opponent nodes; our
    /// players' other moves are never followed). Returns how many were followed.
    pub(crate) fn upgrade(&mut self, i: u32) -> u64 {
        if self.nodes[i as usize].ours {
            return 0;
        }
        let reach = self.nodes[i as usize].reach;
        let pend = std::mem::take(&mut self.nodes[i as usize].pending);
        let mut keep = Vec::with_capacity(pend.len());
        let mut n_new = 0;
        for x in pend {
            if self.follows(reach, x.p) {
                let child = self.child(i, x.code, x.cp as f64);
                self.nodes[i as usize].edges.push(Edge { child, code: x.code, flags: POLICY, p: x.p, games: x.games, score: x.score, wdb: x.wdb, q: 1.0 });
                n_new += 1;
            } else {
                keep.push(x);
            }
        }
        self.nodes[i as usize].pending = keep;
        n_new
    }

    /// Open a candidate edge: from the next sweep on it passes on its node's whole reach.
    pub fn open(&mut self, node: u32, code: u16) -> bool {
        let e = self.nodes[node as usize].edges.iter_mut().find(|e| e.code == code && e.flags & CAND != 0);
        match e {
            Some(e) if e.flags & FULL == 0 => {
                e.flags |= FULL;
                true
            }
            _ => false,
        }
    }

    /// Expand an already selected set of open nodes, using their arrival weights.
    pub(crate) fn expand_nodes(&mut self, exp: &mut dyn Expander, todo: &[u32], st: &mut SweepStats) -> Result<()> {
        for chunk in todo.chunks(self.expand_chunk.max(1)) {
            let te = Instant::now();
            let menus = {
                let boards: Vec<Chess> = chunk.iter().map(|&i| self.board(i)).collect();
                let q: Vec<Query> = chunk.iter().zip(&boards).map(|(&i, b)| {
                    let n = &self.nodes[i as usize];
                    Query { key: n.key, board: b, ours: n.ours, cp: n.cp }
                }).collect();
                exp.menus(&q)?
            };
            st.seconds_expander += te.elapsed().as_secs_f64();
            ensure!(menus.len() == chunk.len(), "expander returned {} menus for {} nodes", menus.len(), chunk.len());
            for (&i, m) in chunk.iter().zip(menus) {
                self.install(i, m);
                let node = &mut self.nodes[i as usize];
                node.game_a = exp.assigned_first(node.key);
            }
            st.expanded += chunk.len() as u64;
        }
        Ok(())
    }

    /// Recompute every reach from the root and expand what the reaches call for.
    pub fn sweep(&mut self, exp: &mut dyn Expander) -> Result<SweepStats> {
        self.sweep_selected(exp, None)
    }

    /// A bounded extra pass can follow an exported, position-keyed policy.
    /// Use its own arrivals for reply thresholds without changing exploration flags.
    pub fn sweep_selected(&mut self, exp: &mut dyn Expander, policy: Option<&BookMoves>) -> Result<SweepStats> {
        ensure!(exp.reference_mode().is_none_or(|mode| mode == self.relative_reference),
                "incompatible relative gate on a collected graph");
        let t0 = Instant::now();
        let mut st = SweepStats::default();
        let n0 = self.nodes.len();
        for n in self.nodes.iter_mut() {
            n.reach = 0.;
        }
        self.nodes[0].reach = 1.;
        let mut ply = 0;
        while ply < self.by_ply.len() {
            let ids = self.by_ply[ply].clone();
            let todo: Vec<u32> = ids.iter().copied().filter(|&i| {
                let n = &self.nodes[i as usize];
                n.state == State::Open && n.reach > 0.
            }).collect();
            self.expand_nodes(exp, &todo, &mut st)?;
            for &i in &ids {
                let n = &self.nodes[i as usize];
                if n.state == State::Expanded && n.reach > 0. {
                    st.followed_later += self.upgrade(i);
                }
            }
            for &i in &ids {
                let n = &self.nodes[i as usize];
                if n.state != State::Expanded || n.reach <= 0. {
                    continue;
                }
                st.reached += 1;
                let ours = n.ours;
                let pushes: Vec<(u32, f64)> = n
                    .edges
                    .iter()
                    .map(|e| {
                        let w = if !ours {
                            if e.flags & POLICY != 0 { e.p } else { 0. }
                        } else if let Some(by) = policy {
                            let selected = self.forced.get(&n.key).copied().or_else(|| by.first_at(n.key, n.ply));
                            if e.flags & CAND != 0 && selected == Some(e.code) { 1. } else { 0. }
                        } else if e.flags & FULL != 0 { e.q as f64 } else { 0. };

                        (e.child, n.reach * w)
                    })
                    .collect();
                for (c, x) in pushes {
                    if x > 0. {
                        self.nodes[c as usize].reach += x;
                    }
                }
            }
            ply += 1;
        }
        st.new_nodes = (self.nodes.len() - n0) as u64;
        st.nodes = self.nodes.len() as u64;
        st.seconds = t0.elapsed().as_secs_f64();
        self.sweeps.push(st.clone());
        Ok(st)
    }

    /// Rebuild boards and indexes after loading a saved graph.
    pub fn restore(&mut self) {
        let mut boards: Vec<Option<Chess>> = vec![None; self.nodes.len()];
        boards[0] = Some(Chess::default());
        let mut order: Vec<u32> = (0..self.nodes.len() as u32).collect();
        order.sort_by_key(|&i| self.nodes[i as usize].ply);
        for &i in &order {
            let b = boards[i as usize].clone().expect("every node is reachable from the root");
            for e in &self.nodes[i as usize].edges {
                if boards[e.child as usize].is_none() {
                    let m = move_from_code(&b, e.code).expect("graph move is legal");
                    boards[e.child as usize] = Some(play(&b, m));
                }
            }
        }
        self.boards = boards.into_iter().map(|b| Packed::pack(&b.unwrap()).expect("packs")).collect();
        self.index = self.nodes.iter().enumerate().map(|(i, n)| ((n.key, n.ply), i as u32)).collect();
        self.by_ply = Vec::new();
        for &i in &order {
            let p = self.nodes[i as usize].ply as usize;
            while self.by_ply.len() <= p {
                self.by_ply.push(Vec::new());
            }
            self.by_ply[p].push(i);
        }
    }
}

#[derive(Default, Debug, Serialize, Clone)]
pub struct ExpanderStats {
    pub nodes: u64,
    /// legal moves, child keys and every lookup (wall time); of which the population and the
    /// children's evals, run side by side
    pub seconds_lookup: f64,
    pub seconds_population: f64,
    pub seconds_evals: f64,
    pub seconds_menus: f64,
    /// positions whose lookups came from the lookups' cache
    pub cache_hits: u64,
    pub outcomes_sha256: Option<String>,
}

impl ExpanderStats {
    /// The time spent between `before` and `self`, on one line.
    pub fn since(&self, before: &ExpanderStats) -> String {
        format!(
            "{} positions: lookups {:.1} s ({} cached; population {:.1}, evals {:.1}), menus {:.1} s",
            self.nodes - before.nodes,
            self.seconds_lookup - before.seconds_lookup,
            self.cache_hits - before.cache_hits,
            self.seconds_population - before.seconds_population,
            self.seconds_evals - before.seconds_evals,
            self.seconds_menus - before.seconds_menus,
        )
    }
}

/// The sidecar's games with no next move at the position: (white wins, draws, black wins) summed
/// over its term, horizon and other buckets.
pub fn extra_wdb(pos: Option<&SrcPos>) -> [u64; 3] {
    let mut out = [0u64; 3];
    if let Some(a) = pos.and_then(|p| p.aux.as_ref()) {
        // each bucket: total, white wins, draws, black wins (keyed_store::AUX_COUNT_NAMES)
        for b in 0..keyed_store::AUX_COUNTS / 4 {
            for j in 0..3 {
                out[j] += a.counts[4 * b + 1 + j];
            }
        }
    }
    out
}

/// The expander on real data: the population, the eval lookup, the score gates (and OTB counts
/// for the opponent's replies, `OpponentMix`).
pub struct DataExpander {
    groups: Option<crate::grouped::View>,
    relative_reference: RelativeReference,
    pop: Source,
    outcomes: Option<crate::outcomes::Outcomes>,
    scale: Option<EvalScale>,
    otb: Option<(Source, f64, f64)>,
    evals: EvalLookup,
    gp: GateParams,
    our_white: bool,
    cache: Option<crate::lookup_cache::LookupCache>,
    pub stats: ExpanderStats,
}

impl DataExpander {
    /// A fresh graph must be constructed after changing the active groups.
    /// Cached evaluation menus remain useful, but all counts are replaced
    /// before candidate eligibility, reply mixing or outcome valuation.
    pub fn select_groups(&mut self, view: crate::grouped::View) {
        self.groups = Some(view);
    }

    pub fn open(r: &Recipe) -> Result<DataExpander> {
        let our_white = r.our_white();
        let gp = GateParams {
            our_white,
            slice_prior: r.gate.slice_prior,
            robustness_floor: r.gate.robustness_floor,
            gate_rel_floor: 1.0,
            gate_rel_own_margin: 0.0,
            require_eval: true,
            gates: true,
            max_eval_loss: None,
            max_score_loss: Some(r.gate.max_score_loss),
            rare_floor: Some(r.gate.rare_trust),
            strict_source: false,
        };
        let pop = Source::open("population", &r.population)?;
        let adjacent = r.population.store.as_deref().map(|p| p.join("outcomes"))
            .filter(|dir| pop.edge_only_outcome() && dir.is_dir());
        let outcome_path = r.outcomes.as_ref().or(adjacent.as_ref());
        ensure!(!pop.edge_only_outcome() || outcome_path.is_some(),
            "complete outcome store has no terminal records. Supply a verified outcomes pack from aux_pack");
        ensure!(pop.kind == Kind::Outcome, "the population must be an outcome store (results and sidecar)");
        let cache = match &r.lookup_cache {
            None => None,
            Some(dir) => match crate::lookup_cache::Identity::of(&r.population, &r.eval)? {
                Some(id) => Some(crate::lookup_cache::LookupCache::open(dir, &id)?),
                None => {
                    eprintln!("lookup cache: the population is not a complete store, so the lookups are not cached");
                    None
                }
            },
        };
        let otb = match &r.opponent_mix {
            None => None,
            Some(m) => {
                let s = Source::open("otb", &m.otb)?;
                ensure!(s.kind == Kind::Totals, "opponent_mix.otb must be a totals store (OTB move counts)");
                ensure!((0. ..=1.).contains(&m.weight) && m.strength > 0., "opponent_mix: weight in [0, 1], strength > 0");
                Some((s, m.weight, m.strength))
            }
        };
        let outcomes = outcome_path.map(|dir| {
            crate::outcomes::Outcomes::open(dir, r.population.store.as_deref().context("outcomes require a keyed store")?)
        }).transpose()?;
        let stats = ExpanderStats { outcomes_sha256: outcomes.as_ref().map(|o| o.digest.clone()), ..Default::default() };
        Ok(DataExpander { groups: None, relative_reference: r.gate.relative_reference, pop, outcomes, otb, scale: r.eval_scale, evals: EvalLookup::open(&r.eval).context("eval lookup")?, gp, our_white, cache, stats })
    }
}

impl Expander for DataExpander {
    fn assigned_first(&self, k: Key) -> Option<crate::grouped::First> {
        self.groups.as_ref().and_then(|g|g.half(k))
    }

    fn reference_mode(&self) -> Option<RelativeReference> { Some(self.relative_reference) }
    fn stats(&self) -> ExpanderStats {
        self.stats.clone()
    }

    fn evals(&mut self, keys: &[Key]) -> Result<Vec<f64>> {
        let t = Instant::now();
        let sc = self.scale;
        let out = self.evals.lookup(keys)?.into_iter().map(|e| e.map_or(f64::NAN, |e| sc.map_or(e.cp, |s| s.apply(e.cp, e.source)))).collect();
        let dt = t.elapsed().as_secs_f64();
        self.stats.seconds_evals += dt;
        self.stats.seconds_lookup += dt;
        Ok(out)
    }

    fn menus(&mut self, q: &[Query]) -> Result<Vec<Menu>> {
        let tl = Instant::now();
        let okeys: Vec<Key> = q.iter().map(|x| x.key).collect();
        let legal: Vec<_> = q.par_iter().map(|x| legal_sorted(x.board)).collect();
        let cached: Vec<bool> = match &self.cache {
            Some(c) => okeys.iter().map(|k| c.contains(k)).collect(),
            None => vec![false; q.len()],
        };
        let miss: Vec<usize> = (0..q.len()).filter(|&k| !cached[k]).collect();
        let hit: Vec<usize> = (0..q.len()).filter(|&k| cached[k]).collect();
        let child_keys: Vec<Vec<Key>> = miss.par_iter().map(|&k| legal[k].iter().map(|m| key(&play(q[k].board, *m))).collect()).collect();
        let flat: Vec<Key> = child_keys.iter().flatten().copied().collect();
        let mkeys: Vec<Key> = miss.iter().map(|&k| okeys[k]).collect();
        let hit_entries = match &self.cache {
            Some(c) if !hit.is_empty() => c.get_many(&hit.iter().map(|&k| okeys[k]).collect::<Vec<_>>())?,
            _ => Vec::new(),
        };
        self.stats.cache_hits += hit.len() as u64;
        let (pop, evals) = (&self.pop, &self.evals);
        let ((rows_m, tp), (flat_eval, te)) = rayon::join(
            || {
                let t = Instant::now();
                (pop.lookup(&mkeys), t.elapsed().as_secs_f64())
            },
            || {
                let t = Instant::now();
                (evals.lookup(&flat), t.elapsed().as_secs_f64())
            },
        );
        self.stats.seconds_population += tp;
        self.stats.seconds_evals += te;
        let rows_m = rows_m?;
        let flat_eval = flat_eval?;
        let mut rows: Vec<Option<SrcPos>> = vec![None; q.len()];
        let mut child_cp: Vec<Vec<f64>> = legal.iter().map(|l| vec![f64::NAN; l.len()]).collect();
        let mut child_src: Vec<Vec<u8>> = legal.iter().map(|l| vec![0u8; l.len()]).collect();
        let mut p = 0;
        let mut fresh: Vec<(Key, crate::lookup_cache::Entry)> = Vec::new();
        for (j, &k) in miss.iter().enumerate() {
            rows[k] = rows_m[j].clone();
            let n = child_keys[j].len();
            child_cp[k] = flat_eval[p..p + n].iter().map(|e| e.map_or(f64::NAN, |e| e.cp)).collect();
            child_src[k] = flat_eval[p..p + n].iter().map(|e| e.map_or(0, |e| e.source)).collect();
            p += n;
            if self.cache.is_some() {
                fresh.push((okeys[k], crate::lookup_cache::Entry { pop: rows_m[j].clone(), child_cp: child_cp[k].clone(), child_src: child_src[k].clone() }));
            }
        }
        for (e, &k) in hit_entries.into_iter().zip(&hit) {
            ensure!(e.child_cp.len() == legal[k].len() && e.child_src.len() == legal[k].len(), "lookup cache: {} child evals for {} legal moves", e.child_cp.len(), legal[k].len());
            child_cp[k] = e.child_cp;
            child_src[k] = e.child_src;
            rows[k] = e.pop;
        }
        // stored evals onto one scale (the cache keeps them as stored)
        if let Some(s) = self.scale {
            for (cps, srcs) in child_cp.iter_mut().zip(&child_src) {
                for (c, &sr) in cps.iter_mut().zip(srcs) {
                    *c = s.apply(*c, sr);
                }
            }
        }
        if let (Some(c), false) = (self.cache.as_mut(), fresh.is_empty()) {
            let items: Vec<(Key, &crate::lookup_cache::Entry)> = fresh.iter().map(|(k, e)| (*k, e)).collect();
            c.add(&items)?;
        }
        // OTB counts at the opponent's positions (not cached: a totals store reads fast)
        let opp: Vec<usize> = (0..q.len()).filter(|&k| !q[k].ours).collect();
        let mut otb_rows: Vec<Option<SrcPos>> = vec![None; q.len()];
        if let (Some((s, _, _)), false) = (&self.otb, opp.is_empty()) {
            let got = s.lookup(&opp.iter().map(|&k| okeys[k]).collect::<Vec<_>>())?;
            for (&k, r) in opp.iter().zip(got) {
                otb_rows[k] = r;
            }
        }
        self.stats.seconds_lookup += tl.elapsed().as_secs_f64();
        let tm = Instant::now();
        let (gp, our_white, pop, otb) = (&self.gp, self.our_white, &self.pop, &self.otb);
        let menus: Vec<Menu> = (0..q.len())
            .into_par_iter()
            .map(|k| -> Result<Menu> {
                let (b, l, ccp) = (q[k].board, &legal[k], &child_cp[k]);
                let (v, extra) = if let Some(view) = &self.groups {
                    view.vectors(q[k].key, l)?
                } else {
                    let v = vectors(pop, b, l, rows[k].as_ref())?;
                    let extra = if let Some(extra) = &self.outcomes {
                        ensure!(rows[k].as_ref().is_none_or(|r| r.aux.is_none()), "refusing to override native sidecar");
                        extra.counts.get(&q[k].key).copied().unwrap_or_default()
                    } else {
                        extra_wdb(rows[k].as_ref())
                    };
                    (v, extra)
                };
                let total: f64 = v.games.iter().sum::<f64>() + extra.iter().sum::<u64>() as f64;
                let mut admitted = vec![false; l.len()];
                let mut dubious = vec![false; l.len()];
                let mut best = None;
                let mut cands = 0;
                if q[k].ours {
                    let cs: Vec<Cand> = (0..l.len())
                        .filter(|&i| v.games[i] > 0.)
                        .map(|i| Cand {
                            r: Ref::Edge(i),
                            san: move_code(l[i]) as i64,
                            bare: move_code(l[i]) as i64,
                            eval: if ccp[i].is_nan() { f64::NAN } else { utility(ccp[i], true) },
                            total: v.games[i] as i64,
                            engine: false,
                        })
                        .collect();
                    cands = cs.len() as u16;
                    let own = self.relative_reference.parent(q[k].cp);
                    let (kept, _) = gate_candidates(&cs, None, own, &[], gp, false);
                    let side = |ws: f64| if our_white { ws } else { 1. - ws };
                    let mut top: Option<(f64, i64, usize)> = None;
                    for c in &kept {
                        if let Ref::Edge(i) = c.r {
                            admitted[i] = true;
                            let x = (side(c.eval), c.total, i);
                            if top.is_none_or(|t| (x.0, x.1) > (t.0, t.1)) {
                                top = Some(x);
                            }
                        }
                    }
                    best = top.map(|t| t.2);
                    for i in 0..l.len() {
                        dubious[i] = v.games[i] > 0. && !admitted[i] && !ccp[i].is_nan();
                    }
                }
                // the shares: the population's, or at the opponent's positions the OTB mix (scaled to
                // the share of games that played a move here)
                let shares: Vec<f64> = match otb {
                    Some((src, w, st)) if !q[k].ours => {
                        let o = vectors(src, b, l, otb_rows[k].as_ref())?.games;
                        let moves_t: f64 = v.games.iter().sum();
                        let frac = if total > 0. { moves_t / total } else { 1. };
                        mix_shares(&v.games, &o, *w, *st).into_iter().map(|x| x * frac).collect()
                    }
                    _ => v.games.iter().map(|&g| if total > 0. { g / total } else { 0. }).collect(),
                };
                let moves = (0..l.len())
                    .map(|i| MoveInfo {
                        code: move_code(l[i]),
                        p: shares[i],
                        admitted: admitted[i],
                        dubious: dubious[i],
                        cp: ccp[i],
                        wdb: v.wdb[i],
                    })
                    .collect();
                Ok(Menu { moves, cands, best, extra })
            })
            .collect::<Result<_>>()?;
        self.stats.seconds_menus += tm.elapsed().as_secs_f64();
        self.stats.nodes += q.len() as u64;
        Ok(menus)
    }
}
