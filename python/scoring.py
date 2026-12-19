from __future__ import annotations
from collections import Counter, defaultdict, deque
from pathlib import Path
import math
import numpy as np
import polars as pl
LICHESS_CP_SCALE = 0.00368208

def smoothed_score(empirical: float, n: int, prior: float, k: float) -> float:
    """Beta-Binomial posterior mean: (k * prior + empirical * n) / (k + n)."""
    return (k * prior + empirical * n) / (k + n)

def cp_to_expected_score(cp: int) -> float:
    """Convert centipawns to expected white score using the Lichess sigmoid.

    At cp=0: 0.500,  cp=100: 0.591,  cp=300: 0.751,  cp=10000 (mate): ~1.0.
    """
    return 1.0 / (1.0 + math.exp(-LICHESS_CP_SCALE * cp))

def _es_expr(col: str = "eval_cp") -> pl.Expr:
    """cp -> expected White score (= cp_to_expected_score) as the ONE Polars expression every
    eval path uses: its float64 values are what eval_lookup holds."""
    return 1.0 / (1.0 + (-LICHESS_CP_SCALE * pl.col(col)).exp())

def forcingness(
    opp_moves: list[dict],
    k_f:      float = 200.0,
    baseline: float = 0.30,
) -> float:
    """Concentration of opponent's empirical reply distribution at a position,
    Bayesian-smoothed against small-sample bias.

    Raw Simpson's index = sum(p_i^2) with p_i = total_i / sum(total). Range [0, 1]:
      1.0 = forced (single reply); 0.5 = two equal replies; 1/N = N equal.

    Sample-size bias: with few observations, even a genuinely-uniform position
    looks concentrated (Simpson=1.0 is automatic when only one reply has been
    seen). To avoid the forcing bonus chasing data sparsity, we shrink toward
    `baseline` with pseudocount `k_f`:

        smoothed = (k_f * baseline + raw_simpson * N) / (k_f + N)

    where N is the total number of replies in the data. Defaults: k_f=200,
    baseline=0.30 (a typical opening-position forcingness). Pass k_f=0 to
    disable smoothing.
    """
    if not opp_moves:
        return baseline
    n = sum(m["total"] for m in opp_moves)
    if n == 0:
        return baseline
    raw_simpson = sum((m["total"] / n) ** 2 for m in opp_moves)
    return (k_f * baseline + raw_simpson * n) / (k_f + n)

def effective_eval_weight(ew_max: float, ew_min: float, k: float, n: int) -> float:
    """Dynamic eval weight that decreases with sample size, floored at ew_min.

    Formula:  ew_min + (ew_max - ew_min) * k / (k + n)

    At n=0:    returns ew_max  (full Stockfish trust for unseen positions)
    At n→∞:    returns ew_min  (floor, never drops below this)
    At n=k:    returns (ew_min + ew_max) / 2  (half-life)

    When ew_max <= 0 or k <= 0, returns ew_max (disabled / fixed-weight mode).
    When ew_min >= ew_max, returns ew_max (no dynamic range).
    """
    if ew_max <= 0 or k <= 0 or ew_min >= ew_max:
        return ew_max
    return ew_min + (ew_max - ew_min) * k / (k + n)

def aux_term_reasons(aux_path) -> str:
    """How an aux sidecar split its terminations, from `<aux>.meta.json`.

    'split' (build_pooled_stats: normal / flag / other by Termination header) is
    the default when there is no meta. 'pooled' (pool_from_book: the move flows
    carry no reason, so the whole ended mass sits in term_other_*) is what
    check_aux_term_flags refuses to drop flags from. An unreadable meta raises:
    guessing 'split' there would defeat the guard."""
    import json
    meta = Path(str(aux_path) + ".meta.json")
    if not meta.exists():
        return "split"
    try:
        return str(json.loads(meta.read_text(encoding="utf-8"))
                   .get("term_reasons", "split"))
    except (OSError, ValueError) as e:
        raise ValueError(f"aux meta {meta} is unreadable ({e}); cannot tell whether "
                         f"its termination reasons are pooled") from e

def check_aux_term_flags(aux_path, term_flags: bool) -> None:
    """Raise when time-forfeit flags are to be EXCLUDED from a sidecar whose
    reasons are pooled. Dropping term_flag_* there drops nothing (it is all 0;
    the flags sit inside term_other_*), so the exclusion would silently not
    happen. Shared by Stage 3's loader and budget_core.load_aux_rows."""
    if not term_flags and aux_term_reasons(aux_path) == "pooled":
        raise ValueError(
            f"{aux_path}: its aux meta says term_reasons='pooled' (time forfeits are "
            f"pooled into term_other_*), so excluding term flags "
            f"(--no-aux-term-flags / term_flags=False) would drop nothing. "
            f"Keep the flags in, or use a sidecar with split reasons.")

def aux_opp_mix(term_tot: float, term_sum: float,
                oth_tot: float, oth_sum: float,
                oth_eval: float, oth_cov: float,
                hor_tot: float, hor_sum: float,
                hor_eval: float | None,
                eval_weight: float, eval_weight_min: float = 0.0,
                eval_weight_k: float = 0.0,
                horizon_mode: str = "empirical",
                cov_blend: bool = False) -> tuple[float, float]:
    """WHITE-SCORE (numerator, denominator) one position's aux buckets add to an
    OPPONENT node's mean. Callers in other perspectives flip with `den - num`,
    which is exact because the mix is linear in the bucket sums.

    SHARED BY BOTH ENGINES (2026-09-04). Stage 3 and budget_core each grew their
    own copy and they had drifted: the budget builder used the OTHER bucket's raw
    empirical score while Stage 3 blended `other_eval_mean` at a coverage-weighted
    eval weight. That is a difference in the objective being optimised, not in
    budget allocation, so the four-arm comparison was partly measuring it. One
    implementation, imported by both.

    The three buckets are NOT interchangeable and are deliberately valued by
    different rules:
      term     the game ended here. A finished game's result is a fact, so it
               enters at its empirical score with no engine opinion at all.
      other    replies pruned under min_games. Their outcomes ARE observed but
               their continuations are not, so the engine gets a say -- weighted
               by n_eff = oth_tot * oth_cov, the eval-COVERED mass, because
               `other_eval_mean` only describes the edges the eval DB knows.
               Passing the whole bucket would claim the engine's opinion rests on
               1/cov times the evidence it has, and would be most wrong on
               exactly the thin lines this bucket exists to describe.
      horizon  the extract's ply cap cut the game off. The OUTCOME is observed
               and only the path is missing, so 'empirical' (the default) trusts
               it; 'eval' substitutes the node's own engine score.

    A NaN `oth_eval` means no eval-covered child, and must fall back to the
    empirical mean rather than read as 0.0 (dead lost).

    COVERAGE, legacy vs cov_blend (--other-cov-blend, 2026-10-08). The legacy
    rule above passes n_eff = oth_tot * oth_cov to effective_eval_weight -- but
    that function's `n` is EMPIRICAL evidence (more games -> LESS engine weight),
    so thinner coverage RAISES the engine's share: the less of the bucket
    `other_eval_mean` describes, the more it is trusted. And under the canonical
    fixed weight (eval_weight_k 0) coverage is ignored outright: a 1%-covered
    bucket gets the full weight over all its games. cov_blend applies the engine
    only to the share it describes:
        v_o = emp_o + oth_cov * w_o * (oth_eval - emp_o),  w_o at n = oth_tot
    (uncovered mass has no engine opinion, so it stays empirical). Identical to
    legacy at full coverage with k = 0.
    """
    num = den = 0.0
    if term_tot:
        num += term_sum          # a finished game's result is a fact
        den += term_tot
    if oth_tot:
        emp_o = oth_sum / oth_tot
        if oth_eval == oth_eval and eval_weight > 0 and cov_blend:
            w_o = effective_eval_weight(eval_weight, eval_weight_min,
                                        eval_weight_k, oth_tot)
            v_o = emp_o + oth_cov * w_o * (oth_eval - emp_o)
        elif oth_eval == oth_eval and eval_weight > 0:      # not NaN
            n_eff = oth_tot * oth_cov
            w_o = effective_eval_weight(eval_weight, eval_weight_min,
                                        eval_weight_k, n_eff)
            v_o = (1.0 - w_o) * emp_o + w_o * oth_eval
        else:
            v_o = emp_o
        num += v_o * oth_tot
        den += oth_tot
    if hor_tot:
        if horizon_mode == "eval" and hor_eval is not None:
            v_h = hor_eval
        else:
            v_h = hor_sum / hor_tot
        num += v_h * hor_tot
        den += hor_tot
    return num, den

def aux_our_blend(value: float, cont_mass: float, crack_mass: float,
                  win_score: float) -> float:
    """Fold opponent collapses BEFORE our move into an our-node's value.

    A game ending after Black replies ends at a White-to-move position, so it lands on
    one of OUR nodes. The node's value is otherwise purely prescriptive -- "what
    our book gets from here" -- which is right for the games that continued, but
    some fraction of arrivals never gave us a move to play at all. Those are ours.

    Unit-agnostic: pass `win_score` in the caller's convention (1.0 for a White
    book in white-score units, 0.0 for a Black one, always 1.0 for engines that
    work in our-perspective units).

    cont_mass IS THE WHOLE CONTINUING POPULATION, not just the surviving edges
    (corrected 2026-09-04, found by external review). Stage 3 used to pass only
    the sum of surviving outgoing edges, which omits games that continued through
    below-floor OTHER moves and through the extract's horizon. Our policy
    replaces those games' historical move choices, but it does not make them stop
    arriving, so leaving them out shrinks the denominator and over-weights the
    resignations -- worst precisely at thin nodes, where the surviving edges are
    the smallest share of arrivals. With 100 surviving continuations, 900 OTHER
    continuations and 100 collapses against a prepared value of 0.6, the old
    denominator gave 0.8 where the arrival-weighted answer is
    (1000*0.6 + 100)/1100 = 0.63636.

    Non-crack terminations (our-node losses and draws) are deliberately NOT in
    either term: a game we lost with us to move ABANDONED the book, and charging
    the recipe for a resignation it never recommended would be worse than
    dropping it. That is a modelling choice, and a stated one -- see the loader.
    """
    total = cont_mass + crack_mass
    if crack_mass <= 0.0 or total <= 0.0:
        return value
    return (value * cont_mass + win_score * crack_mass) / total

def _tarjan_sccs(nodes: set[int], succ: dict[int, list[int]]) -> list[list[int]]:
    """Iterative Tarjan over the subgraph induced by `nodes` (successors already
    restricted to `nodes` by the caller). Returns strongly connected components in
    REVERSE TOPOLOGICAL order of the condensation — every SCC reachable from S is
    emitted before S — which is exactly the children-first processing order the
    backwards induction needs. Explicit (node, child_index) stack frames: the
    input can be millions of nodes, so recursion is not an option."""
    index: dict[int, int] = {}
    low: dict[int, int] = {}
    on_stack: set[int] = set()
    stack: list[int] = []
    sccs: list[list[int]] = []
    counter = 0
    for root in nodes:
        if root in index:
            continue
        work = [(root, 0)]
        while work:
            node, ci = work[-1]
            if ci == 0:
                index[node] = low[node] = counter
                counter += 1
                stack.append(node)
                on_stack.add(node)
            kids = succ.get(node, ())
            advanced = False
            while ci < len(kids):
                ch = kids[ci]
                ci += 1
                if ch not in index:
                    work[-1] = (node, ci)
                    work.append((ch, 0))
                    advanced = True
                    break
                if ch in on_stack:
                    low[node] = min(low[node], index[ch])
            if advanced:
                continue
            work.pop()
            if low[node] == index[node]:
                scc = []
                while True:
                    w = stack.pop()
                    on_stack.discard(w)
                    scc.append(w)
                    if w == node:
                        break
                sccs.append(scc)
            if work:
                parent = work[-1][0]
                low[parent] = min(low[parent], low[node])
    return sccs

def child_of(epd: str, san: str) -> int | None:
    """Hash after playing `san` from `epd`, for moves absent from the pool.

    Stage 3 can select an ENGINE-AUGMENTED move that no pooled game ever played,
    so the sharp book's best_move is not always one of the stats edges. Dropping
    those nodes would silently prune the book exactly where it is most original.
    """
    import chess

    from zobrist import IncrementalZobrist, zobrist_int64
    try:
        b = chess.Board(epd + " 0 1") if len(epd.split()) == 4 else chess.Board(epd)
        h = IncrementalZobrist(b)
        h.push_move(b, b.parse_san(san))
        return h.current(b)
    except Exception:                                             # noqa: BLE001
        return None
