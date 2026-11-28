"""Weak-us stop model for the budget DP (2026-10-18): out of book, WE play like a
weaker population while the opponents still play like the pool.

budget_core's default stop value (leaf_node_value) is the pool's own results from
a position: once the book ends we play on like the pool (1800+), scored by how the
pool's games went. Here, from an our-turn position x that is out of book:

    W(x)  = sum over our moves m of q_weak(m | x) * R1(x_m)
    R1(y) = sum over replies r of p_pool(r | y) * E(y_r)

q_weak comes from a weaker pool (e.g. Blitz/Rapid/Classical games with mean Elo
1000-1799, pool_from_book bands 1000..1600), p_pool from the main pool, and E is the
engine eval through the uniform Lichess curve, our perspective (fitted curves were tried and
lost to it, 2026-10-20; the option went 2026-11-12). One full move of
play-out (our weak move, their reply), then the engine: the depth that keeps the
per-position cost to a pair of joins, since a book can leave millions of positions.

Every out-of-book valuation in the DP must use the same model, or the DP is biased
toward whichever place the book can end that the cheaper model flatters (e.g. ending
right after our move, valued by the engine, versus at our turn, valued after a weak
move). So the DP gets two functions:

    W(x)  for an our-turn position x out of book (stop values; opponent replies
          that leave the subgraph or fall under the share floor)
    R(y)  = sum over replies r of p_pool(r | y) * W(y_r), for an opponent-turn
          position y reached by our book's LAST move (the book ends after it)

Fallbacks, each counted: fewer than `min_weak` weak games at x -> the main pool's
move frequencies; no recorded replies at y_m -> E(y_m); nothing evaluable -> E(x);
nothing at all -> no entry (the caller keeps its default value). Moves and replies
under `min_share` are dropped and the rest renormalised.
"""
from __future__ import annotations

import math
import time
from collections import Counter

import numpy as np
import polars as pl
import pyarrow as pa

from consumer_keys import PAIR
from duck_compat import duck_pl
from stage3_backwards_induction import LICHESS_CP_SCALE

MISSING = -32768
# A manifest fetch reads this many buckets at a time (one thread each, up to CHESS_FETCH_THREADS) and
# reduces them before reading more, so memory follows a batch, not the request.
WEAK_FETCH_BUCKETS = 32
# ... and uses DuckDB's native reader on a file once half its row groups are selected (a stop-position
# request selects ~99% of every adult bucket's groups: 0.5 s a bucket native, 5 s through Python).
WEAK_NATIVE_SHARE = 0.5


def _release():
    import gc
    gc.collect()
    pa.default_memory_pool().release_unused()


def uniform_score(cp_us):
    """The referee's uniform utility: cp from our view, clipped to +-EVAL_CLIP, through the Lichess
    curve. The one definition: convertibility_eval scores leaves with it and a sampled build values
    its horizon positions with it, so builder and referee agree there."""
    return 1 / (1 + np.exp(-LICHESS_CP_SCALE * np.clip(cp_us, -EVAL_CLIP, EVAL_CLIP)))
EVAL_CLIP = 1000          # fit_eval_curve.CLIP: the fitted curves' cp domain


def _edges(con, path: str, keys: np.ndarray, name: str, positions=None, log=None) -> pl.DataFrame:
    """(parent, child, n) for every recorded move out of `keys`, summed over rows."""
    if not len(keys):
        return pl.DataFrame(schema={"parent": pl.Int64, "child": pl.Int64, "n": pl.Float64})
    if path.endswith(".json"):
        # A published manifest (partitioned adult pool, compact count pool): fetched by full key
        # through the maintained reader, never scanned whole. Same rows as the single-file query.
        if positions is None:
            raise ValueError(f"{path}: a pool manifest needs full-key positions")
        from sweep.keyed_parquet import KeyedParquet
        requested = positions.external(pl.Series("h", np.unique(keys), dtype=pl.Int64)).to_list()
        # Bucket batches, each reduced to (parent, child, n) before the next is read: a parent's rows
        # all lie in its own bucket, so the sums are the whole request's. Only the three columns the
        # model reads, through DuckDB's own reader wherever most of a file is selected (27-28 Nov
        # 2026: the full-row Python-batch path held 31 GB and ran ~1 core for 4.7 h on one fetch).
        by_bucket: dict[int, list] = {}
        for k in requested:
            by_bucket.setdefault(k["lo"] % 512, []).append(k)
        order = sorted(by_bucket)
        parts = []
        # A fresh database per batch, with the caller's settings. One database slows with every
        # batch it reads (28 Nov 2026, 32-bucket batches of the weak pool: 10, 14, 19, 26, 35, 46 s
        # on one connection; 10 s each on a new one), and the builder's carries all its collection.
        import duckdb
        threads, memory, temp = con.execute("SELECT current_setting('threads'), current_setting('memory_limit'), "
                                            "current_setting('temp_directory')").fetchone()

        def fresh_db():
            db = duckdb.connect()
            db.execute(f"SET threads={int(threads)}; SET memory_limit='{memory}'")
            if temp:
                db.execute(f"SET temp_directory='{temp}'")
            return db
        reader = KeyedParquet(path, "parent_hash")
        t0 = time.time()
        try:
            for i in range(0, len(order), WEAK_FETCH_BUCKETS):
                ks = [k for b in order[i:i + WEAK_FETCH_BUCKETS] for k in by_bucket[b]]
                fresh = fresh_db()
                try:
                    rows = reader.fetch(fresh, ks, columns=("parent_hash", "child_hash", "total"),
                                        native_share=WEAK_NATIVE_SHARE)
                finally:
                    fresh.close()
                parts.append(rows.filter(pl.col("child_hash").is_not_null())
                             .group_by(pl.col("parent_hash").alias("parent"), pl.col("child_hash").alias("child"))
                             .agg(pl.col("total").sum().alias("n")))
                del rows
                _release()
                if log is not None:
                    done = min(i + WEAK_FETCH_BUCKETS, len(order))
                    log(f"    {name}: {done}/{len(order)} buckets, {len(ks):,} keys in the last batch, "
                        f"{time.time() - t0:,.0f}s")
        finally:
            close = getattr(reader, "close", None)
            if close:
                close()
        df = (pl.concat(parts) if parts else
              pl.DataFrame(schema={"parent": PAIR, "child": PAIR, "n": pl.Int64}))
        df = df.with_columns(pl.col("n").cast(pl.Float64)).sort("parent", "child")
        return positions.encode(df, "parent", "child")
    if positions is None:
        con.register(name, pa.table({"h": pa.array(np.unique(keys), pa.int64())}))
    else:
        positions.register(con, name, np.unique(keys))
    df = duck_pl(con, f"""
        SELECT s.parent_hash AS parent, s.child_hash AS child,
               SUM(s.total)::DOUBLE AS n
        FROM read_parquet('{path}') s JOIN {name} k ON k.h = s.parent_hash
        WHERE s.child_hash IS NOT NULL
        GROUP BY 1, 2
    """)
    con.unregister(name)
    # a fixed row order: the per-parent float sums below run in it (DuckDB's join
    # order varies run to run, and with it their last bits)
    df = df.sort("parent", "child")
    return positions.encode(df, "parent", "child") if positions is not None else df


def _shares(df: pl.DataFrame, min_share: float) -> pl.DataFrame:
    """Normalise n into p per parent, drop p < min_share, renormalise."""
    if not df.height:
        return df.with_columns(pl.lit(0.0).alias("p"))
    df = df.with_columns((pl.col("n") / pl.col("n").sum().over("parent")).alias("p"))
    df = df.filter(pl.col("p") >= min_share)
    return df.with_columns((pl.col("p") / pl.col("p").sum().over("parent")).alias("p"))


class EvalSource:
    """hash array -> our-perspective expected score (NaN where unevaluated), through the
    uniform Lichess curve, which is symmetric: whose turn it is does not matter."""

    def __init__(self, our_white: bool, lookup=None,
                 boundary: bool = False, fills: dict | None = None, overrides: dict | None = None):
        """boundary: the referee's value at a horizon position (uniform_score, and a stored
        Stockfish eval from fills, hash -> cp from White's view, where the arrays have none).
        Off, the weak stop model's values exactly as before."""
        self.boundary, self.fills = boundary, fills or {}
        self.overrides = overrides or {}
        if lookup is None:
            from eval_arrays import lookup_evals, open_eval_arrays
            mm = open_eval_arrays()
            lookup = lambda keys: lookup_evals(keys, *mm)  # noqa: E731
        self._lookup, self.our_white = lookup, our_white

    def __call__(self, keys: np.ndarray) -> np.ndarray:
        cp = np.asarray(self._lookup(np.asarray(keys, dtype=np.int64)))
        if self.overrides:
            cp = np.fromiter((self.overrides.get(int(h), c) for h, c in zip(keys, cp)),
                             dtype=cp.dtype, count=len(cp))
        if self.boundary:
            keys = np.asarray(keys, dtype=np.int64)
            c = cp.astype(np.float64)
            c[cp == MISSING] = np.nan
            for i in np.nonzero(np.isnan(c))[0]:
                f = self.fills.get(int(keys[i]))
                if f is not None:
                    c[i] = f
            return uniform_score(c if self.our_white else -c)      # NaN stays NaN
        es = 1.0 / (1.0 + np.exp(-LICHESS_CP_SCALE * cp.astype(np.float64)))
        es = np.where(cp == MISSING, np.nan, es)
        return es if self.our_white else np.where(np.isnan(es), np.nan, 1.0 - es)


def weak_stop_values(con, x_hashes, y_hashes, *, pool: str, weak_pool: str,
                     evals: EvalSource, min_weak: float = 20.0,
                     min_share: float = 0.01, log=print, positions=None, engine_only=None
                     ) -> tuple[dict[int, float], dict[int, float], Counter]:
    """W for our-turn positions `x_hashes`, R for opponent-turn `y_hashes`.
    engine_only: our-turn positions valued at their engine eval E(x) without walking a weak move
    (no entry where there is no eval, as when a walk finds nothing): the builder's
    --weak-stop-unrecorded engine passes the positions reached only by opponent replies the outcome
    pool never recorded. None (the default) walks every position, exactly as before.
    Returns (W, R, counts)."""
    counts: Counter = Counter()
    pool, weak_pool = pool.replace("\\", "/"), weak_pool.replace("\\", "/")
    y = np.unique(np.asarray(list(y_hashes), dtype=np.int64))
    # R(y) needs W at y's replies, so those join the x set first
    py = _shares(_edges(con, pool, y, "_ky", positions, log), min_share)
    x = np.unique(np.concatenate([np.asarray(list(x_hashes), dtype=np.int64),
                                  py["child"].to_numpy() if py.height else
                                  np.empty(0, np.int64)]))
    log(f"  weak stop: {len(x):,} our-turn and {len(y):,} opponent-turn positions")
    unrecorded = np.empty(0, np.int64)
    if engine_only is not None:
        held = np.isin(x, np.asarray(engine_only, dtype=np.int64))
        x, unrecorded = x[~held], x[held]
        log(f"  weak stop: {len(unrecorded):,} of them reached only by unrecorded replies, valued at "
            f"their engine eval")

    # our moves: the weak pool where it has >= min_weak games, else the main pool
    qw = _edges(con, weak_pool, x, "_kxw", positions, log)
    wt = qw.group_by("parent").agg(pl.col("n").sum().alias("tot"))
    ok = set(wt.filter(pl.col("tot") >= min_weak)["parent"].to_list())
    counts["x_weak"] = len(ok)
    fb = np.array([h for h in x.tolist() if h not in ok], dtype=np.int64)
    counts["x_fallback_pool"] = len(fb)
    q = pl.concat([qw.filter(pl.col("parent").is_in(list(ok))),
                   _edges(con, pool, fb, "_kxp", positions, log)])
    q = _shares(q, min_share)

    # their replies after each of our moves, then the engine
    m = q["child"].unique().to_numpy() if q.height else np.empty(0, np.int64)
    pr = _shares(_edges(con, pool, m, "_km", positions, log), min_share)
    if pr.height:
        pr = pr.with_columns(pl.Series("e", evals(pr["child"].to_numpy())))
        r1 = (pr.filter(pl.col("e").is_not_nan())
              .group_by("parent").agg(((pl.col("p") * pl.col("e")).sum()
                                       / pl.col("p").sum()).alias("r1")))
    else:
        r1 = pl.DataFrame(schema={"parent": pl.Int64, "r1": pl.Float64})
    em = pl.DataFrame({"child": m, "e_m": evals(m)})
    q = (q.join(r1.rename({"parent": "child"}), on="child", how="left")
          .join(em, on="child", how="left")
          .with_columns(pl.when(pl.col("r1").is_not_null()).then(pl.col("r1"))
                        .otherwise(pl.col("e_m")).alias("v")))
    counts["moves_engine_only"] = int(q.filter(pl.col("r1").is_null()
                                               & pl.col("e_m").is_not_nan()).height)
    wq = (q.filter(pl.col("v").is_not_null() & pl.col("v").is_not_nan())
           .group_by("parent").agg(((pl.col("p") * pl.col("v")).sum()
                                    / pl.col("p").sum()).alias("w")))
    W = dict(zip(wq["parent"].to_list(), wq["w"].to_list()))
    counts["x_walked"] = len(W)
    rest = np.array([h for h in x.tolist() if h not in W], dtype=np.int64)
    if len(rest):
        for h, e in zip(rest.tolist(), evals(rest).tolist()):
            if not math.isnan(e):
                W[h] = e
                counts["x_engine_only"] += 1
            else:
                counts["x_none"] += 1
    if engine_only is not None:
        counts["x_unrecorded_engine"] = counts["x_unrecorded_none"] = 0
        for h, e in zip(unrecorded.tolist(), evals(unrecorded).tolist() if len(unrecorded) else []):
            if math.isnan(e):
                counts["x_unrecorded_none"] += 1
            else:
                W[h] = e
                counts["x_unrecorded_engine"] += 1

    # R(y): their reply, then W
    R: dict[int, float] = {}
    if py.height:
        py = py.with_columns(pl.col("child").replace_strict(W, default=None,
                                                            return_dtype=pl.Float64)
                             .alias("w"))
        ry = (py.filter(pl.col("w").is_not_null())
                .group_by("parent").agg(((pl.col("p") * pl.col("w")).sum()
                                         / pl.col("p").sum()).alias("r")))
        R = dict(zip(ry["parent"].to_list(), ry["r"].to_list()))
    counts["y_walked"] = len(R)
    rest = np.array([h for h in y.tolist() if h not in R], dtype=np.int64)
    if len(rest):
        for h, e in zip(rest.tolist(), evals(rest).tolist()):
            if not math.isnan(e):
                R[h] = e
                counts["y_engine_only"] += 1
            else:
                counts["y_none"] += 1
    return W, R, counts
