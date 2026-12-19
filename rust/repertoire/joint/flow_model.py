"""Policy replay, reach bounds and normalized flow for the joint optimizer.

Use the same board-level choices and state-level flows for the archived
and full-data fits. The JSON-lines constructor loads archived graphs.
The full builder supplies its own arrival data to Game.
"""

from collections import Counter, defaultdict
import heapq
import json
import os
from pathlib import Path
import chess
import numpy as np
from scipy.optimize._highspy import _core as hc  # noqa: F401, re-exported to preferences.py


def say(*msg):
    print(*msg, flush=True)


def vlist(c):
    return ["open", "8" if c == "w" else "10"]


def read(p):
    return json.loads(Path(p).read_bytes())


def put(p, x):
    data = json.dumps(x, ensure_ascii=False, indent=1)
    tmp = Path(p).with_suffix(".partial")
    tmp.write_text(data, encoding="utf8")
    tmp.replace(p)


def ep(b):
    return b.epd(en_passant="xfen")


def policies(path):
    out = {}
    for row in read(path)["moves"]:
        b = chess.Board(row["epd"])
        p = ep(b)
        assert p not in out
        out[p] = b.san(b.parse_san(row["san"]))
    return out


def canon(p):
    return p if p.endswith(" -") else ep(chess.Board(p))


def short(m):
    return m.rstrip("+#")


def less(p, z):
    return {k: v for k, v in p.items() if k in z}


class Game:
    def __init__(self, c):
        self.c = c
        self.cap = int(vlist(c)[1]) / 100
        with Path(os.environ["GRAPH"]).open() as f:
            self.base, self.root, n, t, self.price = json.loads(next(f))
            self.nodes = [None]
            self.index = {}
            self.keys = [None] * (t + 1)
            self.boards = [None] * (t + 1)
            for i, ln in enumerate(f, 1):
                u, d, s, passed, j, stop, opts = json.loads(ln)
                if self.keys[u] is None:
                    p = canon(s)
                    self.keys[u] = p
                    self.index[p] = u
                    self.boards[u] = i
                else:
                    assert self.keys[u] == canon(s)
                self.nodes.append(
                    (
                        u,
                        d,
                        passed,
                        opts[j][0] if j >= 0 else None,
                        stop,
                        {
                            m: (cost, gain, kids, nobs)
                            for m, cost, gain, kids, nobs in opts
                        },
                    )
                )
            assert len(self.nodes) == n + 1 and len(self.index) == t
        self.cache = {}
        self.left = {}
        self.initial = [self.index[ep(chess.Board())]] if c == "w" else self.kids(0, "")
        print("loaded", c, n, t, flush=True)

    def kids(self, u, m):
        key = (u, m)
        if key not in self.cache:
            board = chess.Board(self.keys[u]) if u else chess.Board()
            if m:
                board.push_san(m)
            out = []
            for a in list(board.legal_moves):
                board.push(a)
                q = self.index.get(ep(board))
                board.pop()
                if q:
                    out.append(q)
            self.cache[key] = out
        return self.cache[key]

    def menu(self, u):
        return self.nodes[self.boards[u]][-1]

    def action(self, i, m):
        x = self.nodes[i]
        return x[-1].get(m)

    def readbook(self, path):
        return {self.index[p]: short(m) for p, m in policies(path).items()}

    def save(self, p, path, stamp):
        assert len(p) <= 2000
        checked, fail, peak, _ = self.check(p)
        assert not fail and checked == p.keys()
        rows = []
        for u, m in sorted(p.items()):
            b = chess.Board(self.keys[u])
            rows.append(dict(epd=self.keys[u], san=b.san(b.parse_san(m))))
        put(path, dict(moves=rows, provenance=stamp, peak=peak, fixed=self.score(p)))
        assert self.readbook(path) == p

    def check(self, p):
        # Exhaust legal replies, including below both collection floors. Keep a complete
        # path for each cut, since earlier move choices can make a violation disappear.
        todo = [(u, (), ()) for u in self.initial if u in p]
        reached = set()
        cuts = []
        peak = 0
        visits = 0
        while todo:
            u, h, t = todo.pop()
            reached.add(u)
            m = p[u]
            cost = self.menu(u)[m][0]
            suffix = h[-4:] + (cost,)
            trail = t + (u,)
            win = sum(suffix)
            visits += 1
            peak = max(peak, win)
            if win > self.cap + 1e-12:
                cuts.append(trail)
                continue
            if len(trail) < 15:
                todo.extend((q, suffix, trail) for q in self.kids(u, m) if q in p)
        return reached, cuts, peak, visits

    def score(self, p, details=False):
        # Sum the root-weighted improvements over the board's stop value.
        value = self.base
        mass = Counter()
        front = Counter()
        credits = Counter()
        known = set()
        todo = list(self.root)
        while todo:
            i, r = todo.pop()
            if r <= 0.0:
                continue
            u, d, ok, lock, stop, opts = self.nodes[i]
            if u not in p:
                if details:
                    front[i] += r
                continue
            m = p[u]
            if m not in opts:
                continue
            _, g, kids, _ = opts[m]
            value += r * g
            if details:
                mass[i] += r
                credits[u] += r * g
                known.add(u)
            todo.extend((k, r * w) for k, w in kids)
        if details:
            return value, mass, front, credits, known
        return value

    def fill(self, p, mode, limit=2000):
        p = p.copy()
        ban = set()
        for it in range(28):
            if len(p) >= limit:
                break
            val, _, f, _, _ = self.score(p, True)
            scores = Counter()
            for i, r in f.items():
                u, d, ok, lock, s, opts = self.nodes[i]
                if mode in ("lock", "screen") and not ok:
                    continue
                for m, (_, g, kids, _) in opts.items():
                    if mode == "lock" and m != lock:
                        continue
                    if (u, m) not in ban:
                        scores[u, m] += r * g
            add = {}
            for (u, m), gain in scores.most_common():
                if gain <= 0.0 or len(p) + len(add) >= limit:
                    break
                if u not in add:
                    add[u] = m
            if not add:
                break
            trial = {**p, **add}
            for k in range(36):
                _, cuts, _, _ = self.check(trial)
                if not cuts:
                    break
                for trail in cuts:
                    q = next(q for q in reversed(trail) if q in add)
                    ban.add((q, add[q]))
                    trial.pop(q, None)
            if self.score(trial) > val + 1e-13:
                p = trial
            else:
                ban.update(add.items())
        return p


class Flow:
    def __init__(self, g, pool, roots=None, scope=None):
        self.g = g
        self.roots = g.root if roots is None else roots
        self.scope = scope
        # Per-node upper bound from summing over predecessors. Mutually exclusive
        # actions of one predecessor contribute only the largest weight.
        up = Counter()
        active = {}
        nodes = set()

        def inside(i):
            return (scope is None or i in scope) and g.nodes[i][0] in pool

        for i, w in self.roots:
            if inside(i):
                up[i] += w
                nodes.add(i)
        queue = list(nodes)
        heapq.heapify(queue)
        while queue:
            i = heapq.heappop(queue)
            u, d, ok, lock, s, opts = g.nodes[i]
            ms = sorted(set(opts) & set(pool[u]))
            if not ms:
                continue
            active[i] = ms
            weights = Counter()
            for m in ms:
                for j, w in opts[m][2]:
                    if w > 0 and inside(j):
                        weights[j] = max(weights[j], w)
            for j, w in weights.items():
                if j not in nodes:
                    heapq.heappush(queue, j)
                    nodes.add(j)
                up[j] += up[i] * w
        self.active = active
        self.up = up
        self.x = {}
        self.obj = []
        self.rows = []
        self.lo = []
        self.hi = []

        def var(profit=0.0):
            k = len(self.obj)
            self.obj.append(-profit * 1000000.0)
            return k

        for i, ms in active.items():
            u = g.nodes[i][0]
            for m in ms:
                if (u, m) not in self.x:
                    self.x[u, m] = var()

        def row(pairs, lo=-np.inf, hi=0.0):
            self.rows.append(pairs)
            self.lo.append(lo)
            self.hi.append(hi)

        for u in {k[0] for k in self.x}:
            xx = [(self.x[u, m], 1.0) for m in pool[u] if (u, m) in self.x]
            if len(xx) > 1:
                row(xx, hi=1.0)
        self.reach = {i: var() for i in active}
        arrivals = {i: [(k, -1.0)] for i, k in self.reach.items()}
        src = Counter()
        for i, w in self.roots:
            src[i] += w
        self.f = {}
        for i, ms in active.items():
            u, d, ok, lock, s, opts = g.nodes[i]
            r = self.reach[i]
            edges = []
            for m in ms:
                x = self.x[u, m]
                cost, gain, kids, n = opts[m]
                f = var(up[i] * gain)
                self.f[i, m] = f
                edges.append((f, 1.0))
                row([(f, 1.0), (x, -1.0)])
                row([(r, 1.0), (x, 1.0), (f, -1.0)], hi=1.0)
                for j, w in kids:
                    if j in active:
                        arrivals[j].append((f, w * up[i] / up[j]))
            row([*edges, (r, -1.0)])
        for i, v in arrivals.items():
            row(v, -src[i] / up[i], -src[i] / up[i])
        self.size = len(self.obj)
        self.integrality = np.zeros(self.size, dtype=np.uint8)
        self.integrality[: len(self.x)] = 1
        self.mask = defaultdict(set)
        for u, m in self.x:
            self.mask[u].add(m)

    def bound(self, p):
        todo = list(self.roots)
        sum1 = 0.0
        seen = set()
        while todo:
            i, w = todo.pop()
            if i not in self.active:
                continue
            u, d, ok, lock, s, opts = self.g.nodes[i]
            if p.get(u) not in self.active[i]:
                continue
            seen.add(u)
            cost, gain, kids, _ = opts[p[u]]
            sum1 += w * gain
            todo.extend((j, q * w) for j, q in kids)
        return sum1, less(p, seen)


def allcuts(g, mask):
    todo = [(q, (), ()) for q in g.initial if q in mask]
    cuts = set()
    it = 0
    while todo and it < 200000 and len(cuts) < 5000:
        u, trail, h = todo.pop()
        it += 1
        live = dict(trail)
        for m in sorted(mask[u]):
            if u in live and live[u] != m:
                continue
            t = trail + ((u, m),)
            h2 = h[-4:] + (g.menu(u)[m][0],)
            if sum(h2) > g.cap + 1e-12:
                cuts.add(tuple(sorted(set(t))))
                continue
            if len(t) < 15:
                todo.extend((k, t, h2) for k in g.kids(u, m) if k in mask)
    print("precheck", it, len(cuts), len(todo), flush=True)
    return cuts


def sharpen(flow):
    # Tight per-node probabilities. For a single target solve the backward
    # reach objective while allowing a different decision at every ply.
    g = flow.g
    parents = defaultdict(list)
    roots = Counter()
    for i, w in flow.roots:
        roots[i] += w
    for i, ms in flow.active.items():
        for m in ms:
            for j, w in g.nodes[i][-1][m][2]:
                if j in flow.active and w > 0:
                    parents[j].append((i, m, w))
    updated = Counter()
    tight = []
    for j in flow.active:
        ps = parents[j]
        if not ps:
            updated[j] = roots[j]
            continue
        if len(ps) == 1:
            i, m, w = ps[0]
            updated[j] = roots[j] + w * updated[i]
            continue
        current = {j: 1.0}
        vals = defaultdict(Counter)
        prior = set([j])
        bell = 0.0
        import heapq

        queue = [-j]
        while queue:
            k = -heapq.heappop(queue)
            if k != j:
                current[k] = max(vals[k].values())
            bell += current[k] * roots[k]
            for i, m, w in parents[k]:
                assert i < k
                if i not in prior:
                    prior.add(i)
                    heapq.heappush(queue, -i)
                vals[i][m] += w * current[k]
        updated[j] = bell
        for k, c in vals.items():
            if len(flow.active[k]) < 2 or current[k] * updated[k] < 0.15 * bell:
                continue
            # Reaching j is bounded by unspent probability potential.
            terms = []
            for m in flow.active[k]:
                v = (current[k] - c[m]) * updated[k] / bell
                if v > 1e-6:
                    terms.append((flow.f[k, m], v))
            if terms:
                tight.append((j, terms))
    assert all(0 < updated[i] <= flow.up[i] + 1e-8 for i in flow.active)
    ratio = {i: updated[i] / flow.up[i] for i in flow.active}
    # Replace mass conservation equations in the order used by Flow.
    assert all(
        row[0] == (flow.reach[i], -1.0)
        for row, i in zip(flow.rows[-len(flow.active) :], flow.active)
    )
    src = {v: i for (i, m), v in flow.f.items()}
    for k, i in enumerate(flow.active, -len(flow.active)):
        flow.rows[k] = [flow.rows[k][0]] + [
            (v, w * ratio[src[v]] / ratio[i]) for v, w in flow.rows[k][1:]
        ]
        flow.lo[k] /= ratio[i]
        flow.hi[k] /= ratio[i]
    for v, i in src.items():
        flow.obj[v] *= ratio[i]
    flow.up = updated
    for i, terms in tight:
        flow.rows.append([(flow.reach[i], 1.0), *terms])
        flow.hi.append(1.0)
        flow.lo.append(-np.inf)
    say(
        "probability",
        len(ratio),
        sum(v < 0.99999 for v in ratio.values()),
        min(ratio.values()),
        len(tight),
    )
    return flow


class Compact:
    def __init__(self, flow):
        self.__dict__.update(flow.__dict__)
        self.bound = flow.bound
        self.forbidden = set()
        self.var = {}
        g = flow.g

        def row(terms, hi):
            self.rows.append(terms)
            self.hi.append(hi)
            self.lo.append(-np.inf)

        inputs = defaultdict(Counter)
        prev = defaultdict(set)
        roots = set()
        origins = Counter()
        for i, w in flow.roots:
            if w > 0 and i in flow.active:
                roots.add(g.nodes[i][0])
                origins[i] += 1
        support = Counter()
        for i, ms in flow.active.items():
            u, d, ok, l, s, opts = g.nodes[i]
            for m in ms:
                support[u, m] += origins[i]
                for j, w in opts[m][2]:
                    if w > 0 and j in flow.active:
                        origins[j] += origins[i]
                        prev[g.nodes[j][0]].add(self.x[u, m])
                        inputs[j][self.f[i, m]] += w * self.up[i] / self.up[j]
        for u, ms in self.mask.items():
            if u not in roots:
                row(
                    [(self.x[u, m], 1.0) for m in sorted(ms)]
                    + [(k, -1.0) for k in sorted(prev[u])],
                    0.0,
                )
        for i, ms in flow.active.items():
            u = g.nodes[i][0]
            r = self.reach[i]
            mix = inputs[i]
            for m in ms:
                x = self.x[u, m]
                v = self.f[i, m]
                if support[u, m] == 1:
                    row([(x, 1.0), (v, -1.0)], 0.0)
                elif len(mix) >= 2:
                    for k, a in mix.most_common(3):
                        if a < 0.005:
                            continue
                        row([(v, 1.0), (r, -1.0), (x, -a), (k, a)], 0.0)
                        row([(k, a), (x, a), (v, -1.0)], a)

    def cuts(self, ts):
        return ts
