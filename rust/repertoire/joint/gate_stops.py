"""Apply training exit adjustments before building the joint flow model.

Each physical board still has a single prescription. Only the flow state
is split, since its exit menu depends on the previous four concessions.
"""
from bisect import bisect_right
from collections import defaultdict
import json
from math import isfinite

EPS = 1e-12


def adjustment(tiers, room):
    # (minimum cost, delta) in increasing order, inclusive at a gate.
    i = bisect_right(tiers, (room + EPS, float("inf")))
    if i == 0:
        raise ValueError("Missing best-move exit tier or invalid path")
    return tiers[i-1][1]


def load(g, folder, idx):
    tables = {}
    with (folder / "exit-tiers.jsonl").open() as f:
        for line in f:
            j, own, replies = json.loads(line)
            key = idx[j]
            if key in tables:
                raise ValueError("Duplicate exit tiers")
            tables[key] = (list(map(tuple, own)),
                           [(p, list(map(tuple, t))) for p, t in replies])
    if set(tables) != set(idx.values()):
        raise ValueError("Incomplete exit tables")
    return expand(g, tables)


def expand(g, tables):
    """Input already uses the full local gate menu at each child (even
    outside the search pool). Adjust every such child for rolling cost.
    Retain menus for unreachable boards so legal-only checks still work.
    """
    if getattr(g, "gated", False):
        raise ValueError("Exit adjustments already applied")
    nodes = g.nodes
    visits = defaultdict(dict)
    for i, p in g.root:
        if p > 0:
            visits[i][()] = None
    # Order the new ids by old id to keep Flow's topological order.
    new = [None]
    for i in range(1, len(nodes)):
        u, ply, passed, lock, stop, opts = nodes[i]
        if not visits[i]:
            # Unreachable in the nominated graph. Keep one disconnected
            # copy only for menu(), check() and the all-legal-reply cuts.
            if g.boards[u] == i:
                visits[i][None] = len(new)
                new.append((u, ply, passed, lock, stop, {
                    m:(c, gain, [], n) for m,(c,gain,_,n) in opts.items()}))
            continue
        for history in visits[i]:
            visits[i][history] = len(new)
            room = g.cap - sum(history)
            delta = adjustment(tables[u, next(iter(opts))][0], room)
            choices = {}
            for m, (cost, gain, kids, n) in opts.items():
                after = (history + (cost,))[-4:]
                links = []
                if cost <= room + EPS:
                    if ply < 28:
                        left = g.cap - sum(after)
                        gain += sum(p * adjustment(t, left) for p,t in tables[u,m][1])
                    for j, p in kids:
                        if j <= i or p < 0 or not isfinite(p):
                            raise ValueError("Invalid transition")
                        if p:
                            visits[j][after] = None
                            links.append((j, after, p))
                # Retain illegal choices for the shared prescription and
                # existing path cuts. Never descend through a failed window.
                choices[m] = (cost, gain-delta, links, n)
            new.append((u, ply, passed, lock, stop+delta, choices))
    for row in new[1:]:
        for _,_,kids,_ in row[-1].values():
            kids[:] = [(visits[j][h], p) for j,h,p in kids]
    g.root = [(visits[i][()], p) for i,p in g.root if p > 0]
    g.nodes = new
    g.boards = [None] * len(g.keys)
    for i in range(1, len(new)):
        u = new[i][0]
        if g.boards[u] is None:
            g.boards[u] = i
    g.gated = True
    return len(new)-1
