from collections import Counter, defaultdict
from prepare import say


def live(g, mask):
    reach = Counter()
    for i, w in g.root:
        reach[i] += w
    act = {}
    for i in range(1, len(g.nodes)):
        if not reach[i]:
            continue
        u, d, _, _, _, opts = g.nodes[i]
        ms = mask.get(u, ())
        if not ms:
            continue
        act[i] = sorted(ms)
        per = Counter()
        for m in ms:
            for k, w in opts[m][2]:
                if g.nodes[k][0] in mask:
                    per[k] = max(per[k], w)
        for k, w in per.items():
            reach[k] += reach[i] * w
    return act, reach


def tighten(g, mask, act):
    import heapq

    roots = Counter()
    for i, w in g.root:
        roots[i] += w
    parents = defaultdict(list)
    for i, ms in act.items():
        for m in ms:
            for k, w in g.nodes[i][-1][m][2]:
                if k in act:
                    parents[k].append((i, m, w))

    # maximum expected mass of an arbitrary set of targets, by relaxing
    # cross-state consistency and allowing separate choices on each visit
    def bell(src):
        queue = [-k for k in src]
        heapq.heapify(queue)
        comp = {k: Counter() for k in src}
        val = 0.0
        while queue:
            k = -heapq.heappop(queue)
            v = src.get(k, 0.0) + max(comp[k].values(), default=0.0)
            val += v * roots[k]
            for i, m, w in parents[k]:
                if i not in comp:
                    comp[i] = Counter()
                    heapq.heappush(queue, -i)
                comp[i][m] += w * v
        return val

    lim = Counter()
    targets = defaultdict(dict)
    for i in act:
        targets[g.nodes[i][0]][i] = 1.0
        incoming = parents[i]
        if len(incoming) > 1:
            lim[i] = bell({i: 1.0})
        else:
            lim[i] = roots[i] + sum(lim[k] * w for k, m, w in incoming)
        assert lim[i] > 0
    visits = {
        u: (bell(src) if len(src) > 1 else lim[next(iter(src))]) * (1 + 1e-9) + 1e-15
        for u, src in targets.items()
    }
    return lim, visits


def dp(g, act, charges):
    val = Counter()
    slack = {}
    for i in reversed(act):
        u, _, _, _, _, opts = g.nodes[i]
        d = {
            m: opts[m][1] - charges.get(u, 0.0) + sum(w * val[k] for k, w in opts[m][2])
            for m in act[i]
        }
        v = val[i] = max(0.0, max(d.values()))
        slack[i] = {m: v - x for m, x in d.items()}
    return val, slack


def shrink(g, mask, lb, verbose=True):
    act, _ = live(g, mask)
    up, visits = tighten(g, mask, act)
    if verbose:
        say("tight", len(act), len(visits))
    trials = []
    for f in [0, 6, 8, 9, 10, 11, 12, 14]:
        fee = f * 1e-6
        val, slack = dp(g, act, {u: fee / v for u, v in visits.items()})
        z = g.base + sum(w * val[i] for i, w in g.root) + 2000 * fee
        trials.append((z, fee))
        if verbose:
            say("upper", f, z)
    top, fee = min(trials)
    assert top + 1e-9 >= lb
    val, slack = dp(g, act, {u: fee / v for u, v in visits.items()})
    lim = {i: (top - lb + 1e-8) / w for i, w in g.root}
    keep = defaultdict(set)
    for i in act:
        if i not in lim:
            continue
        for m, x in slack[i].items():
            gap = lim[i] - x
            if gap < 0:
                continue
            keep[g.nodes[i][0]].add(m)
            for k, w in g.nodes[i][-1][m][2]:
                lim[k] = max(lim.get(k, 0.0), gap / w)
    if verbose:
        say("reduced", len(keep), sum(map(len, keep.values())), len(lim))
    return dict(keep), dict(upper=top, fee=fee, curve=trials)
