"""Use the remaining budget on joint solves of candidate subtrees.
The prior stage is a certified feasible start, never a constraint.
"""

import gc
import sys
import time
from collections import Counter, defaultdict

from prepare import R, HERE, read, stage, say, wait_for
from expand import TAGS, post, enlarge
from optimize import model, check, attempt, exchange, record, load, export, Rules, rows


def offers(g, plan, fee):
    # Reprice on the refined state graph. Charge per occurrence only for
    # proposing subtrees. Every actual solve costs one slot per distinct board.
    # A terminal gain <= 1 and a total continuation <= 1 imply the cutoff.
    _, mass, front, _, _ = g.score(plan, True)
    cache = {}

    def best(i, w):
        if w <= fee:
            return (0.0, None)
        k = (i, w)
        if k in cache:
            return cache[k]
        obj, mv = 0.0, None
        for m, (_, delta, kids, _) in g.nodes[i][-1].items():
            gain = w * delta - fee
            for j, t in kids:
                if w * t > fee:
                    gain += best(j, w * t)[0]
            if gain > obj:
                obj, mv = gain, m
        if len(cache) < 4000000:
            cache[k] = (obj, mv)
        return obj, mv

    def subtree(i, w, m, out):
        u = g.nodes[i][0]
        out.add((u, m))
        for k, t in g.nodes[i][-1][m][2]:
            if w * t > fee:
                _, a = best(k, w * t)
                if a is not None:
                    subtree(k, w * t, a, out)

    benefit = Counter()
    trees = defaultdict(set)
    for i, w in (*mass.items(), *front.items()):
        if w <= fee:
            continue
        u = g.nodes[i][0]
        opts = g.nodes[i][-1]
        current = plan.get(u)
        values = {}
        for m, (_, delta, kids, _) in opts.items():
            values[m] = (
                w * delta - fee + sum(best(k, w * t)[0] for k, t in kids if w * t > fee)
            )
        for m, v in values.items():
            if m == current:
                continue
            benefit[u, m] += v - values.get(current, 0.0)
            subtree(i, w, m, trees[u, m])
    say("refined proposals", fee, len(cache), len(trees))
    cache.clear()
    return [(v, trees[k]) for k, v in benefit.most_common()]


def select(g, plan, proposals, offset, width):
    # Alternate between high marginal gains and genuinely different large
    # alternatives. No earlier chosen move is mandatory in these models.
    pairs = set(plan.items())
    for _, tree in proposals[offset:]:
        if len(pairs | tree) > width:
            continue
        pairs.update(tree)
        if len(pairs) == width:
            break
    mask = defaultdict(set)
    for u, m in sorted(pairs):
        mask[u].add(m)
    return dict(mask)


def polish(name, seconds):
    src = R / (TAGS[name[0]] + "-plus")
    d = R / name
    g = model(d)
    plan = g.readbook(src / "reduced.book.json")
    audit = read(src / "reduced.audit.json")
    check(g, plan)
    assert abs(g.score(plan) - audit["training"]) < 1e-10
    for i, _, ms in rows(src / "moves.jsonl"):
        assert all(g.props[g.raw[i], m][4] == j for j, m, *_ in ms)
    assert len(g.props) >= read(src / "model.json")["nominations"]
    events = [dict(stage="expanded unrestricted", value=g.score(plan))]
    deadline = time.monotonic() + seconds
    for idx, (cost, order, width) in enumerate(
        [
            (10, "gains", 3300),
            (8, "trees", 4100),
            (6, "gains", 4300),
            (11, "next", 4400),
            (9, "trees", 5600),
            (8, "gains", 6200),
            (5, "next", 5200),
            (12, "gains", 6200),
            (7, "trees", 7500),
        ]
    ):
        mark = "step-" + str(idx)
        if (d / (mark + ".json")).is_file():
            plan, events = load(g, d, mark)
            continue
        if deadline - time.monotonic() < 45:
            break
        plan = exchange(g, plan)
        ranked = offers(g, plan, cost * 1e-6)
        if order == "trees":
            # Choose the strongest large alternatives first, even if a
            # smaller local edit has higher estimated value.
            ranked = sorted(ranked, key=lambda item: len(item[1]) < 40)
        mask = select(g, plan, ranked, 800 if order == "next" else 0, width)
        del ranked
        gc.collect()
        remaining = deadline - time.monotonic()
        if remaining < 10:
            break
        plan = attempt(
            g,
            mask,
            Rules(),
            plan,
            min(660, remaining),
            events,
            mark + "-" + order,
            30000,
        )
        plan = exchange(g, plan)
        record(g, d, mark, plan, events)
    assert g.score(plan) + 1e-12 >= audit["training"]
    export(g, d, plan, events)


def finish(c, seconds):
    tag = TAGS[c]
    src = tag + "-plus"
    name = tag + "-finish"
    wait_for("arrivals-" + src + ".log.stats")
    enlarge(src, name, 0.00002)
    stage(
        "polish-" + name,
        [sys.executable, "-B", "-u", HERE / "polish.py", "run", name, seconds],
        1,
        38,
    )
    post(name)
    enlarge(name, name, 2)
    say("finished", name)


if __name__ == "__main__":
    from prepare import init

    init()
    mode, tag, seconds = sys.argv[1:]
    if mode == "run":
        polish(tag, int(seconds))
    elif mode == "finish":
        finish(tag, int(seconds))
    else:
        raise ValueError(mode)
