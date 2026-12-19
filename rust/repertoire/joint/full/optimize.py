"""Propose improvements in small models and verify them on the original graph.
Run the final (unprojected) solve with no required or preferred moves.
"""

from launch import TAGS
from prepare import HERE, R, stage, wait_for, read, write, say
from expand import enlarge, post
from screen import live, shrink
from preferences import Rules, constrained
from fit_fair import rows, materialize, model
from collections import Counter
import sys, time
from exchange import improve
import gc, csv


def check(g, plan):
    assert len(plan) == 2000
    info = Rules().audit(g, plan)
    assert not info["required"] and not info["exclusions"]
    return info


def selection(g, p):
    # Include the independent winner and genuinely different high-scoring
    # alternatives regardless of the name or popularity of the opening.
    with (p / "swaps.csv").open() as f:
        ordered = sorted(csv.DictReader(f), key=lambda x: -float(x["after"]))
    plans = []
    union = set()
    for q in ordered:
        obj = read(p / ("swaps/%03d.json" % int(q["id"])))
        plan = {int(u): m for u, m in obj["policy"].items()}
        if plans and len(set(plan) - union) < 45:
            continue
        check(g, plan)
        assert abs(g.score(plan) - obj["score"]) < 1e-10
        plans.append(plan)
        union.update(plan)
        if len(plans) >= 18 or len(union) > 11500:
            break
    assert abs(g.score(plans[0]) * 100 - float(ordered[0]["after"])) < 1e-8
    say("fresh shortlist", len(plans), len(union), g.score(plans[0]))
    return plans


def exchange(g, plan):
    ans, steps = improve(g, plan, {}, rounds=18)
    check(g, ans)
    return ans if g.score(ans) > g.score(plan) else plan


def record(g, p, name, plan, events):
    meta = check(g, plan)
    say("save", name, g.score(plan), meta["visits"])
    write(p / (name + ".json"), dict(policy=plan, score=g.score(plan), events=events))


def load(g, p, name):
    q = read(p / (name + ".json"))
    plan = {int(k): v for k, v in q["policy"].items()}
    assert abs(g.score(plan) - q["score"]) < 1e-10
    check(g, plan)
    return plan, q["events"]


def attempt(g, mask, rules, plan, seconds, events, label, limit=None):
    n = len(live(g, mask)[0]) if limit is not None else None
    event = dict(
        stage=label,
        before=g.score(plan),
        actions=sum(map(len, mask.values())),
        states=n,
    )
    events.append(event)
    if limit is not None and n > limit:
        event.update(skipped="region too large")
        return plan
    say("solve", label, n, event["actions"], event["before"], seconds)
    assert all(m in mask[u] for u, m in plan.items())
    try:
        ans, info = constrained(g, mask, rules, seconds=seconds, starts=[plan])
    except ValueError as err:
        if not any(t in str(err) for t in ("kTimeLimit", "Time limit")):
            raise
        event.update(stopped=str(err))
        say(label, "timeout with no verified improvement")
        return plan
    check(g, ans)
    assert info["warm_start"]
    event.update(after=g.score(ans), solver=info["solver"], options=info["options"])
    say(label, event["after"], info["solver"][-1])
    assert event["after"] + 1e-9 >= event["before"]
    return ans if event["after"] > event["before"] else plan


def menus(g, plans):
    boards = set().union(*(p.keys() for p in plans))
    return {u: g.nom[u] for u in sorted(boards)}


def neighborhood(g, p, scope, events, step, seconds, limit):
    # This temporary restriction belongs only to the proposal. It never
    # carries into the joint solves or the reported unrestricted audit.
    _, _, front, _, used = g.score({u: m for u, m in p.items() if u not in scope}, True)
    core = {u: p[u] for u in used}
    block = {g.nodes[i][0] for i in front} - scope
    rr = Rules(core, set(core))
    mask = {
        u: ({core[u]} if u in core else ms)
        for u, ms in g.nom.items()
        if u not in block or u in p
    }
    label = "region-" + str(step) + "-" + str(len(events))
    return attempt(g, mask, rr, p, seconds, events, label, limit)


def local(g, p, d, events, passes, seconds=90, limit=15500):
    deadline = time.monotonic() + seconds
    for step, (own, width) in enumerate(passes):
        groups = Counter()
        for i, w in g.score(p, True)[1].items():
            u, ply, *_ = g.nodes[i]
            if ply // 2 == own:
                groups[u] += w
        seq = [u for u, v in groups.most_common()]
        for j in range(0, len(seq), width):
            remaining = deadline - time.monotonic()
            if remaining < 10:
                break
            scope = set(seq[j : j + width]) & set(p)
            if scope:
                p = neighborhood(g, p, scope, events, step, min(150, remaining), limit)
        p = exchange(g, p)
        record(g, d, "region-progress", p, events)
        if time.monotonic() > deadline:
            break
    return p


def export(g, d, plan, events):
    info = check(g, plan)
    hi = model(d / "upper")
    assert hi.keys == g.keys and hi.props == g.props
    val = hi.score(plan)
    assert val >= g.score(plan) - 1e-10
    info.update(training_high=val, stages=events)
    materialize(g, d, "reduced", plan, info)
    assert g.readbook(d / "reduced.book.json") == plan
    say(d.name, g.score(plan), val, info["visits"], info["peak"])


def pilot(name):
    d = R / name
    g = model(d)
    plans = selection(g, d)
    p = plans[0]
    events = [dict(stage="best fresh challenger", value=g.score(p))]
    if (d / "first.json").is_file():
        p, events = load(g, d, "first")
    else:
        for n in (5, len(plans)):
            p = attempt(
                g,
                menus(g, plans[:n] + [p]),
                Rules(),
                p,
                360,
                events,
                "blend-" + str(n),
                38000,
            )
            p = exchange(g, p)
        record(g, d, "first", p, events)
    if (d / "polished.json").is_file():
        p, events = load(g, d, "polished")
    else:
        rounds = [(1, 1), (2, 3), (3, 9)] if g.c == "w" else [(0, 1), (1, 3), (2, 8)]
        p = local(g, p, d, events, rounds, 1400)
        record(g, d, "polished", p, events)
    p = attempt(
        g, menus(g, [p] + plans[:6]), Rules(), p, 450, events, "recombine", 40000
    )
    p = exchange(g, p)
    assert g.score(p) >= g.score(plans[0]) - 1e-10
    export(g, d, p, events)


def expanded(name, src):
    # Match on board and move. Index numbers change with the expanded menu.
    d = R / name
    g = model(d)
    p = g.readbook(R / src / "reduced.book.json")
    check(g, p)
    initial = read(R / src / "reduced.audit.json")["training"]
    assert abs(g.score(p) - initial) < 1e-10
    for i, s, ms in rows(R / src / "moves.jsonl"):
        assert all(g.props[g.raw[i], m][4] == j for j, m, *_ in ms)
    say("replayed original, verified strict superset", initial)
    assert len(g.props) > read(R / src / "model.json")["nominations"]
    events = [dict(stage="first pass", value=initial)]
    if (d / "polished.json").is_file():
        p, events = load(g, d, "polished")
    else:
        p = exchange(g, p)
        record(g, d, "fresh", p, events)
        rounds = [(2, 1), (3, 4), (4, 12)] if g.c == "w" else [(1, 1), (2, 4), (3, 12)]
        p = local(g, p, d, events, rounds, 1750, 19000)
        record(g, d, "polished", p, events)
    # Reallocate across all branches with a modest combined proposal set.
    plan0 = g.readbook(R / src / "reduced.book.json")
    selected = set(p) | set(plan0)
    gains = Counter()
    _, _, front, _, _ = g.score(p, True)
    for i, w in front.items():
        u = g.nodes[i][0]
        gains[u] += w * max(x[1] for x in g.nodes[i][-1].values())
    for n in (750, 2700):
        mask = {
            u: g.nom[u]
            for u in sorted(selected | set(p) | {u for u, _ in gains.most_common(n)})
        }
        p = attempt(g, mask, Rules(), p, 550, events, "allocation-" + str(n), 45000)
        p = exchange(g, p)
    record(g, d, "incumbent", p, events)


def final(name, seconds):
    d = R / name
    g = model(d)
    p, events = load(g, d, "incumbent")
    if (d / "screened.json").exists():
        stats = read(d / "screened.json")
        assert stats["floor"] == g.score(p)
        mask = {int(u): set(v) for u, v in stats["mask"].items()}
        bounds = stats["bounds"]
    else:
        mask = g.nom
        bounds = []
        for _ in range(4):
            nxt, info = shrink(g, mask, g.score(p))
            assert all(m in nxt[u] for u, m in p.items())
            bounds.append(info)
            if nxt == mask:
                break
            mask = nxt
            gc.collect()
        write(
            d / "screened.json",
            dict(
                floor=g.score(p),
                mask={u: sorted(v) for u, v in mask.items()},
                bounds=bounds,
            ),
        )
    events.append(dict(stage="bounds", rounds=bounds, states=len(live(g, mask)[0])))
    gc.collect()
    plan = attempt(g, mask, Rules(), p, seconds, events, "unrestricted")
    plan = exchange(g, plan)
    assert g.score(plan) <= min(r["upper"] for r in bounds) + 1e-8
    export(g, d, plan, events)


def pipeline(c, seconds):
    src = TAGS[c]
    name = src + "-plus"
    wait_for("swaps-" + src + ".log.stats")

    def step(mode, target, *args):
        stage(
            mode + "-" + target,
            [sys.executable, "-B", "-u", HERE / "optimize.py", mode, target, *args],
            1,
            58,
        )

    step("pilot", src)
    post(src)
    enlarge(src, name)
    step("expanded", name, src)
    step("final", name, seconds)
    post(name)
    enlarge(name, name, 2)
    say("verified", name)


if __name__ == "__main__":
    assert __debug__
    from prepare import init

    init()
    mode, name, *rest = sys.argv[1:]
    if mode == "pipeline":
        pipeline(name, int(rest[0]))
    elif mode == "pilot":
        pilot(name)
    elif mode == "expanded":
        expanded(name, *rest)
    elif mode == "final":
        final(name, int(rest[0]))
    else:
        raise ValueError(mode)
