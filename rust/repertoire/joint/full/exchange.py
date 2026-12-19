"""Training-only matched-budget exchanges after the draft search.
Preserve each route during the challenge. Never use old repertoires.
"""

from collections import Counter
from prepare import R, read, write, wait_for, say, save
from fit_fair import model, Rules
import sys


def improve(g, plan, required, rounds=6):
    initial = g.score(plan)
    steps = []
    for _ in range(rounds):
        score, mass, front, credits, _ = g.score(plan, True)
        blocked = set(required)
        for i in mass:
            u = g.nodes[i][0]
            if any(k in mass for k, w in g.nodes[i][-1][plan[u]][2]):
                blocked.add(u)
        leaves = sorted((v, u) for u, v in credits.items() if u not in blocked)
        if not leaves:
            break
        offers = Counter()
        for i, w in front.items():
            u = g.nodes[i][0]
            for m, (cost, delta, kids, n) in g.nodes[i][-1].items():
                offers[u, m] += w * delta
        add = {}
        for (u, m), gain in offers.most_common():
            n = len(add)
            if n >= min(50, len(leaves)) or gain <= leaves[n][0] + 1e-11:
                break
            if u not in add:
                add[u] = m
        if not add:
            break
        # Handle shared positions, newly connected children and legal
        # but unobserved paths. Verify the resulting whole policy.
        while add:
            trial = plan.copy()
            for _, u in leaves[: len(add)]:
                del trial[u]
            trial.update(add)
            seen, bad, _, _ = g.check(trial)
            if bad:
                for tr in bad:
                    v = next((u for u in reversed(tr) if u in add), None)
                    if v is not None:
                        add.pop(v)
                continue
            result, _, _, _, used = g.score(trial, True)
            if seen == trial.keys() == used and result > score + 1e-11:
                assert len(trial) == 2000 and required.items() <= trial.items()
                steps.append(len(add))
                plan = trial
                break
            add = dict(list(add.items())[: len(add) // 2])
        else:
            break
    assert len(plan) == 2000 and g.score(plan) >= initial - 1e-12
    return plan, steps


def process(name, mode):
    p = R / name
    d = p / "swaps"
    d.mkdir(exist_ok=True)
    wait_for(p / ("intervals.csv" if mode == "draft" else "reduced.audit.json"))
    g = model(p)
    if mode == "draft":
        route_map = {
            x["line"]: {g.raw[i]: g.m[j] for i, j in x["route"]}
            for x in read(p / "replies.json")
        }
        route_map["free"] = {}
        records = []
        for f in sorted((p / "prepared").glob("*.json")):
            obj = read(f)
            plan = {int(u): m for u, m in obj["policy"].items()}
            line = obj["line"]
            goal = route_map[line]
            assert len(plan) == 2000 and abs(g.score(plan) - obj["score"]) < 1e-10
            new, steps = improve(g, plan, goal)
            Rules(goal, set(goal)).audit(g, new)
            v = g.score(new)
            assert v <= read(p / "bounds.json")[line] + 1e-9
            write(d / f.name, dict(policy=new, line=line, score=v))
            records.append(
                dict(
                    id=int(f.stem),
                    line=line,
                    before=obj["score"] * 100,
                    after=v * 100,
                    improvement=(v - obj["score"]) * 100,
                    swaps=sum(steps),
                    iterations=len(steps),
                )
            )
            if len(records) % 40 == 0:
                say(name, len(records), line, v)
        save(p / "swaps.csv", records)
        best = max(records, key=lambda x: x["after"])
        write(d / "winner.json", best)
        say("best", best)
        return
    raise ValueError("Unexpected mode")


if __name__ == "__main__":
    for name in sys.argv[2:]:
        process(name, sys.argv[1])
