"""Build feasible whole books from the fresh price plans and solve the union."""

import sys
from prepare import R, digest, read, save, say, write
from collections import defaultdict, Counter
import chess, json
from joint import Game, Flow
from preferences import Rules, compile_rules


def rows(path):
    with path.open() as f:
        for row in f:
            yield json.loads(row)


def board(line):
    b = chess.Board()
    for m in line.split():
        b.push_san(m)
    return b


def ep(b):
    return b.epd(en_passant="xfen")


def key(line):
    return ep(board(line))


def model(p):
    g = Game.__new__(Game)
    info = read(p / "model.json")
    g.base, g.root, g.cap = info["base"], info["roots"], info["cap"]
    root = p.parent if p.name == "upper" else p
    g.c = root.name[0]
    g.price = 0.0
    g.cache = {}
    g.left = {}
    g.keys = [None]
    g.index = {}
    g.boards = [None]
    g.nodes = [None]
    g.props = {}
    g.raw = {}
    g.m = {}
    g.nom = {}
    for i, s, ms in rows(p / "moves.jsonl"):
        s = ep(chess.Board(s))
        assert s not in g.index
        u = g.raw[i] = g.index[s] = len(g.keys)
        g.boards.append(None)
        g.keys.append(s)
        g.nom[u] = set()
        for j, m, cost, n, cp, val in ms:
            assert j not in g.m
            g.m[j] = m
            g.nom[u].add(m)
            g.props[u, m] = (cost, n, cp, val, j)
    assert len(g.props) == info["nominations"]
    for i, l, s, opts in rows(p / "states.jsonl"):
        u = g.raw[i]
        if not g.boards[u]:
            g.boards[u] = len(g.nodes)
        os0 = {}
        for j, gain, kids in opts:
            m = g.m[j]
            cost, n, cp, v, idx = g.props[u, m]
            assert j == idx
            assert all(k > len(g.nodes) and w > 0 for k, w in kids)
            os0[m] = cost, gain, kids, n
        assert os0.keys() == g.nom[u]
        g.nodes.append((u, 2 * l + int(g.c == "b"), True, None, s, os0))
    assert len(g.nodes) == info["states"] + 1
    for i, j, kids in rows(root / "links.jsonl"):
        u, m = g.raw[i], g.m[j]
        a = [g.raw[v] for v in kids]
        if j % 499 == 0 or len(g.cache) < 4:
            assert set(g.kids(u, m)) == set(a)
        g.cache[u, m] = a
    assert len(g.cache) == len(g.props)
    g.initial = [g.index[key("")]] if g.c == "w" else g.kids(0, "")
    say("loaded", p.name, {k: v for k, v in info.items() if k != "roots"})
    return g


def audit_coverage(g, p):
    out = []
    routes = {"free": {}}
    flow = Flow(g, g.nom)
    assert len(flow.x) == len(g.props), (len(flow.x), len(g.props))
    for q in read(p / "replies.json"):
        line = q["line"]
        cond = compile_rules(g, {g.c: {"lines": [line]}})
        path = {g.raw[i]: g.m[j] for i, j in q["route"]}
        assert cond.required == path
        routes[line] = path
        hist = [g.props[u, m][0] for u, m in path.items()]
        assert all(
            sum(hist[max(0, i - 4) : i + 1]) <= g.cap + 1e-12 for i in range(len(hist))
        )
        u, m = next(reversed(path.items()))
        total = hit = before = 0.0
        num = 0
        for i, w, count, prior in q["replies"]:
            v = g.raw[i]
            assert v in g.kids(u, m)
            options = [
                a
                for a in g.nom[v]
                if (v, a) in flow.x
                and g.props[v, a][0] + sum(hist[-4:]) <= g.cap + 1e-12
            ]
            assert 0 < len(options) <= count
            total += w
            hit += w * bool(options)
            before += w * prior
            num += int(bool(options))
        out.append(
            dict(
                line=line,
                eligible=len(q["replies"]),
                offered=num,
                weight=total,
                before_pct=100 * before / total if total else "",
                after_pct=100 * hit / total if total else "",
            )
        )
    save(p / "coverage.csv", out)
    assert set(routes) == set(read(p / "bounds.json"))
    return routes


def fix(g, q, route):
    # Preserve the entire requested route. Repair only decisions outside it.
    q.update(route)
    for _ in range(36):
        seen, bad, _, _ = g.check(q)
        if not bad:
            hit = g.score(q, True)[-1]
            if not route.keys() <= hit:
                return {}
            return {u: q[u] for u in sorted(hit)}
        for tr in bad:
            v = next((u for u in reversed(tr) if u not in route), None)
            if v is None:
                return {}
            q.pop(v, None)
    return {}


def resize(g, q, route):
    q = fix(g, q, route)
    if not q:
        return {}
    for _ in range(32):
        if len(q) <= 2000:
            break
        # Drop the least useful subtrees using the sum over their arrivals.
        _, mass, _, _, _ = g.score(q, True)
        down = Counter()
        loss = Counter()
        for i in sorted(mass, reverse=True):
            u = g.nodes[i][0]
            _, a, kids, _ = g.nodes[i][-1][q[u]]
            down[i] = a + sum(w * down[j] for j, w in kids)
            if u not in route:
                loss[u] += mass[i] * down[i]
        for u, v in loss.most_common()[-max(1, len(q) - 2000) :]:
            del q[u]
        q = fix(g, q, route)
    if len(q) < 2000:
        q = g.fill(q, "all")
    if len(q) != 2000 or not route.items() <= q.items():
        return {}
    Rules(route, set(route)).audit(g, q)
    return q


def offer(g, p, routes):
    data = defaultdict(list)
    for fee in [5, 8, 12]:
        for label, value, items in rows(p / f"draft-{fee}.jsonl"):
            scores = defaultdict(Counter)
            for i, j, v in items:
                scores[g.raw[i]][g.m[j]] += v
            q = {u: v.most_common(1)[0][0] for u, v in scores.items()}
            assert q
            data[label].append((fee, q, len(items), value))
    results = []
    bounds = read(p / "bounds.json")
    final = {}
    dest = p / "prepared"
    dest.mkdir(exist_ok=True)
    assert data.keys() == routes.keys()
    for idx, (line, plans) in enumerate(data.items()):
        path = routes[line]
        # The advertised line may be affordable in isolation while imposing
        # an unaffordable loop on another legal reply. Any extension keeps
        # every decision on that witness, so no full book can repair it.
        _, bad, peak, _ = g.check(path)
        if bad:
            assert all(all(u in path for u in trail) for trail in bad)
            say("infeasible forced route", line, peak)
            results.append(
                dict(
                    id=idx,
                    line=line,
                    training="",
                    upper=100 * bounds[line],
                    fee="",
                    budget=0,
                    below="",
                    reason="rolling gate on forced subpolicy",
                    peak=peak,
                )
            )
            continue
        tries = []
        file = dest / f"{idx:03}.json"
        if file.is_file():
            record = read(file)
            assert record["line"] == line
            seed = {int(u): m for u, m in record["policy"].items()}
            Rules(path, set(path)).audit(g, seed)
            assert len(seed) == 2000
            tries.append((g.score(seed), record["fee"], seed))
        else:
            for fee, plan, n, v in plans:
                seed = resize(g, plan.copy(), path)
                if seed:
                    tries.append((g.score(seed), fee, seed))
            if not tries:
                if (
                    results
                    and 100 * bounds[line]
                    < max(x["training"] for x in results if x["budget"]) - 1e-6
                ):
                    say("short drafts, eliminated by bound", line, bounds[line])
                    results.append(
                        dict(
                            id=idx,
                            line=line,
                            training="",
                            upper=100 * bounds[line],
                            fee="",
                            budget=0,
                            below="",
                        )
                    )
                    continue
                raise RuntimeError(
                    ("no feasible challenger", line, [len(q) for _, q, _, _ in plans])
                )
            score, fee, seed = max(tries, key=lambda x: x[0])
            write(file, dict(policy=seed, fee=fee, line=line, score=score))
        score, fee, seed = max(tries, key=lambda x: x[0])
        assert score <= bounds[line] + 1e-9, (line, score, bounds[line])
        final[line] = seed
        # Count the connected, distinct prepared decisions below the opening.
        descendants = set()
        todo = [next(reversed(path))] if path else g.initial.copy()
        while todo:
            u = todo.pop()
            if u in descendants or u not in seed:
                continue
            descendants.add(u)
            todo.extend(g.kids(u, seed[u]))
        if idx % 10 == 0:
            say("verified", idx, line, score, len(descendants))
        results.append(
            dict(
                id=idx,
                line=line,
                training=score * 100,
                upper=100 * bounds[line],
                fee=fee,
                budget=len(seed),
                below=len(descendants) - int(bool(path)),
            )
        )
    best = max(r["training"] for r in results if r["budget"])
    for q in results:
        q["ruled_out"] = bool(q.get("reason")) or q["upper"] < best - 1e-6
    save(p / "challengers.csv", results)
    return final


def materialize(g, p, file, policy, audit):
    assert len(policy) == 2000
    moves = []
    for u, m in sorted(policy.items()):
        cost, n, cp, v, j = g.props[u, m]
        b = chess.Board(g.keys[u])
        moves.append(
            dict(
                epd=g.keys[u],
                san=b.san(b.parse_san(m)),
                n=n,
                cp=cp,
                gate_score=v,
                fixed_cost=cost,
                cost=cost,
            )
        )
    fn = p / (file + ".book.json")
    write(fn, dict(moves=moves, graph=p.name, source="fresh-graph"))
    write(
        p / (file + ".audit.json"),
        dict(**audit, sha=digest(fn), training=g.score(policy), graph=p.name),
    )


def runfit(name, kind):
    p = R / name
    g = model(p)
    if kind == "prepare":
        routes = audit_coverage(g, p)
        q = offer(g, p, routes)
        hi = model(p / "upper")
        assert hi.keys == g.keys and hi.props == g.props
        bounds = read(p / "bounds.json")
        intervals = []
        for line, policy in q.items():
            v, u = g.score(policy), hi.score(policy)
            assert v <= u + 1e-9 and u <= bounds[line] + 1e-9
            intervals.append(
                dict(line=line, low=100 * v, high=100 * u, width=100 * (u - v))
            )
        save(p / "intervals.csv", intervals)
        best = max(q, key=lambda l: g.score(q[l]))
        say("best verified", best, g.score(q[best]))
        materialize(g, p, "draft", q[best], Rules().audit(g, q[best]) | dict(line=best))
        return
    raise ValueError("Only fresh drafts belong to this stage.")


if __name__ == "__main__":
    runfit(*sys.argv[1:])
