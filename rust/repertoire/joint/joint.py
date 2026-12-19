"""Shared solver interface for archived and full-data graph builders."""
import chess
import flow_model as stronger
from flow_model import Game, Flow, Compact, allcuts, defaultdict, Counter

def get(g, plan):
    return {g.index[chess.Board(s).epd(en_passant='xfen')]: m for s, m in plan['picks'] if chess.Board(s).epd(en_passant='xfen') in g.index}

def sanitize(g, p):
    for _ in range(25):
        old = len(p)
        for _ in range(32):
            reachable, cuts, _, _ = g.check(p)
            if not cuts:
                p = {u: m for u, m in p.items() if u in reachable}
                break
            for u in {tr[-1] for tr in cuts}:
                del p[u]
        else:
            raise RuntimeError('seed repair did not converge')
        val, _, _, _, valid = g.score(p, True)
        p = {u: m for u, m in p.items() if u in valid}
        if len(p) == old:
            break
    assert not g.check(p)[1]
    return p

def improve(g, p):
    p = sanitize(g, p)
    for it in range(50):
        if len(p) <= 2000:
            break
        value, mass, _, _, _ = g.score(p, True)
        down = Counter()
        loss = Counter()
        for i in sorted(mass, reverse=True):
            u = g.nodes[i][0]
            _, a, kids, _ = g.nodes[i][-1][p[u]]
            down[i] = a + sum((w * down[j] for j, w in kids))
            loss[u] += mass[i] * down[i]
        drop = set(sorted(loss, key=loss.get)[:min(len(p) - 2000, 1 + (len(p) - 2000) // 4)])
        p = sanitize(g, {u: m for u, m in p.items() if u not in drop})
    if len(p) < 2000:
        p = g.fill(p, 'all')
    return sanitize(g, p)
