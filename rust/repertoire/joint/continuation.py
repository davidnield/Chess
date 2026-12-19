"""Recursive exit prices for a finite training graph. No candidate-pool dependency."""
from functools import lru_cache
from math import isfinite

EPS = 1e-12

def capped_stop(engine, games, points, weight, allowed, mode):
    """Each allowed tuple holds games, points and its same-path continuation.

    weight multiplies excess points (not the score rate). "strict" and
    "supported" differ only in the treatment of the unexpanded frontier.
    """
    if mode not in ("pooled","best","supported","strict"):
        raise ValueError(mode)
    if not games or not allowed:
        return engine
    if not 0 <= engine <= 1 or not 0 <= points <= games or not 0 <= games*weight <= 1+EPS:
        raise ValueError("Invalid board totals or smoothing weight")
    total = kept = removed = 0.
    best = 0.
    for n, h, continuation in allowed:
        if not 0 <= h <= n or not 0 <= continuation <= 1+EPS:
            raise ValueError("Invalid continuation")
        total += n
        kept += h
        best = max(best, continuation)
        if mode in ("supported","strict"):
            removed += max(0., h - n*continuation)
    if total > games or not 0 <= points-kept <= games-total:
        raise ValueError("Eligible subset is inconsistent with board totals")
    value = engine + (min(points-games*engine, kept-total*engine) - removed)*weight
    if mode != "pooled":
        value = min(value,best)
    if not isfinite(value) or not -EPS <= value <= 1+EPS:
        raise ArithmeticError("Invalid bounded stop")
    return min(1.,max(0.,value))

def policy_price(cap, prior, mode, points, stops, graph, levels, engines, lookup):
    """A history contains at most four preceding costs. Depth bounds cycles."""
    @lru_cache(None)
    def stop(u,ply,h):
        room=cap-sum(h)
        if room < -EPS or len(h)>4 or ply>29:
            raise ValueError("Invalid exit state")
        if mode=="pooled":return lookup(stops[u],room)
        _,_,n,hits,_=levels[u]
        choices=[]
        for a,(cost,k,g) in graph[u].items():
            if cost<=room+EPS:
                choices.append((k,points[u,a],action(u,a,ply,h)))
        if not choices:raise ValueError("Missing zero-loss sibling")
        return capped_stop(engines.get(u,.5),n,hits,(n+1)/(n*(n+1+prior)),choices,mode)

    def follow(group,ply,after):
        base,horizon,links=group
        if ply>=28:return horizon
        left=cap-sum(after)
        for p,j,z in links:
            if j:child=stop(j,ply+2,after)
            else:
                child=lookup(z,left)
                if mode=="strict":child=min(child,z[2])
            base+=p*child
        return min(1.,max(0.,base))

    def action(u,a,ply,h):
        cost,_,group=graph[u][a]
        if cost+sum(h)>cap+EPS:raise ValueError("Unpayable action")
        return follow(group,ply,(h+(cost,))[-4:])

    return stop,action,follow
