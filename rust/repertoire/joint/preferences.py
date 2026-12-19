"""Position-based repertoire requirements for the joint training graph.

Compile SAN with the same board identity as Game. Never recalculate gate costs
after applying preferences. A path describes a position unless it is a line.
"""
from dataclasses import dataclass, field
import chess
import math


def _parse(board, san):
    if not isinstance(san, str) or not san or san.strip() != san:
        raise ValueError(f"Expected one legal SAN move, got {san!r}")
    move = board.parse_san(san)
    if not move or move not in board.legal_moves:
        raise ValueError(f"Illegal or null move {san!r}")
    return move


def _tokens(text):
    if not isinstance(text, str):
        raise ValueError("Move paths must be space-separated SAN strings")
    return text.split()


def _key(board):
    return board.epd(en_passant='xfen')


def validate_spec(spec):
    if not isinstance(spec, dict) or set(spec) - {'w','b'}:
        raise ValueError("Expected an object keyed by w and/or b")
    for side, rules in spec.items():
        if not isinstance(rules, dict) or set(rules) - {'conditional','lines','exclude'}:
            raise ValueError(f"Unknown preference section on {side}")
        for kind, entries in rules.items():
            if not isinstance(entries, list):
                raise ValueError(f"{side}.{kind} must be an array")
            for item in entries:
                if kind == 'lines':
                    if not _tokens(item):
                        raise ValueError("Empty forced line")
                elif not isinstance(item, dict) or set(item) != {'after','move'}:
                    raise ValueError(f"{side}.{kind} entries need after and move")
    return spec


def requested_boards(side, spec):
    """Ask the full-graph exporter to include named boards and their routes."""
    positions = set()
    for kind, items in validate_spec(spec).get(side, {}).items():
        for item in items:
            path = _tokens(item if kind == 'lines' else item['after'])[:]
            if kind != 'lines':
                path.append(item['move'])
            if len(path) > 30:
                raise ValueError("Rule exceeds the 30-ply book horizon")
            board = chess.Board()
            for token in path:
                if board.turn == (side == 'w'):
                    positions.add(_key(board))
                board.push(_parse(board,token))
            if board.turn == (side == 'w'):
                raise ValueError("End each rule with our move")
    return positions


@dataclass
class Rules:
    required: dict = field(default_factory=dict)
    fixed: set = field(default_factory=set)
    banned: set = field(default_factory=set)
    routes: list = field(default_factory=list)

    def restrict(self, pool):
        """Operate on the proposal set only. Original costs and reference stay intact."""
        out = {u:set(ms) for u,ms in pool.items()}
        for u, m in self.banned:
            if u in out:
                out[u].discard(m)
        for u, m in self.required.items():
            if m not in out.get(u, ()):
                raise ValueError(f"Required move missing from graph at board {u}: {m}")
            out[u] = {m}
        return {u:ms for u,ms in out.items() if ms}

    def violations(self, g, policy):
        """Enumerate legal in-book paths, even replies below the empirical floor."""
        stack = [(u, ()) for u in g.initial]
        while stack:
            u, trail = stack.pop()
            m = policy.get(u)
            needed = self.required.get(u)
            if needed is not None and m != needed:
                yield trail, (u, needed)
                continue
            if m is None:
                continue
            nxt = trail + ((u,m),)
            if (u,m) in self.banned:
                yield nxt, None
            elif len(nxt) < 15:
                stack.extend((v,nxt) for v in g.kids(u,m)
                             if v in policy or v in self.required)

    def audit(self, g, policy):
        used, bad, peak, visits = g.check(policy)
        if used != set(policy) or bad or set(policy) != g.score(policy, True)[4]:
            raise ValueError("Disconnected book or rolling gate violation")
        if any(policy.get(u) != self.required[u] for u in self.fixed):
            raise ValueError("A forced line was omitted")
        if next(self.violations(g, policy), None) is not None:
            raise ValueError("A required position was skipped or a banned move was selected")
        return dict(peak=peak, visits=visits, required=[
            dict(epd=g.keys[u], move=m, reached=u in policy, fixed=u in self.fixed)
            for u,m in self.required.items()], exclusions=len(self.banned))


def compile_rules(g, spec):
    data = validate_spec(spec).get(g.c, {})
    ours = g.c == 'w'
    result = Rules()

    def resolve(board, move, kind):
        pos = _key(board)
        u = g.index.get(pos)
        san = board.san(move).rstrip('+#')
        if u is None or san not in g.menu(u):
            raise ValueError(f"{kind}: {san} absent from eligible graph at {pos}")
        if kind == 'exclude':
            if result.required.get(u) == san:
                raise ValueError("Cannot exclude a required move")
            result.banned.add((u,san))
        else:
            if (u,san) in result.banned or result.required.setdefault(u,san) != san:
                raise ValueError(f"Conflicting requirements at {pos}")
            if kind == 'lines':
                result.fixed.add(u)

    for kind, items in data.items():
        for item in items:
            path = _tokens(item if kind == 'lines' else item['after'])
            if len(path) + (kind != 'lines') > 30:
                raise ValueError("Rule exceeds the 30-ply book horizon")
            board = chess.Board()
            route = []
            for san in path:
                move = _parse(board, san)
                if board.turn == ours:
                    if kind == 'lines':
                        resolve(board, move, kind)
                    u = g.index.get(_key(board))
                    if u is not None:
                        route.append((u,board.san(move).rstrip('+#')))
                board.push(move)
            if kind == 'lines':
                if not route or board.turn == ours:
                    raise ValueError("End a forced line with our prescription")
            else:
                if board.turn != ours:
                    raise ValueError(f"Wrong side to move after {item['after']!r}")
                resolve(board, _parse(board,item['move']), kind)
            result.routes.append(route)
    return result


def add_constraints(model, rules):
    """Flow is normalized to [0,1]. Positive arrival requires a binary choice."""
    for u in rules.fixed:
        choice = (u,rules.required[u])
        if choice not in model.x:
            raise ValueError(f"Forced line unreachable in candidate pool: {choice}")
        model.rows.append([(model.x[choice],1.)])
        model.lo.append(1.)
        model.hi.append(1.)
    for i in model.active:
        u = model.g.nodes[i][0]
        if u in rules.required:
            x = model.x[u,rules.required[u]]
            model.rows.append([(model.reach[i],1.), (x,-1.)])
            model.lo.append(float('-inf'))
            model.hi.append(0.)


def add_implication(model, trail, need):
    """If every preceding book decision is selected, the next one must be too."""
    antecedents = set(trail)
    terms = [(model.x[a],1.) for a in sorted(antecedents)]
    if need in model.x:
        terms.append((model.x[need],-1.))
    model.rows.append(terms)
    model.lo.append(float('-inf'))
    model.hi.append(float(len(antecedents)-1))


# This is in probability units except for the scaled HiGHS objective.
FEASIBILITY = 1e-9
REPLAY_TOL = 1e-9
SCALE = 1e6


def _matrix(rows, lo, hi, size):
    """Merge duplicate columns before lossless row scaling, including both bounds."""
    import numpy as np
    from scipy.sparse import csr_matrix
    starts = np.zeros(len(rows)+1, dtype=np.int64)
    starts[1:] = np.cumsum([len(row) for row in rows], dtype=np.int64)
    nnz = int(starts[-1])
    if nnz >= 2**31:
        raise ValueError("Matrix exceeds 32-bit index capacity")
    cols = np.fromiter((j for row in rows for j,_ in row), dtype=np.int32, count=nnz)
    vals = np.fromiter((x for row in rows for _,x in row), dtype=float, count=nnz)
    mat = csr_matrix((vals,cols,starts), shape=(len(rows),size))
    mat.sum_duplicates()
    mat.eliminate_zeros()
    if not np.isfinite(mat.data).all():
        raise ValueError("Nonfinite flow coefficient")
    # HiGHS can discard very small terms at import. Never drop a route,
    # even when its normalized share is smaller than the solver tolerance.
    tiny = np.flatnonzero(abs(mat.data) <= 1e-9)
    for i in np.unique(np.searchsorted(mat.indptr, tiny, side='right')-1):
        block = mat.data[mat.indptr[i]:mat.indptr[i+1]]
        power = math.ceil(math.log2(2e-9) - math.log2(min(abs(block))))
        if power > 1023 or math.ldexp(float(max(abs(block))), power) >= 1e14:
            raise ValueError("Unsafe coefficient range for lossless row scaling")
        factor = 2.**power
        lo[i] *= factor
        hi[i] *= factor
        block *= factor
    return mat.tocsc()


def _reconstruct(model, book, mat, lo, hi):
    """Recompute exact move indicators and normalized flows in topological order."""
    from collections import Counter
    import numpy as np
    xx = np.zeros(model.size)
    for a in book.items():
        xx[model.x[a]] = 1.
    mass = Counter()
    for i,w in model.roots:
        mass[i] += w
    for i,ms in model.active.items():
        u,_,_,_,_,opts = model.g.nodes[i]
        xx[model.reach[i]] = mass[i]/model.up[i]
        m = book.get(u)
        if m in ms:
            xx[model.f[i,m]] = xx[model.reach[i]]
            for j,w in opts[m][2]:
                mass[j] += mass[i]*w
    activity = mat @ xx
    residual = float(max(np.max(lo-activity),np.max(activity-hi),-xx.min(),xx.max()-1.,0.))
    if not np.isfinite(activity).all() or not math.isfinite(residual) or residual > FEASIBILITY:
        raise RuntimeError(f"Reconstructed book violates the model by {residual}")
    value = model.g.score(book)
    replay = model.g.base - np.dot(model.obj,xx)/SCALE
    if not math.isfinite(replay-value) or abs(replay-value) > REPLAY_TOL:
        raise RuntimeError("Flow objective failed independent training replay")
    return value, residual


def _check_bounds(value, upper, start_value, optimal, gap):
    floor = value if start_value is None else max(value,start_value)
    if upper is not None and upper < floor-REPLAY_TOL:
        raise RuntimeError("Solver bound contradicts a feasible book")
    if optimal and (upper is None or upper-value > gap+REPLAY_TOL or value < floor-gap-REPLAY_TOL):
        raise RuntimeError("Invalid optimality claim for this incumbent")


def _solve(model, cuts, budget, seconds, start, *, exact=True, tight=True,
           seed=811, presolve=True):
    """Shared restricted solve. Keep all gate checks separate from the MILP status."""
    import time
    from flow_model import hc
    import numpy as np
    n = len(model.x)
    if exact and n < budget:
        raise ValueError(f"Only {n} nominated moves remain for {budget} slots. Widen candidate coverage.")
    rows = model.rows + [[(j,1.) for j in model.x.values()]]
    lo = model.lo + [float(budget) if exact else -np.inf]
    hi = model.hi + [float(budget)]
    for trail in sorted(cuts):
        rows.append([(model.x[pair], 1.) for pair in trail])
        lo.append(-np.inf)
        hi.append(float(len(trail)-1))
    mat = _matrix(rows, lo, hi, model.size)
    lo, hi = np.asarray(lo), np.asarray(hi)
    lp = hc.HighsLp()
    lp.num_col_, lp.num_row_, lp.col_cost_ = model.size, len(rows), model.obj
    lp.col_lower_, lp.col_upper_ = np.zeros(model.size), np.ones(model.size)
    lp.row_lower_, lp.row_upper_ = lo, hi
    lp.a_matrix_.format_ = hc.MatrixFormat.kColwise
    lp.a_matrix_.start_, lp.a_matrix_.index_, lp.a_matrix_.value_ = mat.indptr, mat.indices, mat.data
    lp.integrality_ = [hc.HighsVarType.kInteger]*n + [hc.HighsVarType.kContinuous]*(model.size-n)
    h = hc._Highs()
    relgap, absgap = (1e-10,.0001) if tight else (1e-6,88.)
    # At the default 1e-6, presolve on a repeated position eliminated
    # a valid alternative on the same, much more frequent, earlier board.
    for flag, value in [('output_flag',False),('time_limit',float(seconds)),('threads',1),
                        ('mip_rel_gap',relgap),('mip_abs_gap',absgap),('random_seed',seed),
                        ('mip_feasibility_tolerance',FEASIBILITY),('presolve','on' if presolve else 'off'),
                        ('primal_feasibility_tolerance',FEASIBILITY),('dual_feasibility_tolerance',FEASIBILITY)]:
        if h.setOptionValue(flag,value) != hc.HighsStatus.kOk:
            raise RuntimeError(f"Solver option failed: {flag}")
    if h.passModel(lp) != hc.HighsStatus.kOk:
        raise RuntimeError("Solver rejected the joint model")
    start_value = None
    if start:
        start_value,_ = _reconstruct(model,start,mat,lo,hi)
        xx = np.zeros(n)
        for action in start.items():
            xx[model.x[action]] = 1.
        if h.setSolution(n, np.arange(n, dtype=np.int32), xx) != hc.HighsStatus.kOk:
            raise RuntimeError("Solver rejected the starting book")
    t = time.monotonic()
    rc = h.run()
    status = h.getModelStatus()
    info = h.getInfo()
    sol = h.getSolution()
    optimal = status == hc.HighsModelStatus.kOptimal
    timed_out = status == hc.HighsModelStatus.kTimeLimit
    if rc != hc.HighsStatus.kOk and not (timed_out and rc == hc.HighsStatus.kWarning):
        raise RuntimeError(f"Solver execution failed ({rc}, {status})")
    if not (optimal or timed_out) or not info.valid or not sol.value_valid or (
            info.primal_solution_status != hc.SolutionStatus.kSolutionStatusFeasible):
        if start_value is not None and not timed_out:
            raise RuntimeError(f"Solver discarded a verified feasible book ({status})")
        raise ValueError(f"No feasible solution returned in this candidate pool ({status}). "
                         "Check constraints, budget, horizon and graph coverage.")
    choices = np.asarray(sol.col_value[:n])
    if (not np.isfinite(choices).all() or
            np.any(np.minimum(abs(choices),abs(choices-1.)) > 1e-7)):
        raise RuntimeError("No binary incumbent")
    p = {u:m for (u,m),j in model.x.items() if choices[j] > .5}
    if len(p) != np.count_nonzero(choices > .5) or len(p)>budget or (exact and len(p)!=budget):
        raise ValueError("Solver returned a conflicting or wrong-sized book")
    value,residual = _reconstruct(model,p,mat,lo,hi)
    objective = info.objective_function_value
    if not math.isfinite(objective) or abs(value-model.g.base+objective/SCALE)>REPLAY_TOL:
        raise RuntimeError("Solver objective failed independent training replay")
    upper = model.g.base-info.mip_dual_bound/SCALE
    upper = upper if math.isfinite(upper) else None
    _check_bounds(value,upper,start_value,optimal,max(absgap,relgap*abs(objective))/SCALE)
    result = dict(status=str(status), value=value, upper=upper, initial_value=start_value,
                  seconds=time.monotonic()-t, limit=seconds, nodes=info.mip_node_count,
                  cuts=len(cuts), highs=h.version(), presolve=presolve,
                  feasibility=FEASIBILITY, max_row_error=residual)
    if start_value is not None and value < start_value:
        p = start
        result.update(retained_start=True, solver_value=value, value=start_value)
    if result['upper'] is not None:
        result['upper'] = max(result['value'],result['upper'])
    if not exact:
        p = model.bound(p)[1]
    return p,result


def constrained(g, pool, rules, budget=2000, seconds=900, starts=(), *, presolve=True):
    """Joint choice with legal-reply separation for transpositions and unobserved replies."""
    import time
    from joint import Flow, Compact, stronger, allcuts
    if not isinstance(budget,int) or not 0 < budget <= 2000 or not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("Invalid solver budget")
    allowed = rules.restrict(pool)
    flow = Flow(g, allowed)
    if not flow.x:
        raise ValueError("No reachable moves remain in this candidate pool")
    cuts = allcuts(g, flow.mask)
    model = Compact(stronger.sharpen(flow))
    add_constraints(model, rules)
    start = None
    for plan in starts:
        if len(plan) != budget or not plan.items() <= model.x.keys():
            continue
        try:
            rules.audit(g,plan)
        except ValueError:
            continue
        if start is None or g.score(plan) > g.score(start):
            start = plan
    end = time.monotonic()+seconds
    runs = []
    while time.monotonic() < end:
        p, stats = _solve(model, cuts, budget, max(.001,end-time.monotonic()), start, presolve=presolve)
        runs.append(stats)
        reached,bad,_,_ = g.check(p)
        _,_,front,_,seen = g.score(p,True)
        holes = set(p)-seen
        if holes:
            # A detached prescription must either disappear or change an earlier
            # prescription/stop to obtain a path from a training root.
            frontier = {g.nodes[i][0] for i in front}
            boundary = [(j,1.) for (u,m),j in model.x.items() if u in frontier]
            keep = [(model.x[u,p[u]],1.) for u in sorted(seen)]
            for u in sorted(holes):
                model.rows.append(keep+[(model.x[u,p[u]],1.)]+[(j,-v) for j,v in boundary])
                model.lo.append(float('-inf'))
                model.hi.append(float(len(keep)))
        for trail in bad:
            cuts.add(tuple(sorted({(u,p[u]) for u in trail})))
        missed = list(rules.violations(g,p))
        for trail, need in missed:
            if need is None:
                raise RuntimeError("Excluded move survived the candidate filter")
            if not trail and need not in model.x:
                raise ValueError("Required initial reply is unavailable in the graph")
            add_implication(model,trail,need)
        if bad or missed or holes:
            continue
        audit = rules.audit(g,p)
        audit.update(solver=runs, options=len(model.x), budget=budget, cuts=len(cuts), warm_start=start is not None)
        return p,audit
    raise ValueError("Time limit before a verified constrained solution. No book exported.")


def proposals(g, plans, rules):
    """Supply historical plans, named moves, alternate starts and two training-only continuations."""
    from collections import defaultdict
    scope = defaultdict(set)
    for plan in plans:
        for u,m in plan.items():
            if m in g.menu(u):
                scope[u].add(m)
    for path in rules.routes:
        for u,m in path:
            if m in g.menu(u):
                scope[u].add(m)
    for u,m in rules.required.items():
        scope[u].add(m)
    # Include all eligible alternatives at the touched boards. Rules never
    # change the benchmark a move was originally measured against.
    for u in set(g.initial) | set(rules.required) | {u for u,m in rules.banned}:
        scope[u].update(g.menu(u))
    extra = {}
    for penalty in (4e-6,9e-6):
        gain, choices = {}, {}
        for i in range(len(g.nodes)-1,0,-1):
            u,_,_,_,_,opts = g.nodes[i]
            vals = [(v+sum(w*gain.get(j,0.) for j,w in kids)-penalty, m)
                    for m,(_,v,kids,_) in opts.items()
                    if (u,m) not in rules.banned and rules.required.get(u,m)==m]
            if vals:
                val, m = max(vals)
                if val>0 or u in rules.required:
                    gain[i],choices[i] = val,m
        # Follow the best continuation at each exit from an existing plan.
        # Keep the solve restricted by prioritizing globally weighted gains.
        todo = list(g.root)
        visited = {}
        while todo:
            i,weight = todo.pop()
            if weight <= visited.get(i,0.):
                continue
            visited[i] = weight
            u,_,_,_,_,opts = g.nodes[i]
            follow = set(scope.get(u,()))
            if i in choices and weight*gain[i] > penalty:
                m = choices[i]
                if m not in follow:
                    extra[u,m] = max(extra.get((u,m),0.),weight*gain[i])
                follow.add(m)
            for m in sorted(follow):
                if (u,m) not in rules.banned and rules.required.get(u,m)==m:
                    todo.extend((j,w*weight) for j,w in opts[m][2] if w>0)
    # Keep every supplied seed. Bound only extra suggestions, so a four-start
    # input can be solved without exploding the number of legal paths.
    for u,m in sorted(extra, key=lambda a:(-extra[a],a))[:1200]:
        scope[u].add(m)
    return scope
