"""Small deterministic checks for the full-data screen and portable book export."""

import itertools
import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from export_book import key, render, walkthrough
from screen import shrink, live, tighten
from fit_fair import Game, offer


class RouteTests(unittest.TestCase):
    def test_repeating_route_does_not_abort_other_challengers(self):
        g = Game.__new__(Game)
        g.initial = [1]
        g.cap = 0.14
        g.raw = {1: 1, 2: 2}
        g.m = {1: "X", 2: "Y"}
        g.boards = [None, 1, 2]
        g.nodes = [None, ({"X": (0.055,)},), ({"Y": (0.02,)},)]
        g.cache = {(1, "X"): [2], (2, "Y"): [1]}
        path = {1: "X", 2: "Y"}
        self.assertFalse(g.check({1: "X"})[1])
        self.assertTrue(g.check(path)[1])
        with tempfile.TemporaryDirectory() as temp:
            d = Path(temp)
            (d / "bounds.json").write_text(json.dumps({"valid": 0.61, "loop": 0.62}))
            for fee in [5, 8, 12]:
                (d / f"draft-{fee}.jsonl").write_text(
                    '["valid",0,[[1,1,0.5]]]\n["loop",0,[[1,1,0.5],[2,2,0.5]]]\n'
                )
            g.initial = [1]
            g.score = lambda p: 0.60
            g.kids = lambda i, m: g.cache[i, m]
            with patch("fit_fair.resize", return_value={1: "X"}):
                got = offer(g, d, {"valid": {1: "X"}, "loop": path})
            self.assertEqual(list(got), ["valid"])
            self.assertIn(
                "rolling gate on forced subpolicy", (d / "challengers.csv").read_text()
            )


class Screening(unittest.TestCase):
    def test_eliminate_only_below_floor(self):
        # Both first choices reach the same board with two histories.
        # A per-state bound must cover both weighted visits to that board.
        def node(u, **actions):
            return (
                u,
                0,
                True,
                None,
                0,
                {m: (0, x, kids, 10) for m, (x, kids) in actions.items()},
            )

        g = SimpleNamespace(
            base=0.5,
            root=[(1, 1.0)],
            nodes=[
                None,
                node(
                    1,
                    a=(-0.02, [(2, 0.65), (3, 0.35)]),
                    b=(0.01, [(2, 0.2), (3, 0.8)]),
                    c=(-0.2, []),
                ),
                node(2, d=(0.08, [(4, 0.8)]), e=(0.025, [])),
                node(2, d=(0.04, [(4, 0.4)]), e=(0.02, [(4, 1.0)])),
                node(3, f=(0.12, []), g=(0.01, [])),
            ],
        )
        pool = {1: {"a", "b", "c"}, 2: {"d", "e"}, 3: {"f", "g"}}
        active, _ = live(g, pool)
        _, visits = tighten(g, pool, active)
        self.assertAlmostEqual(visits[2], 1.0)
        policies = []
        for a, b, c in itertools.product(*pool.values()):
            book = {1: a, 2: b, 3: c}
            used = {}

            def walk(i):
                u = g.nodes[i][0]
                used[u] = book[u]
                _, v, kids, _ = g.nodes[i][-1][book[u]]
                return v + sum(p * walk(k) for k, p in kids)

            policies.append((g.base + walk(1), used))
        floor = max(v for v, _ in policies) - 0.01
        mask, bounds = shrink(g, pool, floor, False)
        for v, used in policies:
            self.assertLessEqual(v, bounds["upper"] + 1e-10)
            if v >= floor:
                self.assertTrue(all(m in mask[u] for u, m in used.items()))
        self.assertNotIn("c", mask[1])


class PortableBook(unittest.TestCase):
    def fixture(self):
        # Different Black move orders arrive at a single White decision.
        moves = {}
        routes = []
        for before, move in [
            ("", "a3"),
            ("a3 a6", "h3"),
            ("a3 h6", "h3"),
            ("a3 a6 h3 h6", "b3"),
            ("a3 h6 h3 a6", "b3"),
        ]:
            b = walkthrough(before)
            moves[key(b)] = dict(
                epd=key(b), san=move, n=120, cost=0.01, cp=20, gate_score=0.52
            )
            routes.append(
                dict(
                    before=before,
                    epd=b.epd(en_passant="fen"),
                    move=move,
                    frequency=0.25,
                    objective_mass=0.24,
                    relative=0.01,
                    rolling=0.03,
                    games=120,
                )
            )
        assert len(moves) == 4
        return dict(moves=list(moves.values())), dict(
            routes=routes, blocked=[], summary=dict(side="w", visited=4)
        )

    def test_transpositions_survive_export(self):
        book, replay = self.fixture()
        rows, pgn = render("White", book, replay)
        self.assertEqual(len(rows), 4)
        self.assertEqual(sum(x["routes"] for x in rows), 5)
        self.assertEqual(pgn.count("[Event "), 2)
        self.assertIn("1. a3 a6 2. h3 h6 3. b3", pgn)
        self.assertIn("1. a3 h6 2. h3 a6 3. b3", pgn)

    def test_blocked_or_wrong_route_fails(self):
        for mode in ("blocked", "changed", "missing", "duplicate"):
            book, replay = self.fixture()
            if mode == "blocked":
                replay["blocked"].append({})
            elif mode == "changed":
                replay["routes"][-1]["before"] = "a3 h6 h3 b6"
            elif mode == "missing":
                replay["routes"].pop(1)
            else:
                replay["routes"].append(replay["routes"][0])
            with self.assertRaises(AssertionError):
                render("White", book, replay)


if __name__ == "__main__":
    unittest.main()
