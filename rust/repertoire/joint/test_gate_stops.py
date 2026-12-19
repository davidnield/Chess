import unittest
from types import SimpleNamespace

from gate_stops import adjustment, expand


class ExitTests(unittest.TestCase):
    def test_boundary_and_omitted_move(self):
        tiers = [(0., -.23), (.03, 0.)]
        self.assertEqual(adjustment(tiers, .03 - 1e-15), 0.)
        self.assertEqual(adjustment(tiers, .02999), -.23)
        with self.assertRaises(ValueError):
            adjustment(tiers, -.01)

    def test_transposition_and_unselected_siblings(self):
        # Same board, different paths. Half the opponent replies lead
        # outside this pool but still have priced training exit menus.
        g = SimpleNamespace(root=[(1, 1.)], cap=.08, keys=[None, "A", "B"],
            boards=[None, 1, 2], nodes=[None,
              (1, 0, True, None, .5, {
               "costly": (.06, .2, [(2, .5)], 20),
               "cheap": (0., .2, [(2, .5)], 20)}),
              (2, 2, True, None, .7, {"only": (0., -.1, [], 100)})])
        own = [(0., 0.)]
        tiers = [(0., -.2), (.04, 0.)]
        others = [(0., -.1), (.04, 0.)]
        table = {(1,m): (own, [(.5, tiers),(.5,others)]) for m in ("costly","cheap")}
        table[2,"only"] = (tiers, [])
        self.assertEqual(expand(g, table), 3)
        root = g.nodes[1][-1]
        for m, expected, with_move in [("costly",.55,.6),("cheap",.7,.65)]:
            _,gain,[(j,p)],_ = root[m]
            self.assertEqual(g.nodes[j][0], 2)
            self.assertAlmostEqual(.5+gain, expected)
            self.assertAlmostEqual(.5+gain+p*g.nodes[j][-1]["only"][1], with_move)
        with self.assertRaises(ValueError):
            expand(g, table)


if __name__ == "__main__":
    unittest.main()
