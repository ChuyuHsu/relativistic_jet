"""攤核（spread）與背景核段（background）：配核輪流、背景迴圈只用自己的核段。"""
import unittest

from jet import config
from jet.cores import CorePool, PhysicalPool

TOPO = {c: frozenset([c, c + 8]) if c < 8 else frozenset([c - 8, c]) for c in range(16)}   # 0..7 與 8..15 是兄弟


class SpreadTest(unittest.TestCase):
    def test_default_is_lowest_first(self):
        p = PhysicalPool(range(16), "all", TOPO)
        a = p.acquire(2)
        p.release(a)
        self.assertEqual(p.acquire(2), a)               # 沒開 spread：永遠挑最低的

    def test_spread_rotates_and_wraps(self):
        p = PhysicalPool(range(16), "all", TOPO, spread=True)
        seen = []
        for _ in range(4):
            g = p.acquire(2)
            seen.append(sorted(c for c in g if c < 8))
            p.release(g)
        self.assertEqual(seen, [[0, 1], [2, 3], [4, 5], [6, 7]])
        g = p.acquire(2)                                 # 繞回頭
        self.assertEqual(sorted(c for c in g if c < 8), [0, 1])

    def test_spread_skips_busy_and_keeps_siblings_together(self):
        p = PhysicalPool(range(16), "all", TOPO, spread=True)
        first = p.acquire(3)                              # 0,1,2（含兄弟 8,9,10）
        second = p.acquire(3)
        self.assertEqual(sorted(c for c in second if c < 8), [3, 4, 5])
        self.assertFalse(set(first) & set(second))
        for c in second:
            self.assertIn(c, p._unit_of[c])
            self.assertTrue(set(p._unit_of[c]) <= set(second))

    def test_logical_pool_spread(self):
        p = CorePool(range(8), spread=True)
        a = p.acquire(3); p.release(a)
        b = p.acquire(3)
        self.assertEqual((a, b), ([0, 1, 2], [3, 4, 5]))

    def test_background_segment_is_separate(self):
        p = PhysicalPool(range(16), "all", TOPO, spread=True, background=[6, 7, 14, 15])
        bg = p.acquire(1, segment="bg")
        self.assertTrue(set(bg) <= {6, 7, 14, 15})
        main = []
        while True:
            g = p.acquire(1, segment="main")
            if not g:
                break
            main += g
        self.assertTrue(set(main).isdisjoint({6, 7, 14, 15}))
        self.assertEqual(len(main), 12)                   # 主段 6 個實體核＝12 條執行緒，bg 沒被吃掉
        self.assertTrue(p.acquire(1, segment="bg"))       # bg 還有一個實體核


class ConfigTest(unittest.TestCase):
    def test_background_must_be_in_pool(self):
        import json, tempfile, os
        base = {"git": {"remote": "x"}, "cores": {"pool": "4-35", "background": "30-40"},
                "commands": {"test": ["t"]}}
        with tempfile.TemporaryDirectory() as d:
            f = os.path.join(d, "jet.json")
            json.dump(base, open(f, "w"))
            with self.assertRaises(config.ConfigError):
                config.load(f)
            base["cores"]["background"] = "30-35"
            base["cores"]["spread"] = True
            json.dump(base, open(f, "w"))
            c = config.load(f)
            self.assertEqual((c.spread, c.background), (True, [30, 31, 32, 33, 34, 35]))
            self.assertEqual(c.background_kinds, ("baseline", "loopprobe"))

    def test_forbidden_overlap_refuses(self):
        import json, tempfile, os
        base = {"git": {"remote": "x"}, "cores": {"pool": "4-35", "forbidden": "0-3,30-31"},
                "commands": {"test": ["t"]}}
        with tempfile.TemporaryDirectory() as d:
            f = os.path.join(d, "jet.json")
            json.dump(base, open(f, "w"))
            with self.assertRaises(config.ConfigError):
                config.load(f)
            base["cores"]["forbidden"] = "0-3,36-51"
            json.dump(base, open(f, "w"))
            self.assertEqual(config.load(f).forbidden[:4], [0, 1, 2, 3])


if __name__ == "__main__":
    unittest.main()


class PoolCheckTest(unittest.TestCase):
    def cfg(self, **cores):
        base = {"git": {"remote": "x"}, "cores": {"pool": "0-15", "selftest_cores": 2, "batch_cores": 4, "unit": "physical"},
                "commands": {"test": ["t"]}}
        base["cores"].update(cores)
        return config.parse(base)

    def test_background_too_small_fails(self):
        from jet.cores import pool_check
        c = self.cfg(background="6-7,14-15", background_unified=False)                  # 2 個實體核，背景工作要 4 個（舊分段模式才查）
        res = pool_check(c, TOPO)
        self.assertTrue(any(s == "fail" and "背景專用核段" in m for s, m in res), res)

    def test_main_too_small_fails(self):
        from jet.cores import pool_check
        c = self.cfg(background="1-7,9-15", background_unified=False)                   # 背景吃掉 7 個，主段只剩 1 個實體核，自測要 2 個
        res = pool_check(c, TOPO)
        self.assertTrue(any(s == "fail" and "主段" in m for s, m in res), res)

    def test_good_segmentation_ok(self):
        from jet.cores import pool_check
        c = self.cfg(background="4-7,12-15", background_unified=False)                  # 背景 4、主段 4
        res = pool_check(c, TOPO)
        self.assertFalse(any(s == "fail" for s, m in res), res)

    def test_no_background_unchanged(self):
        from jet.cores import pool_check
        res = pool_check(self.cfg(), TOPO)
        self.assertEqual([s for s, m in res], ["ok"])
