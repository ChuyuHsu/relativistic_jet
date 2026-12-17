import json, os, tempfile, unittest
from unittest import mock

from jet import config

GOOD = {"git": {"remote": "x"}, "cores": {"pool": "2-9"},
        "commands": {"test": ["t", "{layer}"]}}


class ConfigTest(unittest.TestCase):
    def test_parse_defaults(self):
        c = config.parse(GOOD)
        self.assertEqual(c.pool, list(range(2, 10)))
        self.assertEqual(c.batch_max, 16)
        self.assertTrue(c.require_approval)

    def test_disk_worktree_defaults_and_parse(self):
        c = config.parse(GOOD)
        self.assertEqual(c.disk_worktree_globs, [])
        self.assertEqual(c.disk_worktree_remote, "origin")
        self.assertEqual(c.disk_worktree_min_age_s, 86400)
        self.assertEqual(c.disk_worktree_target_ratio, 0.95)
        self.assertEqual(c.disk_blocked_after_s, 600)
        d = json.loads(json.dumps(GOOD))
        d["disk"] = {"quota_mb": 100, "worktree_globs": ["/x/wt_*"], "worktree_exclude": ["/x/keep"],
                     "worktree_remote": "upstream", "worktree_min_age_seconds": 3600,
                     "worktree_target_ratio": 0.9, "blocked_after_seconds": 300}
        c2 = config.parse(d)
        self.assertEqual(c2.disk_worktree_globs, ["/x/wt_*"])
        self.assertEqual(c2.disk_worktree_exclude, ["/x/keep"])
        self.assertEqual(c2.disk_worktree_remote, "upstream")
        self.assertEqual((c2.disk_worktree_min_age_s, c2.disk_worktree_target_ratio, c2.disk_blocked_after_s), (3600, 0.9, 300))
        d["disk"]["worktree_target_ratio"] = 1.5
        with self.assertRaises(config.ConfigError):
            config.parse(d)

    def test_missing_test_cmd(self):
        with self.assertRaises(config.ConfigError):
            config.parse({"git": {"remote": "x"}, "cores": {"pool": "2"}, "commands": {}})

    def test_bad_points(self):
        d = json.loads(json.dumps(GOOD)); d["limits"] = {"points": [8, 2]}
        with self.assertRaises(config.ConfigError):
            config.parse(d)

    def test_dup_cores(self):
        d = json.loads(json.dumps(GOOD)); d["cores"]["pool"] = "2-4,3"
        with self.assertRaises(config.ConfigError):
            config.parse(d)

    def test_safe_reload_keeps_old(self):
        old = config.parse(GOOD)
        with tempfile.TemporaryDirectory() as t:
            p = os.path.join(t, "c.json")
            with open(p, "w") as f:
                f.write("{壞的")
            self.assertIs(config.safe_reload(p, old), old)

    def test_example_config_valid(self):
        here = os.path.dirname(__file__)
        config.load(os.path.join(here, "..", "examples", "jet.example.json"))


BASE = {
    "git": {"remote": "origin", "main": "main"},
    "cores": {"pool": "2-9", "batch_cores": 1},
    "limits": {"batch_max": 16, "batch_timeout_s": 3600, "selftest_timeout_s": 600},
    "commands": {"test": ["run-tests", "{layer}"], "classify": ["classify"]},
    "compose": {"regen": {"cmd": ["regen"], "paths": ["gen.txt"]}},
}


class ConfigBaseOverrideTest(unittest.TestCase):
    """底＋覆寫兩份：覆寫只寫跟底不同的鍵，深層合併，載入印 config_diff。全用暫存目錄與通用鍵，不碰真實部署檔。"""

    def setUp(self):
        self._env = mock.patch.dict(os.environ, {}, clear=False)
        self._env.start()
        self.addCleanup(self._env.stop)
        os.environ.pop(config.BASE_ENV, None)          # 不讓外面的環境變數污染測試
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.base_path = os.path.join(self.t.name, "base.json")
        self.over_path = os.path.join(self.t.name, "jet.json")
        with open(self.base_path, "w", encoding="utf-8") as f:
            json.dump(BASE, f)

    def _write_over(self, over):
        with open(self.over_path, "w", encoding="utf-8") as f:
            json.dump(over, f)
        return self.over_path

    def test_missing_section_uses_base(self):
        # 覆寫少了 compose／commands／git 幾段：全用底的，只有 pool 是覆寫的
        p = self._write_over({"base_config": "base.json", "cores": {"pool": "4-7"}})
        with self.assertLogs("jet.config", level="INFO") as cm:
            c = config.load(p)
        self.assertEqual(c.pool, [4, 5, 6, 7])
        self.assertEqual(c.test_cmd, ["run-tests", "{layer}"])
        self.assertIsNotNone(c.compose_regen)
        self.assertEqual(c.compose_regen["paths"], ["gen.txt"])
        self.assertEqual(c.batch_timeout_s, 3600)
        self.assertEqual(c.base_config_path, os.path.abspath(self.base_path))

    def test_override_one_key_rest_from_base(self):
        # 覆寫只改 limits.batch_max：同段其餘鍵、別段全用底的（深層合併，不是整段蓋掉）
        p = self._write_over({"limits": {"batch_max": 8}})
        c = config.load(p, self.base_path)
        self.assertEqual(c.batch_max, 8)
        self.assertEqual(c.batch_timeout_s, 3600)
        self.assertEqual(c.selftest_timeout_s, 600)
        self.assertEqual(c.pool, list(range(2, 10)))

    def test_diff_line_lists_only_changed_key_names(self):
        # 兩份都在：log 有 config_diff 行，列跟底不同的鍵名（值相同的不列、缺鍵不列），且只印鍵名不印值
        p = self._write_over({"git": {"remote": "origin"},                       # 跟底一樣：不列
                              "cores": {"pool": "4-7"},                          # 改了：列
                              "limits": {"batch_max": 8},                        # 改了：列
                              "notify": {"url": "https://example.invalid/不該出現的值"}})   # 底沒有：列鍵名
        with self.assertLogs("jet.config", level="INFO") as cm:
            config.load(p, self.base_path)
        text = "\n".join(cm.output)
        self.assertIn("config_diff keys=cores.pool,limits.batch_max,notify.url", text)
        self.assertNotIn("git.remote", text)
        self.assertNotIn("不該出現的值", text)

    def test_env_var_points_to_base(self):
        p = self._write_over({"cores": {"pool": "4-7"}})
        with mock.patch.dict(os.environ, {config.BASE_ENV: self.base_path}):
            c = config.load(p)
        self.assertEqual(c.pool, [4, 5, 6, 7])
        self.assertEqual(c.batch_max, 16)

    def test_no_base_keeps_old_behavior(self):
        # 沒給底：稀疏覆寫檔單獨載入照舊因缺段被拒（相容舊行為，不靜默補值）
        p = self._write_over({"cores": {"pool": "4-7"}})
        with self.assertRaises(config.ConfigError):
            config.load(p)

    def test_base_missing_does_not_fall_back_silently(self):
        p = self._write_over({"base_config": "沒有這份.json", "cores": {"pool": "4-7"}})
        with self.assertRaises(OSError):
            config.load(p)

    def test_bad_base_key_type_rejected(self):
        p = self._write_over({"base_config": 123, "cores": {"pool": "4-7"}})
        with self.assertRaises(config.ConfigError):
            config.load(p)

    def test_deep_merge_and_diff_keys_units(self):
        base = {"a": {"x": 1, "y": [1, 2]}, "b": 2}
        over = {"a": {"y": [3], "z": {"n": 1}}, "c": {"m": 1, "k": 2}}
        merged = config.deep_merge(base, over)
        self.assertEqual(merged, {"a": {"x": 1, "y": [3], "z": {"n": 1}}, "b": 2, "c": {"m": 1, "k": 2}})
        self.assertEqual(base, {"a": {"x": 1, "y": [1, 2]}, "b": 2})       # 輸入沒被改到
        self.assertEqual(config.diff_keys(base, over), ["a.y", "a.z.n", "c.k", "c.m"])
        self.assertEqual(config.diff_keys(base, {"a": {"x": 1}}), [])       # 值相同、沒寫的鍵都不算差異

    def test_safe_reload_with_base_keeps_old_on_bad_base(self):
        old = config.parse(GOOD)
        bad_base = os.path.join(self.t.name, "bad.json")
        with open(bad_base, "w") as f:
            f.write("{壞的")
        p = self._write_over({"cores": {"pool": "4-7"}})
        self.assertIs(config.safe_reload(p, old, bad_base), old)

    def test_cli_base_config_flag(self):
        from jet import cli
        p = self._write_over({"cores": {"pool": "4-7"}})
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(config.BASE_ENV, None)
            with self.assertLogs("jet.config", level="INFO") as cm:
                rc = cli.main(["check-config", p, "--base-config", self.base_path])
        self.assertEqual(rc, 0)
        self.assertNotIn(config.BASE_ENV, os.environ)           # patch 退場後旗標轉的環境變數不外洩到呼叫端
        self.assertIn("config_diff keys=cores.pool", "\n".join(cm.output))


if __name__ == "__main__":
    unittest.main()
