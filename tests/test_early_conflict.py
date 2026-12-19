"""提早撞檔檢查（jet/sched_early.py）：還沒放行的卡一推上來就試合，撞了只通知不退回。"""
import json
import os
import subprocess
import tempfile
import unittest

from jet import notify, store
from jet.gitops import GitRepo
from tests.test_cardflow import CF


class EarlyConflict(CF):
    def mk_early(self, on=True, **kw):
        return self.mk(policy={"early_conflict": on}, **kw)

    def obs(self):
        return json.loads(store.get_meta(self.con, "obs_early_conflicts", "{}"))

    def test_off_by_default_emits_nothing(self):
        self.mk()
        self.repo.add("a", conflict_main=True); self.ent("a")
        self.tick(3)
        self.assertFalse(self.events("conflict_early"))
        self.assertEqual(self.obs(), {})

    def test_unapproved_conflict_emits_once_and_keeps_state(self):
        self.mk_early()
        self.repo.add("a", conflict_main=True); self.ent("a")
        self.tick(2)
        before = self.state("a")
        self.tick(4)
        ev = self.events("conflict_early", "a")
        self.assertEqual(len(ev), 1)                          # 同一個頭、同一個 main 只發一次
        d = json.loads(ev[0]["detail"])
        self.assertEqual(d["base"], "main")
        self.assertTrue(d["files"])
        self.assertEqual(self.state("a"), before)             # 只通知：不退回、不改狀態
        self.assertNotEqual(self.state("a"), "rejected")
        self.assertFalse(self.events("conflict", "a"))
        self.assertIn("a", self.obs()["branches"])

    def test_clean_card_emits_nothing(self):
        self.mk_early()
        self.repo.add("a"); self.ent("a")
        self.tick(3)
        self.assertFalse(self.events("conflict_early"))
        self.assertEqual(self.obs()["branches"], {})

    def test_cleared_after_fix(self):
        self.mk_early()
        self.repo.add("a", conflict_main=True); self.ent("a")
        self.tick(2)
        self.repo.push_new("a")                               # 推新頭，不撞了
        self.tick(2)
        self.assertEqual(len(self.events("conflict_cleared", "a")), 1)
        self.assertEqual(self.obs()["branches"], {})
        self.tick(3)
        self.assertEqual(len(self.events("conflict_cleared", "a")), 1)

    def test_recheck_when_main_moves(self):
        self.mk_early()
        self.repo.add("a"); self.ent("a")
        self.repo.add("b"); self.appr("b")
        self.tick(2)
        self.assertFalse(self.events("conflict_early"))
        self.repo.branches["a"]["conflict_main"] = True       # b 合進 main 之後 a 才撞
        self.go(until=lambda: self.state("b") == "merged")
        self.tick(2)
        self.assertEqual(len(self.events("conflict_early", "a")), 1)

    def test_approved_card_uses_normal_reject_path(self):
        self.mk_early()
        self.repo.add("a", conflict_main=True); self.appr("a")
        self.go(until=lambda: self.state("a") == "rejected")
        self.assertTrue(self.events("conflict", "a"))
        self.assertFalse(self.events("conflict_early", "a"))

    def test_child_with_parent_head_inside_is_not_probed(self):
        self.mk_early()
        self.repo.add("p"); self.ent("p")
        self.repo.add("c", conflict_main=True); self.ent("c", parent="p")
        self.tick(3)
        self.assertFalse(self.events("conflict_early", "c"))  # 父卡的頭已在子卡裡：等父卡，自己不試

    def test_child_with_stale_parent_probed_against_parent(self):
        self.mk_early()
        self.repo.add("p"); self.ent("p")
        self.repo.add("c", conflict_main=True); self.ent("c", parent="p")
        self.repo.broken.add((self.sha("p"), self.sha("c")))  # 父卡有新頭，子卡還沒接上
        self.tick(3)
        ev = self.events("conflict_early", "c")
        self.assertEqual(len(ev), 1)
        self.assertEqual(json.loads(ev[0]["detail"])["base"], "p")

    def test_payload_carries_files(self):
        self.mk_early()
        self.repo.add("a", conflict_main=True); self.ent("a")
        self.tick(2)
        row = self.events("conflict_early", "a")[0]
        p = notify._enrich(self.con, row)
        self.assertEqual(p["base"], "main")
        self.assertTrue(p["files"])
        self.assertIn("會撞", p["detail"])

    def test_config_rejects_non_bool(self):
        from jet import config
        with self.assertRaises(config.ConfigError):
            self.mk(policy={"early_conflict": "yes"})


class ConflictFilesRealGit(unittest.TestCase):
    """真 git：conflict_files 列得出撞的檔；重產清單內的檔不列。"""

    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.src = os.path.join(self.t.name, "src")
        os.makedirs(self.src)
        self.g("init", "-q", "-b", "main")
        body = "".join(f"l{i}\n" for i in range(12))
        self.put("a.txt", body); self.put("gen.txt", body); self.g("commit", "-q", "-m", "init")
        self.g("checkout", "-q", "-b", "dev/x")
        self.put("a.txt", body.replace("l3\n", "x3\n")); self.put("gen.txt", body.replace("l3\n", "x3\n"))
        self.g("commit", "-q", "-m", "x")
        self.g("checkout", "-q", "main")
        self.put("a.txt", body.replace("l3\n", "m3\n")); self.put("gen.txt", body.replace("l3\n", "m3\n"))
        self.g("commit", "-q", "-m", "m")
        self.repo = GitRepo(self.src, os.path.join(self.t.name, "work"))
        self.repo.fetch()

    def g(self, *a):
        env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
        subprocess.run(["git", *a], cwd=self.src, check=True, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def put(self, name, text):
        with open(os.path.join(self.src, name), "w") as f:
            f.write(text)
        self.g("add", name)

    def test_lists_conflicting_files(self):
        main, x = self.repo.main_sha(), self.repo.list_branches()["dev/x"]
        self.assertTrue(self.repo.conflicts_with(x, main))
        self.assertEqual(self.repo.conflict_files(x, main), ["a.txt", "gen.txt"])

    def test_clean_returns_empty(self):
        main = self.repo.main_sha()
        self.assertEqual(self.repo.conflict_files(main, main), [])


if __name__ == "__main__":
    unittest.main()
