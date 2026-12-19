"""合併守門迴歸：要合的版本必須就是放行版本。

樣本對應放行版本外洩事件：純文件卡放行 H1 → 撞檔退回 → 併 main 解衝突新頭 H2 →
舊邏輯用「非合併提交補丁子集」把 H2 沿用成已放行並直接壓合，未審的新頭進了 main。
本檔先測判定與比對，再測純文件與一般卡兩條合入路徑同形重演，最後測合入當下的現場三方比
（掃描後又被推新頭的空窗）與換版防呆（切 current 前要驗守門在不在、測試在該樹跑過沒）。"""
import os
import shutil
import tempfile
import types
import unittest

from jet import guard, store
from jet.gitops import StackResult
from tests.test_cardflow import CF


class ApprovedShaGuardTest(CF):
    def mk_direct(self):
        return self.mk(workflow={"mode": "direct_merge"})

    def queue_error_mismatch(self, branch):
        rows = self.events("queue_error", branch)
        return [r for r in rows if "不是放行版本" in (r["detail"] or "")]

    def test_new_head_after_approval_is_held_until_reapproved(self):
        self.mk(delay=5, workflow={"mode": "direct_merge"})  # 自測慢一點，頭在測完前先換掉
        self.repo.add("a")
        self.appr("a")                                       # 放行版本 a-1
        self.tick(2)
        self.repo.push_new("a")                              # 分支頭變 a-2（併 main 解衝突的新提交同形）
        self.go(until=lambda: self.state("a") in ("queued", "selftest_green", "selftesting"))
        self.go(20)
        self.assertNotEqual(self.state("a"), "merged")       # 放行 hash 與要合 hash 不等：拒合
        self.assertEqual(self.repo.main, "m0")
        self.assertTrue(self.queue_error_mismatch("a"))      # 留待處理有回報
        self.ent("a", None, self.sha("a"))                   # 看板改放行目前版本（重新送審＋放行）
        self.go(until=lambda: self.state("a") == "merged")

    def test_judge_rejects_when_content_changed_even_if_patches_subset(self):
        """併 main 解衝突樣本：內容指紋不同、但非合併提交的補丁集合仍是子集——舊路徑會沿用放行，新判定必須說 no。"""
        self.mk(delay=5, workflow={"mode": "direct_merge"})
        self.repo.add("a")
        self.appr("a")
        self.tick(2)
        ap = self.row("a")["approved_sha"]
        self.repo.push_new("a")                              # 頭變了
        self.repo.content_id = lambda sha, base: "cid-ap" if sha == ap else "cid-head"
        self.repo.commit_ids = lambda sha, base: frozenset({"p1", "p2"}) if sha == ap else frozenset({"p1"})
        row = store.get_branch(self.con, "a")
        # 直接以目前資料列判定（列的 content_id 是掃描時算的舊值，改成新頭的指紋再判）
        fake_row = dict(row)
        fake_row["content_id"] = "cid-head"
        fake_row["head_sha"] = self.sha("a")
        self.assertTrue(self.s._same_patches(fake_row, ap))  # 補丁子集成立（舊救援路徑的形狀）
        self.assertEqual(self.s._judge_approved(fake_row, ap), "no")

    def test_mismatch_helper_prefix_and_equality(self):
        self.mk_direct()
        self.repo.add("a")
        self.appr("a")
        self.tick(2)
        row = dict(self.row("a"))
        self.assertFalse(self.s._approved_sha_mismatch(row))               # 頭＝放行版本
        row["head_sha"] = "zz-other"
        row["approved_sha"] = row["head_sha"][:1]                          # 太短的前綴不算相等
        self.assertTrue(self.s._approved_sha_mismatch(row))
        row["approved_sha"] = "abcdef1234"                                  # ≥7 碼前綴對得上算相等
        row["head_sha"] = "abcdef1234" + "0" * 30
        self.assertFalse(self.s._approved_sha_mismatch(row))

    def test_docs_only_incident_shape_held_until_reapproved(self):
        """本事件同形（純文件路）：放行 H1 → 撞檔退回 → 併 main 解衝突新頭 H2 →
        預期 queue_error、main 沒動、沒有 merged；重新放行 H2 後才合。"""
        self.mk(commands={"test": ["t"], "classify": ["python3", "-c", "print()"]})
        self.s.cfg.classify_cmd = None
        self.repo.add("d", files=("docs/x.md",), conflict_main=True)
        # 假 Repo 的 stack 不理 conflict_main：第一次疊合明示「疊不上 main」來重演撞檔退回那一步
        orig_stack, calls = self.repo.stack, [0]
        def flaky_stack(base, items):
            calls[0] += 1
            return StackResult([], []) if calls[0] == 1 else orig_stack(base, items)
        self.repo.stack = flaky_stack
        self.appr("d")                                       # 放行版本 d-1（H1）
        self.tick(1)
        self.con.execute("UPDATE branches SET docs_only=1 WHERE name='d'")
        self.go(until=lambda: self.state("d") == "rejected")  # 純文件疊不上 main：撞檔退回
        self.repo.push_new("d", conflict_main=False)          # 併 main 解衝突的新頭 d-2（H2），內容沒變
        self.tick(1)
        self.con.execute("UPDATE branches SET docs_only=1 WHERE name='d'")
        self.go(15)
        self.assertNotEqual(self.state("d"), "merged")        # 新頭不是放行版本：不合
        self.assertEqual(self.repo.main, "m0")                # main 沒動
        self.assertEqual(self.events("merged", "d"), [])      # 沒有 merged 事件
        self.assertTrue(self.queue_error_mismatch("d"))       # 留待處理有回報
        self.appr("d")                                        # 重新送審、放行目前版本 H2
        self.go(until=lambda: self.state("d") == "merged")
        self.assertEqual(self.events("merged", "d")[0]["commit_sha"], "d-2")

    def test_batch_mode_new_head_held_until_reapproved(self):
        """一般卡同形（批測路）：自測途中換頭，照測（內容同指紋），但組批時被擋、重新放行後才合。"""
        self.mk(delay=5)                                      # gate_batch＋先審後測，自測慢一點
        self.repo.add("a")
        self.appr("a")                                        # 放行版本 a-1
        self.tick(2)
        self.repo.push_new("a")                              # 分支頭變 a-2
        self.go(until=lambda: self.state("a") in ("queued", "selftest_green", "selftesting"))
        self.go(25)
        self.assertNotEqual(self.state("a"), "merged")
        self.assertEqual(self.repo.main, "m0")
        self.ent("a", None, self.sha("a"))                   # 重新放行目前版本
        self.go(until=lambda: self.state("a") == "merged")

    def test_fresh_remote_head_after_scan_is_held(self):
        """合入當下現場比：資料庫頭與放行版本相同，但掃描後遠端又被推了新頭——
        fetch＋rev-parse 現場查到的才是要合的東西，不合就擋。"""
        self.mk(delay=5, workflow={"mode": "direct_merge"})
        self.repo.add("a")
        self.appr("a")                                        # 放行版本 a-1，資料庫頭也是 a-1
        self.tick(2)
        self.repo.remote_heads["a"] = "a-9"                   # 掃描之後遠端頭被推走（資料庫還不知道）
        self.go(30)
        self.assertNotEqual(self.state("a"), "merged")
        self.assertEqual(self.repo.main, "m0")
        errs = self.queue_error_mismatch("a")
        self.assertTrue(errs)
        self.assertIn("a-9", errs[0]["detail"])               # 告警寫的是現場查到的頭
        self.repo.remote_heads["a"] = self.sha("a")           # 遠端頭回到放行版本（推走的新頭被撤回）
        self.go(until=lambda: self.state("a") == "merged")

    def test_no_approved_sha_no_mismatch(self):
        """沒有放行版本（非外部來源模式）不歸這條管：照舊合，不被守門誤擋。"""
        self.mk_direct()
        self.repo.add("a")
        self.appr("a")
        self.go(until=lambda: self.state("a") == "merged")   # 正常情形照舊合


class DeployGuardCheckTest(unittest.TestCase):
    """換版防呆：要切 current 的 release 樹必須含守門與其測試，且測試在該樹跑過。"""

    def setUp(self):
        self.root = tempfile.mkdtemp(prefix="jet-guard-root-")
        os.makedirs(os.path.join(self.root, "releases"))

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def release(self, name, with_symbol=True, with_test=True):
        d = os.path.join(self.root, "releases", name)
        os.makedirs(os.path.join(d, "jet"))
        os.makedirs(os.path.join(d, "tests"))
        with open(os.path.join(d, "jet", "sched_source.py"), "w", encoding="utf-8") as f:
            f.write("def _approved_sha_mismatch(self, row):\n    return False\n" if with_symbol
                    else "# 沒有守門的舊樹\n")
        # 切版檢查改讀必填功能清單後，假樹要帶清單（守門那一行）才進得了後面的判法
        with open(os.path.join(d, "jet", "required_features.txt"), "w", encoding="utf-8") as f:
            f.write("QUEUE-GUARD _approved_sha_mismatch tests/test_queue_guard.py\n")
        if with_test:
            with open(os.path.join(d, "tests", "test_queue_guard.py"), "w", encoding="utf-8") as f:
                f.write("# 守門迴歸測試\n")
        return d

    @staticmethod
    def ok_runner(argv, cwd):
        return types.SimpleNamespace(returncode=0, stdout="1 passed", stderr="")

    @staticmethod
    def red_runner(argv, cwd):
        return types.SimpleNamespace(returncode=1, stdout="FAILED x", stderr="")

    def test_tree_without_guard_is_refused(self):
        self.release("bad", with_symbol=False)
        with self.assertRaises(guard.GuardError) as cm:
            guard.check_release_guard(self.root, "bad", runner=self.ok_runner)
        self.assertIn("_approved_sha_mismatch", str(cm.exception))

    def test_tree_without_guard_test_is_refused(self):
        self.release("bad", with_test=False)
        with self.assertRaises(guard.GuardError) as cm:
            guard.check_release_guard(self.root, "bad", runner=self.ok_runner)
        self.assertIn("test_queue_guard.py", str(cm.exception))

    def test_tree_with_guard_but_red_test_is_refused(self):
        self.release("bad")
        with self.assertRaises(guard.GuardError):
            guard.check_release_guard(self.root, "bad", runner=self.red_runner)

    def test_tree_with_guard_and_green_test_passes(self):
        self.release("good")
        self.assertTrue(guard.check_release_guard(self.root, "good", runner=self.ok_runner))

    def test_cli_deploy_refuses_bad_tree_and_keeps_current(self):
        from jet import cli
        self.release("vcur")
        self.release("bad", with_symbol=False)
        guard.deploy(self.root, "vcur")                      # 現行版（原語，不經檢查）
        rc = cli.main(["deploy", "--root", self.root, "bad"])
        self.assertEqual(rc, 1)
        self.assertEqual(guard._target(self.root, "current"), "vcur")   # current 沒動
