"""合併守門：急修卡開著時只合修紅燈的卡；要合的版本必須就是放行版本。
樣本對應：背景循環點名兇手開急修卡後，非修紅燈的卡曾照常合入；
放行後併 main 解衝突的新頭被「補丁子集」沿用放行、沒人審就合入。"""
import json
from types import SimpleNamespace

from jet import ops, store
from tests.test_cardflow import CF


class HotfixGuardTest(CF):
    def mk_direct(self):
        return self.mk(workflow={"mode": "direct_merge"})

    def test_hotfix_guard_blocks_nonfixer_allows_fixer_then_clears_on_green(self):
        self.mk_direct()
        # 背景循環在某次合入後點名兇手：此刻宣告 main 紅＋立急修守門（_loop_conclude 的路徑）
        self.repo.main_red = {"X"}
        self.s._declare_main_red({"X"}, "culprit")
        self.s._declare_hotfix_guard({"X"}, "HOTFIX-culprit", "c1", "culprit")
        self.repo.add("a")                                   # a 沒修 X
        self.appr("a")
        self.go(until=lambda: self.state("a") == "queued")
        self.go(15)
        self.assertEqual(self.state("a"), "queued")          # 急修守門開著：a 不准合
        self.assertEqual(self.repo.main, "m0")
        self.repo.add("fix", fixes={"X"})                    # 這張讓 X 轉綠
        self.appr("fix")
        self.go(until=lambda: self.state("fix") == "merged")
        self.assertEqual(self.state("a"), "queued")          # main 前進了，守門還在：a 繼續等
        self.assertIsNotNone(self.s._hotfix_guard())
        self.assertIsNone(self.s._main_red())                # 自測宣告綁舊 main，已失效（守門不綁）
        # 背景整輪對新 main 零失敗全綠：守門解除，a 照舊合入
        res = SimpleNamespace(status="pass", failed_items=set())
        self.s._loop_result(self.repo.main, res)
        self.assertIsNone(self.s._hotfix_guard())
        self.go(until=lambda: self.state("a") == "merged")

    def test_hotfix_guard_cleared_by_main_red_ack(self):
        self.mk_direct()
        self.s._declare_main_red({"X"}, "culprit")
        self.s._declare_hotfix_guard({"X"}, "HOTFIX-culprit", "c1", "culprit")
        ops.apply(self.con, "main-red-ack", {}, "tester")
        self.assertIsNone(self.s._hotfix_guard())

    def test_no_guard_no_block(self):
        self.mk_direct()
        self.repo.add("a")
        self.appr("a")
        self.go(until=lambda: self.state("a") == "merged")   # 正常情形照舊合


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
