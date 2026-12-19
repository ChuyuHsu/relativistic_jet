"""舊放行沿用（TOOL-MERGE-DAG「舊放行」，Opus High 12-19 19:30）：新頭跟放行版本不同時，
只有「放行之後只做了乾淨併 main」才沿用舊放行；手改一行、merge 之外夾提交都作廢。

上半段用臨時 git repo 測 GitRepo.clean_merge_carry 的三條判定；下半段用假 repo 測排隊器接上之後
守門（_approved_sha_mismatch／_judge_approved）的行為與事件 approval_carried／approval_void。"""
import os
import subprocess
import unittest

from jet import store
from tests.test_cardflow import CF
from tests.test_gitops import Base, sh


class CleanMergeCarryGit(Base):
    def setUp(self):
        super().setUp()
        self.ap = self.make("dev/x", {"b.txt": "bbb 卡改\n"})          # 放行版本：卡只改 b.txt
        sh(self.dev, "checkout", "-q", "main")
        sh(self.dev, "reset", "-q", "--hard", "origin/main")
        self.write("c.txt", "ccc main 改\n")
        self.main2 = self.commit("main 前進")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()

    def merge_main(self, edit=None, extra=None):
        sh(self.dev, "checkout", "-q", "-B", "dev/x", self.ap)
        sh(self.dev, "merge", "-q", "--no-edit", "--no-ff", "origin/main")
        if edit:                                                          # 併 main 時順手改一行（amend 進 merge）
            self.write(*edit)
            sh(self.dev, "add", "-A")
            sh(self.dev, "commit", "-q", "--amend", "--no-edit")
        if extra:                                                         # merge 之外夾一個提交
            self.write(*extra)
            self.commit("夾帶")
        return self.push("dev/x")

    def carry(self, head):
        return self.repo.clean_merge_carry(self.ap, head, self.repo.main_sha())

    def test_clean_merge_main_is_carried(self):
        head = self.merge_main()
        self.assertEqual(self.carry(head), (True, "clean_merge"))

    def test_same_head_is_carried(self):
        self.assertEqual(self.carry(self.ap), (True, "clean_merge"))

    def test_hand_edit_in_merge_is_void_tree_differs(self):
        head = self.merge_main(edit=("a.txt", "手改\n"))
        ok, why = self.carry(head)
        self.assertFalse(ok)
        self.assertTrue(why.startswith("tree_differs"), why)

    def test_extra_commit_beside_merge_is_void(self):
        head = self.merge_main(extra=("b.txt", "bbb 夾帶\n"))
        ok, why = self.carry(head)
        self.assertFalse(ok)
        self.assertTrue(why.startswith("non_merge"), why)

    def test_not_descendant_is_void(self):
        head = self.make("dev/x", {"b.txt": "重寫\n"})                    # 從 main 重開（放行版本不是祖先）
        self.assertEqual(self.carry(head)[1], "not_ancestor")

    def test_merge_of_non_main_branch_is_void(self):
        other = self.make("dev/y", {"a.txt": "別張卡\n"})
        sh(self.dev, "checkout", "-q", "-B", "dev/x", self.ap)
        sh(self.dev, "merge", "-q", "--no-edit", "--no-ff", other)
        head = self.push("dev/x")
        ok, why = self.carry(head)
        self.assertFalse(ok)
        self.assertTrue(why.startswith("not_main_merge"), why)

    def test_conflict_resolved_by_hand_is_void(self):
        sh(self.dev, "checkout", "-q", "main")
        self.write("b.txt", "bbb main 也改\n")
        self.commit("main 改同一行")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()
        sh(self.dev, "checkout", "-q", "-B", "dev/x", self.ap)
        r = subprocess.run(["git", "merge", "-q", "--no-edit", "origin/main"], cwd=self.dev, capture_output=True)
        self.assertNotEqual(r.returncode, 0)                              # 真的撞了
        self.write("b.txt", "bbb 人工解\n")
        sh(self.dev, "add", "-A")
        sh(self.dev, "commit", "-q", "--no-edit")
        head = self.push("dev/x")
        ok, why = self.carry(head)
        self.assertFalse(ok)
        self.assertTrue(why.startswith("merge_conflict"), why)


class CarryScheduler(CF):
    """排隊器接上：假 repo 給 clean_merge_carry 的答案，看守門與事件。"""

    def setup_new_head(self, verdict):
        self.mk(delay=5, workflow={"mode": "direct_merge"})
        store.set_meta(self.con, "emit_machine_events", "1")
        self.repo.add("a")
        self.appr("a")
        self.tick(2)
        ap = "a" * 40
        row = dict(self.row("a"))
        row["approved_sha"], row["head_sha"] = ap, "b" * 40
        self.repo.clean_merge_carry = lambda a, h, m: verdict
        return row, ap

    def test_clean_merge_passes_guard_and_records_carried(self):
        row, ap = self.setup_new_head((True, "clean_merge"))
        self.assertFalse(self.s._approved_sha_mismatch(row))
        self.assertEqual(self.s._judge_approved(row, ap), "yes")
        ev = self.events("approval_carried", "a")
        self.assertEqual(len(ev), 1)                                      # 同一對版本只記一次
        self.assertIn('"reason": "clean_merge"', ev[0]["detail"])

    def test_tree_differs_is_held_and_records_void(self):
        row, ap = self.setup_new_head((False, "tree_differs abc"))
        self.assertTrue(self.s._approved_sha_mismatch(row))
        ev = self.events("approval_void", "a")
        self.assertEqual(len(ev), 1)
        self.assertIn('"reason": "tree_differs"', ev[0]["detail"])

    def test_non_merge_is_held(self):
        row, ap = self.setup_new_head((False, "non_merge abc"))
        self.assertTrue(self.s._approved_sha_mismatch(row))
        self.assertIn('"reason": "non_merge"', self.events("approval_void", "a")[0]["detail"])

    def test_repo_without_method_keeps_old_strict_rule(self):
        self.mk(delay=5, workflow={"mode": "direct_merge"})
        self.repo.add("a")
        self.appr("a")
        self.tick(2)
        row = dict(self.row("a"))
        row["approved_sha"], row["head_sha"] = "a" * 40, "b" * 40
        self.assertFalse(hasattr(self.repo, "clean_merge_carry"))
        self.assertTrue(self.s._approved_sha_mismatch(row))


if __name__ == "__main__":
    unittest.main()
