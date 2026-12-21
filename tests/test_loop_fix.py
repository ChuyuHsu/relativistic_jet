"""TOOL-JET-HOTFIX-HEAVY：背景二分結案開一般修卡 FIX-LOOP-*，不開 HOTFIX、不插隊。

- _loop_conclude emit 的 loop_culprit 帶 hotfix_id（欄位名照舊，看板以此開卡），值改 FIX-LOOP-<sha8>。
- 自測派工順序：dev/hotfix-* 仍最先（自測層紅緊急卡），dev/fix-loop-* 只認一般優先序（看板優先序＋等待升級），不靠名字插隊。
"""
import unittest

from jet import notify
from tests.test_scheduler import Base


def row(name, seen_at, override=0):
    return {"name": name, "seen_at": seen_at, "prio_override": override}


class LoopFixTest(Base):
    def test_loop_fix_conclude_emits_fix_loop_id(self):
        s = self.mk(workflow={"mode": "direct_merge"})
        self.con.execute(
            "INSERT OR IGNORE INTO branches(name,state,head_sha,content_id,seen_at,merged_sha,updated_at) "
            "VALUES('bad','merged','h','x',0,'c2',0)")
        s.main = "m0mainsha"
        s._loop_conclude({"cands": ["c0", "c1", "c2"], "hi": 2, "items": ["t1"]})
        e = notify._enrich(self.con, self.con.execute(
            "SELECT * FROM events WHERE kind='loop_culprit'").fetchone())
        self.assertEqual((e["culprit_branch"], e["culprit_commit"]), ("bad", "c2"))
        self.assertTrue(e["hotfix_id"].startswith("FIX-LOOP-"), e["hotfix_id"])
        self.assertEqual(e["hotfix_id"], "FIX-LOOP-c2")
        self.assertFalse(e["hotfix_id"].startswith("HOTFIX-"))

    def _keys(self, s, rows, now, prios):
        s._board_prio = lambda n: prios.get(n, float("inf"))
        return [r["name"] for r in sorted(rows, key=lambda r: s._selftest_order_key(r, now))]

    def test_fix_loop_not_hotfix_priority(self):
        """dev/fix-loop-* 不插隊：HOTFIX 仍最先；fix-loop 只比一般優先序，輸給看板優先序小的老卡。"""
        s = self.mk()
        now = 100 * 3600
        rows = [row("dev/fix-loop-c2", now - 60), row("old", now - 60), row("dev/hotfix-x", now - 60)]
        prios = {"dev/fix-loop-c2": 50, "old": 1, "dev/hotfix-x": 50}
        self.assertEqual(self._keys(s, rows, now, prios),
                         ["dev/hotfix-x", "old", "dev/fix-loop-c2"])

    def test_fix_loop_uses_general_priority(self):
        """同樣沒等多久時，fix-loop 依看板優先序排（序號小的先），名字本身不加分。"""
        s = self.mk()
        now = 100 * 3600
        rows = [row("dev/fix-loop-c2", now - 60), row("dev/normal", now - 60)]
        prios = {"dev/fix-loop-c2": 50, "dev/normal": 5}
        self.assertEqual(self._keys(s, rows, now, prios), ["dev/normal", "dev/fix-loop-c2"])


if __name__ == "__main__":
    unittest.main()
