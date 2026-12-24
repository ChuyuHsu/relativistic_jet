"""FIX-JET-DIRECT-DOCS：直合算好之後 main 只多了純文件，就接到新頭上，不整份作廢重算。

全部用臨時 git repo、真 stack()（含背景重產）、真 _direct_merge_step；每次都在「疊單交背景之後、合入之前」推遠端。
每個案例印一行 DD_CASE。
"""
import json
import os
import sys

from jet import config, db, store
from jet.gitops import GitRepo, RegenCfg
from jet.scheduler import Scheduler
from tests import test_child_base
from tests.test_gitops import sh
from tests.test_regen import RegenBase, gen, src
from tests.test_regen_offloop import NullExecutor

GENERATED = ["gen.txt", "count.txt", "docs/table.md"]


class DirectDocsTest(RegenBase):
    _H = test_child_base.ChildBaseTest
    row, wait, state = _H.row, _H.wait, _H.state

    def setUp(self):
        super().setUp()
        self.runlog = os.path.join(self.tmp, "regen_runs")
        self.write("docs/x.md", "一\n二\n三\n")
        self.write("docs/table.md", "表\n")
        self.commit("文件")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()
        self.main = self.repo.main_sha()

    def sched(self):
        # 真重產指令，外加每跑一次記一行（數重產次數）、慢半秒（讓別人推在算到一半時）
        cmd = [sys.executable, "-c", f"import runpy, time; time.sleep(0.5); open({self.runlog!r}, 'a').write('x\\n'); runpy.run_path('gen.py')"]
        d = {"git": {"remote": self.remote, "staging": "staging", "staging_patterns": ["dev/stg/*", "dev/stg-*"]},
             "paths": {"state_dir": os.path.join(self.tmp, "st")},
             "cores": {"pool": "0-31", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 4},
             "commands": {"test": ["t"]}, "policy": {"require_approval": False},
             "workflow": {"mode": "direct_merge", "loop": {"enabled": False}},
             "compose": {"regen": {"cmd": cmd, "paths": GENERATED, "timeout_s": 60}}}
        self.con = db.connect(os.path.join(self.tmp, "a.sqlite"))
        self.addCleanup(self.con.close)
        s = Scheduler(config.parse(d), self.con, self.repo, NullExecutor(), foreign_busy=lambda cores, pgids: set(),
                      resources_ok=lambda: True)
        self.addCleanup(s._stacker.finish_current)
        s.main = self.repo.main_sha()
        return s

    def regens(self):
        if not os.path.exists(self.runlog):
            return 0
        with open(self.runlog) as f:
            return len(f.readlines())

    def push_files(self, files, branch="main", fetch=True):
        """別人推了一筆到遠端；fetch=False 表示排隊器還沒看到。"""
        sh(self.dev, "fetch", "-q", "origin")
        sh(self.dev, "checkout", "-q", "-B", branch, f"origin/{branch}")
        for k, v in files.items():
            self.write(k, v)
        self.commit("別人推的")
        sh(self.dev, "push", "-q", "origin", branch)
        if fetch:
            self.repo.fetch()
        return sh(self.dev, "rev-parse", "HEAD")

    def queued(self, name="dev/ca", files=None):
        """一張放行、排隊中、會動到重產的卡；回傳卡頭。"""
        h = self.make(name, files or {"src.txt": src("^x"), "c.txt": "卡\n"})
        s = self.sched()
        self.row(name, h, state="queued")
        return s, h

    def merge(self, s):
        self.repo.fetch()
        s.main = self.repo.main_sha()
        s._direct_merge_step()

    def carried(self, cm):
        return sum("JET_STACK_CARRY step=direct" in x for x in cm.output)

    def fresh_tree(self, base, name, head):
        """另一份鏡像（快取不共用）在 base 上從頭疊一次的 tree。"""
        ref = GitRepo(self.remote, os.path.join(self.tmp, "work_ref"))
        ref.fetch()
        ref.regen = RegenCfg([sys.executable, "gen.py"], GENERATED, 60)
        return ref._out("rev-parse", ref.stack(base, [(name, head)]).prefixes[0] + "^{tree}")

    def say(self, case, **kv):
        """每個數字各印一行（驗收逐行比對）。"""
        for k, v in kv.items():
            print(f"\nDD_CASE {case} {k}={int(v)}", flush=True)

    def test_docs_moving(self):
        s, h = self.queued()
        base = None
        with self.assertLogs("jet", "INFO") as cm:
            self.merge(s)                                    # 交背景
            for i in range(3):                               # 還沒合入前連推三次文件
                self.assertEqual(self.state("dev/ca"), "queued")
                base = self.push_files({"docs/x.md": "一\n二\n三\n" + "多\n" * (i + 1)})
            self.wait(s, "direct")
            want = self.fresh_tree(base, "dev/ca", h)        # 合入後遠端分支會被刪，先算好
            self.merge(s)
        self.repo.fetch()
        tip = self.repo.main_sha()
        merged = self.state("dev/ca") == "merged" and self.repo.is_ancestor(base, tip) and tip != base
        same = merged and self.repo._out("rev-parse", tip + "^{tree}") == want
        self.say("docs_moving", merged=merged, regen=self.regens(), same_tree=same)
        self.assertTrue(merged)
        self.assertEqual((self.regens(), self.carried(cm)), (1, 1))
        self.assertTrue(same)
        self.assertEqual(self.show(tip, "docs/x.md"), "一\n二\n三\n多\n多\n多\n")
        self.assertEqual((self.show(tip, "c.txt"), self.show(tip, "gen.txt")), ("卡\n", gen("x")))

    def test_each_stack_overtaken(self):
        """每次算完要合之前又有人推文件（原本會一直重算）：第一次算完就合得進去。"""
        s, _ = self.queued()
        steps = 0
        while self.state("dev/ca") == "queued" and steps < 4:
            self.merge(s)
            self.wait(s, "direct")
            if self.state("dev/ca") == "queued":
                self.push_files({f"docs/n{steps}.md": "文\n"})
            steps += 1
        self.assertEqual((self.state("dev/ca"), steps, self.regens()), ("merged", 2, 1))

    def test_push_race(self):
        s, _ = self.queued()
        self.merge(s)
        self.wait(s, "direct")
        self.push_files({"docs/x.md": "一\n二\n三\n四\n"})
        real, raced = self.repo.fast_forward_main, []

        def ff(sha, expect):
            if not raced:                                    # 接好之後、推之前又有人推文件
                raced.append(self.push_files({"docs/y.md": "又一份\n"}, fetch=False))
            return real(sha, expect)
        self.repo.fast_forward_main = ff
        with self.assertLogs("jet", "INFO") as cm:
            self.merge(s)
            self.assertEqual(self.state("dev/ca"), "queued", "第一次推該被擋下、延後")
            self.merge(s)
        self.repo.fetch()
        tip = self.repo.main_sha()
        merged = self.state("dev/ca") == "merged" and tip != raced[0] and self.repo.is_ancestor(raced[0], tip)
        self.say("push_race", merged=merged, regen=self.regens())
        self.assertTrue(merged)
        self.assertEqual((self.regens(), self.carried(cm)), (1, 2))
        self.assertEqual((self.show(tip, "docs/y.md"), self.show(tip, "gen.txt")), ("又一份\n", gen("x")))

    def not_carried(self, case, files, card=None):
        """算完之後推 files：不准接，要重算；重算完照原流程走。回傳 (排隊器, 卡最後狀態)。"""
        s, _ = self.queued(files=card)
        self.merge(s)
        self.wait(s, "direct")
        before = self.regens()
        base = self.push_files(files)
        with self.assertLogs("jet", "INFO") as cm:
            self.merge(s)
            self.wait(s, "direct")
            self.merge(s)
        self.repo.fetch()
        self.say(case, carried=self.carried(cm))
        self.assertEqual(self.carried(cm), 0)
        self.assertTrue(self.repo.is_ancestor(base, self.repo.main_sha()))
        return self.state("dev/ca"), self.regens() - before

    def test_code_moving(self):
        self.assertEqual(self.not_carried("code_moving", {"src.txt": src("$y")}), ("merged", 1))
        self.assertEqual(self.show(self.repo.main_sha(), "gen.txt"), gen("x", "y"))

    def test_mixed_moving(self):
        self.assertEqual(self.not_carried("mixed_moving", {"docs/x.md": "改\n", "b.txt": "程式\n"}), ("merged", 1))

    def test_regen_path_moving(self):
        self.assertEqual(self.not_carried("regen_path_moving", {"docs/table.md": "手改表\n"}), ("merged", 1))

    def test_doc_conflict(self):
        got = self.not_carried("doc_conflict", {"docs/x.md": "一\n別人\n三\n"},
                               {"src.txt": src("^x"), "docs/x.md": "一\n卡\n三\n"})
        self.assertEqual(got, ("rejected", 0))
        self.assertEqual(self.show(self.repo.main_sha(), "docs/x.md"), "一\n別人\n三\n")
        self.assertIn("撞檔", store.get_branch(self.con, "dev/ca")["reject_reason"])

    def test_head_changed(self):
        s, _ = self.queued()
        self.merge(s)
        self.wait(s, "direct")
        h2 = self.make("dev/ca", {"src.txt": src("^x"), "c.txt": "卡第二版\n"})
        self.con.execute("UPDATE branches SET head_sha=? WHERE name='dev/ca'", (h2,))
        self.push_files({"docs/x.md": "改\n"})
        with self.assertLogs("jet", "INFO") as cm:
            self.merge(s)
            self.wait(s, "direct")
            self.merge(s)
        self.say("head_changed", carried=self.carried(cm))
        self.assertEqual((self.carried(cm), self.state("dev/ca")), (0, "merged"))
        self.repo.fetch()
        self.assertEqual(self.show(self.repo.main_sha(), "c.txt"), "卡第二版\n")

    def test_stg(self):
        sh(self.dev, "checkout", "-q", "-B", "staging", "origin/main")
        self.write("stg.txt", "只在 staging\n")
        self.commit("staging")
        sh(self.dev, "push", "-q", "origin", "staging")
        h = self.make("dev/stg-fix", {"src.txt": src("^x")}, start="staging")
        s = self.sched()
        self.row("dev/stg-fix", h, state="queued")
        store.set_meta(self.con, "cycle_state", json.dumps({"state": "STABILIZE"}))
        self.merge(s)
        self.wait(s, "direct")
        base = self.push_files({"docs/x.md": "staging 的文件\n"}, "staging")
        with self.assertLogs("jet", "INFO") as cm:
            self.merge(s)
        self.repo.fetch()
        tip = self.repo.branch_sha("staging")
        self.say("stg", carried=self.carried(cm))
        self.assertEqual((self.carried(cm), self.state("dev/stg-fix"), self.regens()), (1, "merged", 1))
        self.assertTrue(tip != base and self.repo.is_ancestor(base, tip))
        self.assertEqual((self.show(tip, "gen.txt"), self.show(tip, "stg.txt")), (gen("x"), "只在 staging\n"))
        self.assertEqual(self.repo.main_sha(), self.main, "main 不動")

    def test_carry_same_commit(self):
        """接出來連提交碼都跟在新頭上從頭疊一次一樣（訊息、作者、時間照原提交）。"""
        h = self.make("dev/ca", {"src.txt": src("^x")}, msg="標題 中文")
        self.repo.regen = RegenCfg([sys.executable, "gen.py"], GENERATED, 60)
        old = self.repo.stack(self.main, [("dev/ca", h)])
        self.assertIn(0, old.regen)                          # 壓合＋重產兩筆
        base = self.push_files({"docs/x.md": "改\n"})
        self.assertEqual(self.repo.carry_docs(self.main, old.prefixes[0], base),
                         self.repo.stack(base, [("dev/ca", h)]).prefixes[0])
        self.assertIsNone(self.repo.carry_docs(base, old.prefixes[0], self.main), "舊底不是新底的祖先")

    def test_carry_becomes_empty(self):
        """別人推的文件跟卡一模一樣：接完是空的，不接。"""
        h = self.make("dev/ca", {"docs/x.md": "同一份\n"})
        self.repo.regen = RegenCfg([sys.executable, "gen.py"], GENERATED, 60)
        old = self.repo.stack(self.main, [("dev/ca", h)]).prefixes[0]
        self.assertIsNone(self.repo.carry_docs(self.main, old, self.push_files({"docs/x.md": "同一份\n"})))
