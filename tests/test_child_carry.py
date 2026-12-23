"""FIX-JET-CHILD-CARRY：有父卡的卡只乾淨併 main（或 staging）時，舊放行照沿用。

全部用臨時 git repo、真 GitRepo.clean_merge_carry、真 Scheduler 的
_approval_carried／_same_patches；底要是合入目標的頭，不是父卡頭。
每例印一行 CC_CASE。
"""
import os

from jet import config, db, store
from jet.scheduler import Scheduler
from tests.test_gitops import Base, sh
from tests.test_regen_offloop import NullExecutor


class ChildCarryTest(Base):
    def setUp(self):
        super().setUp()
        self.n_main = 0

    def sched(self):
        d = {"git": {"remote": self.remote, "staging": "staging", "staging_patterns": ["dev/stg/*", "dev/stg-*"]},
             "paths": {"state_dir": os.path.join(self.tmp, "st")},
             "cores": {"pool": "0-31", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 4},
             "commands": {"test": ["t"]}, "policy": {"require_approval": False},
             "workflow": {"mode": "direct_merge", "loop": {"enabled": False}}}   # 背景整輪會先占核，這裡不測它
        self.con = db.connect(os.path.join(self.tmp, "cc.sqlite"))
        self.addCleanup(self.con.close)
        s = Scheduler(config.parse(d), self.con, self.repo, NullExecutor(), foreign_busy=lambda cores, pgids: set(),
                      resources_ok=lambda: True)
        self.addCleanup(s._stacker.finish_current)
        s.main = self.repo.main_sha()
        return s

    def row(self, name, sha, parent=None, state="pending"):
        self.con.execute("INSERT INTO branches(name,head_sha,content_id,parent,state,seen_at,updated_at) "
                         "VALUES(?,?,?,?,?,?,?)", (name, sha, "c-" + name, parent, state, 1000.0, 1000.0))

    def advance_main(self, s=None):
        """main 往前一筆（改不相干的檔），排隊器也看到新頭。"""
        self.n_main += 1
        sh(self.dev, "fetch", "-q", "origin")
        sh(self.dev, "checkout", "-q", "-B", "main", "origin/main")
        self.write(f"z{self.n_main}.txt", "z\n")
        self.commit(f"main 往前 {self.n_main}")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()
        if s is not None:
            s.main = self.repo.main_sha()
        return self.repo.main_sha()

    def pair(self):
        p = self.make("dev/pa", {"pb.txt": "父卡\n"})
        return p, self.make("dev/ch", {"c.txt": "子卡\n"}, start="dev/pa")

    def merge_into_child(self, ap, target):
        """子卡（放行版本 ap）乾淨併入目標分支，回傳新頭。"""
        sh(self.dev, "checkout", "-q", "-B", "dev/ch", ap)
        sh(self.dev, "merge", "-q", "--no-edit", "--no-ff", target)
        return self.push("dev/ch")

    def carried(self, s, name, ap, head):
        row = store.get_branch(self.con, name)
        return 1 if s._approval_carried(row, ap, head) else 0

    def test_parent_merged(self):
        """父卡已壓合進 main，子卡放行後只乾淨併 main：放行照沿用。"""
        p, c = self.pair()
        r = self.repo.stack(self.repo.main_sha(), [("dev/pa", p)])       # 父卡壓成一筆進 main
        self.assertEqual(r.kept, [0])
        self.repo.fast_forward_main(r.prefixes[-1], self.repo.main_sha())
        self.repo.fetch()
        main = self.advance_main()
        s = self.sched()
        self.row("dev/pa", p, state="merged")
        head = self.merge_into_child(c, "origin/main")
        s.main = self.repo.main_sha()
        self.row("dev/ch", head, parent="dev/pa")
        got = self.carried(s, "dev/ch", c, head) if s.main == main else 0
        print(f"\nCC_CASE parent_merged carried={got}", flush=True)
        self.assertEqual(got, 1)

    def test_parent_open(self):
        """父卡未合入，子卡放行後只乾淨併 main：放行照沿用。"""
        p, c = self.pair()
        self.advance_main()
        s = self.sched()
        self.row("dev/pa", p, state="queued")
        head = self.merge_into_child(c, "origin/main")
        s.main = self.repo.main_sha()
        self.row("dev/ch", head, parent="dev/pa")
        # 舊底（父卡頭）照規格重放應不沿用；新底是 main 頭才沿用
        old_ok, _why = self.repo.clean_merge_carry(c, head, p)
        got = self.carried(s, "dev/ch", c, head)
        print(f"\nCC_CASE parent_open carried={got}", flush=True)
        self.assertFalse(old_ok)
        self.assertEqual(got, 1)

    def test_merged_parent_head(self):
        """子卡併了父卡的新頭（不在 main 裡）：不沿用。"""
        p, c = self.pair()
        p2 = self.make("dev/pa", {"p2.txt": "父卡新頭\n"}, start="dev/pa")
        self.advance_main()
        s = self.sched()
        self.row("dev/pa", p2, state="queued")
        head = self.merge_into_child(c, p2)
        s.main = self.repo.main_sha()
        self.row("dev/ch", head, parent="dev/pa")
        got = self.carried(s, "dev/ch", c, head)
        print(f"\nCC_CASE merged_parent_head carried={got}", flush=True)
        self.assertEqual(got, 0)

    def test_extra_commit(self):
        """乾淨併 main 之外夾一筆手改提交：不沿用。"""
        p, c = self.pair()
        self.advance_main()
        s = self.sched()
        self.row("dev/pa", p, state="queued")
        head = self.merge_into_child(c, "origin/main")
        self.write("extra.txt", "夾帶\n")
        self.commit("夾一筆")
        head = self.push("dev/ch")
        s.main = self.repo.main_sha()
        self.row("dev/ch", head, parent="dev/pa")
        got = self.carried(s, "dev/ch", c, head)
        print(f"\nCC_CASE extra_commit carried={got}", flush=True)
        self.assertEqual(got, 0)

    def test_stg(self):
        """staging 卡乾淨併 staging：放行照沿用，底是 staging 頭不是 main 頭。"""
        sh(self.dev, "checkout", "-q", "-B", "staging", "origin/main")
        self.write("stg.txt", "staging\n")
        self.commit("staging")
        sh(self.dev, "push", "-q", "origin", "staging")
        ap = self.make("dev/stg-fix", {"stgcard.txt": "修\n"}, start="staging")
        sh(self.dev, "checkout", "-q", "-B", "staging", "origin/staging")
        self.write("stg2.txt", "staging 前進\n")
        self.commit("staging 前進")
        sh(self.dev, "push", "-q", "origin", "staging")
        self.repo.fetch()
        s = self.sched()
        # merge_into_child 寫死 dev/ch，staging 卡改走自己的一份
        sh(self.dev, "checkout", "-q", "-B", "dev/stg-fix", ap)
        sh(self.dev, "merge", "-q", "--no-edit", "--no-ff", "origin/staging")
        head = self.push("dev/stg-fix")
        self.repo.fetch()
        s.main = self.repo.main_sha()
        self.row("dev/stg-fix", head)
        got = self.carried(s, "dev/stg-fix", ap, head)
        print(f"\nCC_CASE stg carried={got}", flush=True)
        self.assertEqual(got, 1)

    def test_same_patches(self):
        """補丁比對的底是合入目標頭：乾淨併 main 後的子卡補丁集合仍是放行版本的子集。"""
        p, c = self.pair()
        self.advance_main()
        s = self.sched()
        self.row("dev/pa", p, state="queued")
        head = self.merge_into_child(c, "origin/main")
        s.main = self.repo.main_sha()
        self.row("dev/ch", head, parent="dev/pa")
        row = store.get_branch(self.con, "dev/ch")
        target = s._target_head_sha("dev/ch")
        ok = bool(s._same_patches(row, c)) and target == s.main and target != p
        got = 1 if ok else 0
        print(f"\nCC_CASE same_patches base_is_target={got}", flush=True)
        self.assertTrue(ok)
