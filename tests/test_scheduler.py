import json, os, tempfile, unittest
from jet import config, db, ops, store
from jet.scheduler import Scheduler
from tests.fakes import FakeRepo, FakeExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
CLASSIFY = os.path.join(HERE, "..", "examples", "toy_project", "classify.py")


class Base(unittest.TestCase):
    def mk(self, delay=0, **over):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        d = {"git": {"remote": "x"}, "paths": {"state_dir": os.path.join(self.t.name, "st")},
             "cores": {"pool": "0-31", "selftest_cores": 1, "batch_cores": 1, "reserve_for_selftest": 4},
             "commands": {"test": ["t"]}, "limits": {"batch_max": 16}}
        for k, v in over.items():
            d.setdefault(k, {}).update(v) if isinstance(v, dict) else d.__setitem__(k, v)
        self.cfg = config.parse(d)
        self.con = db.connect(os.path.join(self.t.name, "a.sqlite"))
        self.addCleanup(self.con.close)
        self.repo = FakeRepo()
        self.ex = FakeExecutor(self.repo, delay)
        self.s = Scheduler(self.cfg, self.con, self.repo, self.ex, clock=lambda: 1000.0,
                           foreign_busy=lambda cores, pgids: set())     # 不受開發機上別人的行程影響
        return self.s

    def state(self, n):
        r = store.get_branch(self.con, n)
        return r["state"] if r else None

    def go(self, n=60, until=None):
        for _ in range(n):
            self.s.tick()
            if until and until():
                return
        if until:
            self.fail("條件沒達成：" + str({r["name"]: r["state"] for r in store.list_branches(self.con)}))

    def merged(self):
        return {r["name"] for r in store.list_branches(self.con, "merged")}

    def approve_all(self, *names):
        for n in names:
            store.approve(self.con, n, "t")


class HappyPath(Base):
    def test_merge_all(self):
        self.mk()
        for n in "abc":
            self.repo.add(n)
        self.s.tick()
        self.approve_all("a", "b", "c")
        self.go(until=lambda: self.merged() == {"a", "b", "c"})
        self.assertEqual(sorted(self.repo.deleted), ["a", "b", "c"])
        self.assertEqual(len(self.repo.ff_log), 1)           # 一批一次快轉
        self.assertEqual(self.repo.main, "m0>a+b+c")

    def test_needs_approval(self):
        self.mk()
        self.repo.add("a")
        self.go(10)
        self.assertEqual(self.state("a"), "selftest_green")   # 自測綠但沒放行，不排隊
        self.approve_all("a")
        self.go(until=lambda: self.merged() == {"a"})

    def test_approval_first_then_selftest(self):
        self.mk()
        self.repo.add("a")
        self.s.tick(); self.approve_all("a")                  # 放行先到
        self.go(until=lambda: self.merged() == {"a"})

    def test_no_approval_policy(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a")
        self.go(until=lambda: self.merged() == {"a"})

    def test_selftest_red_rejected(self):
        self.mk()
        self.repo.add("a", reds={"t1"})
        self.go(5)
        self.assertEqual(self.state("a"), "rejected")
        self.assertIn("t1", store.get_branch(self.con, "a")["reject_reason"])
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='rejected'").fetchone()[0], 1)

    def test_red_items_carry_failure_summary_from_log(self):
        self.mk()
        self.repo.add("a", reds={"t1"})
        self.go(5)
        rows = self.con.execute("SELECT item_id, summary FROM run_items WHERE status='fail'").fetchall()
        self.assertEqual([r["item_id"] for r in rows], ["t1"])
        self.assertTrue(rows[0]["summary"].startswith("FAIL t1: 斷言失敗"))
        ev = self.con.execute("SELECT count(*) FROM events WHERE kind='rejected'").fetchone()[0]
        self.assertEqual(ev, 1)

    def test_selftest_timeout_is_red(self):
        self.mk()
        self.repo.add("a")
        self.s.tick()
        self.ex.force["m0>a"] = "timeout"
        self.go(5)
        self.assertEqual(self.state("a"), "rejected")
        self.assertIn("逾時", store.get_branch(self.con, "a")["reject_reason"])

    def test_infra_retries(self):
        self.mk()
        self.repo.add("a")
        self.s.tick()
        self.ex.force["m0>a"] = "infra"
        self.go(3)
        self.assertIn(self.state("a"), ("pending", "selftesting"))
        self.ex.force.clear()
        self.go(until=lambda: self.state("a") == "selftest_green")


class Culprits(Base):
    def test_two_red_in_one_batch(self):
        self.mk(policy={"require_approval": False}, limits={"batch_max": 8})
        for i in range(1, 9):
            self.repo.add(f"b{i}", gate_reds={"red"} if i in (3, 6) else ())
        self.go(80, until=lambda: len(self.merged()) == 6 and self.state("b3") == "rejected"
                 and self.state("b6") == "rejected")
        self.assertEqual(self.merged(), {"b1", "b2", "b4", "b5", "b7", "b8"})
        self.assertEqual(self.state("b3"), "rejected")
        self.assertEqual(self.state("b6"), "rejected")

    def test_main_already_red_not_blocking(self):
        self.mk(policy={"require_approval": False})
        self.repo.main_red = {"old"}
        self.repo.add("a"); self.repo.add("b", gate_reds={"new"})
        self.go(40, until=lambda: self.state("a") == "merged" and self.state("b") == "rejected")

    def test_double_fail_halts(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a", gate_reds={"red"})
        self.go(30, until=lambda: self.state("a") == "rejected")
        self.assertEqual(store.get_branch(self.con, "a")["fail_count"], 1)
        # 同內容只換 sha（重疊）→ 回待自測，紅次數保留，再批測紅就暫停
        self.repo.branches["a"]["sha"] = "a-2"
        self.go(40, until=lambda: self.state("a") == "halted")
        store.resume_branch(self.con, "a")
        self.assertEqual(self.state("a"), "pending")

    def test_batch_point_timeout_is_red_and_found(self):
        """測點逾時＝紅：找出兇手退回，其餘合入。"""
        self.mk(policy={"require_approval": False}, limits={"batch_max": 4})
        for n in ("a", "b", "c", "d"):
            self.repo.add(n)
        self.go(40, until=lambda: all(self.state(n) == "selftest_green" or self.state(n) == "queued"
                                      for n in "abcd") or self.state("a") == "batching")
        # b 疊進去的所有測點（前綴含 b）都逾時
        for k in range(2, 5):
            pass
        self.ex.force = {}
        orig_poll = self.ex.poll

        def poll(h):
            res = orig_poll(h)
            if res is not None and h.job.layer == "gate" and ">" in h.job.workdir \
                    and "b" in h.job.workdir.rsplit(">", 1)[1].split("+"):
                res.status, res.failed_items = "timeout", []
            return res
        self.ex.poll = poll
        self.go(80, until=lambda: self.state("b") == "rejected" and
                {self.state(n) for n in "acd"} == {"merged"})
        self.assertIn("逾時", store.get_branch(self.con, "b")["reject_reason"])

    def test_three_infra_pause_queue(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a")
        orig = self.ex.poll
        self.ex.poll = lambda h: (lambda r: r and type(r)("infra", None))(orig(h))
        self.go(30)
        self.assertTrue(store.is_paused(self.con))
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='queue_error'").fetchone()[0], 1)
        self.assertNotEqual(self.state("a"), "merged")


class Rules(Base):
    def test_rebase_same_content_keeps_state(self):
        self.mk()
        self.repo.add("a")
        self.go(8)
        self.approve_all("a")
        self.go(1)
        before = store.get_branch(self.con, "a")
        self.repo.branches["a"]["sha"] = "a-2"      # 內容不變、只是重疊
        self.s.tick()
        after = store.get_branch(self.con, "a")
        self.assertEqual(after["content_id"], before["content_id"])
        self.assertNotEqual(after["state"], "pending")
        self.assertTrue(store.is_approved(self.con, "a", after["content_id"]))

    def test_new_content_resets_and_voids_approval(self):
        self.mk()
        self.repo.add("a")
        self.go(5); self.approve_all("a")
        self.repo.push_new("a", reds={"zz"})
        self.go(5)
        self.assertEqual(self.state("a"), "rejected")       # 新內容重新自測（這次紅）
        r = store.get_branch(self.con, "a")
        self.assertFalse(store.is_approved(self.con, "a", r["content_id"]))

    def test_conflict_with_main_rejected_at_batch(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a", conflict_main=True)
        self.go(10, until=lambda: self.state("a") == "rejected")
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='conflict'").fetchone()[0], 1)

    def test_conflict_within_batch_waits_next_batch(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a", conflict_with={"b"}); self.repo.add("b")
        self.go(30, until=lambda: self.merged() == {"a", "b"})
        self.assertEqual(len(self.repo.ff_log), 2)

    def test_queue_conflict_after_merge_rejected_immediately(self):
        self.mk(policy={"require_approval": False}, limits={"batch_max": 1})
        self.repo.add("a"); self.repo.add("x")
        store_prio = lambda: store.set_priority(self.con, "a", 9)
        self.go(1); store_prio()
        self.go(40, until=lambda: self.state("a") == "batching" and self.state("x") == "queued")
        self.repo.branches["x"]["conflict_main"] = True      # a 合入後 x 才跟 main 撞
        self.go(40, until=lambda: self.state("a") == "merged")
        self.assertEqual(self.state("x"), "rejected")
        d = self.con.execute("SELECT detail FROM events WHERE kind='conflict'").fetchone()[0]
        self.assertIn("合入後", d)

    def test_priority_orders_batch(self):
        self.mk(policy={"require_approval": False}, limits={"batch_max": 1})
        for n in "abc":
            self.repo.add(n)
        self.s.tick()
        store.set_priority(self.con, "c", 5)
        self.go(60, until=lambda: len(self.merged()) == 3)
        self.assertEqual(self.repo.ff_log[0], "m0>c")

    def test_paused_starts_nothing(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a")
        store.set_paused(self.con, True)
        self.go(5)
        self.assertEqual(self.ex.started, [])
        store.set_paused(self.con, False)
        self.go(until=lambda: self.merged() == {"a"})

    def test_resources_low_pauses(self):
        self.mk(policy={"require_approval": False})
        self.s.resources_ok = lambda: False
        self.repo.add("a")
        self.go(5)
        self.assertEqual(self.ex.started, [])

    def test_cores_never_shared(self):
        self.mk(delay=2, policy={"require_approval": False})
        for i in range(30):
            self.repo.add(f"n{i}")
        self.go(200, until=lambda: len(self.merged()) == 30)   # FakeExecutor 內有共用核斷言

    def test_selftest_borrowing_respects_reserve(self):
        self.mk(delay=3, cores={"pool": "0-31", "reserve_for_selftest": 2})
        for i in range(10):
            self.repo.add(f"n{i}")
        self.go(8)  # 沒排隊的：可借全部核（超過保留的 2 顆）
        self.assertGreaterEqual(len(self.ex.started), 10)

    def test_docs_only_merges_without_batch(self):
        self.mk(commands={"test": ["t"], "classify": ["python3", CLASSIFY, "{files}"]})
        self.repo.add("d", files=("docs/a.md",))
        self.go(5)
        self.assertEqual(self.state("d"), "pending")         # 沒放行不合
        self.approve_all("d")
        self.go(5)
        self.assertEqual(self.state("d"), "merged")
        self.assertEqual(self.repo.deleted, ["d"])

    def test_recover_resets_inflight(self):
        self.mk(delay=5)
        self.repo.add("a")
        self.go(30, until=lambda: self.state("a") == "selftesting")
        s2 = Scheduler(self.cfg, self.con, self.repo, FakeExecutor(self.repo), clock=lambda: 1.0)
        self.assertEqual(self.state("a"), "pending")
        self.assertEqual(self.con.execute("SELECT count(*) FROM runs WHERE status='running'").fetchone()[0], 0)

    def test_vanished_branch_dropped(self):
        self.mk()
        self.repo.add("a")
        self.go(2)
        del self.repo.branches["a"]
        self.s.tick()
        self.assertIsNone(self.state("a"))


class Stacked(Base):
    def test_parent_before_child_and_child_detaches(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("p"); self.repo.add("c")
        self.s.tick()
        store.set_parent(self.con, "c", "p")
        self.go(40, until=lambda: self.merged() == {"p", "c"})
        self.assertEqual(self.repo.main, "m0>p+c")
        self.assertIsNone(store.get_branch(self.con, "c")["parent"])

    def test_child_waits_for_parent_approval(self):
        self.mk()
        self.repo.add("p"); self.repo.add("c")
        self.s.tick()
        store.set_parent(self.con, "c", "p")
        self.go(8)
        self.approve_all("c")
        self.go(5)
        self.assertEqual(self.state("c"), "selftest_green")   # 父還沒排隊，子不能排
        self.approve_all("p")
        self.go(30, until=lambda: self.merged() == {"p", "c"})

    def test_parent_culprit_sends_child_back(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("p", gate_reds={"r"}); self.repo.add("c")
        self.s.tick()
        store.set_parent(self.con, "c", "p")
        self.go(40, until=lambda: self.state("p") == "rejected")
        self.go(3)
        self.assertEqual(self.state("c"), "pending")           # 等父處理好再測
        self.assertEqual(self.merged(), set())


if __name__ == "__main__":
    unittest.main()


class Recovery(Base):
    def test_killed_after_push_before_bookkeeping(self):
        """推 main 成功、狀態還沒記就被砍：重啟後補記合入，不誤退、不留分支。"""
        self.mk(policy={"require_approval": False})
        self.repo.add("a"); self.repo.add("b")
        orig = self.repo.fast_forward_main

        class Killed(Exception):
            pass

        def ff(sha, expect):
            orig(sha, expect)
            raise Killed()
        self.repo.fast_forward_main = ff
        with self.assertRaises(Killed):
            self.go(60)
        self.repo.fast_forward_main = orig
        self.assertEqual(self.state("a"), "batching")
        Scheduler(self.cfg, self.con, self.repo, FakeExecutor(self.repo), clock=lambda: 1.0)
        self.assertEqual(self.merged(), {"a", "b"})
        self.assertEqual(sorted(self.repo.deleted), ["a", "b"])

    def test_killed_before_push_requeues(self):
        self.mk(delay=2, policy={"require_approval": False})
        self.repo.add("a")
        self.go(60, until=lambda: self.state("a") == "batching")
        Scheduler(self.cfg, self.con, self.repo, FakeExecutor(self.repo), clock=lambda: 1.0)
        self.assertEqual(self.state("a"), "queued")
        self.assertEqual(self.repo.ff_log, [])

    def test_push_refused_requeues_without_merge(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a")
        from jet.gitops import MainMoved
        orig = self.repo.fast_forward_main
        fails = [1]

        def ff(sha, expect):
            if fails:
                fails.pop()
                raise MainMoved()
            orig(sha, expect)
        self.repo.fast_forward_main = ff
        self.go(60, until=lambda: self.state("a") == "merged")
        self.assertEqual(len(self.repo.ff_log), 1)


class StackConflict(Base):
    def test_rejected_parent_takes_children_out_of_batch(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("p", conflict_main=True); self.repo.add("c")
        self.s.tick()
        store.set_parent(self.con, "c", "p")
        self.go(30, until=lambda: self.state("p") == "rejected")
        self.go(5)
        self.assertEqual(self.merged(), set())
        self.assertNotIn("m0>p", self.repo.main)
        self.assertEqual(self.state("c"), "pending")


class ManyCulprits(Base):
    def test_three_culprits_and_all_red(self):
        self.mk(policy={"require_approval": False}, limits={"batch_max": 16})
        for i in range(1, 13):
            self.repo.add(f"b{i}", gate_reds={"r"} if i in (2, 5, 9) else ())
        self.go(150, until=lambda: len(self.merged()) == 9)
        self.assertEqual({n for n in ("b2", "b5", "b9") if self.state(n) == "rejected"}, {"b2", "b5", "b9"})

    def test_all_red_batch(self):
        self.mk(policy={"require_approval": False}, limits={"batch_max": 4})
        for i in range(1, 5):
            self.repo.add(f"b{i}", gate_reds={"r"})
        self.go(120, until=lambda: all(self.state(f"b{i}") == "rejected" for i in range(1, 5)))
        self.assertEqual(self.repo.ff_log, [])


class TrackedScope(Base):
    def mk_t(self, **kw):
        return self.mk(git={"scope": "tracked"}, policy={"require_approval": False}, **kw)

    def test_untracked_branches_ignored(self):
        self.mk_t()
        self.repo.add("a"); self.repo.add("b")
        store.track(self.con, "a")
        self.go(40, until=lambda: self.state("a") == "merged")
        self.assertIsNone(self.state("b"))                      # 沒登記的完全不理
        self.assertEqual(self.repo.main, "m0>a")

    def test_track_later_picks_up(self):
        self.mk_t()
        self.repo.add("a")
        self.go(5)
        self.assertEqual(store.list_branches(self.con), [])
        store.track(self.con, "a")
        self.go(40, until=lambda: self.state("a") == "merged")

    def test_track_idempotent_and_events(self):
        self.mk_t()
        self.assertTrue(store.track(self.con, "a")["created"])
        self.assertFalse(store.track(self.con, "a")["created"])
        self.assertTrue(store.untrack(self.con, "a"))
        self.assertFalse(store.untrack(self.con, "a"))
        kinds = [r[0] for r in self.con.execute("SELECT kind FROM events ORDER BY id")]
        self.assertEqual(kinds, ["tracked", "untracked"])
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE resolved_at IS NULL").fetchone()[0], 0)

    def test_untrack_cancels_selftest_and_clears_queue(self):
        self.mk_t(delay=3)
        self.repo.add("a"); self.repo.add("q")
        store.track(self.con, "a"); store.track(self.con, "q")
        self.go(60, until=lambda: self.state("a") == "selftesting")
        store.untrack(self.con, "a")
        self.go(2)
        self.assertIsNone(self.state("a"))
        self.assertEqual([j for j in self.s.jobs.values() if j.branch == "a"], [])
        self.assertGreaterEqual(len(self.ex.cancelled), 1)
        self.go(80, until=lambda: self.state("q") == "merged")  # 其他的照常

    def test_untrack_queued_and_batching(self):
        self.mk_t(delay=2)
        for n in "abc":
            self.repo.add(n); store.track(self.con, n)
        self.go(80, until=lambda: self.state("a") == "batching")
        store.untrack(self.con, "b")
        self.go(80, until=lambda: self.merged() == {"a", "c"})
        self.assertIsNone(self.state("b"))
        self.assertNotIn("b", self.repo.main)

    def test_approve_untracked_does_nothing(self):
        self.mk_t()
        self.repo.add("a")
        self.go(3)
        with self.assertRaises(store.NoSuchBranch):
            store.approve(self.con, "a", "t")                   # 沒登記就沒有這條分支
        self.go(10)
        self.assertEqual(self.ex.started and [j.layer for j in self.ex.started if j.layer != "gate"], [])

    def test_track_with_parent(self):
        self.mk_t()
        self.repo.add("p"); self.repo.add("c")
        with self.assertRaises(store.TrackError):
            store.track(self.con, "c", "p")                     # 父沒登記
        store.track(self.con, "p"); store.track(self.con, "c", "p")
        self.go(60, until=lambda: self.merged() == {"p", "c"})
        self.assertEqual(self.repo.main, "m0>p+c")
        with self.assertRaises(store.TrackError):
            store.track(self.con, "x", "x")

    def test_untrack_parent_with_children_refused(self):
        self.mk_t()
        store.track(self.con, "p"); store.track(self.con, "c", "p")
        with self.assertRaises(store.TrackError):
            store.untrack(self.con, "p")
        store.untrack(self.con, "c"); store.untrack(self.con, "p")

    def test_all_mode_unchanged(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a")
        self.go(40, until=lambda: self.state("a") == "merged")


class FlakyBaseline(Base):
    def test_flaky_in_history_not_new_red(self):
        """最近幾次 main 紅過的項目（抖動項）不算新紅：不會讓無辜分支被退。"""
        self.mk(policy={"require_approval": False})
        store.set_baseline(self.con, "old-main", "gate", {"flk"})        # 以前量到 main 紅過
        self.repo.add("a", gate_reds={"flk"})                              # 這次又抖出 flk
        self.go(60, until=lambda: self.state("a") in ("merged", "rejected"))
        self.assertEqual(self.state("a"), "merged")

    def test_new_item_still_blamed(self):
        self.mk(policy={"require_approval": False})
        store.set_baseline(self.con, "old-main", "gate", {"flk"})
        self.repo.add("a", gate_reds={"brand_new"})
        self.go(60, until=lambda: self.state("a") in ("merged", "rejected"))
        self.assertEqual(self.state("a"), "rejected")

    def test_history_window(self):
        self.mk(policy={"require_approval": False}, limits={"baseline_history": 2})
        store.set_baseline(self.con, "m-1", "gate", {"ancient"})
        store.set_baseline(self.con, "m-2", "gate", set())
        store.set_baseline(self.con, "m-3", "gate", set())
        self.assertEqual(store.known_red(self.con, "gate", 2), set())     # 太舊的不算
        self.assertEqual(store.known_red(self.con, "gate", 5), {"ancient"})

    def test_flaky_event_once_and_listed(self):
        self.mk(policy={"require_approval": False})
        store.set_baseline(self.con, "m-1", "gate", {"flk"})
        self.repo.add("a")
        self.go(60, until=lambda: self.state("a") == "merged")          # 合入後記一份新基準（無 flk）→ flk 時紅時綠
        n = self.con.execute("SELECT count(*) FROM events WHERE kind='flaky'").fetchone()[0]
        self.assertEqual(n, 1)
        from jet import ops
        self.assertEqual(ops.query_status(self.con)["flaky"], ["flk"])
        self.s._check_flaky()
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='flaky'").fetchone()[0], 1)

    def test_docs_copy_not_counted_in_history(self):
        self.mk()
        store.set_baseline(self.con, "m-1", "gate", {"x"})
        store.set_baseline(self.con, "m-2", "gate", {"x"}, copied=True)
        store.set_baseline(self.con, "m-3", "gate", set(), copied=True)
        self.assertEqual(store.flaky_items(self.con, "gate", 5), set())   # 只有一次真量測


class Slots(Base):
    def test_max_selftest_slots_hard_cap(self):
        self.mk(delay=3, cores={"pool": "0-31", "max_selftest_slots": 3, "reserve_for_selftest": 32})
        for i in range(10):
            self.repo.add(f"n{i}")
        peak = 0
        for _ in range(12):
            self.s.tick()
            peak = max(peak, sum(1 for j in self.s.jobs.values() if j.kind == "selftest"))
        self.assertEqual(peak, 3)

    def test_physical_unit_config_uses_physical_pool(self):
        from jet.cores import PhysicalPool
        self.mk(cores={"pool": "0-31", "unit": "physical", "threads": "one"})
        self.assertIsInstance(self.s.pool, PhysicalPool)

    def test_auto_pause_reason_visible(self):
        self.mk(policy={"require_approval": False})
        self.repo.add("a")
        orig = self.ex.poll
        self.ex.poll = lambda h: (lambda r: r and type(r)("infra", None))(orig(h))
        self.go(30)
        from jet import ops
        st = ops.query_status(self.con)
        self.assertTrue(st["paused"])
        self.assertIn("連續基礎設施錯誤", st["pause_reason"])
        self.assertEqual(st["paused_by"], "scheduler")


class Overload(Base):
    def _timeout_overloaded(self, flag):
        orig = self.ex.poll

        def poll(h):
            r = orig(h)
            if r is not None and h.job.layer == "selftest":
                r.status, r.failed_items, r.overloaded, r.cpu_s = "timeout", [], flag, 12.0
            return r
        self.ex.poll = poll

    def test_overloaded_timeout_is_retried_not_rejected(self):
        self.mk()
        self.repo.add("a")
        self._timeout_overloaded(True)
        self.go(4)
        self.assertNotEqual(self.state("a"), "rejected")
        self.assertGreaterEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='overload'").fetchone()[0], 1)

    def test_repeated_overload_timeout_finally_rejected(self):
        self.mk()
        self.repo.add("a")
        self._timeout_overloaded(True)
        self.go(30, until=lambda: self.state("a") == "rejected")
        self.assertIn("逾時", store.get_branch(self.con, "a")["reject_reason"])

    def test_plain_timeout_still_rejected(self):
        self.mk()
        self.repo.add("a")
        self._timeout_overloaded(False)
        self.go(10, until=lambda: self.state("a") == "rejected")


class ArtifactsKeep(Base):
    """逾時也要留得下逐項耗時紀錄：工作目錄清掉前把設定的檔案複製到 run 目錄。"""

    def test_config_rejects_bad_globs(self):
        for bad in (["/etc/passwd"], ["../x"], [""], [1]):
            with self.assertRaises(config.ConfigError):
                self.mk(commands={"artifacts": bad})

    def test_copies_matching_files_and_tail_of_big_ones(self):
        from types import SimpleNamespace
        self.mk(commands={"artifacts": ["out/*.log", "all.log"]})
        wd = os.path.join(self.t.name, "wd")
        os.makedirs(os.path.join(wd, "out"))
        open(os.path.join(wd, "out", "a.log"), "w").write("a")
        open(os.path.join(wd, "skip.txt"), "w").write("no")
        with open(os.path.join(wd, "all.log"), "wb") as f:
            f.write(b"x" * (self.s.ARTIFACT_MAX + 10) + b"END")
        os.symlink("/etc/hostname", os.path.join(wd, "out", "link.log"))
        self.s._keep_artifacts(SimpleNamespace(workdir=wd, run_id=7))
        d = os.path.join(self.cfg.state_dir, "runs", "7", "artifacts")
        self.assertEqual(open(os.path.join(d, "out", "a.log")).read(), "a")
        big = open(os.path.join(d, "all.log"), "rb").read()
        self.assertEqual(len(big), self.s.ARTIFACT_MAX)
        self.assertTrue(big.endswith(b"END"))
        self.assertFalse(os.path.exists(os.path.join(d, "skip.txt")))
        self.assertFalse(os.path.exists(os.path.join(d, "out", "link.log")))     # 指到工作目錄外的連結不留


class RecheckAndGuards(Base):
    """紅項複驗（main 自己紅了不算卡的錯）、main 紅時不推批次、純文件合入保險。"""

    def events_of(self, kind):
        return self.con.execute("SELECT * FROM events WHERE kind=?", (kind,)).fetchall()

    def baseline_ready(self):
        self.go(10, until=lambda: store.get_baseline(self.con, "m0", "gate") is not None)

    def test_card_not_blamed_when_main_is_red_too(self):
        self.mk(policy={"require_approval": False})
        self.baseline_ready()
        self.repo.main_red = {"X"}                               # 基準之後 main 才紅（基準裡沒有）
        self.repo.add("a")
        self.go(30, until=lambda: self.state("a") in ("queued", "rejected"))
        self.assertEqual(self.state("a"), "queued")              # 不退卡
        mr = json.loads(store.get_meta(self.con, "main_red"))
        self.assertEqual(mr["items"], ["X"])
        errs = [e["detail"] for e in self.events_of("queue_error")]
        self.assertTrue(any("main 自己紅了" in d and "X" in d for d in errs))
        self.assertTrue(any(r["kind"] == "recheck" for r in self.con.execute("SELECT kind FROM runs")))

    def test_main_red_ignore_scope_records_but_does_not_block(self):
        """乾淨 main 上也紅、但在 policy.main_red_ignore 範圍外的項目：不算 main 自己紅、不擋批次，也不退卡。"""
        self.mk(policy={"require_approval": False, "main_red_ignore": ["^X"]})
        self.baseline_ready()
        self.repo.main_red = {"X1"}
        self.repo.add("a")
        self.go(60, until=lambda: self.state("a") == "merged")
        self.assertEqual(self.state("a"), "merged")              # 沒被擋
        self.assertIsNone(store.get_meta(self.con, "main_red"))  # 沒宣告 main 紅
        self.assertTrue(self.events_of("main_red_ignored"))      # 但有記錄

    def test_card_own_red_still_rejected_after_recheck(self):
        self.mk(policy={"require_approval": False})
        self.baseline_ready()
        self.repo.main_red = {"X"}
        self.repo.add("a", reds={"t"})                           # 自己多紅一項 t；X 是 main 的
        self.go(40, until=lambda: self.state("a") == "rejected")
        self.assertIn("t", store.get_branch(self.con, "a")["reject_reason"])
        self.assertNotIn("X", store.get_branch(self.con, "a")["reject_reason"])

    def test_batches_blocked_until_a_fixer_merges(self):
        self.mk(policy={"require_approval": False})
        self.baseline_ready()
        self.repo.main_red = {"X"}
        self.repo.add("a")
        self.go(30, until=lambda: self.state("a") == "queued")
        self.go(15)
        self.assertEqual(self.state("a"), "queued")              # main 紅著：a 進不了批
        self.assertEqual(self.repo.main, "m0")
        self.repo.add("fix", fixes={"X"})                        # 這張卡讓 X 轉綠
        self.go(80, until=lambda: self.state("fix") == "merged")
        self.assertEqual(self.state("fix"), "merged")
        self.assertIn("fix", self.repo.main)
        self.go(80, until=lambda: self.state("a") == "merged")   # main 一動就失效：a 之後照常合入
        self.assertEqual(self.state("a"), "merged")

    def test_ack_unblocks(self):
        self.mk(policy={"require_approval": False})
        self.baseline_ready()
        self.repo.main_red = {"X"}
        self.repo.add("a")
        self.go(30, until=lambda: self.state("a") == "queued")
        ops.apply(self.con, "main-red-ack", {}, "tester")
        self.go(60, until=lambda: self.state("a") == "merged")
        self.assertEqual(self.state("a"), "merged")
        self.assertTrue(any(r["action"] == "main-red-ack" and r["actor"] == "tester"
                            for r in self.con.execute("SELECT * FROM audit")))

    def test_recheck_runs_on_clean_main_not_on_branch_stack(self):
        """乾淨 main 複驗：複驗工作用的提交就是 main 本身，不是疊著分支的版本。"""
        self.mk(policy={"require_approval": False})
        self.baseline_ready()
        self.repo.main_red = {"X"}
        self.repo.add("a")
        self.go(30, until=lambda: self.state("a") in ("queued", "rejected"))
        rows = self.con.execute("SELECT commit_sha, base_sha FROM runs WHERE kind='recheck'").fetchall()
        self.assertTrue(rows)
        for r in rows:
            self.assertEqual(r["commit_sha"], "m0")

    def test_board_main_red_ack_applies_once_and_ignores_stale(self):
        """看板的 main-red-ack：新的 id 才套用、只套一次；比紅的宣告還早的 ack 不能解除新紅。"""
        from types import SimpleNamespace as NS
        self.mk(policy={"require_approval": False})
        s = self.s
        s._declare_main_red({"X"}, "a")
        at = json.loads(store.get_meta(self.con, "main_red"))["at"]
        s.source = NS(drops=NS(main_red_ack={"id": 5, "at": at - 100, "actor": "boss"}))
        s._apply_main_red_ack()
        self.assertIsNotNone(s._main_red())                      # 舊 ack：不算
        s.source = NS(drops=NS(main_red_ack={"id": 6, "at": at + 5, "actor": "boss"}))
        s._apply_main_red_ack()
        self.assertIsNone(s._main_red())
        self.assertTrue(any(r["action"] == "main-red-ack" and r["actor"] == "boss"
                            for r in self.con.execute("SELECT * FROM audit")))
        self.assertTrue(self.events_of("main_red_acked"))
        s._declare_main_red({"Y"}, "a")                          # 之後又紅：同一個 id 不會再解除
        s._apply_main_red_ack()
        self.assertIsNotNone(s._main_red())

    def test_board_loop_reset_clears_bisect_once_and_cancels_probe(self):
        """看板的 loop-reset：有進行中的二分才動（清二分與 loop_tested、停掉探測）、每個 id 只套一次；沒有二分不動。"""
        from types import SimpleNamespace as NS
        self.mk(policy={"require_approval": False})
        s = self.s
        s.source = NS(drops=NS(loop_reset={"id": 1, "at": 1, "actor": "boss"}))
        s._apply_loop_reset()                                    # 沒有二分：不動，但記下 id
        self.assertEqual(store.get_meta(self.con, "loop_reset_seen"), "1")
        self.assertFalse(self.events_of("loop_reset"))
        cancelled = []
        s.executor = NS(cancel=lambda h: cancelled.append(h))
        s.jobs = {7: NS(kind="loopprobe", handle="h7")}
        s._release_job = lambda rid, st: s.jobs.pop(rid, None)
        store.set_meta(self.con, "loop_bisect", json.dumps({"items": ["t"], "cands": ["a", "b"], "lo": -1, "hi": 1}))
        store.set_meta(self.con, "loop_tested", "x")
        s.source = NS(drops=NS(loop_reset={"id": 1, "at": 1, "actor": "boss"}))
        s._apply_loop_reset()                                    # 同一個 id：不再套
        self.assertTrue(store.get_meta(self.con, "loop_bisect"))
        s.source = NS(drops=NS(loop_reset={"id": 2, "at": 2, "actor": "boss"}))
        s._apply_loop_reset()
        self.assertEqual((store.get_meta(self.con, "loop_bisect"), store.get_meta(self.con, "loop_tested")), ("", ""))
        self.assertEqual(cancelled, ["h7"])
        self.assertTrue(any(r["action"] == "loop-reset" and r["actor"] == "boss" for r in self.con.execute("SELECT * FROM audit")))
        self.assertTrue(self.events_of("loop_reset"))

    def test_background_kinds_use_their_own_core_segment(self):
        """舊分段模式（background_unified=false）：baseline 只用 cores.background 那段核，自測用其餘的；
        spread 讓連續兩次自測不是同一顆核。預設共用池的新行為見 test_gate_queue。"""
        self.mk(policy={"require_approval": False},
                cores={"pool": "0-31", "background": "28-31", "spread": True, "background_unified": False})
        self.baseline_ready()
        rows = self.con.execute("SELECT kind, cores FROM runs").fetchall()
        base = [r for r in rows if r["kind"] == "baseline"]
        self.assertTrue(base)
        for r in base:
            self.assertTrue(all(28 <= int(c) <= 31 for c in r["cores"].split(",")), r["cores"])
        self.repo.add("a")
        self.repo.add("b")
        self.go(60, until=lambda: self.state("a") == "merged" and self.state("b") == "merged")
        others = self.con.execute("SELECT cores FROM runs WHERE kind!='baseline'").fetchall()
        self.assertTrue(others)
        for r in others:
            self.assertTrue(all(int(c) < 28 for c in r["cores"].split(",")), r["cores"])

    def test_recheck_can_be_turned_off(self):
        self.mk(policy={"require_approval": False, "recheck_red": False})
        self.baseline_ready()
        self.repo.main_red = {"X"}
        self.repo.add("a")
        self.go(30, until=lambda: self.state("a") == "rejected")
        self.assertEqual(self.state("a"), "rejected")

    def test_docs_guard_pauses_direct_docs_merge_on_new_red(self):
        self.mk(commands={"test": ["t"], "classify": ["python3", CLASSIFY, "{files}"]}, policy={"require_approval": False})
        self.baseline_ready()
        self.repo.add("d", files=("docs/a.md",))                 # 被當成純文件直接合入
        self.go(10, until=lambda: self.state("d") == "merged")
        self.assertEqual(self.state("d"), "merged")
        self.repo.main_red = {"data_test"}                       # 其實它弄紅了 main：下一次真基準才看得到
        self.repo.add("code", files=("src/x.py",))
        self.go(60, until=lambda: self.state("code") in ("merged", "rejected", "queued") and self._paused())
        self.assertTrue(self._paused())
        errs = [e["detail"] for e in self.events_of("queue_error")]
        self.assertTrue(any("純文件" in d and "d" in d for d in errs))
        self.repo.add("d2", files=("docs/b.md",))                # 暫停後，純文件卡不再直接合入：要走一般測試
        self.go(5)
        self.assertNotEqual(self.state("d2"), "merged")
        ops.apply(self.con, "resume-docs", {}, "tester")
        self.assertFalse(self._paused())

    def _paused(self):
        return bool(store.get_meta(self.con, "docs_direct_paused"))


class FlakyRetry(Base):
    def test_timing_item_red_once_in_selftest_is_cleared_by_isolated_rerun(self):
        self.mk()
        self.ex.once["selftest"] = {"godot_loadtime_x"}
        self.repo.add("a"); self.s.tick(); self.approve_all("a")
        self.go(until=lambda: self.merged() == {"a"})
        ev = self.con.execute("SELECT detail FROM events WHERE kind='flaky_retry'").fetchall()
        self.assertEqual(len(ev), 1)
        self.assertIn("godot_loadtime_x", ev[0][0])
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='rejected'").fetchone()[0], 0)

    def test_timing_item_still_red_on_rerun_is_rejected(self):
        self.mk()
        self.repo.add("a", reds={"godot_loadtime_x"})
        self.go(12)
        self.assertEqual(self.state("a"), "rejected")
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='flaky_retry'").fetchone()[0], 0)

    def test_non_timing_red_is_not_retried(self):
        self.mk()
        self.ex.once["selftest"] = {"u_other"}
        self.repo.add("a")
        self.go(10)
        self.assertEqual(self.state("a"), "rejected")                 # 非計時類：不重跑、照舊退回（只紅一次也一樣）
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='flaky_retry'").fetchone()[0], 0)

    def test_retry_disabled_by_policy(self):
        self.mk(policy={"flaky_retry": False})
        self.ex.once["selftest"] = {"godot_loadtime_x"}
        self.repo.add("a")
        self.go(10)
        self.assertEqual(self.state("a"), "rejected")

    def test_timing_item_red_once_in_batch_is_cleared(self):
        self.mk()
        self.ex.once["gate"] = {"godot_perf_x"}
        self.repo.add("a"); self.s.tick(); self.approve_all("a")
        self.go(60, until=lambda: self.merged() == {"a"})
        self.assertEqual(self.merged(), {"a"})
        self.assertEqual(self.con.execute("SELECT count(*) FROM events WHERE kind='flaky_retry'").fetchone()[0], 1)


class StartedEvents(Base):
    def test_started_events_emitted_with_card_commit_and_slot(self):
        from jet import notify
        self.mk(policy={"require_approval": False})
        store.set_meta(self.con, "emit_machine_events", "1")
        self.repo.add("a"); self.repo.add("b")
        self.go(60, until=lambda: self.merged() == {"a", "b"})
        st = self.con.execute("SELECT * FROM events WHERE kind='selftest_started' ORDER BY id").fetchall()
        self.assertEqual({e["branch"] for e in st}, {"a", "b"})
        e = notify._enrich(self.con, st[0])
        p = notify.build_payload([e], 1.0)["events"][0]
        self.assertEqual(p["kind"], "selftest_started")
        self.assertTrue(p["run_id"] and p["cores"] and p["commit"])
        self.assertEqual(p["to"], "selftesting")                    # 看板 phase 用它
        bs = self.con.execute("SELECT * FROM events WHERE kind='batch_started' ORDER BY id").fetchall()
        self.assertEqual({e["branch"] for e in bs}, {"a", "b"})
        p = notify.build_payload([notify._enrich(self.con, bs[0])], 1.0)["events"][0]
        self.assertEqual((p["batch_size"], p["pos"] in (1, 2), p["to"]), (2, True, "batching"))


class SlotsWithBatch(Base):
    def test_selftest_slots_capped_while_batch_wanted(self):
        self.mk(delay=6, policy={"require_approval": False},
                cores={"pool": "0-31", "selftest_cores": 2, "batch_cores": 4, "reserve_for_selftest": 20,
                       "max_selftest_slots_with_batch": 2})
        for i in range(6):
            self.repo.add(f"n{i}")
        peak_with_batch = 0
        for _ in range(80):
            self.s.tick()
            n = sum(1 for j in self.s.jobs.values() if j.kind == "selftest")
            if self.s.batch is not None or store.list_branches(self.con, "queued"):
                peak_with_batch = max(peak_with_batch, n)
        self.assertLessEqual(peak_with_batch, 2)


class TruncateBatch(Base):
    def test_member_push_only_drops_that_member_and_after(self):
        self.mk(delay=30)
        for n in "abcd":
            self.repo.add(n)
        self.go(5); self.approve_all("a", "b", "c", "d")
        self.go(400, until=lambda: self.s.batch is not None and len(self.s.batch.members) == 4)
        self.repo.push_new("c", files=("src/c2.py",))
        self.go(10, until=lambda: self.s.batch is None or len(self.s.batch.members) != 4)
        b = self.s.batch
        self.assertIsNotNone(b)                              # 批沒有整個作廢
        self.assertEqual([m[0] for m in b.members], ["a", "b"])   # 只剩 c 之前
        self.go(600, until=lambda: {"a", "b"} <= self.merged())


class DirectMerge(Base):
    def test_direct_merge_each_after_selftest(self):
        self.mk(workflow={"mode": "direct_merge"})
        for n in "ab":
            self.repo.add(n)
        self.go(5); self.approve_all("a", "b")
        self.go(80, until=lambda: self.merged() == {"a", "b"})
        self.assertEqual(len(self.repo.ff_log), 2)           # 各自快轉，沒有批
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM batches").fetchone()[0], 0)

    def test_unapproved_not_merged(self):
        self.mk(workflow={"mode": "direct_merge"})
        self.repo.add("a")
        self.go(40)
        self.assertEqual(self.merged(), set())

    def test_bad_mode_rejected(self):
        with self.assertRaises(Exception):
            self.mk(workflow={"mode": "nope"})

    def test_loop_tests_latest_main_and_bisects(self):
        import json as _j
        from types import SimpleNamespace as NS
        s = self.mk(workflow={"mode": "direct_merge"})
        self.repo.add("a")
        self.go(4)
        self.go(30, until=lambda: store.get_meta(self.con, "loop_tested") == self.repo.main)   # 背景 loop 測了最新 main
        # 二分：5 個提交，第 3 個（索引 2）開始紅
        cands = ["c0", "c1", "c2", "c3", "c4"]
        self.con.execute("INSERT OR IGNORE INTO branches(name,state,head_sha,content_id,seen_at,merged_sha,updated_at) VALUES('bad','merged','h','x',0,'c2',0)")
        store.set_meta(self.con, "loop_bisect", _j.dumps({"items": ["t1"], "cands": cands, "lo": -1, "hi": 4}))
        for sha, red in (("c1", False), ("c2", True)):
            s._on_loopprobe(NS(head_sha=sha), NS(status="fail" if red else "pass", failed_items=["t1"] if red else []))
        st = _j.loads(store.get_meta(self.con, "loop_bisect"))
        self.assertEqual((st["lo"], st["hi"]), (1, 2))
        s._loop_conclude(st)
        ev = self.con.execute("SELECT branch,detail FROM events WHERE kind='loop_culprit'").fetchone()
        self.assertEqual(ev["branch"], "bad")
        from jet import notify
        e = notify._enrich(self.con, self.con.execute("SELECT * FROM events WHERE kind='loop_culprit'").fetchone())
        self.assertEqual((e["culprit_branch"], e["culprit_commit"], e["hotfix_id"]), ("bad", "c2", "FIX-LOOP-c2"))
        self.assertEqual(e["failed_items"], ["t1"])
        st = self.con.execute("SELECT detail FROM events WHERE kind='workflow_status' ORDER BY id DESC LIMIT 1").fetchone()
        self.assertIn('"mode": "direct_merge"', st[0])

    def test_loop_rerun_green_until_n(self):
        """rerun_green_until=3：同一個 main 綠了自動再跑，湊滿 3 輪整輪綠才停；loop_perf 每輪帶 result=green。"""
        import json as _j
        s = self.mk(workflow={"mode": "direct_merge", "loop": {"rerun_green_until": 3}})
        self.repo.add("a")
        self.go(4)
        self.go(80, until=lambda: store.get_meta(self.con, "loop_streak") == "3")
        self.go(20)                                              # 湊滿後不再派
        self.assertEqual(store.get_meta(self.con, "loop_streak"), "3")
        perf = [_j.loads(r[0])["perf"] for r in self.con.execute("SELECT detail FROM events WHERE kind='loop_perf' ORDER BY id")]
        base = [p for p in perf if p["kind"] == "baseline"]
        self.assertEqual([p["result"] for p in base], ["green"] * 3)

    def _single_suspect(self):
        import json as _j
        from types import SimpleNamespace as NS
        s = self.mk(workflow={"mode": "direct_merge"})
        self.repo.add("a")
        s.repo.commits_between = lambda a, b: ["c1"]                 # 最後綠到現在紅只差一個提交
        s._known_red = lambda layer, sha: set()
        store.set_meta(self.con, "loop_green", "c0")
        s._loop_result("c1", NS(status="fail", failed_items=["t1"]), {})
        return s, _j.loads(store.get_meta(self.con, "loop_bisect") or "null")

    def test_single_suspect_is_retested_before_naming(self):
        """只剩單一嫌疑提交：先進重測（不直接點名、不開急修）；重測仍紅才點名。"""
        from types import SimpleNamespace as NS
        s, st = self._single_suspect()
        self.assertEqual((st["cands"], st["hi"], st.get("hi_ok")), (["c1"], 0, None))
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM events WHERE kind='loop_culprit'").fetchone()[0], 0)
        s._on_loopprobe(NS(head_sha="c1"), NS(status="fail", failed_items=["t1"]))      # 重測仍紅
        st = __import__("json").loads(store.get_meta(self.con, "loop_bisect"))
        self.assertTrue(st["hi_ok"])
        s._loop_conclude(st)                                                           # 照 _loop_step 的下一步：定案
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM events WHERE kind='loop_culprit'").fetchone()[0], 1)

    def test_single_suspect_retest_green_is_flaky_not_hotfix(self):
        from types import SimpleNamespace as NS
        s, st = self._single_suspect()
        s._on_loopprobe(NS(head_sha="c1"), NS(status="pass", failed_items=[]))          # 重測綠＝偶發
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM events WHERE kind='loop_culprit'").fetchone()[0], 0)
        self.assertEqual(store.get_meta(self.con, "loop_bisect"), "")
        ev = self.con.execute("SELECT detail FROM events WHERE kind='loop_green' ORDER BY id DESC LIMIT 1").fetchone()[0]
        self.assertIn("抖動", ev)

    def test_loop_streak_rules(self):
        """連續綠規則：pass 才加一；有已知紅不加並歸零；timeout 歸零；infra／cancelled 不動。"""
        from types import SimpleNamespace as NS
        s = self.mk(workflow={"mode": "direct_merge", "loop": {"rerun_green_until": 3}})
        self.repo.add("a")
        sha = self.repo.main
        s._known_red = lambda layer, sha: {"k"}
        s._infra_retry = lambda kind: None
        st = lambda: store.get_meta(self.con, "loop_streak")
        for _ in range(2):
            s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="pass", failed_items=[]))
        self.assertEqual(st(), "2")
        s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="infra", failed_items=[]))      # infra 夾在中間：不動
        s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="cancelled", failed_items=[]))  # 換版砍掉的一輪：不動
        self.assertEqual(st(), "2")
        s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="pass", failed_items=[]))
        self.assertEqual(st(), "3")
        s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="fail", failed_items=["k"]))   # 只有已知紅：不算綠、歸零
        self.assertEqual(st(), "0")
        s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="pass", failed_items=[]))
        s._on_baseline(NS(run_id=None, head_sha=sha), NS(status="timeout", failed_items=[]))   # 逾時：歸零
        self.assertEqual(st(), "0")

    def test_loop_default_stops_after_one_green(self):
        s = self.mk(workflow={"mode": "direct_merge"})
        self.repo.add("a")
        self.go(4)
        self.go(60, until=lambda: store.get_meta(self.con, "loop_tested") == self.repo.main)
        self.go(30)
        n = self.con.execute("SELECT COUNT(*) FROM events WHERE kind='loop_green'").fetchone()[0]
        self.assertEqual(n, 1)                                   # 預設關：同一 main 綠了就停

    def test_triage_code_first_then_verify(self):
        import json as _j
        from types import SimpleNamespace as NS
        s = self.mk(workflow={"mode": "direct_merge", "loop": {"triage": "code_first", "triage_wait_s": 900}})
        self.repo.commits_between = lambda a, b: ["c0", "c1", "c2", "c3"]
        self.con.execute("INSERT OR IGNORE INTO branches(name,state,head_sha,content_id,seen_at,merged_sha,updated_at) VALUES('bad','merged','h','x',0,'c2',0)")
        store.set_meta(self.con, "loop_green", "greensha")
        s._loop_result("redsha000000", NS(status="fail", failed_items=["t1"]), {"t1": "boom at x.gd:3"})
        st = _j.loads(store.get_meta(self.con, "loop_bisect"))
        self.assertEqual(st["phase"], "triage")
        ev = self.con.execute("SELECT detail FROM events WHERE kind='loop_triage'").fetchone()
        d = _j.loads(ev[0])
        self.assertEqual([c["branch"] for c in d["commits"]], [None, None, "bad", None])
        self.assertEqual(d["failed_items"][0]["summary"], "boom at x.gd:3")
        # 看板回嫌疑
        s.source = NS(drops=NS(suspect={"main_sha": "redsha000000", "branch": "bad"}))
        self.assertEqual(s._loop_suspect_idx(st), 2)
        s.source = NS(drops=NS(suspect={"main_sha": "other", "branch": "bad"}))
        self.assertIsNone(s._loop_suspect_idx(st))      # 對不上這次紅的 main：不採用

    def test_wf_status_running_keeps_last_result_and_is_not_resent_every_tick(self):
        """跑背景測試時：上一輪的結果與完成時間沿用（不洗成 null），狀態沒變就不重送（以前每個 tick 一筆）。"""
        import json as _j
        from types import SimpleNamespace as NS
        s = self.mk(workflow={"mode": "direct_merge"})
        s._wf_status("green", main_sha="aaa", last_run_at=111.0, last_result="green")
        n0 = self.con.execute("SELECT count(*) FROM events WHERE kind='workflow_status'").fetchone()[0]
        s.jobs = {1: NS(kind="baseline")}
        s._loop_step()
        for _ in range(5):
            s.clock = lambda: 99999.0 + _                      # 時間一直走：不能因此多送
            s._loop_step()
        rows = self.con.execute("SELECT detail FROM events WHERE kind='workflow_status' ORDER BY id").fetchall()
        self.assertEqual(len(rows), n0 + 1)                    # 只多一筆（green → running）
        last = _j.loads(rows[-1][0])["loop"]
        # 跑的時候 last_* 是 null（上一輪別的 commit 的結果不能當現在的），搬到 previous_*，並帶 running_sha
        self.assertEqual((last["state"], last["last_result"], last["last_run_at"]), ("running", None, None))
        self.assertEqual((last["previous_result"], last["previous_run_at"]), ("green", 111.0))
        self.assertIn("running_sha", last)
        self.assertEqual(s._wf_prev()["last_result"], "green")      # 內部還原：結束後（idle／green）仍沿用最近結果
        # 紅的結果也沿用（含紅項）
        s._wf_status("red", main_sha="bbb", last_run_at=222.0, last_result="red", failed_items=["t1"])
        s._loop_step()
        last = _j.loads(self.con.execute("SELECT detail FROM events WHERE kind='workflow_status' ORDER BY id DESC LIMIT 1").fetchone()[0])["loop"]
        self.assertEqual((last["state"], last["last_result"], last["previous_result"], last["failed_items"]), ("running", None, "red", ["t1"]))

    def test_loop_perf_item_times(self):
        import os as _os
        from types import SimpleNamespace as NS
        from jet import ops
        s = self.mk(workflow={"mode": "direct_merge"}, commands={"test": ["t"], "times_file": "tmp/t/times.tsv", "metrics_file": "tmp/t/perf_metrics.json"})
        wd = _os.path.join(self.t.name, "wd"); _os.makedirs(_os.path.join(wd, "tmp/t"))
        with open(_os.path.join(wd, "tmp/t/times.tsv"), "w") as f:
            f.write("slow\t100\t160\nfast\t100\t101.5\nbad line\n")
        with open(_os.path.join(wd, "tmp/t/perf_metrics.json"), "w") as f:
            f.write('{"schema":1,"items":{"slow":{"secs":60,"draw_calls_avg":900,"draw_calls_max":1500,"fps_avg":28.5,"fps_min":12,"objects":3000,"mem_mb":400},"fast":{"fps_avg":60}}}')
        self.con.execute("INSERT INTO runs(id,kind,status,started_at,finished_at,workdir,cores,timeout_s,units,layer,commit_sha) VALUES(900,'baseline','pass',100,170,'x','1',1,2,'gate','m1')")
        j = NS(run_id=900, kind="baseline", workdir=wd, head_sha="m1", units=2, cores=[1, 2])
        s._record_item_times(j); s._record_item_metrics(j)
        s._record_loop_run(j, NS(status="pass", cpu_s=84.0, duration_s=70.0))
        d = ops.query_perf(self.con)
        self.assertEqual([i["item"] for i in d["items"]], ["slow", "fast"])
        self.assertEqual((d["runs"][0]["wall_s"], d["runs"][0]["cpu_util"], d["runs"][0]["items_n"]), (70.0, 0.6, 2))
        ev = self.con.execute("SELECT detail FROM events WHERE kind='loop_perf'").fetchone()
        self.assertIn('"slow"', ev[0])
        import json as _j
        m = _j.loads(ev[0])["perf"]["metrics"]
        self.assertEqual((m["fps_min"], m["draw_calls_max"], m["lowest_fps"][0]["item"]), (12.0, 1500.0, "slow"))
        self.assertEqual(d["metrics"][0]["item"], "slow")


class ShortHashApproval(Base):
    def test_short_prefix_counts_as_approved(self):
        s = self.mk()
        row = {"name": "a", "head_sha": "abcdef0123456789abcdef0123456789abcdef01", "content_id": "x"}
        self.assertEqual(s._judge_approved(row, "abcdef0123"), "yes")
        self.assertEqual(s._judge_approved(row, "abcdef0123456789abcdef0123456789abcdef01"), "yes")


class DiskBlocked(Base):
    def test_disk_step_publishes_blocked_then_clears(self):
        s = self.mk(disk={"quota_mb": 100, "blocked_after_seconds": 600})
        now = [1000.0]
        s.disk.clock = lambda: now[0]
        s.disk.step = lambda prot: None                       # 這一格只測 _disk_step 的接線，背景清理不跑
        s.disk.usage_mb = 150
        s.disk.undeletable_worktrees = [{"path": "/x/wt_a", "reason": "分支 dev/x 有 1 個提交未推上遠端"}]
        s.con.execute("INSERT INTO runs(kind, layer, commit_sha, status) VALUES('adhoc','selftest','abc','queued')")
        s._disk_step()
        self.assertIsNone(json.loads(store.get_meta(s.con, "obs_disk"))["blocked"])   # 剛超額，還沒滿 10 分鐘
        now[0] += 600
        s._disk_step()
        wf = json.loads(s.con.execute("SELECT detail FROM events WHERE kind='workflow_status' ORDER BY id DESC LIMIT 1").fetchone()[0])
        self.assertEqual(wf["blocked"]["blocked"], "disk")
        self.assertEqual((wf["blocked"]["usage_mb"], wf["blocked"]["quota_mb"], wf["blocked"]["waited_min"]), (150, 100, 10))
        self.assertEqual(wf["blocked"]["undeletable"][0]["path"], "/x/wt_a")
        self.assertEqual(json.loads(store.get_meta(s.con, "obs_disk"))["blocked"]["blocked"], "disk")
        s.disk.usage_mb = 90                                  # 降回額度內（恢復派單）：告警清掉並送出
        s._disk_step()
        wf = json.loads(s.con.execute("SELECT detail FROM events WHERE kind='workflow_status' ORDER BY id DESC LIMIT 1").fetchone()[0])
        self.assertIsNone(wf["blocked"])
        self.assertIsNone(json.loads(store.get_meta(s.con, "obs_disk"))["blocked"])
