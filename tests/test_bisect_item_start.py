"""TOOL-JET-BISECT-ITEM-START：主線每輪不是每項都打，找兇手要從「這一項上次真的打過且過了」的那輪算起。

世界：main 是一條直線 c0…cN，某個提交起某項變紅；整輪閘門只打 rounds 指定的項，指定項目（only）的探測只打那幾項。
每次測試把真的跑到的項寫成逐項耗時檔，排隊器照正式路徑收進 item_times。印 JBI_CASE 行給驗收用，數字都由跑完的資料庫算。"""
import contextlib
import json
import os
import unittest

from jet import store
from jet.executor import JobResult
from tests.fakes import FakeExecutor, FakeRepo
from tests.test_scheduler import Base

TIMES = "tmp/t/times.tsv"


class LineRepo(FakeRepo):
    """main 是一條直線；檢出給真的資料夾（要放逐項耗時檔）。"""

    def __init__(self, root, n):
        super().__init__()
        self.root, self.line, self.n_wt = root, [f"c{i}" for i in range(n)], 0
        self.main, self.at = "c0", {}

    def commits_between(self, base, head):
        if base not in self.line:                       # 不在這條歷史上：git 的 base..head 照樣會列出一串
            return self.line[:self.line.index(head) + 1]
        return self.line[self.line.index(base) + 1:self.line.index(head) + 1]

    def is_ancestor(self, a, b):
        return a in self.line and b in self.line and self.line.index(a) <= self.line.index(b)

    @contextlib.contextmanager
    def worktree(self, sha):
        self.n_wt += 1
        wd = os.path.join(self.root, f"wt{self.n_wt}")
        os.makedirs(os.path.join(wd, os.path.dirname(TIMES)))
        self.at[wd] = sha
        yield wd


class LineExecutor(FakeExecutor):
    """bad＝{項: 從第幾個提交起紅}；rounds＝{提交: 那輪整輪閘門打到的項}（沒寫就全打）；skip_probe＝前幾次探測跑不到指定的項；
    job_of＝{項: 逐項耗時檔裡的工作名}。"""

    def __init__(self, repo, items, bad, rounds=None, skip_probe=0, job_of=None):
        super().__init__(repo)
        self.items, self.bad, self.rounds = items, bad, rounds or {}
        self.skip_probe, self.job_of, self.probe_shas, self.ran = skip_probe, job_of or {}, [], []

    def poll(self, h):
        for c in h.job.cores:
            self.live_cores.remove(c)
        sha = self.repo.at[h.job.workdir]
        if h.job.only:
            ran = set(h.job.only.split(","))
        else:
            ran = set(self.rounds.get(sha, self.items))
        if self.repo.main in getattr(self, "bisecting", ()):
            self.probe_shas.append(sha)
            if self.skip_probe > 0:
                self.skip_probe -= 1
                ran = {"base"}
        if not h.job.only:                               # 指定項目的探測只寫報告、不寫逐項耗時檔（8+9 的 run_tests.py 就是這樣）
            with open(os.path.join(h.job.workdir, TIMES), "w", encoding="utf-8") as f:
                f.write("".join(f"{self.job_of.get(i, i)}\t1\t2\n" for i in sorted(ran)))
        self.ran.append((sha, h.job.only, ran))
        reds = sorted(i for i in ran if i in self.bad and self.repo.line.index(sha) >= self.bad[i])
        return JobResult("fail" if reds else "pass", 1 if reds else 0, reds,
                         item_results=[{"item": self.job_of.get(i, ""), "result_name": i, "status": "fail" if i in reds else "pass",
                                        "dep_key": ""} for i in sorted(ran)])


class BisectItemStart(Base):
    def world(self, n, bad, rounds=None, items=("base", "street"), times=True, **kw):
        s = self.mk(workflow={"mode": "direct_merge"}, commands={"test": ["t"], **({"times_file": TIMES} if times else {})})
        self.repo = LineRepo(self.t.name, n)
        self.ex = LineExecutor(self.repo, items, bad, rounds, **kw)
        s.repo, s.executor = self.repo, self.ex
        for i in range(n):
            self.con.execute("INSERT INTO branches(name,state,head_sha,content_id,seen_at,merged_sha,updated_at)"
                             " VALUES(?,'merged',?,'x',0,?,0)", (f"b{i}", f"h{i}", f"c{i}"))
        self.lows = []
        return s

    def bisect(self):
        return json.loads(store.get_meta(self.con, "loop_bisect") or "null")

    def one_round(self, sha):
        """main 走到 sha，跑到這一輪整輪閘門收完。"""
        self.repo.main = sha
        self.go(20, until=lambda: store.get_meta(self.con, "loop_tested") == sha)

    def rounds_to_red(self, *shas):
        """一輪一輪往前跑，最後一輪會紅：停在剛排好二分（或沒有二分）、探測還沒回來的地方。"""
        for x in shas:
            self.one_round(x)
        self.ex.bisecting = {shas[-1]}
        self.first = self.bisect()

    def settle(self, n=40):
        """跑到二分結案或排隊器暫停；沿路記 lo。"""
        for _ in range(n):
            st = self.bisect()
            if st is None or store.is_paused(self.con):
                return
            self.lows.append(st["lo"])
            self.s.tick()
        self.fail("二分沒有結案：" + json.dumps(self.bisect()))

    def events(self, kind):
        return [json.loads(r[0]) for r in self.con.execute("SELECT detail FROM events WHERE kind=? ORDER BY id", (kind,))]

    def culprits(self):
        return [e["culprit_commit"] for e in self.events("loop_culprit")]

    def probe_runs(self):
        return self.con.execute("SELECT id, commit_sha FROM runs WHERE kind='loopprobe' ORDER BY id").fetchall()

    # ---------- 規格的五種情境 ----------
    def test_skipped_rounds_names_the_real_culprit(self):
        """街道 c1 打過且過了，c5 弄壞，c2～c7 都沒打街道、整輪都綠，c8 才打到。"""
        off = {f"c{i}": ["base"] for i in range(2, 8)}
        self.world(9, {"street": 5}, off)
        self.rounds_to_red(*[f"c{i}" for i in range(9)])
        self.assertEqual(store.get_meta(self.con, "loop_green"), "c7")      # 整輪沒有新紅照舊推 loop_green
        self.settle()
        named = self.culprits()
        print(f"\nJBI_CASE skipped_rounds named_ok={int(named == ['c5'])} named={','.join(named) or '-'} cands={len((self.first or {}).get('cands') or [])}")
        self.assertEqual(named, ["c5"])
        self.assertEqual(self.first["cands"], [f"c{i}" for i in range(2, 9)])

    def test_never_ran_item_is_not_named(self):
        off = {f"c{i}": ["base"] for i in range(0, 4)}
        self.world(5, {"street": 2}, off)
        self.rounds_to_red(*[f"c{i}" for i in range(5)])
        self.settle()
        red = self.events("loop_red")
        print(f"\nJBI_CASE never_ran named={len(self.culprits())} loop_red={len(red)} probes={len(self.probe_runs())}")
        self.assertEqual(self.culprits(), [])
        self.assertEqual(len(self.probe_runs()), 0)
        self.assertEqual([(e["failed_items"], e["detail"]) for e in red], [(["street"], "street 之前沒有打過，找不到起點")])

    def test_probe_that_missed_the_item_is_not_green(self):
        """第一次探測沒跑到街道（整體是 pass）：同一個提交再排一次，不能動 lo、不能結抖動；之後量到了照樣點對人。"""
        self.world(6, {"street": 3}, skip_probe=1)
        self.rounds_to_red("c0", "c5")
        before = self.bisect()
        for _ in range(20):
            self.s.tick()
            if self.ex.probe_shas:
                break
        after = self.bisect()
        moved = int(after is None or after["lo"] != before["lo"])
        self.assertEqual((moved, len(self.ex.probe_shas)), (0, 1))
        self.settle()
        unstable = [e for e in self.events("loop_green") if e.get("unstable_items")]
        print(f"\nJBI_CASE probe_missing moved={moved} unstable={len(unstable)} probes={','.join(self.ex.probe_shas)}")
        self.assertEqual(self.ex.probe_shas[0], self.ex.probe_shas[1])        # 重排的是同一個提交
        self.assertEqual((unstable, self.culprits()), ([], ["c3"]))

    def test_probe_runs_only_the_red_items(self):
        self.world(9, {"street": 5})
        self.rounds_to_red("c0", "c8")
        self.settle()
        probes = [r for sha, only, r in self.ex.ran if sha in self.ex.probe_shas and only]
        full = len(self.ex.probe_shas) - sum(1 for r in probes if r == {"street"})
        print(f"\nJBI_CASE probe_only full_gate={full} probes={len(probes)}")
        self.assertGreater(len(probes), 0)
        self.assertEqual(full, 0)
        self.assertEqual(self.culprits(), ["c5"])

    def test_every_round_item_same_as_before(self):
        """每輪都有打的項：跟沒有逐項紀錄時走的舊路（loop_green 起算）比，候選、探測順序、點名、發的紅事件都一樣。"""
        got = []
        for times in (True, False):
            self.world(9, {"street": 6}, times=times)
            self.rounds_to_red("c0", "c2", "c8")
            self.settle()
            got.append((self.first["cands"], [r["commit_sha"] for r in self.probe_runs()], self.culprits(),
                        self.events("loop_red"), store.get_meta(self.con, "loop_green")))
        print(f"\nJBI_CASE every_round same={int(got[0] == got[1])} cands={len(got[0][0])} probes={len(got[0][1])} named={','.join(got[0][2])}")
        self.assertEqual(got[0], got[1])
        self.assertEqual((got[0][0], got[0][2]), ([f"c{i}" for i in range(3, 9)], ["c6"]))

    # ---------- 邊界 ----------
    def test_misses_never_pause_the_queue(self):
        """一直量不到：同一個提交試兩次就結案、不點名、loop_green 不動；連續三輪都這樣，排隊器照常派工。"""
        self.world(9, {"a": 3, "b": 6, "d": 8}, items=("base", "a", "b", "d"), skip_probe=99)
        self.rounds_to_red("c0", "c5")
        self.settle()
        self.assertEqual((self.ex.probe_shas[0], len(self.ex.probe_shas)), (self.ex.probe_shas[1], 2))
        self.assertEqual(store.get_meta(self.con, "loop_green"), "c0")
        for sha in ("c7", "c8"):                                             # 又兩輪，各有一項新紅，一樣量不到
            self.one_round(sha)
            self.ex.bisecting = {sha}
            self.settle()
        n = self.con.execute("SELECT COUNT(*) FROM events WHERE kind='loop_unmeasured'").fetchone()[0]
        tested = store.get_meta(self.con, "loop_tested")
        print(f"\nJBI_CASE never_measured paused={int(store.is_paused(self.con))} missed={len(self.ex.probe_shas)} closed={n} last_round={tested}")
        self.assertFalse(store.is_paused(self.con))
        self.assertEqual((len(self.ex.probe_shas), n), (6, 3))
        self.assertEqual((self.culprits(), tested), ([], "c8"))

    def test_earliest_start_wins_and_lost_item_is_left_out(self):
        """三項同一輪紅：a 起點 c3、b 起點 c1、new 從沒打過。候選從 c1 之後算，探測只帶 a、b。"""
        rounds = {"c0": ["base"], "c1": ["base", "a", "b"], "c2": ["base"], "c3": ["base", "a"], "c4": ["base"]}
        self.world(6, {"a": 4, "b": 4, "new": 0}, rounds, items=("base", "a", "b", "new"))
        self.rounds_to_red(*[f"c{i}" for i in range(6)])
        self.assertEqual((self.first["cands"], self.first["items"]), (["c2", "c3", "c4", "c5"], ["a", "b"]))
        self.assertEqual(self.events("loop_red")[0]["detail"], "4 個提交待二分；new 之前沒有打過，找不到起點")
        self.settle()
        self.assertEqual({j.only for j in self.ex.started if j.only}, {"a,b"})
        self.assertEqual(self.culprits(), ["c4"])

    def test_start_off_this_history_is_not_used(self):
        self.world(4, {"street": 2}, {"c1": ["base"]})
        self.rounds_to_red("c0", "c1")
        self.con.execute("UPDATE runs SET commit_sha='gone' WHERE commit_sha='c0'")
        self.one_round("c3")
        self.assertIsNone(self.bisect())
        self.assertIn("找不到起點", self.events("loop_red")[0]["detail"])

    def test_times_recorded_under_job_name(self):
        """逐項耗時檔記工作名、紅項是結果名：報告有對照就認得出來是同一項。"""
        self.world(9, {"street": 5}, {f"c{i}": ["base"] for i in range(2, 8)}, job_of={"street": "x_shop_street"})
        self.rounds_to_red(*[f"c{i}" for i in range(9)])
        self.settle()
        self.assertEqual(self.culprits(), ["c5"])


if __name__ == "__main__":
    unittest.main()
