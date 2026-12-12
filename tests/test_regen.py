"""compose.regen：疊好之後自動重產產生檔。全部用臨時 git repo，不連網。"""
import os
import subprocess
import sys

from jet import config
from jet.gitops import GitRepo, RegenCfg, REGEN_MSG
from tests.test_gitops import Base, sh

# 產生器：gen.txt＝src.txt 去重排序後的行＋「共 N 行。」；有 FAIL 檔就 rc=1；有 TOUCH 檔就順手改 other.txt
GEN = r'''
import os, sys
if os.path.exists("FAIL"):
    print("有新違規"); print("check 失敗（有新違規？）"); sys.exit(1)
lines = sorted({l for l in open("src.txt").read().splitlines() if l.strip()})
open("gen.txt", "w").write("".join(l + "\n" for l in lines) + f"共 {len(lines)} 行。\n")
open("count.txt", "w").write(f"{len(lines)}\n")
if os.path.exists("TOUCH"):
    open("other.txt", "w").write("被改了\n")
print("重產完")
'''


MID = "".join(f"m{i}\n" for i in range(10))


def src(*ls):
    """src.txt：a、中間十行、b；頭尾可各插一行（兩張卡改頭跟改尾不撞）。"""
    head = [l for l in ls if l.startswith("^")]
    tail = [l for l in ls if l.startswith("$")]
    return "".join(l[1:] + "\n" for l in head) + "a\n" + MID + "b\n" + "".join(l[1:] + "\n" for l in tail)


def gen(*extra):
    lines = sorted({"a", "b"} | {f"m{i}" for i in range(10)} | set(extra))
    return "".join(l + "\n" for l in lines) + f"共 {len(lines)} 行。\n"


class RegenBase(Base):
    def setUp(self):
        super().setUp()
        sh(self.dev, "checkout", "-q", "main")
        self.write("gen.py", GEN)
        self.write("src.txt", "a\n" + MID + "b\n")
        self.write("gen.txt", gen())
        self.write("count.txt", "12\n")
        self.write(".gitattributes", "gen.txt merge=union\n")
        self.commit("產生器")
        sh(self.dev, "push", "-q", "origin", "main")
        self.repo.fetch()
        self.main = self.repo.main_sha()
        self.cfg = RegenCfg([sys.executable, "gen.py"], ["gen.txt", "count.txt"], 60)

    def show(self, sha, path):
        return self.repo.show_file(sha, path)

    def card(self, name, src, gen, extra=None):
        n = gen.count("\n") - 1
        files = {"src.txt": src, "gen.txt": gen, "count.txt": f"{n}\n"}
        files.update(extra or {})
        return self.make(name, files)


class RegenCases(RegenBase):
    def test_a_generated_conflict_merged(self):
        """兩張卡都改 src.txt 不同地方；count.txt（沒設 union）同一行改法不同而撞檔：只在清單內撞檔 → 合入，結果等於重產。"""
        a = self.card("ca", src("^x"), gen("x"))
        b = self.card("cb", src("$y", "$z"), gen("y", "z"))
        self.repo.regen = self.cfg
        r1 = self.repo.stack(self.main, [("ca", a)])
        self.assertEqual(r1.kept, [0])
        m1 = r1.prefixes[0]
        self.repo.regen = None
        self.assertEqual(self.repo.stack(m1, [("cb", b)]).kept, [], "沒設重產時這是撞檔")
        self.repo.regen = self.cfg
        self.assertFalse(self.repo.conflicts_with(b, m1), "只撞清單內的檔：合入後檢查不算撞檔")
        r2 = self.repo.stack(m1, [("cb", b)])
        self.assertEqual(r2.kept, [0], r2.failed)
        tip = r2.prefixes[0]
        self.assertEqual(self.show(tip, "gen.txt"), gen("x", "y", "z"))
        self.assertEqual(self.show(tip, "gen.txt").count("共 "), 1)
        self.assertIn(0, r2.regen)
        self.assertEqual(self.repo.commit_subject(tip), REGEN_MSG)
        self.assertEqual(sorted(self.repo.files_between(tip + "^", tip)), ["count.txt", "gen.txt"])
        self.assertEqual(self.show(tip, "count.txt"), "15\n")
        again = self.repo.regen_commit(tip)
        self.assertEqual(again, (tip, ""), "重產後再跑沒有變動")

    def test_union_dirty_count_line_cleaned(self):
        """union 合出兩行計數（沒撞檔但髒）→ 重產後恰好一行。"""
        self.repo.regen = None
        a = self.card("ca", src("^x"), gen("x"), {"count.txt": "12\n"})
        b = self.card("cb", src("$y", "$z"), gen("y", "z"), {"count.txt": "12\n"})
        self.repo.regen = self.cfg
        m1 = self.repo.stack(self.main, [("ca", a)]).prefixes[0]
        self.repo.regen = None
        raw = self.repo.stack(m1, [("cb", b)])
        self.assertEqual(raw.kept, [0])
        self.assertEqual(self.show(raw.prefixes[0], "gen.txt").count("共 "), 2, "只靠 union：計數行兩行")
        self.repo.regen = self.cfg
        r = self.repo.stack(m1, [("cb", b)])
        self.assertEqual(r.kept, [0])
        self.assertEqual(self.show(r.prefixes[0], "gen.txt").count("共 "), 1)

    def test_b_real_conflict_rejected(self):
        """清單外（src.txt 同一行兩邊改）撞檔 → 照舊退回。"""
        a = self.card("ca", "a\nB1\n", "a\nB1\n共 2 行。\n")
        b = self.card("cb", "a\nB2\n", "a\nB2\n共 2 行。\n")
        self.repo.regen = self.cfg
        m1 = self.repo.stack(self.main, [("ca", a)]).prefixes[0]
        r = self.repo.stack(m1, [("cb", b)])
        self.assertEqual(r.kept, [])
        self.assertEqual(r.failed, {})
        self.assertTrue(self.repo.conflicts_with(b, m1))

    def test_c_regen_fail_rejected(self):
        a = self.card("ca", "a\nb\nz\n", "a\nb\nz\n共 3 行。\n", {"FAIL": "1\n"})
        self.repo.regen = self.cfg
        r = self.repo.stack(self.main, [("ca", a)])
        self.assertEqual(r.kept, [])
        self.assertEqual(r.failed, {0: "重產失敗：check 失敗（有新違規？）"})

    def test_d_regen_outside_rejected(self):
        a = self.card("ca", "a\nb\nz\n", "a\nb\nz\n共 3 行。\n", {"TOUCH": "1\n"})
        self.repo.regen = self.cfg
        r = self.repo.stack(self.main, [("ca", a)])
        self.assertEqual(r.kept, [])
        self.assertEqual(r.failed, {0: "重產改到清單外的檔：other.txt"})

    def test_e_no_change_no_commit(self):
        a = self.card("ca", "a\nb\nz\n", "a\nb\nz\n共 3 行。\n")
        self.repo.regen = None
        plain = self.repo.stack(self.main, [("ca", a)])
        self.repo.regen = self.cfg
        r = self.repo.stack(self.main, [("ca", a)])
        self.assertEqual(r.kept, [0])
        self.assertEqual(r.regen, {})
        self.assertEqual(r.prefixes, plain.prefixes, "沒變動：不多提交，sha 跟沒設重產時一樣")

    def test_f_off_unchanged(self):
        """沒設 compose.regen：設定解析出 None、stack 不跑產生器（FAIL 檔在也照合）。"""
        cfg = config.parse({"git": {"remote": "x"}, "cores": {"pool": "0"}, "commands": {"test": ["true"]}})
        self.assertIsNone(cfg.compose_regen)
        self.assertIsNone(config.regen_cfg(cfg))
        a = self.card("ca", "a\nb\nz\n", "髒\n共 9 行。\n共 3 行。\n", {"FAIL": "1\n"})
        self.repo.regen = None
        r = self.repo.stack(self.main, [("ca", a)])
        self.assertEqual(r.kept, [0])
        self.assertEqual(self.show(r.prefixes[0], "gen.txt"), "髒\n共 9 行。\n共 3 行。\n")

    def test_regen_is_deterministic(self):
        a = self.card("ca", "b\na\nq\n", "a\nb\n共 2 行。\n")
        self.repo.regen = self.cfg
        r1 = self.repo.stack(self.main, [("ca", a)])
        self.repo._regen_cache.clear()
        r2 = self.repo.stack(self.main, [("ca", a)])
        self.assertEqual(r1.prefixes, r2.prefixes)
        self.assertIn(0, r1.regen)

    def test_config_parse(self):
        base = {"git": {"remote": "x"}, "cores": {"pool": "0"}, "commands": {"test": ["true"]}}
        cfg = config.parse(dict(base, compose={"regen": {"cmd": ["bash", "r.sh"], "paths": ["a.txt"]}}))
        self.assertEqual(cfg.compose_regen, {"cmd": ["bash", "r.sh"], "paths": ["a.txt"], "timeout_s": 180.0,
                                             "message": "排隊器：重產產生檔"})
        for bad in ({"cmd": [], "paths": ["a"]}, {"cmd": ["x"], "paths": ["*.txt"]}, {"cmd": ["x"], "paths": ["/a"]}):
            with self.assertRaises(config.ConfigError):
                config.parse(dict(base, compose={"regen": bad}))

    def test_dry_run_cli(self):
        """jet compose --dry-run：借鏡像、印 REPLAY_TREE、不推 ref。"""
        a = self.card("ca", src("^x"), gen("x"))
        self.repo.regen = self.cfg
        m1 = self.repo.stack(self.main, [("ca", a)]).prefixes[0]
        b = self.card("cb", src("$y", "$z"), gen("y", "z"))
        heads = self.remote_heads()
        cfgp = os.path.join(self.tmp, "jet.json")
        import json
        json.dump({"git": {"remote": self.remote}, "paths": {"work_dir": os.path.join(self.tmp, "work")},
                   "cores": {"pool": "0"}, "commands": {"test": ["true"]},
                   "compose": {"regen": {"cmd": [sys.executable, "gen.py"], "paths": ["gen.txt", "count.txt"]}}}, open(cfgp, "w"))
        p = subprocess.run([sys.executable, "-m", "jet", "compose", "--dry-run", "--config", cfgp, "--onto", m1,
                            "--branch", b, "--merge-base", self.main], capture_output=True, text=True,
                           cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertRegex(p.stdout, r"REPLAY_TREE [0-9a-f]{40}")
        self.assertIn("撞檔：count.txt", p.stdout)
        self.assertIn("REGEN 有變動", p.stdout)
        self.assertIn("變動 gen.txt", p.stdout)
        self.assertEqual(self.remote_heads(), heads)
        wt = subprocess.run(["git", "--git-dir", os.path.join(self.tmp, "work", "mirror.git"), "worktree", "list"],
                            capture_output=True, text=True).stdout
        self.assertEqual(len(wt.strip().splitlines()), 1, wt)
