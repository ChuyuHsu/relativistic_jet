"""FIX-JET-NONUTF8-DIFF：diff 或檔名帶非 UTF-8 位元組時，指紋照算、字串存得進資料庫；一張卡出錯不拖住整輪掃描。"""
import os
import subprocess

from jet import store
from tests.test_gitops import ENV, Base as GitBase, sh
from tests.test_scheduler import Base as SchedBase


def _report(case, fn):
    """跑一個案例並印 NUD_TEST 行（失敗也要印 ok=0）。"""
    ok = 0
    try:
        fn()
        ok = 1
    finally:
        print(f"\nNUD_TEST case={case} ok={ok}", flush=True)


class NonUtf8GitTest(GitBase):
    def _branch(self, name, path, data):
        sh(self.dev, "checkout", "-q", "-B", name, "main")
        with open(os.path.join(os.fsencode(self.dev), path), "wb") as f:
            f.write(data)
        self.commit(name)
        return self.push(name)

    def _bytes_id(self, sha):
        """全程用位元組跑 git diff | git patch-id --stable。"""
        d = subprocess.run(["git", "diff", "--no-color", "--no-ext-diff", "main", sha], cwd=self.dev, env=ENV,
                           capture_output=True, check=True).stdout
        out = subprocess.run(["git", "patch-id", "--stable"], cwd=self.dev, env=ENV, input=d,
                             capture_output=True, check=True).stdout
        return d, out.split()[0].decode("ascii")

    def test_nonutf8_content_id(self):
        def run():
            sha = self._branch("bad", b"bad.txt", b"a\xff\xfeb\nplain\n\xe4\xb8 cut\n")
            diff, want = self._bytes_id(sha)
            self.assertIn(b"\xff\xfe", diff)                 # diff 真的帶壞位元組，不是被當二進位檔略過
            self.assertEqual(self.repo.content_id(sha, self.repo.main_sha()), want)
            other = self._branch("bad2", b"bad.txt", b"a\xff\xfdb\nplain\n\xe4\xb8 cut\n")
            self.assertNotEqual(self.repo.content_id(other, self.repo.main_sha()), want)   # 只差一個壞位元組也要分得出來
            # 12-23 真正的觸發：說明檔裡的中文字被截成半個（行中、行尾、檔尾沒有換行）
            cut = "判定：過".encode("utf-8")
            half = self._branch("half", b"half.md", b"# x\n" + cut[:-1] + b" | " + cut[:-2] + b"\n" + cut[:4])
            diff, want = self._bytes_id(half)
            self.assertRaises(UnicodeDecodeError, diff.decode, "utf-8")
            self.assertEqual(self.repo.content_id(half, self.repo.main_sha()), want)
        _report("nonutf8_content_id", run)

    def test_utf8_id_unchanged(self):
        def run():
            sha = self._branch("good", b"good.txt", "中文 é 🙂\nplain\n".encode("utf-8"))
            old = subprocess.run(["git", "diff", "--no-color", "--no-ext-diff", "main", sha], cwd=self.dev, env=ENV,
                                 capture_output=True, text=True, check=True).stdout      # 改前的做法：嚴格解碼
            want = subprocess.run(["git", "patch-id", "--stable"], cwd=self.dev, env=ENV, input=old,
                                  capture_output=True, text=True, check=True).stdout.split()[0]
            self.assertEqual(self.repo.content_id(sha, self.repo.main_sha()), want)
        _report("utf8_id_unchanged", run)

    def test_nonutf8_names_storable(self):
        main = self.repo.main_sha()
        sha = self._branch("name", b"n\xff.txt", b"x\n")
        files = self.repo.changed_files(sha, main)
        self.assertEqual(files, ["n\ufffd.txt"])
        res = self.repo.drop_check("name")
        self.assertEqual((res["covered"], res["missing_files"]), (False, ["n\ufffd.txt"]))
        for s in files + res["missing_files"]:
            s.encode("utf-8")                                # 存資料庫、寫檔都是這一步


class OneBadBranchTest(SchedBase):
    def test_one_bad_branch_others_go(self):
        def run():
            self.mk()
            for n in ("a", "b"):
                self.repo.add(n)
            self.s.tick()
            real = self.repo.content_id

            def content_id(sha, base):
                if sha.startswith(("a-2", "c-")):
                    raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte")
                return real(sha, base)
            self.repo.content_id = content_id
            before = dict(store.get_branch(self.con, "a"))
            self.repo.push_new("a")
            self.repo.push_new("b", files=("src/b.py",))
            self.repo.add("c")
            with self.assertLogs("jet", "ERROR") as cm:
                self.s._scan()
            logs = "\n".join(cm.output)
            self.assertIn("JET_BRANCH_ERR branch=a where=updated err=UnicodeDecodeError:", logs)
            self.assertIn("JET_BRANCH_ERR branch=c where=insert err=UnicodeDecodeError:", logs)
            self.assertEqual(dict(store.get_branch(self.con, "a")), before)       # 出錯的卡狀態不動
            self.assertIsNone(store.get_branch(self.con, "c"))
            self.assertEqual(store.get_branch(self.con, "b")["head_sha"], "b-2")  # 排在後面的卡照常更新
            self.repo.content_id = real
            self.s._scan()                                                        # 下一輪自己補上
            self.assertEqual(store.get_branch(self.con, "a")["head_sha"], "a-2")
            self.assertIsNotNone(store.get_branch(self.con, "c"))
        _report("one_bad_branch_others_go", run)
