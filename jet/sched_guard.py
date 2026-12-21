"""護欄檔閘門（GUARD-FILES）：每張卡的分支頭一動就問分類指令「這張卡是哪一種、有沒有碰護欄檔」，結果發給看板。

護欄檔＝測試判讀、基準與期望值、名單與帳本、門檻、檢查工具、流程規則。清單與判斷都在被測專案裡
（8+9：tools/jet/guard_files.json、tools/jet/classify.py），分類指令在「主線的檢出」裡跑，卡改不到自己的裁判。
這裡只做三件事：分支頭變了（或主線上的清單變了）就重問一次、把結果記在 meta、發 `card_class` 事件。
不改任何分支狀態、不退回、不動放行。要不要擋、要不要免放行由看板照自己的設定決定（看板 GUARD_GATE、AUTO_APPROVE_UNGUARDED）。
開關：policy.guard_gate（"off" 預設｜"mark"）。分類指令失敗、逾時、沒回 guard 欄：guard 記成 None（＝判不出來，看板當護欄卡處理）。
"""
import json
import subprocess
import tempfile
import os
from typing import List, Optional

from . import store
from .sched_common import S, log

GUARD_PER_TICK = 6               # 每輪最多問幾張卡（一張約零點幾秒），不讓主迴圈卡住
GUARD_TIMEOUT_S = 60
GUARD_FILES_MAX = 20             # 事件最多帶幾個護欄檔
GUARD_THRESH_MAX = 20            # 事件最多帶幾條門檻前後值
GUARD_TEXT_MAX = 200
GUARD_LIST_PREFIXES = ("tools/jet/",)   # 主線上這些路徑有變＝清單或判斷可能變了，全部重問


class GuardMixin:
    def _guard_step(self) -> None:
        if getattr(self.cfg, "guard_gate", "off") == "off" or not self.cfg.classify_cmd:
            return
        c = self.con
        self._guard_main_moved()
        asked, cards = 0, {}
        for row in store.list_branches(c):
            name, head = row["name"], row["head_sha"]
            if not head or row["state"] == S.MERGED.value or not self._tracked_ok(name):
                continue
            raw = store.get_meta(c, f"gd:{name}", "")
            try:
                info = json.loads(raw) if raw else None
            except ValueError:
                info = None
            if info is None or info.get("head") != head:
                if asked >= GUARD_PER_TICK:
                    continue
                asked += 1
                info = self._guard_ask(name, head)
                if info is None:
                    continue
                store.set_meta(c, f"gd:{name}", json.dumps(info, ensure_ascii=False))
                self._guard_emit(name, head, info)
            if info.get("guard") is not False:
                cards[name] = {"head": head[:12], "kind": info.get("kind"), "guard": info.get("guard"),
                               "count": info.get("count", 0)}
        self._put("guard_cards", {"at": self.clock(), "main": self.main[:12], "branches": cards})

    def _guard_main_moved(self) -> None:
        """主線動了：清單或分類程式有變才全部重問（平常主線往前不重問，省時間）。判不出有沒有變就當有變。"""
        prev = store.get_meta(self.con, "gd_main", "")
        if prev == self.main:
            return
        store.set_meta(self.con, "gd_main", self.main)
        if not prev:
            return
        try:
            files = self.repo.changed_files(self.main, prev)
            changed = any(f.startswith(GUARD_LIST_PREFIXES) for f in files)
        except Exception:
            changed = True
        if changed:
            self.con.execute("DELETE FROM meta WHERE key LIKE 'gd:%'")

    def _guard_ask(self, name: str, head: str) -> Optional[dict]:
        """問分類指令。回 {head, kind, guard, files, thresholds, count}；連檔案清單都拿不到回 None（下輪再試）。"""
        try:
            files = self.repo.changed_files(head, self.main)
        except Exception as e:
            log.warning("護欄檔判斷 %s 取不到改動清單：%r", name, e)
            return None
        res = self._guard_run(files, head)
        guard = res.get("guard") if isinstance(res.get("guard"), bool) else None
        gf = res.get("guard_files") if isinstance(res.get("guard_files"), list) else []
        th = res.get("thresholds") if isinstance(res.get("thresholds"), list) else []
        return {"head": head, "kind": res.get("kind") if isinstance(res.get("kind"), str) else None, "guard": guard,
                "files": [self._guard_file(x) for x in gf[:GUARD_FILES_MAX]],
                "thresholds": [str(x)[:GUARD_TEXT_MAX] for x in th[:GUARD_THRESH_MAX]],
                "count": int(res.get("guard_count") or len(gf)), "error": res.get("guard_error")}

    @staticmethod
    def _guard_file(x) -> dict:
        if isinstance(x, dict):
            return {"path": str(x.get("path", ""))[:GUARD_TEXT_MAX], "group": str(x.get("group", ""))[:40],
                    "why": str(x.get("why", ""))[:80]}
        return {"path": str(x)[:GUARD_TEXT_MAX], "group": "", "why": ""}

    def _guard_run(self, files: List[str], head: str) -> dict:
        """跑分類指令，多帶 --base <main> --head <頭>（舊版指令不認得這兩個參數會回非 0：當判不出來）。"""
        if not files:
            return {"kind": "general", "guard": False, "guard_files": [], "thresholds": []}
        runner = getattr(self, "guard_runner", None)       # 測試用：直接給結果
        if runner is not None:
            return runner(files, self.main, head) or {}
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as f:
            f.write("\n".join(files) + "\n")
            path = f.name
        try:
            argv = [a.replace("{files}", path) for a in self.cfg.classify_cmd] + ["--base", self.main, "--head", head]
            out = subprocess.run(argv, capture_output=True, text=True, timeout=GUARD_TIMEOUT_S, cwd=self._classify_dir())
            if out.returncode != 0:
                return {"guard_error": f"分類指令回傳碼 {out.returncode}：{(out.stderr or out.stdout).strip()[:160]}"}
            d = json.loads(out.stdout)
            return d if isinstance(d, dict) else {"guard_error": "分類指令沒回物件"}
        except Exception as e:
            return {"guard_error": f"{type(e).__name__}: {str(e)[:160]}"}
        finally:
            os.unlink(path)

    def _guard_emit(self, name: str, head: str, info: dict) -> None:
        g = info.get("guard")
        if g is True:
            reason = f"護欄卡：碰了 {info.get('count', 0)} 個護欄檔（" + "、".join(x["path"] for x in info["files"][:5]) + "）"
        elif g is None:
            reason = "護欄檔判不出來（當護欄卡處理）：" + str(info.get("error") or "分類指令沒回 guard 欄")[:160]
        else:
            reason = f"沒碰護欄檔（{info.get('kind') or '未知'}）"
        store.emit(self.con, "card_class", name,
                   {"kind": info.get("kind"), "guard": g, "files": info.get("files") or [],
                    "thresholds": info.get("thresholds") or [], "count": info.get("count", 0), "reason": reason}, head)
