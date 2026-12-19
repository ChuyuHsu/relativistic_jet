"""提早撞檔檢查（EARLY-CONFLICT）：清單上每張「還沒放行」的卡，只要分支頭或 main 動了就試合一次。

原本排隊器只在放行之後（組批、合入後）才檢查撞檔，撞了退回——那時審查已經做完。這裡把同一個判斷
（repo.conflicts_with，含重產清單內的檔不算）提前到卡一推上來就做，撞了發 `conflict_early` 事件（帶撞哪些檔），
之後不撞了發 `conflict_cleared`。只發事件、寫觀測值，不改任何分支狀態、不退回、不動放行。
開關：policy.early_conflict（預設關）。已放行的卡照原本的路退回，這裡不重複發。
"""
import json
from typing import List

from . import store
from .sched_common import S, log

EARLY_FILES_MAX = 20            # 事件與觀測值最多帶幾個檔名


class EarlyConflictMixin:
    def _early_conflict_step(self) -> None:
        if not getattr(self.cfg, "early_conflict", False) or self._entries is None:
            return
        c = self.con
        hits = {}
        for row in store.list_branches(c):
            name, head = row["name"], row["head_sha"]
            if name not in self._entries or not head or row["state"] == S.MERGED.value:
                continue
            key, was = f"ec:{name}", store.get_meta(c, f"ecf:{name}", "")
            if self._entries[name].get("approved_sha"):
                if was:                                    # 放行了：交給原本的撞檔退回，清掉提早的記號
                    store.set_meta(c, f"ecf:{name}", "")
                    store.set_meta(c, key, "")
                continue
            base_name, base = self._early_base(name)
            if base is None:
                continue
            stamp = f"{head}:{base}"
            if store.get_meta(c, key) == stamp:
                if was:
                    hits[name] = json.loads(was)
                continue
            try:
                files = self._early_files(head, base)
            except Exception as e:                         # 試合出錯（例如沒有共同祖先）不能拖垮主迴圈：記一次、下輪再試
                log.warning("提早撞檔檢查 %s 失敗：%r", name, e)
                continue
            store.set_meta(c, key, stamp)
            if files:
                info = {"base": base_name, "files": files[:EARLY_FILES_MAX], "count": len(files)}
                hits[name] = info
                store.set_meta(c, f"ecf:{name}", json.dumps(info, ensure_ascii=False))
                store.emit(c, "conflict_early", name,
                           {"base": base_name, "files": files[:EARLY_FILES_MAX], "count": len(files),
                            "reason": f"現在合進 {base_name} 會撞 {len(files)} 個檔：" + "、".join(files[:EARLY_FILES_MAX])},
                           head)
            elif was:
                store.set_meta(c, f"ecf:{name}", "")
                store.emit(c, "conflict_cleared", name, {"base": base_name, "reason": f"已經合得進 {base_name}"}, head)
        self._put("early_conflicts", {"at": self.clock(), "main": self.main[:12], "branches": hits})

    def _early_base(self, name):
        """跟誰試合：沒有（未合併的）父卡就是 main；有父卡就是父卡現在的頭（父卡的頭已在子卡裡時不用試）。"""
        par = self._src_parent(name)
        if not par:
            return "main", self.main
        pr = store.get_branch(self.con, par)
        if pr is None or not pr["head_sha"]:
            return par, None
        row = store.get_branch(self.con, name)
        try:
            if self.repo.is_ancestor(pr["head_sha"], row["head_sha"]):
                return par, None
        except Exception:
            return par, None
        return par, pr["head_sha"]

    def _early_files(self, head: str, base: str) -> List[str]:
        if not self.repo.conflicts_with(head, base):
            return []
        lister = getattr(self.repo, "conflict_files", None)
        files = lister(head, base) if lister is not None else []
        return files or ["（撞檔，列不出檔名）"]
