"""逐項結果送看板：背景整輪（baseline）與合 main 前自測（selftest）每跑完一項，把該項結果送上看板的 item_results。

看板網址與權杖不另設新設定：沿用既有連線——先看 jobs 設定（看板網址＋權杖檔），
沒有再看 source 設定（清單網址的 origin＋權杖檔），再沒有看 notify 目的地的 hooks/queue 網址。
項目名、指紋（dep_key）都來自被測專案執行時產生的報告，jet 程式不寫任何專案特定的項目名或指紋算法。

送失敗只印一行 ITEM_RESULTS post_fail，不影響該輪判定、不重試。
"""
import logging
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from . import notify as _notify

log = logging.getLogger("jet")

SOURCE_BY_KIND = {"baseline": "bg_gate", "selftest": "selftest"}
POST_TIMEOUT_S = 10.0


def _origin(url: Optional[str]) -> Optional[str]:
    if not url:
        return None
    u = urlparse(str(url))
    if u.scheme not in ("http", "https") or not u.netloc:
        return None
    return f"{u.scheme}://{u.netloc}"


def board_destination(cfg) -> Tuple[Optional[str], str]:
    """從既有設定推出看板網址（origin）與權杖檔；推不出回 (None, "")，呼叫端就不送。"""
    jobs_url = _origin(getattr(cfg, "jobs_url", "") or "")
    if jobs_url:
        return jobs_url, getattr(cfg, "jobs_token_file", "") or ""
    source = getattr(cfg, "source", None) or {}
    if isinstance(source, dict) and source.get("url"):
        base = _origin(source["url"])
        if base:
            return base, str(source.get("token_file") or "")
    for d in getattr(cfg, "notify_destinations", None) or []:
        if isinstance(d, dict) and str(d.get("url") or "").rstrip("/").endswith("/hooks/queue"):
            base = _origin(d["url"])
            if base:
                return base, str(d.get("token_file") or "")
    return None, ""


def _norm_entry(e: Any) -> Optional[Dict[str, str]]:
    """正規化一筆報告項：item=工作名（報告 job 欄位，沒有就空＝缺工作名），result_name=報告項目名（RESULT 名）。
    舊形狀（只有 item/id 的假結果）把該名當 result_name、item 留空，不硬當工作名。"""
    if isinstance(e, dict):
        result_name = e.get("result_name") or e.get("id") or e.get("item")
        item = e.get("job") if "job" in e else (e.get("item") if "result_name" in e else "")
        status = e.get("status")
        dep = e.get("dep_key", e.get("depKey", ""))
    elif isinstance(e, (list, tuple)) and len(e) >= 2:
        result_name, status = e[0], e[1]
        item = ""
        dep = e[2] if len(e) > 2 else ""
    else:
        return None
    if result_name is None or status is None:
        return None
    st = str(status)
    if st in ("timeout", "fail"):
        st = "fail"
    elif st != "pass":
        return None
    return {"item": str(item or ""), "result_name": str(result_name), "status": st, "dep_key": str(dep or "")}


def build_rows(kind: str, branch: Optional[str], commit_sha: Optional[str], res,
               main_branch: str = "main", clock: Callable[[], float] = time.time) -> List[Dict[str, Any]]:
    """把一次工作結果（JobResult）整理成要送看板的逐項列。只收 baseline/selftest；狀態不是 pass/fail（整輪沒跑完）回空。
    每項狀態以 res.failed_items 的最終判定為準（相對判定改判後的紅項不在清單裡就記 pass）。
    報告沒有逐項清單時退回只送紅項（failed_items）。"""
    source = SOURCE_BY_KIND.get(kind)
    if source is None or getattr(res, "status", None) not in ("pass", "fail"):
        return []
    failed = set(str(x) for x in (getattr(res, "failed_items", None) or []))
    at_ms = int(clock() * 1000)
    rows: List[Dict[str, Any]] = []
    seen = set()
    for e in getattr(res, "item_results", None) or []:
        row = _norm_entry(e)
        if row is None:
            continue
        key = (row["item"], row["result_name"])
        if key in seen:
            continue
        seen.add(key)
        if row["result_name"] in failed:
            row["status"] = "fail"
        elif row["status"] == "fail":
            row["status"] = "pass"      # 最終判定已把這項拿掉（例如相對門檻）
        rows.append({"item": row["item"], "result_name": row["result_name"], "dep_key": row["dep_key"][:300],
                     "branch": branch or main_branch, "commit_sha": commit_sha or None,
                     "status": row["status"], "source": source, "job_id": None, "created_at": at_ms})
    if not rows:
        for name in sorted(failed):   # 沒有逐項清單時只送紅項：工作名不明（item 留空），下游 presubmit 會當缺工作名不沿用
            rows.append({"item": "", "result_name": name, "dep_key": "", "branch": branch or main_branch,
                         "commit_sha": commit_sha or None, "status": "fail", "source": source,
                         "job_id": None, "created_at": at_ms})
    return rows


def _fail_line(n: int, why: Any) -> str:
    w = " ".join(str(why or "?").split())[:200] or "?"
    return f"ITEM_RESULTS post_fail n={n} why={w}"


def post_item_results(rows: List[Dict[str, Any]], base_url: Optional[str], token_file: str = "",
                      poster: Optional[Callable[..., None]] = None, timeout: float = POST_TIMEOUT_S) -> bool:
    """送一批逐項結果到看板 POST /api/item-results（hook 權杖）。成功回 True；失敗印一行 ITEM_RESULTS post_fail 回 False，永不拋錯。"""
    if not rows:
        return True
    n = len(rows)
    try:
        if not base_url:
            raise _notify.NotifyError("沒有看板網址（jobs/source 都沒設）")
        headers: Dict[str, str] = {}
        if token_file:
            headers["Authorization"] = "Bearer " + _notify.read_token(token_file)
        post = poster or _notify.post_json
        post(str(base_url).rstrip("/") + "/api/item-results", {"items": rows}, timeout, headers)
        return True
    except Exception as e:
        log.warning(_fail_line(n, e))   # 只印一行（jet 的 log），不影響判定、不重試
        return False
