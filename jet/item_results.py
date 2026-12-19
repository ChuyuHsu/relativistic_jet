"""逐項結果送看板：背景整輪（baseline）與合 main 前自測（selftest）每跑完一項，把該項結果送上看板的 item_results。

看板網址與權杖不另設新設定：沿用既有連線——先看 jobs 設定（看板網址＋權杖檔），
沒有再看 source 設定（清單網址的 origin＋權杖檔），再沒有看 notify 目的地的 hooks/queue 網址。
項目名、指紋（dep_key）都來自被測專案執行時產生的報告，jet 程式不寫任何專案特定的項目名或指紋算法。

只送紅項（status=fail；下游沿用判斷只讀 ?status=fail，pass 列沒人讀，也省看板每日寫入列數），
分批送（每批 ≤ ITEM_RESULTS_BATCH_MAX）；某批失敗只印一行 ITEM_RESULTS post_fail batch=i/總批，
其餘批照送；全部成功印一行 ITEM_RESULTS post_ok。
任一批失敗，最後補送一筆記號列（result_name=ITEM_RESULTS_INCOMPLETE、缺工作名、缺 dep_key、status=fail），
讓下游把整窗當「不能沿用」（缺工作名又缺 dep_key 的 fail 列無從對回工作），漏一批不會變成「讀起來沒紅」。
記號列只重試它自己（最多 MARKER_ATTEMPTS 次、總等待 ≤ 10 秒），仍失敗印 ITEM_RESULTS marker_fail。
批本身不重試，不影響該輪判定，永不拋錯。
"""
import logging
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

from . import notify as _notify

log = logging.getLogger("jet")

SOURCE_BY_KIND = {"baseline": "bg_gate", "selftest": "selftest"}
POST_TIMEOUT_S = 10.0
# 每次 POST /api/item-results 最多送幾筆。出處：看板逐筆 INSERT，一筆＝一次 D1 查詢，Cloudflare D1 Workers Free
# 每個 Worker 請求最多 50 次查詢（https://developers.cloudflare.com/d1/platform/limits ），留 10 次餘裕取 40
# （Opus High 12-19 15:45 裁定）。看板 board/src/jobs.js item-results 的 `list.length > 1000` 是另一道上限；
# tests/test_item_results.py 讀那個 js 檔抓數字，常數須 ≤ js 上限且 ≤ 40。看板端不改。
ITEM_RESULTS_BATCH_MAX = 40
INCOMPLETE_MARKER = "ITEM_RESULTS_INCOMPLETE"   # 有批送失敗時補送的記號列 result_name
MARKER_ATTEMPTS = 3                              # 記號列最多送幾次（Opus High 12-19 15:25 裁定 3b）
MARKER_RETRY_WAIT_S = (2.0, 4.0)                 # 記號列每次重試前等幾秒；總和 ≤ 10 秒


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


def _why(why: Any) -> str:
    return " ".join(str(why or "?").split())[:200] or "?"


def _fail_line(n: int, why: Any) -> str:
    return f"ITEM_RESULTS post_fail n={n} why={_why(why)}"


def item_result_batches(rows: List[Dict[str, Any]], size: int = ITEM_RESULTS_BATCH_MAX) -> List[List[Dict[str, Any]]]:
    """把一輪的列照原順序切成每批 ≤ size 筆；空列表回空（不送）。"""
    size = max(1, int(size))
    return [rows[i:i + size] for i in range(0, len(rows), size)]


def incomplete_marker(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    """有批送失敗時補送的記號列：缺工作名、缺 dep_key 的 fail 列，source／created_at／分支／提交同該輪。"""
    r0 = rows[0] if rows else {}
    return {"item": "", "result_name": INCOMPLETE_MARKER, "dep_key": "", "branch": r0.get("branch"),
            "commit_sha": r0.get("commit_sha"), "status": "fail", "source": r0.get("source"),
            "job_id": None, "created_at": r0.get("created_at")}


def post_item_results(rows: List[Dict[str, Any]], base_url: Optional[str], token_file: str = "",
                      poster: Optional[Callable[..., None]] = None, timeout: float = POST_TIMEOUT_S,
                      sleep: Callable[[float], None] = time.sleep) -> bool:
    """只把紅項（status=fail）分批送到看板 POST /api/item-results（hook 權杖），每批 ≤ ITEM_RESULTS_BATCH_MAX 筆；
    pass 列不送。沒有紅項就不送、回 True。
    全部批成功回 True 並印一行 ITEM_RESULTS post_ok batches=… n=<紅項數>；
    某批失敗印一行 ITEM_RESULTS post_fail batch=i/總批 n=該批筆數 why=…、其餘批照送，最後補送記號列，回 False。永不拋錯。"""
    reds = [r for r in rows or () if isinstance(r, dict) and r.get("status") == "fail"]
    if not reds:
        return True
    n = len(reds)
    try:
        if not base_url:
            raise _notify.NotifyError("沒有看板網址（jobs/source 都沒設）")
        headers: Dict[str, str] = {}
        if token_file:
            headers["Authorization"] = "Bearer " + _notify.read_token(token_file)
        post = poster or _notify.post_json
        url = str(base_url).rstrip("/") + "/api/item-results"
    except Exception as e:
        log.warning(_fail_line(n, e))   # 連線設定就失敗：整輪只印一行
        return False
    batches = item_result_batches(reds)
    total = len(batches)
    ok_all = True
    for i, batch in enumerate(batches, 1):
        try:
            post(url, {"items": batch}, timeout, headers)
        except Exception as e:
            ok_all = False
            log.warning(f"ITEM_RESULTS post_fail batch={i}/{total} n={len(batch)} why={_why(e)}")   # 只印一行，其餘批照送
    if ok_all:
        log.info(f"ITEM_RESULTS post_ok batches={total} n={n}")
        return True
    _post_marker(post, url, incomplete_marker(reds), timeout, headers, sleep)
    return False


def _post_marker(post, url: str, marker: Dict[str, Any], timeout: float, headers: Dict[str, str],
                 sleep: Callable[[float], None]) -> bool:
    """補送記號列：只重試這一筆，最多 MARKER_ATTEMPTS 次；仍失敗印一行 ITEM_RESULTS marker_fail。永不拋錯。"""
    why: Any = "?"
    for k in range(MARKER_ATTEMPTS):
        if k:
            try:
                sleep(MARKER_RETRY_WAIT_S[min(k - 1, len(MARKER_RETRY_WAIT_S) - 1)])
            except Exception:
                pass
        try:
            post(url, {"items": [marker]}, timeout, headers)
            return True
        except Exception as e:
            why = e
    log.warning(f"ITEM_RESULTS marker_fail tries={MARKER_ATTEMPTS} why={_why(why)}")
    return False
