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
一次呼叫總時限 TOTAL_BUDGET_S；沒拿到 HTTP 回應（看板掛了）或時限用完，剩下的批不送、記號列只試一次，
沒送出的紅項＋記號列寫進 jet 狀態夾的待送檔，下一次呼叫先補送（最多留 PENDING_KEEP_ROUNDS 輪）。
批本身不重試，不影響該輪判定，永不拋錯。
"""
import json
import logging
import os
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
TOTAL_BUDGET_S = 15.0       # 一次 post_item_results 總時限（含待送檔、各批、記號列與重試等待；Opus High 12-19 16:25 裁定）
PENDING_KEEP_ROUNDS = 3     # 待送檔最多留最近幾輪
PENDING_FILE = "item_results_pending.json"   # 待送檔名（放 jet 狀態夾）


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


def _got_http_response(e: BaseException) -> bool:
    """這次失敗有沒有拿到 HTTP 回應（4xx／5xx）。notify.post_json 對有回應的錯丟「對方回 <碼>」，
    連不上、逾時丟「送不出去：…」；其他例外（含自帶 poster 丟的連線錯）一律當沒拿到回應＝看板掛了。"""
    return isinstance(e, _notify.NotifyError) and str(e).startswith("對方回")


def load_pending(path: Optional[str]) -> List[List[Dict[str, Any]]]:
    """讀待送檔：回每一輪沒送出的列（舊到新）。沒檔或讀壞回空。"""
    if not path or not os.path.exists(path):
        return []
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        rounds = data.get("rounds") if isinstance(data, dict) else None
        return [list(r) for r in rounds or [] if isinstance(r, list) and r]
    except Exception as e:
        log.warning(f"ITEM_RESULTS pending_bad why={_why(e)}")
        return []


def save_pending(path: Optional[str], rounds: List[List[Dict[str, Any]]]) -> None:
    """寫待送檔（只留最近 PENDING_KEEP_ROUNDS 輪，更舊的丟掉並印一行 pending_drop）；沒東西就刪檔。"""
    if not path:
        return
    rounds = [r for r in rounds if r]
    if len(rounds) > PENDING_KEEP_ROUNDS:
        drop = rounds[:-PENDING_KEEP_ROUNDS]
        rounds = rounds[-PENDING_KEEP_ROUNDS:]
        log.warning(f"ITEM_RESULTS pending_drop rounds={len(drop)} n={sum(len(r) for r in drop)}")
    try:
        if not rounds:
            if os.path.exists(path):
                os.remove(path)
            return
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"rounds": rounds}, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception as e:
        log.warning(f"ITEM_RESULTS pending_write_fail why={_why(e)}")


def post_item_results(rows: List[Dict[str, Any]], base_url: Optional[str], token_file: str = "",
                      poster: Optional[Callable[..., None]] = None, timeout: float = POST_TIMEOUT_S,
                      sleep: Callable[[float], None] = time.sleep, pending_path: Optional[str] = None,
                      clock: Callable[[], float] = time.monotonic) -> bool:
    """只把紅項（status=fail）分批送到看板 POST /api/item-results（hook 權杖），每批 ≤ ITEM_RESULTS_BATCH_MAX 筆；
    pass 列不送。整次呼叫總時限 TOTAL_BUDGET_S 秒（每次 POST 的逾時取剩餘時間）。
    1. 先送待送檔（pending_path）裡前幾輪沒送出的列；全送完刪檔、印 ITEM_RESULTS pending_ok n=…。
    2. 再送這輪紅項：全成功印 ITEM_RESULTS post_ok batches=… n=<紅項數>。
       - 某批拿到 HTTP 錯（4xx／5xx）：印 ITEM_RESULTS post_fail batch=i/總批 …，其餘批照送，最後補記號列（最多 3 次）。
       - 某批沒拿到 HTTP 回應（連不上、逾時）或總時限用完：看板當掛了，剩下的批不送、記號列只試一次，
         印 ITEM_RESULTS board_down sent=<已送批>/<總批> pending=<筆>，沒送出的紅項＋記號列寫進待送檔，下一次呼叫先補送。
    這輪紅項全送出回 True，否則 False。永不拋錯、不影響判定。"""
    reds = [r for r in rows or () if isinstance(r, dict) and r.get("status") == "fail"]
    pending = load_pending(pending_path)
    if not reds and not pending:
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
    deadline = clock() + TOTAL_BUDGET_S

    def left() -> float:
        return deadline - clock()

    def send(batch) -> Optional[BaseException]:
        """送一批；成功回 None，失敗回例外。逾時取 min(單次逾時, 剩餘總時限)。"""
        try:
            post(url, {"items": batch}, min(timeout, max(left(), 0.001)), headers)
            return None
        except Exception as e:
            return e

    board_down = False
    # 1. 待送檔先送（照輪次舊到新）；有一批失敗就停，沒送出的留著
    kept: List[List[Dict[str, Any]]] = []
    if pending:
        n_pending = sum(len(r) for r in pending)
        sent_pending = 0
        stop = False
        for rnd in pending:
            if stop:
                kept.append(rnd)
                continue
            rest = list(rnd)
            while rest:
                if left() <= 0:
                    stop = True
                    break
                batch = rest[:ITEM_RESULTS_BATCH_MAX]
                err = send(batch)
                if err is not None:
                    stop = True
                    board_down = not _got_http_response(err)
                    log.warning(f"ITEM_RESULTS pending_fail n={sum(len(r) for r in pending) - sent_pending} why={_why(err)}")
                    break
                sent_pending += len(batch)
                rest = rest[ITEM_RESULTS_BATCH_MAX:]
            if rest:
                kept.append(rest)
        if not kept:
            log.info(f"ITEM_RESULTS pending_ok n={n_pending}")
    # 2. 這輪紅項
    unsent: List[Dict[str, Any]] = []
    ok_all = True
    if reds:
        batches = item_result_batches(reds)
        total = len(batches)
        sent = 0
        http_fail = False
        for i, batch in enumerate(batches, 1):
            if board_down or left() <= 0:
                unsent = [r for b in batches[i - 1:] for r in b]
                break
            err = send(batch)
            if err is None:
                sent += 1
            elif _got_http_response(err):
                http_fail = True
                log.warning(f"ITEM_RESULTS post_fail batch={i}/{total} n={len(batch)} why={_why(err)}")   # 只印一行，其餘批照送
            else:
                board_down = True
                unsent = [r for b in batches[i - 1:] for r in b]
                break
        marker = incomplete_marker(reds)
        if unsent:
            ok_all = False
            marker_sent = left() > 0 and send([marker]) is None   # 看板掛了／時限用完：記號列只試一次（沒時間就不試）
            if not marker_sent:
                unsent.append(marker)
            log.warning(f"ITEM_RESULTS board_down sent={sent}/{total} pending={len(unsent)}")
        elif http_fail:
            ok_all = False
            if not _post_marker(send, marker, sleep, left):
                unsent = [marker]                                # 記號列沒送出也不准丟：留待送
        else:
            log.info(f"ITEM_RESULTS post_ok batches={total} n={n}")
    if pending_path is not None and (pending or unsent):
        save_pending(pending_path, kept + ([unsent] if unsent else []))
    return ok_all


def _post_marker(send, marker: Dict[str, Any], sleep: Callable[[float], None], left: Callable[[], float]) -> bool:
    """補送記號列（3b：批拿到 HTTP 錯時）：只重試這一筆，最多 MARKER_ATTEMPTS 次、都在總時限內；
    沒拿到 HTTP 回應就不再重試。仍失敗印一行 ITEM_RESULTS marker_fail。永不拋錯。"""
    why: Any = "?"
    tries = 0
    for k in range(MARKER_ATTEMPTS):
        if k:
            wait = MARKER_RETRY_WAIT_S[min(k - 1, len(MARKER_RETRY_WAIT_S) - 1)]
            if left() <= wait:
                break
            try:
                sleep(wait)
            except Exception:
                pass
        if left() <= 0:
            break
        tries += 1
        err = send([marker])
        if err is None:
            return True
        why = err
        if not _got_http_response(err):
            break
    log.warning(f"ITEM_RESULTS marker_fail tries={tries} why={_why(why)}")
    return False
