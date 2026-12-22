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

送出搬出主迴圈（ItemResultsSender）：主迴圈只把這輪紅項丟進記憶體佇列就返回，一條背景 daemon 執行緒照順序送；
佇列最多 PENDING_MAX_ROUNDS 輪，滿了丟最舊一輪印 ITEM_RESULTS pending_drop，並記旗標：背景執行緒下一次送任何東西前
先補送一筆記號列（成功印 ITEM_RESULTS drop_marker_ok、清旗標；失敗照記號列規則、旗標留著）。不寫檔：jet 重啟時佇列裡沒送的會丟（明講接受）。
"""
import collections
import logging
import threading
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
PENDING_MAX_ROUNDS = 3                           # 背景送出佇列最多留幾輪（Opus High 12-19 16:45 裁定第 6 節）
SENDER_THREAD_NAME = "jet-item-results"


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
               main_branch: str = "main", clock: Callable[[], float] = time.time,
               source: Optional[str] = None, job_id: Optional[str] = None) -> List[Dict[str, Any]]:
    """把一次工作結果（JobResult）整理成要送看板的逐項列。只收 baseline/selftest；狀態不是 pass/fail（整輪沒跑完）回空。
    每項狀態以 res.failed_items 的最終判定為準（相對判定改判後的紅項不在清單裡就記 pass）。
    報告沒有逐項清單時退回只送紅項（failed_items）。
    job_id＝jet 這一跑的編號（state/runs/<編號>/ 的夾名，由呼叫端帶進來；沒帶就 None），讓看板列對得回原始 log。"""
    source = source or SOURCE_BY_KIND.get(kind)   # 背景加項由呼叫端給 bg_extra:<kind>
    job_id = str(job_id) if job_id else None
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
                     "status": row["status"], "source": source, "job_id": job_id, "created_at": at_ms})
    if not rows:
        for name in sorted(failed):   # 沒有逐項清單時只送紅項：工作名不明（item 留空），下游 presubmit 會當缺工作名不沿用
            rows.append({"item": "", "result_name": name, "dep_key": "", "branch": branch or main_branch,
                         "commit_sha": commit_sha or None, "status": "fail", "source": source,
                         "job_id": job_id, "created_at": at_ms})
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
            "job_id": r0.get("job_id"), "created_at": r0.get("created_at")}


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


def send_marker(marker: Dict[str, Any], base_url: Optional[str], token_file: str = "",
                poster: Optional[Callable[..., None]] = None, timeout: float = POST_TIMEOUT_S,
                sleep: Callable[[float], None] = time.sleep) -> bool:
    """單送一筆記號列（照 3b 記號列規則：最多 MARKER_ATTEMPTS 次，仍失敗印 marker_fail）。永不拋錯。"""
    try:
        if not base_url:
            raise _notify.NotifyError("沒有看板網址（jobs/source 都沒設）")
        headers: Dict[str, str] = {}
        if token_file:
            headers["Authorization"] = "Bearer " + _notify.read_token(token_file)
        post = poster or _notify.post_json
        url = str(base_url).rstrip("/") + "/api/item-results"
    except Exception as e:
        log.warning(f"ITEM_RESULTS marker_fail tries=0 why={_why(e)}")
        return False
    return _post_marker(post, url, marker, timeout, headers, sleep)


class ItemResultsSender:
    """背景送逐項結果：submit 只丟佇列（不碰網路、立刻返回），一條 daemon 執行緒照順序呼叫 post_item_results。
    執行緒只碰自己的佇列與 HTTP；送出端例外吞掉印一行 ITEM_RESULTS worker_error，執行緒照跑；
    萬一執行緒還是死了，下一次 submit 重開並印 ITEM_RESULTS worker_restart。"""

    def __init__(self, max_rounds: int = PENDING_MAX_ROUNDS, sleep: Callable[[float], None] = time.sleep):
        self.max_rounds = max(1, int(max_rounds))
        self._sleep = sleep
        # 佇列滿丟過一輪的記號（第 8 節）：下一次送任何東西前先送這筆記號列，成功才清；失敗照記號列規則重試、留著
        self._drop_marker: Optional[Dict[str, Any]] = None
        self._q: "collections.deque[Dict[str, Any]]" = collections.deque()
        self._cv = threading.Condition()
        self._busy = False
        self._thread: Optional[threading.Thread] = None

    def drop_pending(self) -> bool:
        """有沒有「丟過一輪、記號列還沒送成功」的旗標。"""
        with self._cv:
            return self._drop_marker is not None

    def alive(self) -> bool:
        t = self._thread
        return bool(t and t.is_alive())

    def submit(self, rows: List[Dict[str, Any]], base_url: Optional[str], token_file: str = "",
               poster: Optional[Callable[..., None]] = None) -> bool:
        """丟一輪進佇列；沒有紅項就不丟（回 False）。永不拋錯、不等網路。"""
        try:
            reds = [dict(r) for r in rows or () if isinstance(r, dict) and r.get("status") == "fail"]
            if not reds:
                return False
            with self._cv:
                if not self.alive():
                    if self._thread is not None:
                        log.warning("ITEM_RESULTS worker_restart")
                    self._busy = False
                    t = threading.Thread(target=self._run, name=SENDER_THREAD_NAME, daemon=True)
                    t._jet_sender = self   # type: ignore[attr-defined]  # 測試辨認用
                    self._thread = t
                    t.start()
                self._q.append({"rows": reds, "base_url": base_url, "token_file": token_file, "poster": poster})
                while len(self._q) > self.max_rounds:
                    old = self._q.popleft()
                    self._drop_marker = incomplete_marker(old["rows"])   # 丟掉的那輪留記號（多次丟留最新一輪的）
                    log.warning(f"ITEM_RESULTS pending_drop n={len(old['rows'])}")
                self._cv.notify_all()
            return True
        except Exception as e:
            log.warning(f"ITEM_RESULTS submit_fail why={_why(e)}")
            return False

    def wait_idle(self, timeout: float = 10.0) -> bool:
        """等佇列送空（測試與關機前用；主迴圈不呼叫）。"""
        end = time.monotonic() + timeout
        with self._cv:
            while self._q or self._busy:
                if not self.alive():
                    return not self._q and not self._busy
                left = end - time.monotonic()
                if left <= 0:
                    return False
                self._cv.wait(min(left, 0.1))
            return True

    def _run(self) -> None:
        while True:
            with self._cv:
                while not self._q:
                    self._cv.wait()
                job = self._q.popleft()
                self._busy = True
            try:
                with self._cv:
                    marker = self._drop_marker
                if marker is not None:   # 先補丟掉那輪的記號列，再送這輪
                    if send_marker(marker, job["base_url"], job["token_file"], poster=job["poster"], sleep=self._sleep):
                        with self._cv:
                            if self._drop_marker is marker:
                                self._drop_marker = None
                        log.info("ITEM_RESULTS drop_marker_ok")
                post_item_results(job["rows"], job["base_url"], job["token_file"], poster=job["poster"], sleep=self._sleep)
            except Exception as e:
                log.warning(f"ITEM_RESULTS worker_error why={_why(e)}")   # 吞掉，執行緒照跑
            finally:
                with self._cv:
                    self._busy = False
                    self._cv.notify_all()
