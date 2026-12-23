"""排隊器主行程（DESIGN 原則 2：狀態只有主行程能寫）。

這個檔把介面與維運的零件接起來：
  每一輪：執行 HTTP／命令列送來的寫入命令 → 設定檔熱重載（先自檢）→ 調度核心 tick
         → 通知 → 每小時備份。
調度核心（scheduler）由 `scheduler_factory(cfg, con, wq)` 提供；沒提供時只跑介面與維運
（讀得到、寫得進、會備份、會通知，但不會自己排隊測試）。
一輪超過 SLOW_STEP_S 時，除了原警告再印一行 JET_SLOW_STEP（各段耗時），供事後讀 log 定位慢在哪段；
那輪耗時也經 LeaseBook.note_prev_loop_s 餵給租約，讓主迴圈自己慢的時間不誤判成持有者沒心跳。
"""
import json
import logging
import os
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator, List, Optional, Tuple

from . import api, config, db, guard, maintenance, notify, ops, store, wt_gc

log = logging.getLogger("jet")
TICK_S = 0.5
SLOW_STEP_S = 10.0       # 主迴圈一輪超過這麼久寫一行 log（跟 api.WRITE_WAIT_S 一樣）


def init_keys(read_key_file: str, write_key_file: str, force: bool = False) -> None:
    """產生兩把隨機鑰匙（檔案權限 600）。已存在就不蓋掉，除非 force。"""
    import secrets
    for p in (read_key_file, write_key_file):
        if os.path.exists(p) and not force:
            raise FileExistsError(f"{p} 已存在（要覆蓋請加 --force）")
    for p in (read_key_file, write_key_file):
        os.makedirs(os.path.dirname(os.path.abspath(p)), exist_ok=True)
        fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(secrets.token_urlsafe(32) + "\n")


class Server:
    """可在測試裡直接建立、手動 `step()`，也可以 `run_forever()`。"""

    def __init__(self, config_path: str,
                 scheduler_factory: Optional[Callable[[config.Config, Any, ops.WriteQueue], Any]] = None,
                 now: Callable[[], float] = time.time):
        self.config_path = config_path
        self.now = now
        self.cfg = config.load(config_path)
        self.state_dir = self.cfg.state_dir
        os.makedirs(self.state_dir, exist_ok=True)
        self.lock = maintenance.StateLock(self.state_dir)
        if not self.lock.acquire():
            raise RuntimeError("另一個排隊器已經在用這個 state_dir")
        try:
            self.con = db.connect(maintenance.db_path(self.state_dir))
            guard.ingest_events(self.con, self.state_dir)
            rk = api.read_key_file(self.cfg.read_key_file, "讀取")
            wk = api.read_key_file(self.cfg.write_key_file, "寫入")
            self.wq = ops.WriteQueue()
            self.api = api.ApiServer(maintenance.db_path(self.state_dir), self.wq, rk, wk, self.cfg.listen,
                                      hide=[self.cfg.state_dir, self.cfg.work_dir, os.path.abspath(self.cfg.state_dir),
                                            os.path.abspath(self.cfg.work_dir)])
            self.notifier = self._make_notifier(self.cfg)
            self.backups = maintenance.BackupSchedule(self.state_dir)
            self.watcher = maintenance.ConfigWatcher(config_path, self.cfg)
            self.scheduler = scheduler_factory(self.cfg, self.con, self.wq) if scheduler_factory else None
        except BaseException:
            self.lock.release()
            raise
        self._stop = threading.Event()
        self._last_step_segs: List[Tuple[str, float]] = []   # 上一輪 _step 分段耗時（[(段名, 秒)]），慢輪印 JET_SLOW_STEP 用
        self._wt_gc = None                    # 工作樹清理（TOOL-JET-WT-GC）：第一次 _wt_gc_step 時才接線
        self.exit_code = 0
        self.con.execute("DELETE FROM meta WHERE key IN ('shutdown_request','obs_drain')")   # 上一輪留下的停機要求不算

    # ------------------------------------------------------------
    def _pre_commit(self, action: str, args: dict, now: float) -> None:
        # 撤回要先落到只增不改的紀錄檔（fsync）才提交；寫失敗就整個撤回失敗，避免還原後撤回過的放行復活
        if action == "revoke":
            maintenance.log_revocation(self.state_dir, str(args.get("branch")), now)

    def _make_notifier(self, cfg):
        n = notify.Notifier(cfg.notify_url, cfg.notify_batch_s, destinations=cfg.notify_destinations)
        # 有目的地要收狀態變化時，store 才寫那類事件（不然資料庫白長）
        self.con.execute("INSERT OR REPLACE INTO meta(key, value) VALUES('emit_machine_events', ?)",
                         ("1" if n.wants_machine_events else "0",))
        return n

    @contextmanager
    def _segment(self, segs: List[Tuple[str, float]], name: str) -> Iterator[None]:
        """量一個段的耗時並記進 segs（段內出錯也記，例外照樣往外傳）。"""
        t0 = time.monotonic()
        try:
            yield
        finally:
            segs.append((name, time.monotonic() - t0))

    def step(self) -> None:
        t0 = time.monotonic()
        try:
            self._step()
        finally:
            dt = time.monotonic() - t0
            if dt > SLOW_STEP_S:          # 一輪太久＝寫入佇列這段時間沒人處理（API 等 10 秒就回 202）
                jj = getattr(self.scheduler, "jetjobs", None)
                log.warning("主迴圈這一輪花了 %.1f 秒（超過 %.0f 秒）：這輪開了 %s 張測試單，寫入佇列還有 %s 筆",
                            dt, SLOW_STEP_S, getattr(jj, "started_last_step", "-"), self.wq.pending())
                segs = getattr(self, "_last_step_segs", None) or [("step", dt)]
                log.warning("JET_SLOW_STEP total=%.1f segs=%s", dt,
                            ",".join(f"{n}:{v:.1f}" for n, v in segs))
            # 每次都記：下一輪判租約心跳逾時時扣掉這一輪耗時（慢的那輪不算持有者沒回報），見 leases.py 檔頭
            note = getattr(getattr(getattr(self, "scheduler", None), "leases", None), "note_prev_loop_s", None)
            if callable(note):
                note(dt)

    def _step(self) -> None:
        segs: List[Tuple[str, float]] = []
        self._last_step_segs = segs
        now = self.now()
        with self._segment(segs, "drain"):
            self.wq.drain(self.con, now, pre_commit=self._pre_commit)
        with self._segment(segs, "poll"):
            cfg, err = self.watcher.poll()
            if err:
                log.warning("%s", err)
                maintenance.record_queue_error(self.con, err, now)
            elif cfg is not self.cfg:
                self.cfg = cfg
                self.notifier = self._make_notifier(cfg)
                if hasattr(self.scheduler, "update_config"):
                    self.scheduler.update_config(cfg)
        with self._segment(segs, "sched"):
            if self.scheduler is not None:
                self.scheduler.tick()
        with self._segment(segs, "wtgc"):
            self._wt_gc_step()
        with self._segment(segs, "notify"):
            self.notifier.tick(self.con, now)
        with self._segment(segs, "shutdown"):
            self._check_shutdown()
        with self._segment(segs, "backup"):
            if self.backups.tick(self.con, now) is None and self.backups.last_error:
                log.warning("備份失敗：%s", self.backups.last_error)

    def _wt_gc_step(self) -> None:
        """工作樹清理（TOOL-JET-WT-GC）：每輪叫一次，實際清理由 wt_gc.tick 節流（30 秒一輪，不另開執行緒）。
        接不上（沒有排程核心或推不出 repo 根）就整段跳過；出錯只印一行，絕不拖垮主迴圈這一輪。"""
        sched = getattr(self, "scheduler", None)
        if sched is None:
            return
        try:
            gc = getattr(self, "_wt_gc", None)
            if gc is None:
                gc = wt_gc.WtGc.from_scheduler(sched)
                self._wt_gc = gc
            if gc is not None:
                gc.tick()
        except Exception as e:                #清理出錯不能弄掛主迴圈（下輪再試）
            log.warning("JET_WT_GC_FAIL why=%s detail=%r", type(e).__name__, e)

    def _check_shutdown(self) -> None:
        """人下了 jet stop／restart：排隊器自己收尾後退出（restart 的退出碼 75，守護會重新拉起）。"""
        raw = store.get_meta(self.con, "shutdown_request")
        if not raw:
            return
        try:
            req = json.loads(raw)
        except ValueError:
            return
        sched = self.scheduler
        if req.get("mode") == "now":
            if sched is not None and hasattr(sched, "shutdown"):
                sched.shutdown()
        elif req.get("restart") and getattr(self.cfg, "handover", False) and hasattr(sched, "handover"):
            sched.handover()                              # 換版接管：測試照跑、不等不殺，下一代主行程接手
        else:
            if sched is not None and hasattr(sched, "draining"):
                sched.draining = True
            if sched is not None and hasattr(sched, "idle") and not sched.idle():
                waiting = sched.drain_waiting() if hasattr(sched, "drain_waiting") else []
                since = float(req.get("at") or self.now())
                limit = float(getattr(self.cfg, "drain_max_s", 0) or 0)
                store.set_meta(self.con, "obs_drain", json.dumps(
                    {"since": since, "limit_s": limit, "waiting": waiting}, ensure_ascii=False))
                if not (limit and self.now() - since > limit):
                    return                               # 等手上的批測與自測到安全點
                log.warning("優雅停機等了超過 %.0f 秒：立刻收，沒做完的留給啟動復原重排", limit)
                sched.shutdown()
        self.exit_code = guard.RESTART_CODE if req.get("restart") else 0
        log.info("依停機要求退出（%s，%s）", req.get("mode"), "重啟" if req.get("restart") else "停止")
        self._stop.set()

    def run_forever(self) -> None:
        self.api.start()
        host, port = self.api.address
        log.info("介面開在 %s:%d%s", host, port, "" if self.scheduler else "（調度核心未接上，只跑介面與維運）")
        try:
            while not self._stop.is_set():
                try:
                    self.step()
                except Exception as e:   # 單一輪出錯不能弄掛主行程；記下來、通知，下一輪再來
                    log.exception("主迴圈這一輪出錯")
                    try:
                        msg = f"{type(e).__name__}: {e}"[:300]
                        if msg != getattr(self, "_last_loop_err", None):     # 同樣的錯不洗版
                            self._last_loop_err = msg
                            maintenance.record_queue_error(self.con, "主迴圈出錯：" + msg, self.now())
                        import json as _j
                        self.con.execute(
                            "INSERT INTO meta(key,value) VALUES('obs_last_error',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                            (_j.dumps({"at": self.now(), "where": "主迴圈", "message": msg}, ensure_ascii=False),))
                    except Exception:
                        pass
                self._stop.wait(TICK_S)
        finally:
            self.close()

    def stop(self) -> None:
        self._stop.set()

    def close(self) -> None:
        try:
            self.api.stop()
        finally:
            try:
                self.con.close()
            finally:
                self.lock.release()
