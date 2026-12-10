"""jet doctor：上線前後「一條指令看哪裡不對」。只讀、不寫資料庫。
每項回 (狀態, 說明)；狀態 ok／warn／fail。"""
import fnmatch
import os
import re
import shutil
import subprocess
import sys
import time
from typing import Callable, List, Optional, Tuple

from . import config
from .cores import foreign_busy
from .gitops import MIN_GIT

Check = Tuple[str, str, str]   # (狀態, 名稱, 說明)


def _own_pgids(cfg) -> set:
    """資料庫裡狀態是 running 的測試行程群組（唯讀查；查不到就當沒有）。"""
    try:
        from . import ops, maintenance
        con = ops.open_readonly(maintenance.db_path(cfg.state_dir))
        try:
            return {r[0] for r in con.execute("SELECT pgid FROM runs WHERE status='running' AND pgid IS NOT NULL")}
        finally:
            con.close()
    except Exception:
        return set()


def _git_version() -> Optional[Tuple[int, int]]:
    try:
        out = subprocess.run(["git", "--version"], capture_output=True, text=True, timeout=10).stdout
    except (OSError, subprocess.TimeoutExpired):
        return None
    m = re.search(r"(\d+)\.(\d+)", out)
    return (int(m.group(1)), int(m.group(2))) if m else None


def _ls_remote(remote: str, timeout: float) -> Tuple[Optional[List[str]], str, float]:
    env = dict(os.environ, GIT_TERMINAL_PROMPT="0", LC_ALL="C")
    env.setdefault("GIT_SSH_COMMAND", "ssh -o BatchMode=yes -o ConnectTimeout=15")
    t0 = time.time()
    try:
        p = subprocess.Popen(["git", "ls-remote", "--heads", remote], stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, text=True, env=env, start_new_session=True)
        try:
            out, err = p.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, 9)
            p.communicate()
            return None, f"逾時（{timeout:.0f} 秒）：網路、ssh 金鑰或主機金鑰確認可能卡住", time.time() - t0
    except OSError as e:
        return None, str(e), time.time() - t0
    if p.returncode != 0:
        return None, err.strip()[:300], time.time() - t0
    names = [l.split("refs/heads/", 1)[1] for l in out.splitlines() if "refs/heads/" in l]
    return names, "", time.time() - t0


def run_checks(cfg: config.Config, remote_timeout: float = 60,
               ls_remote: Callable = _ls_remote) -> List[Check]:
    r: List[Check] = []
    add = lambda st, name, msg: r.append((st, name, msg))

    add("ok", "python", sys.version.split()[0])
    gv = _git_version()
    if gv is None:
        add("fail", "git", "找不到 git")
    elif gv < MIN_GIT:
        add("fail", "git", f"版本 {gv[0]}.{gv[1]} 太舊，需要 ≥ {MIN_GIT[0]}.{MIN_GIT[1]}")
    else:
        add("ok", "git", f"{gv[0]}.{gv[1]}")

    for label, d in (("state_dir", cfg.state_dir), ("work_dir", cfg.work_dir)):
        try:
            os.makedirs(d, exist_ok=True)
            probe = os.path.join(d, ".doctor_probe")
            open(probe, "w").close()
            os.unlink(probe)
            free = shutil.disk_usage(d).free // (1 << 20)
            st = "ok" if free >= cfg.min_free_disk_mb else "warn"
            add(st, label, f"{os.path.abspath(d)} 可寫，剩 {free} MB" +
                ("" if st == "ok" else f"（低於水位 {cfg.min_free_disk_mb} MB，排隊器會暫停派工）"))
        except OSError as e:
            add("fail", label, f"{d} 不能寫：{e}")

    add("ok", "設定檔",
        f"remote={cfg.remote}　main={cfg.main_branch}　分支樣式={cfg.branch_patterns}　fetch 間隔 {cfg.fetch_interval_s:g}s／逾時 {cfg.fetch_timeout_s:g}s")
    names, err, dt = ls_remote(cfg.remote, remote_timeout)
    if names is None:
        add("fail", "remote 連線", err)
    else:
        add("ok", "remote 連線", f"{dt:.1f} 秒，{len(names)} 條分支")
        if cfg.main_branch not in names:
            add("fail", "main", f"遠端沒有 {cfg.main_branch} 分支")
        match = [n for n in names if n != cfg.main_branch and any(fnmatch.fnmatchcase(n, p) for p in cfg.branch_patterns)]
        if match:
            add("ok", "分支樣式", f"遠端 {len(names)} 條中，符合樣式的 {len(match)} 條（例：{', '.join(sorted(match)[:3])}）")
        else:
            add("fail", "分支樣式", f"遠端 {len(names)} 條，沒有任何一條符合 {cfg.branch_patterns}"
                f"（遠端分支例：{', '.join(sorted(names)[:3])}）")

    mirror = os.path.join(cfg.work_dir, "mirror.git")
    if os.path.isdir(mirror):
        refs = subprocess.run(["git", "--git-dir", mirror, "for-each-ref", "--format=x", "refs/remotes/origin"],
                              capture_output=True, text=True).stdout.split()
        if refs:
            add("ok", "鏡像", f"{mirror} 有 {len(refs)} 個遠端分支（refs/remotes/origin/*）")
        else:
            add("warn", "鏡像", f"{mirror} 存在但沒有任何遠端分支：第一次 fetch 還在跑或失敗過（看 jet status --verbose）")
    else:
        add("warn", "鏡像", f"{mirror} 還不存在：排隊器第一次啟動時會建立並 fetch")

    cmd = cfg.test_cmd
    exe = cmd[0]
    if shutil.which(exe) or (os.path.isabs(exe) and os.access(exe, os.X_OK)):
        add("ok", "測試指令", f"{exe} 找得到；其餘參數（相對路徑的腳本）在每個 worktree 裡才找得到，這裡不驗")
    else:
        add("fail", "測試指令", f"找不到可執行檔 {exe}")
    for a in cmd[1:]:
        if os.path.isabs(a) and "{" not in a and not os.path.exists(a):
            add("fail", "測試指令", f"指令裡的絕對路徑不存在：{a}")
    if cfg.classify_cmd and not shutil.which(cfg.classify_cmd[0]):
        add("warn", "分類指令", f"找不到 {cfg.classify_cmd[0]}（找不到時一律當要測）")

    try:
        from .cores import pool_check
        for st, msg in pool_check(cfg):
            add(st, "核池（實體核）", msg)
    except Exception as e:
        add("warn", "核池（實體核）", f"無法檢查：{e}")
    try:
        avail = os.sched_getaffinity(0)
        missing = [c for c in cfg.pool if c not in avail]
        if missing:
            add("fail", "核池", f"池裡有這台機器上不能用的核：{missing[:8]}")
        else:
            busy = sorted(foreign_busy(cfg.pool, _own_pgids(cfg)))     # 排隊器自己正在跑的測試不算外人
            if busy:
                add("warn", "核池", f"{len(cfg.pool)} 顆核都存在，但現在有外人行程綁在 {busy[:8]}…（共 {len(busy)} 顆），派工會避開")
            else:
                add("ok", "核池", f"{len(cfg.pool)} 顆邏輯核都存在，沒有外人占用")
        need = max(cfg.selftest_cores, cfg.batch_cores)
        if need > len(cfg.pool):
            add("fail", "核池", f"單一工作要 {need} 顆，池只有 {len(cfg.pool)} 顆")
    except (OSError, AttributeError) as e:
        add("warn", "核池", f"無法檢查：{e}")

    if cfg.source:
        from .source import SourceError, http_fetch
        sc = cfg.source
        try:
            ents = http_fetch(sc["url"], sc["token_file"], min(float(sc["timeout_s"]), remote_timeout))
            add("ok", "外部來源", f"拉到清單，{len(ents)} 條分支")
        except SourceError as e:
            add("fail", "外部來源", f"拉不到清單：{e}")
    dests = list(cfg.notify_destinations) + ([{"name": "default", "url": cfg.notify_url}] if cfg.notify_url else [])
    for d in dests:                                   # 只確認連得到（不送事件）：任何 HTTP 回應都算通
        import urllib.error, urllib.request
        try:
            req = urllib.request.Request(d["url"], headers={"User-Agent": "relativistic-jet"})
            urllib.request.urlopen(req, timeout=10).close()
            add("ok", f"通知 {d['name']}", "連得到")
        except urllib.error.HTTPError as e:
            add("ok", f"通知 {d['name']}", f"連得到（GET 回 {e.code}，正常，送事件用 POST）" if e.code in (404, 405) else
                f"連得到，但 GET 回 {e.code}")
        except Exception as e:
            add("fail", f"通知 {d['name']}", f"連不上：{getattr(e, 'reason', e)}")

    if cfg.source is not None:
        if "with=drop_checks" not in cfg.source["url"]:
            add("warn", "放棄查核", "source.url 沒帶 ?with=drop_checks：看板不會把放棄待查的卡送來，放棄會一直卡住")
        kinds = {k for d in (cfg.notify_destinations or []) for k in d.get("kinds", [])}
        if cfg.notify_destinations and "drop_checked" not in kinds:
            add("warn", "放棄查核", 'notify 目的地的 kinds 沒有 "drop_checked"（或沒設 "all"）：查完的結果送不回看板')
    try:
        from . import ops, maintenance
        from .cores import own_leftovers
        keep = set()
        try:
            con = ops.open_readonly(maintenance.db_path(cfg.state_dir))
            keep = {r[0] for r in con.execute("SELECT pgid FROM runs WHERE status='running' AND pgid IS NOT NULL")}
            con.close()
        except Exception:
            pass
        left = own_leftovers(config.leftover_roots(cfg), keep, extra_roots=config.leftover_extra(cfg), pool=cfg.pool)
        if left:
            pids = "、".join(str(p.pid) for p, _ in left[:8])
            add("warn", "遺留測試行程", f"有 {len(left)} 個上一代留下的自己人行程還活著（pid {pids}…），占著核；`jet reap` 一鍵清掉")
        else:
            add("ok", "遺留測試行程", "沒有")
    except Exception as e:
        add("warn", "遺留測試行程", f"檢查失敗：{e!r}")

    try:
        from . import ops, maintenance
        con = ops.open_readonly(maintenance.db_path(cfg.state_dir))
        try:
            stuck = list(con.execute("SELECT id, owner, cores, reap_reason FROM leases WHERE reap='stuck'"))
        finally:
            con.close()
        if stuck:
            add("warn", "待查的核", "；".join(f"核 {r[2]}（租約 #{r[0]} {r[1]}）：{r[3]}" for r in stuck[:8]))
        else:
            add("ok", "待查的核", "沒有")
    except Exception:
        pass

    for label, f in (("讀鑰匙", cfg.read_key_file), ("寫鑰匙", cfg.write_key_file)):
        if not f:
            add("warn", label, "設定檔沒寫 api 鑰匙檔")
        elif not os.path.exists(f):
            add("fail", label, f"{f} 不存在（jet init-keys）")
        else:
            mode = os.stat(f).st_mode & 0o777
            add("ok" if mode & 0o077 == 0 else "warn", label, f"{f} 權限 {oct(mode)}")
    return r


def format_checks(checks: List[Check]) -> str:
    sym = {"ok": "✓", "warn": "!", "fail": "✗"}
    return "\n".join(f"{sym[s]} {n}：{m}" for s, n, m in checks)
