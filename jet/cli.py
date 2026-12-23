"""命令列：與 HTTP 同功能。

  診斷：doctor（設定、remote、分支樣式、測試指令、核池）；status --verbose（心跳、fetch、掃描、最近錯誤）
  讀：status branches branch merged todo metrics
  寫：approve revoke priority set-parent run-test pause resume resolve   （全部經 HTTP，由主行程執行）
  維運：serve check-config init-keys backup list-backups restore deploy rollback supervise start stop restart

連線資訊從設定檔來（--config，或環境變數 JET_CONFIG，預設 ./jet.json）：位址用 api.listen，
鑰匙用 api.read_key_file／write_key_file。也可以用 --url 與 --read-key-file／--write-key-file 蓋過。
設定可分兩份：--base-config（或環境變數 JET_BASE_CONFIG，或覆寫檔的 base_config 欄位）指底設定檔，
覆寫檔只寫跟底不同的鍵，載入時深層合併並在 log 印 config_diff 差異鍵名。
加 --json 輸出原始 JSON。
"""
import argparse
import json
import logging
import os
import sys
import time
from typing import Any, List, Optional

from . import config, guard, maintenance, ops, serve
from .client import Client, ClientError

STATE_LABEL = {
    "pending": "待自測", "selftesting": "自測中", "selftest_green": "自測綠", "queued": "排隊",
    "batching": "批測中", "merged": "已合入", "rejected": "退回", "halted": "暫停",
}


def _ts(t: Optional[float]) -> str:
    if not t:
        return "-"
    return time.strftime("%m-%d %H:%M:%S", time.localtime(float(t)))


def _read_file(path: Optional[str]) -> Optional[str]:
    if not path:
        return None
    try:
        with open(path, encoding="utf-8") as f:
            return f.read().strip() or None
    except OSError:
        return None


def _cfg_path(args) -> str:
    return args.config or os.environ.get("JET_CONFIG") or "jet.json"


def _client(args, need_write: bool = False) -> Client:
    url = args.url
    rk = _read_file(args.read_key_file)
    wk = _read_file(args.write_key_file)
    if url is None or (rk is None and wk is None):
        try:
            cfg = config.load(_cfg_path(args))
        except (config.ConfigError, OSError) as e:
            raise ClientError(f"讀不到設定檔 {_cfg_path(args)}：{e}（可用 --config 或 --url 加鑰匙檔）")
        if url is None:
            host, _, port = cfg.listen.rpartition(":")
            url = f"http://{host if host not in ('', '0.0.0.0', '::') else '127.0.0.1'}:{port}"
        rk = rk or _read_file(cfg.read_key_file)
        wk = wk or _read_file(cfg.write_key_file)
    if need_write and not wk:
        raise ClientError("找不到寫入鑰匙（api.write_key_file 或 --write-key-file）")
    return Client(url, rk, wk)


def _out(args, obj: Any, text: str) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2) if args.json else text)


def _table(rows: List[List[str]], head: List[str]) -> str:
    rows = [head] + rows
    widths = [max(len(str(r[i])) for r in rows) for i in range(len(head))]
    return "\n".join("  ".join(str(c).ljust(w) for c, w in zip(r, widths)).rstrip() for r in rows)


# ---------------------------------------------------------------- 讀
def cmd_status(args):
    s = _client(args).get("/status")
    c = s["counts"]
    lines = [f"狀態：{'已暫停（' + (s.get('pause_reason') or '原因不明') + '）' if s['paused'] else '運作中'}　排隊 {s['queue_len']}　待辦 {s['open_todo']}",
             "各狀態：" + "　".join(f"{STATE_LABEL.get(k, k)} {v}" for k, v in c.items() if v)]
    for r in s["running"]:
        lines.append(f"  跑著：#{r['id']} {r['kind']}/{r['layer']} {r.get('branch') or ''} 自 {_ts(r['started_at'])}")
    if s["last_merge"]:
        lm = s["last_merge"]
        lines.append(f"最近合入：{_ts(lm['finished_at'])}（{lm['merged_count']} 條）")
    if s.get("restored_at"):
        lines.append(f"（資料庫曾在 {_ts(float(s['restored_at']))} 從備份還原）")
    g = (s.get("scheduler") or {}).get("guard") or {}
    if g.get("main_red"):
        lines.append(f"⚠ main 自己紅了：{'、'.join(g['main_red']['items'])}；不推批次，只放行能修它的卡（{'、'.join(g['main_red']['fixers']) or '目前沒有'}）。查完 jet main-red-ack")
    if g.get("docs_paused"):
        lines.append(f"⚠ 純文件直接合入已暫停：{'、'.join(g['docs_paused'].get('items', []))}；疑似誤判的合入 {'、'.join(g['docs_paused'].get('merges', [])[-5:])}。查完 jet resume-docs")
    for name, nl in sorted((s.get("notify_last") or {}).items()):     # 通知出問題要一眼看到（不用加 -v）
        if nl.get("error") or nl.get("skipped"):
            bits = []
            if nl.get("error"):
                bits.append(f"連續失敗 {nl.get('fails')} 次（每批降到 {nl.get('limit')} 筆）：{nl['error']}")
            if nl.get("skipped"):
                bits.append(f"跳過過送不出去的事件 #{nl['skipped'].get('id')}（{_ts(nl['skipped'].get('at'))}）")
            lines.append(f"⚠ 通知 {name}：" + "；".join(bits))
    if getattr(args, "verbose", False):
        lines += _verbose_lines(s.get("scheduler") or {}, s.get("now") or time.time())
        lines.append("抖動項（main 上時紅時綠，已不計成新紅，請修測試）：" + ("、".join(s["flaky"]) if s.get("flaky") else "無"))
    _out(args, s, "\n".join(lines))


def _verbose_lines(sc: dict, now: float) -> List[str]:
    out = ["", "── 調度詳情 ──"]
    tick = sc.get("tick")
    if tick:
        age = now - tick["at"]
        out.append(f"心跳：{_ts(tick['at'])}（{age:.0f} 秒前）" + ("　⚠ 超過 60 秒沒動，主迴圈可能卡住" if age > 60 else "")
                   + f"　跑著 {tick['jobs']} 個工作，" + ("實體核 " if tick.get("pool_unit") == "physical" else "核 ")
                   + f"{tick['pool_busy']}/{tick['pool_total']} 在用")
    else:
        out.append("心跳：沒有（調度核心沒在跑？）")
    f = sc.get("fetch")
    if f:
        if f["state"] == "running":
            out.append(f"fetch：進行中，已 {now - f['started_at']:.0f} 秒（第一次抓大 repo 要幾分鐘）")
        elif f["state"] == "ok":
            out.append(f"fetch：成功，{_ts(f['finished_at'])}，花 {f.get('seconds')} 秒")
        else:
            out.append(f"fetch：失敗 {_ts(f.get('finished_at'))}：{f.get('error')}")
    else:
        out.append("fetch：還沒開始")
    dn = sc.get("drain")
    if dn:
        w = "、".join(f"#{x['run']} {x['kind']}" + (f" {x['branch']}" if x.get("branch") else "") for x in dn.get("waiting", [])) or "批測收尾"
        lim = f"，最多等到 {dn['limit_s']:.0f} 秒" if dn.get("limit_s") else "（不限時）"
        out.append(f"⏳ 等待停機／重啟中（{_ts(dn['since'])} 起{lim}）：還在等 {w}")
    dr = sc.get("drop")
    out.append(f"放棄查核：{_ts(dr['at'])} 清單 {dr['requested']} 筆、查了 {dr['checked']}、發事件 {dr['emitted']}、失敗 {dr['failed']}"
               + f"，清單形式 {dr.get('form')}" + ("" if dr.get("form") == "object" else "（不是物件：來源網址要加 ?with=drop_checks、或對方沒照辦）")
               if dr else "放棄查核：還沒處理過清單（剛啟動、或還沒成功拉到清單）")
    sn = sc.get("scan")
    if sn and sn.get("waiting"):
        out.append(f"掃描：{sn['waiting']}")
    elif sn:
        out.append(f"掃描：{_ts(sn['at'])}　遠端 {sn['remote']} 條（新 {sn['new']}、更新 {sn['changed']}、消失 {sn['dropped']}），"
                   f"追蹤 {sn.get('tracked')} 條，main {sn.get('main')}")
    else:
        out.append("掃描：還沒掃過")
    e = sc.get("last_error")
    out.append(f"最近錯誤：{_ts(e['at'])} {e['where']}：{e['message']}" if e else "最近錯誤：無")
    return out


def cmd_doctor(args):
    from . import doctor
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")   # 開機載入的 config_diff 差異行要看得到（stderr）
    try:
        cfg = config.load(_cfg_path(args))
    except (config.ConfigError, OSError) as e:
        print(f"✗ 設定檔：{e}", file=sys.stderr)
        return 1
    checks = doctor.run_checks(cfg, remote_timeout=args.timeout)
    print(doctor.format_checks(checks))
    bad = [c for c in checks if c[0] == "fail"]
    print(f"\n{'有 ' + str(len(bad)) + ' 項不通過' if bad else '全部通過'}")
    return 1 if bad else 0


def cmd_branches(args):
    path = "/branches" + (f"?state={args.state}" if args.state else "")
    b = _client(args).get(path)
    rows = [[x["name"], STATE_LABEL.get(x["state"], x["state"]), "是" if x["approved"] else "-",
             x["parent"] or "-", str(x["prio_override"]), _ts(x["updated_at"])] for x in b]
    _out(args, b, _table(rows, ["分支", "狀態", "放行", "父分支", "優先", "更新"]) if rows else "（沒有分支）")


def cmd_branch(args):
    from urllib.parse import quote
    b = _client(args).get("/branches/" + quote(args.name, safe="/"))
    lines = [f"{b['name']}　{STATE_LABEL.get(b['state'], b['state'])}　放行：{'是' if b['approved'] else '否'}"
             f"　父：{b['parent'] or '-'}　優先：{b['prio_override']}"]
    if b.get("reject_reason"):
        lines.append(f"退回原因：{b['reject_reason']}")
    for r in b["runs"][:5]:
        lines.append(f"  跑 #{r['id']} {r['kind']}/{r['layer']} {r['status']} {_ts(r['started_at'])}")
        for it in r["failed_items"][:10]:
            lines.append(f"      紅：{it['item_id']}　{(it.get('summary') or '')[:100]}")
    _out(args, b, "\n".join(lines))


def cmd_merged(args):
    m = _client(args).get(f"/merged?limit={args.limit}")
    _out(args, m, _table([[x["name"], (x["merged_sha"] or "")[:10], _ts(x["updated_at"])] for x in m],
                         ["分支", "提交", "時間"]) if m else "（還沒有）")


def cmd_todo(args):
    t = _client(args).get("/todo")
    lines = [f"待辦事件 {len(t['events'])}　等人處理的分支 {len(t['waiting'])}"]
    lines += [f"  事件 #{e['id']} {e['kind']} {e.get('branch') or '系統'}　{(e.get('detail') or '')[:100]}" for e in t["events"]]
    lines += [f"  {w['name']}：{STATE_LABEL.get(w['state'], w['state'])}　{(w.get('reject_reason') or '')[:100]}" for w in t["waiting"]]
    _out(args, t, "\n".join(lines))


def cmd_metrics(args):
    m = _client(args).get("/metrics")
    lines = [f"24 小時合入 {m['merged_24h']}　批 {m['batches_24h']}（作廢 {m['aborted_24h']}）　退回 {m['rejected_24h']}",
             f"自測平均 {m['selftest_avg_s']} 秒　批測平均 {m['batch_avg_s']} 秒　排隊平均等 {m['queue_wait_avg_s']} 秒"]
    _out(args, m, "\n".join(lines))


# ---------------------------------------------------------------- 寫
def _post(args, path: str, body: dict, text):
    r = _client(args, True).post(path, body)
    _out(args, r, text(r) if callable(text) else text)


def cmd_approve(args): _post(args, "/approve", {"branch": args.branch, "sha": args.sha, "by": args.by}, "已放行 " + args.branch)
def cmd_revoke(args): _post(args, "/revoke", {"branch": args.branch}, "已撤回放行 " + args.branch)
def cmd_priority(args): _post(args, "/priority", {"branch": args.branch, "value": args.value}, f"{args.branch} 優先序 {args.value}")
def cmd_set_parent(args): _post(args, "/set-parent", {"branch": args.branch, "parent": args.parent}, f"{args.branch} 父分支 {args.parent or '無'}")
def cmd_resolve(args): _post(args, "/resolve", {"id": args.id}, f"待辦 #{args.id} 已處理")
def cmd_pause(args): _post(args, "/pause", {}, "已暫停（不再派新工作；跑著的跑完）")


def cmd_resume(args):
    _post(args, "/resume", {"branch": args.branch} if args.branch else {}, "已恢復" + (f" {args.branch}" if args.branch else ""))


def cmd_resume_docs(args): _post(args, "/resume-docs", {}, "已恢復純文件直接合入")
def cmd_loop_reset(args): _post(args, "/loop-reset", {}, "已結束進行中的背景二分，下一輪對最新 main 重跑 gate")


def cmd_main_red_ack(args): _post(args, "/main-red-ack", {}, "已確認 main 自己紅的狀況，解除不推批次的擋")


def cmd_run_test(args):
    body = {"branch": args.branch, "layer": args.layer}
    if args.only:
        body["only"] = args.only
    _post(args, "/adhoc-run", body, lambda r: f"已排入插隊測試 #{r['run_id']}")


# ---------------------------------------------------------------- 維運
def cmd_serve(args):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:                                   # 設定檔 env：加進自己的環境變數，之後起的每個測試行程都會繼承（例：TMPDIR 指到大碟）
        for k, v in config.load(_cfg_path(args)).job_env:
            os.environ[k] = v
            if k == "TMPDIR":
                os.makedirs(v, exist_ok=True)
    except (config.ConfigError, OSError) as e:
        logging.warning("設定檔 env 套用失敗：%s", e)
    import signal
    from .executor import Executor
    from .gitops import GitRepo
    from .scheduler import Scheduler

    def make_scheduler(cfg, con, wq):
        repo = GitRepo(cfg.remote, cfg.work_dir, cfg.main_branch, cfg.branch_patterns,
                       cfg.git_timeout_s, cfg.fetch_timeout_s)
        ex = Executor(cfg.test_cmd, cfg.min_free_mem_mb, cfg.min_free_disk_mb)
        return Scheduler(cfg, con, repo, ex, async_fetch=True)

    srv = serve.Server(_cfg_path(args), make_scheduler)
    signal.signal(signal.SIGTERM, lambda *_: srv.stop())     # 乾淨結束（退出碼 0）
    try:
        srv.run_forever()
    except KeyboardInterrupt:
        srv.stop()
    return srv.exit_code            # 0＝停；75＝要求重啟（守護會重新拉起）


def _wait_gone(root: str, secs: float) -> bool:
    import time
    end = time.time() + secs
    while time.time() < end:
        if guard.pid_alive(root) is None:
            return True
        time.sleep(0.5)
    return guard.pid_alive(root) is None


def cmd_stop(args):
    """停機：請排隊器自己收尾後退出，守護跟著停。預設等手上的批測做完；--now 立刻停。"""
    if not args.root:
        raise ClientError("要給 --root（或設環境變數 JET_HOME）")
    root = os.path.abspath(args.root)
    with open(os.path.join(root, guard.STOP_FILE), "w", encoding="utf-8") as f:   # 守護看到就不再拉起
        f.write("stop\n")
    try:
        r = _client(args, need_write=True).post("/stop", {"mode": "now" if args.now else "graceful", "restart": False})
        _out(args, r, "已請排隊器停機（" + ("立刻" if args.now else "等手上的批測與自測做完") + "）")
    except ClientError as e:
        print(f"排隊器沒回應（{e}）；守護在它結束後不會再拉起。", file=sys.stderr)
    if args.wait and not _wait_gone(root, args.wait):
        print(f"{args.wait} 秒內還沒停完；稍後再看 jet status，或加 --now。", file=sys.stderr)
        return 1
    return 0


def cmd_restart(args):
    """換版後重啟：切好 current 之後下這個，排隊器收尾退出，守護用新版把自己和排隊器都重新拉起。"""
    r = _client(args, need_write=True).post("/stop", {"mode": "now" if args.now else "graceful", "restart": True})
    _out(args, r, "已請排隊器重啟（" + ("立刻" if args.now else "等手上的批測與自測做完") + "），守護會用現在的 current 版本拉起")
    return 0


def cmd_reap(args):
    """清掉上一代留下的測試行程：只殺「工作目錄在我們 work_dir 底下」的，別人的行程不碰。
    排隊器正在跑的測試群組預設不動（--all 才連它們一起殺，等於整批作廢）。"""
    from . import maintenance, ops
    from .cores import own_leftovers, kill_leftovers
    cfg = config.load(_cfg_path(args))
    keep = set()
    if not args.all:
        try:
            con = ops.open_readonly(maintenance.db_path(cfg.state_dir))
            keep = {r[0] for r in con.execute("SELECT pgid FROM runs WHERE status='running' AND pgid IS NOT NULL")}
            con.close()
        except Exception:
            pass
    left = own_leftovers(config.leftover_roots(cfg), keep, extra_roots=config.leftover_extra(cfg), pool=cfg.pool)
    for p, cwd in left:
        print(f"pid {p.pid}（群組 {p.pgrp}）cwd {cwd}")
    if args.dry_run:
        print(f"共 {len(left)} 個（只列出，沒殺）")
        return 0
    print(f"已殺 {kill_leftovers(left)} 個")
    return 0


def cmd_start(args):
    if not args.root:
        raise ClientError("要給 --root（或設環境變數 JET_HOME）")
    pid = guard.start_background(args.root, _cfg_path(args))
    print(f"已啟動守護（pid {pid}），輸出在 {os.path.join(os.path.abspath(args.root), 'supervisor.log')}")
    return 0


def cmd_check_config(args):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")   # config_diff 差異行開機要看得到（stderr）
    try:
        cfg = config.load(args.path)
    except (config.ConfigError, OSError) as e:
        print(f"設定檔有問題：{e}", file=sys.stderr)
        return 1
    tok = getattr(cfg, "cycle_board_token_file", "") or ""
    if tok:
        try:
            with open(tok, encoding="utf-8") as f:
                tok_empty = not f.read().strip()
        except OSError:
            tok_empty = True
        if tok_empty:
            print(f"設定檔有問題：cycle.board_token_file 權杖檔不存在或為空：{tok}", file=sys.stderr)
            return 1
    from .cores import pool_check
    bad = False
    for st, msg in pool_check(cfg):
        if st != "ok":
            print(f"{'錯誤' if st == 'fail' else '警告'}：核池：{msg}", file=sys.stderr)
        bad = bad or st == "fail"
    if bad:
        return 1
    print("設定檔正確")
    return 0


def cmd_cores(args):
    """印出排隊器設定裡的核池（唯一來源）：其他文件、工具要核段時用這個，不要各自抄一份。"""
    try:
        cfg = config.load(args.path)
    except (config.ConfigError, OSError) as e:
        print(f"設定檔有問題：{e}", file=sys.stderr)
        return 1
    def rng(xs):
        xs = sorted(xs); out = []
        for x in xs:
            if out and out[-1][1] == x - 1: out[-1][1] = x
            else: out.append([x, x])
        return ",".join(str(a) if a == b else f"{a}-{b}" for a, b in out)
    print(f"pool={rng(cfg.pool)}")
    print(f"background={rng(cfg.background)}")
    print(f"main={rng(set(cfg.pool) - set(cfg.background))}")
    print(f"forbidden={rng(cfg.forbidden)}")
    print(f"lease_unit={cfg.lease_unit}")
    from .scheduler import make_pool
    pl = make_pool(cfg)
    if hasattr(pl, "segment_units"):
        units = pl.segment_units("main")
        print(f"可用實體核={len(units)}（背景段 {len(pl.bg_units)}）")
        print(f"可用執行緒={sum(len(u) for u in units)}（背景段 {sum(len(u) for u in pl.bg_units)}）")
        if pl.excluded:
            print(f"排除的執行緒={rng(pl.excluded)}（兄弟執行緒不在池裡，整顆不給）")
    else:
        print(f"可用執行緒={len(pl.all)}（邏輯核模式）")
    return 0


def cmd_init_keys(args):
    cfg = config.load(_cfg_path(args))
    if not cfg.read_key_file or not cfg.write_key_file:
        print("設定檔 api 區段要先寫 read_key_file 與 write_key_file 的路徑", file=sys.stderr)
        return 1
    serve.init_keys(cfg.read_key_file, cfg.write_key_file, args.force)
    print("已產生讀、寫鑰匙（權限 600）。鑰匙不要放進版本庫。")
    return 0


def cmd_backup(args):
    cfg = config.load(_cfg_path(args))
    con = ops.open_readonly(maintenance.db_path(cfg.state_dir))   # 唯讀快照，不是寫入者
    try:
        print(maintenance.make_backup(con, cfg.state_dir))
    finally:
        con.close()
    return 0


def cmd_perf(args):
    cfg = config.load(_cfg_path(args))
    con = ops.open_readonly(maintenance.db_path(cfg.state_dir))
    try:
        d = ops.query_perf(con, args.last, args.top)
    finally:
        con.close()
    if args.json:
        print(json.dumps(d, ensure_ascii=False, indent=1))
        return 0
    print(f"背景測試最近 {d['summary']['runs']} 次，平均每次 {d['summary']['avg_wall_s']} 秒")
    for r in d["runs"][:10]:
        print(f"  #{r['run_id']} {r['kind']} {str(r['main_sha'])[:9]}　{round(r['wall_s'] or 0)} 秒　{r['cores_n']} 核　CPU 使用率 {r['cpu_util']}　{r['items_n']} 項　{r['status']}")
    print("平均最慢的項目：")
    for it in d["items"]:
        print(f"  {it['avg_s']:>7} 秒（最大 {it['max_s']}，{it['n']} 次）{it['item']}")
    if d.get("metrics"):
        print("畫面量測（FPS 最低的項目）：")
        for m in d["metrics"]:
            print(f"  FPS 平均 {m['fps_avg']} 最低 {m['fps_min']}　繪製 平均 {m['draw_calls_avg']} 最高 {m['draw_calls_max']}　{m['item']}")
    return 0


def cmd_list_backups(args):
    cfg = config.load(_cfg_path(args))
    for p in maintenance.list_backups(cfg.state_dir):
        print(p)
    return 0


def cmd_restore(args):
    cfg = config.load(_cfg_path(args))
    try:
        res = maintenance.restore(cfg.state_dir, args.source)
    except maintenance.MaintenanceError as e:
        print(f"還原失敗：{e}", file=sys.stderr)
        return 1
    _out(args, res, f"已從 {res['restored_from']} 還原（撤回補回 {res['revocations_replayed']} 筆、"
                    f"分支重設 {res['branches_reset']} 條）。壞掉的舊資料庫留在 {res['old_db']}。\n"
                    "備份之後才放行的分支要重新確認放行。")
    return 0


def cmd_deploy(args):
    guard.check_release_guard(args.root, args.release)   # 換版防呆：守門或其測試不在／跑紅的樹拒切（current 不動）
    res = guard.deploy(args.root, args.release)
    print(f"目前 {res['current']}，上一版 {res['previous']}")


def cmd_rollback(args):
    res = guard.rollback(args.root)
    print(f"目前 {res['current']}，上一版 {res['previous']}")


def cmd_supervise(args):
    cfg = config.load(_cfg_path(args))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    sup = guard.Supervisor(args.root, cfg.state_dir, guard.default_cmd(_cfg_path(args)),
                           notify_url=cfg.notify_url)
    guard.install_signal_handlers(sup)
    sup.reexec = guard.make_reexec(args.root, _cfg_path(args))
    guard.write_pid(os.path.abspath(args.root))
    try:
        return sup.run()
    finally:
        try:
            if guard.pid_alive(os.path.abspath(args.root)) == os.getpid():
                os.remove(os.path.join(os.path.abspath(args.root), guard.PID_FILE))
        except OSError:
            pass


def _lease_body(args, token: Optional[str] = None) -> dict:
    b = {"owner": args.owner, "cores": args.cores, "est_s": args.est, "prio": args.prio}
    if getattr(args, "group", None):
        b["group"] = args.group
    if getattr(args, "whole", False):
        b["whole"] = True
    if token:
        b["token"] = token
    if args.max is not None:
        b["max_s"] = args.max
    if args.note:
        b["note"] = args.note
    return b


TOKEN_FIND_S = 900      # 送單回 202（主行程忙）後，最多等這麼久讓命令被處理、查到租約編號


def _lease_find(c, token: str, poll: float = 2.0, limit_s: float = TOKEN_FIND_S) -> int:
    """POST /lease 回 202（主行程 10 秒內沒處理完，命令仍在佇列裡）：用送單憑證查回租約編號。"""
    t0 = time.time()
    while True:
        try:
            r = c.get(f"/leases?token={token}")
            if isinstance(r, dict) and r.get("id") is not None:
                return int(r["id"])
        except ClientError as e:
            if e.status not in (404, None):     # 404＝命令還沒處理；連不上就再試
                raise
        if time.time() - t0 > limit_s:
            raise ClientError(f"送出租約後等了 {int(limit_s)} 秒，排隊器還沒處理（憑證 {token}）")
        time.sleep(poll)


def _lease_wait(c, lid: int, wait_s: float, poll: float = 2.0) -> dict:
    t0 = time.time()
    while True:
        r = c.get(f"/leases/{lid}")
        if r["status"] != "waiting":
            return r
        if wait_s and time.time() - t0 > wait_s:
            c.post("/lease-release", {"id": lid})
            raise ClientError(f"等了 {int(wait_s)} 秒還沒排到核，已取消租約 #{lid}")
        time.sleep(poll)


def _lease_unit(args) -> str:
    """租約單位（cores.lease_unit）；讀不到設定就當預設的執行緒語意。"""
    try:
        return config.load(_cfg_path(args)).lease_unit
    except (config.ConfigError, OSError):
        return "thread"


def _lease_mode(r, unit: str) -> str:
    return "獨佔" if r.get("whole") else ("執行緒" if unit == "thread" else "實體核")


def cmd_lease(args):
    c = _client(args, need_write=args.action in ("request", "release", "run"))
    unit = _lease_unit(args)
    if args.action == "release" and args.id is None:
        raise ClientError("release 要給 --id")
    if args.action == "list":
        rows = c.get("/leases" + ("?all=1" if args.all else ""))
        pct = lambda u: "-" if u is None else f"{int(u * 100)}%" + ("⚠" if u < 0.3 else "")
        return _out(args, rows, _table([[str(r["id"]), r["owner"], r["status"], r["prio"],
                                          f'{r["units"]} {_lease_mode(r, unit)}',
                                          ",".join(map(str, r["cores"])) or "-", str(int(r["est_s"])), pct(r.get("util")),
                                          r.get("group") or "-"]
                                         for r in rows],
                                        ["id", "owner", "狀態", "優先", "需求", "核", "預估秒", "用量", "群組"]))
    if args.action == "stats":
        rows = c.get(f"/leases/stats?days={args.days}")
        return _out(args, rows, _table([[r["owner"], str(r["n"]), f"{r['units']:.1f}", str(r.get("whole_n") or 0),
                                          "-" if r["util"] is None else "%d%%" % int(r["util"] * 100), str(r["low"])] for r in rows],
                                        ["owner", "張數", "平均需求（執行緒）", "獨佔張數", "平均用量", "用不到三成"]))
    if args.action == "release":
        return _out(args, c.post("/lease-release", {"id": args.id}), f"租約 #{args.id} 已歸還")
    import secrets
    token = secrets.token_hex(12)
    r = c.post("/lease", _lease_body(args, token))
    if not isinstance(r, dict) or r.get("id") is None:     # 202：主行程忙，命令還在佇列裡
        print(f"排隊器忙，租約請求已排進佇列，等它處理（憑證 {token}）", file=sys.stderr)
        try:
            lid = _lease_find(c, token)
        except KeyboardInterrupt:
            try:
                c.post("/lease-release", {"id": _lease_find(c, token, limit_s=30)})
            except (ClientError, KeyboardInterrupt):
                pass
            raise
        r = {"id": lid, "status": "waiting"}
    lid = r["id"]
    if args.action == "request" and not args.wait:
        return _out(args, r, f"租約 #{lid} 排隊中")
    try:
        r = _lease_wait(c, lid, args.wait_s)
    except KeyboardInterrupt:
        c.post("/lease-release", {"id": lid})
        raise
    if r["status"] != "granted":
        raise ClientError(f"租約 #{lid} 沒拿到核：{r['status']}（{r.get('end_reason') or ''}）")
    cores = ",".join(map(str, r["cores"]))
    if args.action == "request":
        return _out(args, r, f"#{lid} {cores}")
    return _lease_run(c, lid, r["cores"], args.command)


def _lease_run(c, lid: int, cores, command) -> int:
    """拿到核後跑指令：自成行程群組、釘在租到的核上、定時心跳、結束歸還。"""
    import signal
    import subprocess
    cmd = list(command)
    if not cmd:
        c.post("/lease-release", {"id": lid})
        raise ClientError("沒給要跑的指令（jet lease run ... -- <指令>）")
    import resource
    cs = set(cores)
    # 跟執行器、看板單同一套：租到的核用 JET_CORES／JET_NCORES 告訴指令（已 sched_setaffinity 綁好），指令不用自己再綁
    env = dict(os.environ, JET_CORES=",".join(str(x) for x in sorted(cs)), JET_NCORES=str(len(cs)), JET_LEASE_ID=str(lid))
    ru0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    proc = subprocess.Popen(cmd, env=env, start_new_session=True, preexec_fn=lambda: os.sched_setaffinity(0, cs))
    rc = None
    try:
        try:
            c.post("/lease-heartbeat", {"id": lid, "pgid": proc.pid})
        except ClientError:
            pass
        while rc is None:
            try:
                rc = proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                try:
                    c.post("/lease-heartbeat", {"id": lid})
                except ClientError as e:
                    if e.status == 409:            # 租約被收回（逾時或失聯）：排隊器會殺群組，這邊也停
                        os.killpg(proc.pid, signal.SIGTERM)
    except KeyboardInterrupt:
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except OSError:
            pass
        rc = 130
    finally:
        body = {"id": lid}
        if rc is not None and rc != 130:
            ru = resource.getrusage(resource.RUSAGE_CHILDREN)        # 指令（含它收掉的子行程）實際用掉的 CPU 秒數
            body["cpu_s"] = round((ru.ru_utime + ru.ru_stime) - (ru0.ru_utime + ru0.ru_stime), 2)
        try:
            c.post("/lease-release", body)
        except ClientError:
            pass
    return rc


def cmd_wt_gc(args):
    """工作樹清理跑一輪（TOOL-JET-WT-GC）：卡結束刪樹、孤兒 2 小時刪、碟超過水位刪最舊的。
    與主迴圈同一支 wt_gc.run_once；--dry-run 只列出要刪的、不真刪。"""
    from . import wt_gc as _wtgc
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    cfg = config.load(_cfg_path(args))
    roots = [os.path.abspath(args.repo)] if getattr(args, "repo", None) else _wtgc.repo_roots_from_cfg(cfg)
    if not roots:
        print("錯誤：找不到要掃的專案根（設定 disk.worktree_globs，或給 --repo）", file=sys.stderr)
        return 1
    gc = _wtgc.WtGc.from_config(cfg, roots)
    summ = gc.run_once(dry_run=bool(getattr(args, "dry_run", False)))
    if getattr(args, "json", False):
        print(json.dumps(summ, ensure_ascii=False, indent=2))
    else:
        print(f"JET_WT_GC_DONE deleted={len(summ['deleted'])} dry={len(summ['dry'])}"
              + ("（dry-run，只列出沒有真刪）" if args.dry_run else ""))
    return 0


def cmd_compose(args):
    """乾跑疊卡＋重產：借主行程的 bare 鏡像（不改設定、不 fetch、不推 ref、不碰狀態庫與鎖）。"""
    import json as _json
    import tempfile
    from .gitops import GitRepo
    if not args.dry_run:
        print("目前只支援 --dry-run", file=sys.stderr)
        return 2
    path = _cfg_path(args)
    cfg = config.load(path)
    wd = args.work_dir or cfg.work_dir
    if not os.path.isabs(wd) and not os.path.isdir(os.path.join(wd, "mirror.git")):
        wd = os.path.join(os.path.dirname(os.path.abspath(path)), wd)
    mirror = os.path.join(wd, "mirror.git")
    if not os.path.isdir(mirror):
        print(f"找不到鏡像：{mirror}", file=sys.stderr)
        return 2
    tmp = tempfile.mkdtemp(prefix="jet_compose_")
    try:
        repo = GitRepo.attach(mirror, tmp, cfg.git_timeout_s)
        repo.regen = config.regen_cfg(cfg)
        repo.sparse_exclude = list(cfg.sparse_exclude)
        res = repo.compose_dry(args.onto, args.branch, args.merge_base)
    finally:
        import shutil
        shutil.rmtree(tmp, ignore_errors=True)
        if 'repo' in locals():
            repo._git("worktree", "prune", check=False)
    if args.json:
        print(_json.dumps(res, ensure_ascii=False, indent=1))
    else:
        print(f"ONTO {res['onto'][:12]}  BRANCH {res['branch'][:12]}  MERGE_BASE {res['merge_base'][:12]}")
        if res.get("conflicts"):
            print("撞檔：" + "、".join(res["conflicts"]))
        if res.get("tree"):
            print(f"REPLAY_TREE {res['tree']}")
            print(f"STACKED {res['stacked']}")
        for l in res.get("regen_log", []):
            print("  regen| " + l)
        if not res["ok"]:
            print("FAIL " + res["why"])
        else:
            print(f"REGEN {'有變動' if res['regen'] else '沒變動'}  FINAL {res['final']}")
            for f in res["changed"]:
                print("  變動 " + f)
            if res.get("stat"):
                print(res["stat"])
    return 0 if res["ok"] else 1


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="jet", description="合併佇列加測試調度器")
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", help="設定檔（預設環境變數 JET_CONFIG 或 ./jet.json）")
    common.add_argument("--base-config", help="底設定檔路徑（完整的那份；預設用覆寫檔的 base_config 欄位或環境變數 JET_BASE_CONFIG）")
    common.add_argument("--url", help="排隊器網址（預設用設定檔的 api.listen）")
    common.add_argument("--read-key-file")
    common.add_argument("--write-key-file")
    common.add_argument("--json", action="store_true", help="輸出原始 JSON")
    sub = p.add_subparsers(dest="cmd", required=True)

    def add(name, fn, help_, parents=(common,)):
        sp = sub.add_parser(name, parents=list(parents), help=help_)
        sp.set_defaults(fn=fn)
        return sp

    sp = add("status", cmd_status, "現況"); sp.add_argument("--verbose", "-v", action="store_true",
                                                         help="加看心跳、fetch、掃描、最近錯誤")
    sp = add("doctor", cmd_doctor, "檢查設定、remote 連線、分支樣式、測試指令、核池（不需要主行程在跑）")
    sp.add_argument("--timeout", type=float, default=60, help="連 remote 的逾時秒數")
    sp = add("branches", cmd_branches, "分支清單"); sp.add_argument("--state")
    sp = add("branch", cmd_branch, "單一分支的狀態與紅項"); sp.add_argument("name")
    sp = add("merged", cmd_merged, "已合入"); sp.add_argument("--limit", type=int, default=20)
    add("todo", cmd_todo, "待辦")
    sp = add("perf", cmd_perf, "背景測試性能量測（每次耗時、核使用率、平均最慢項目）")
    sp.add_argument("--last", type=int, default=20); sp.add_argument("--top", type=int, default=20)
    add("metrics", cmd_metrics, "量測")
    sp = add("approve", cmd_approve, "放行"); sp.add_argument("branch"); sp.add_argument("sha", help="審過的提交（head_sha 前 7 碼以上，或 content_id）"); sp.add_argument("--by", default="cli")
    sp = add("revoke", cmd_revoke, "撤回放行"); sp.add_argument("branch")
    sp = add("priority", cmd_priority, "調優先序（大的先）"); sp.add_argument("branch"); sp.add_argument("value", type=int)
    sp = add("set-parent", cmd_set_parent, "登記父分支（不給就清掉）"); sp.add_argument("branch"); sp.add_argument("parent", nargs="?")
    sp = add("run-test", cmd_run_test, "插隊跑一次指定測試")
    sp.add_argument("branch"); sp.add_argument("--layer", default="selftest", choices=ops.LAYERS); sp.add_argument("--only")
    add("pause", cmd_pause, "暫停派工")
    add("resume-docs", cmd_resume_docs, "恢復純文件直接合入（保險觸發暫停後）")
    add("loop-reset", cmd_loop_reset, "結束進行中的背景二分，下一輪對最新 main 重跑 gate")
    add("main-red-ack", cmd_main_red_ack, "確認 main 自己紅的狀況已處理，解除不推批次的擋")
    sp = add("resume", cmd_resume, "恢復派工；給 --branch 就是恢復那條暫停的分支"); sp.add_argument("--branch")
    sp = add("resolve", cmd_resolve, "把待辦事件標成已處理"); sp.add_argument("id", type=int)

    sp = add("lease", cmd_lease, "資源池租約：request／run／release／list／stats")
    sp.add_argument("action", choices=["request", "run", "release", "list", "stats"])
    sp.add_argument("--days", type=float, default=7, help="stats：看最近幾天")
    sp.add_argument("--id", type=int, help="release 用的租約編號")
    sp.add_argument("--owner", default=os.environ.get("USER", "cli")); sp.add_argument("--cores", type=int, default=1, help="要幾條執行緒（帶 --whole 時是實體核數）")
    sp.add_argument("--whole", action="store_true", help="獨佔整顆實體核（計時敏感的測試用；兄弟執行緒不給別人）")
    sp.add_argument("--est", type=float, default=600, help="預估秒數"); sp.add_argument("--max", type=float, help="最長秒數（預設預估的兩倍）")
    sp.add_argument("--prio", default="normal", choices=["urgent", "selftest", "normal", "background"])
    sp.add_argument("--note"); sp.add_argument("--group", help="群組（不透明字串）：同優先序時照群組第一次出現的時間排，先開工的群組先派")
    sp.add_argument("--wait", action="store_true", help="request：等到拿到核才回")
    sp.add_argument("--wait-s", type=float, default=0, help="最多等幾秒（0＝一直等）"); sp.add_argument("--all", action="store_true", help="list：含已結束的")
    sp = add("wt-gc", cmd_wt_gc, "工作樹清理跑一輪：卡合入／作廢刪樹、孤兒樹超過 2 小時沒動刪、碟超過額度 80% 從最舊的刪到 70% 以下"); sp.add_argument("--once", action="store_true", help="跑一輪（這個子命令本來就是跑一輪，旗標只是明示）"); sp.add_argument("--dry-run", action="store_true", help="只列出要刪的，不真刪"); sp.add_argument("--repo", help="要掃的專案根（預設由設定 disk.worktree_globs 推出）")
    sp = add("compose", cmd_compose, "乾跑：把一個提交疊到另一個上、照 compose.regen 重產，印結果（不推任何 ref）")
    sp.add_argument("--dry-run", action="store_true"); sp.add_argument("--onto", required=True); sp.add_argument("--branch", required=True)
    sp.add_argument("--merge-base"); sp.add_argument("--work-dir", help="主行程的 work_dir（預設設定檔的 paths.work_dir）")
    add("serve", cmd_serve, "啟動排隊器主行程")
    sp = sub.add_parser("cores", help="印出設定檔裡的核池（pool／background／main／forbidden）"); sp.add_argument("path")
    sp.add_argument("--base-config", help="底設定檔路徑（完整的那份；預設用覆寫檔的 base_config 欄位或環境變數 JET_BASE_CONFIG）"); sp.set_defaults(fn=cmd_cores)
    sp = sub.add_parser("check-config", help="檢查設定檔格式"); sp.add_argument("path")
    sp.add_argument("--base-config", help="底設定檔路徑（完整的那份；預設用覆寫檔的 base_config 欄位或環境變數 JET_BASE_CONFIG）"); sp.set_defaults(fn=cmd_check_config)
    sp = add("init-keys", cmd_init_keys, "產生讀、寫鑰匙檔"); sp.add_argument("--force", action="store_true")
    add("backup", cmd_backup, "立刻做一份備份（唯讀快照）")
    add("list-backups", cmd_list_backups, "列出備份")
    sp = add("restore", cmd_restore, "從備份還原（主行程要先停）"); sp.add_argument("--from", dest="source")
    sp = add("deploy", cmd_deploy, "換版：releases/<版本> 變成 current"); sp.add_argument("--root", required=True); sp.add_argument("release")
    sp = add("rollback", cmd_rollback, "退回上一版"); sp.add_argument("--root", required=True)
    sp = add("stop", cmd_stop, "停機（排隊器自己收尾退出、守護跟著停；不需要 kill）"); sp.add_argument("--root", default=os.environ.get("JET_HOME"))
    sp.add_argument("--now", action="store_true", help="立刻停，不等手上的批測"); sp.add_argument("--wait", type=float, default=0, help="等守護完全停掉（秒）")
    sp = add("reap", cmd_reap, "清掉上一代遺留、還占著核的測試行程（只動工作目錄在 work_dir 底下的）"); sp.add_argument("--all", action="store_true"); sp.add_argument("--dry-run", action="store_true")
    sp = add("restart", cmd_restart, "重啟（換版後用：守護用 current 的新版重新拉起，連守護自己也換）"); sp.add_argument("--now", action="store_true"); sp.add_argument("--root", default=os.environ.get("JET_HOME"), help="跟 stop／start 同一組旗標；restart 用不到，收下不報錯")
    sp = add("start", cmd_start, "把守護叫起來（背景）"); sp.add_argument("--root", default=os.environ.get("JET_HOME"))
    sp = add("supervise", cmd_supervise, "守著主行程：掛了重啟，連續當掉三次自動退版"); sp.add_argument("--root", required=True)
    return p


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    tail: List[str] = []
    if argv[:1] == ["lease"] and "--" in argv:          # jet lease run ... -- <指令>：-- 之後原封不動交給指令
        i = argv.index("--")
        argv, tail = argv[:i], argv[i + 1:]
    args = build_parser().parse_args(argv)
    args.command = tail
    if getattr(args, "base_config", None):   # 旗標轉環境變數：serve／supervise 帶的子行程與熱重載都吃得到同一條底路徑
        os.environ[config.BASE_ENV] = os.path.abspath(os.path.expanduser(str(args.base_config)))
    try:
        return int(args.fn(args) or 0)
    except ClientError as e:
        print(f"錯誤：{e}", file=sys.stderr)
        return 1
    except (config.ConfigError, guard.GuardError, FileExistsError, OSError) as e:
        print(f"錯誤：{e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
