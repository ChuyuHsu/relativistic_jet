"""設定檔（JSON）載入與檢查（DESIGN 第 5、6、9 節）。壞的不載。

可以兩份：底設定（專案庫那份，完整）＋覆寫檔（部署機本機，只寫跟底不同的鍵）。
有底就先載底、再深層合上覆寫，覆寫沒寫的段與鍵全用底的；兩份都在時，載入會在 log 印一行
``config_diff keys=...`` 列出覆寫跟底不同的鍵名（只印鍵名，不印值）。沒給底就照舊只載一份。
"""
import copy
import json
import logging
import os
import re
import shlex
from dataclasses import dataclass, field
from typing import List, Optional

from .cores import parse_cores

log = logging.getLogger("jet.config")

BASE_KEY = "base_config"            # 覆寫檔裡指到底設定檔路徑的欄位名（只是路徑，不是設定值）
BASE_ENV = "JET_BASE_CONFIG"        # 同一個路徑的環境變數版


class ConfigError(Exception):
    pass


@dataclass
class Config:
    remote: str
    main_branch: str = "main"
    branch_patterns: List[str] = field(default_factory=lambda: ["*"])
    staging_branch: str = ""              # TOOL-STAGING-BRANCH：git.staging（空＝關，全部走主線）
    staging_patterns: List[str] = field(default_factory=list)  # git.staging_patterns（例 ["dev/stg/*"]；空＝關）
    scope: str = "all"              # all＝符合樣式的都管；tracked＝只管登記過的
    fetch_interval_s: float = 15
    git_timeout_s: float = 900
    fetch_timeout_s: float = 3600
    sparse_exclude: List[str] = field(default_factory=list)  # worktree 不檢出的根目錄資料夾（git sparse-checkout no-cone）；空＝整份
    state_dir: str = "state"
    work_dir: str = "work"
    pool: List[int] = field(default_factory=list)
    selftest_cores: int = 1
    batch_cores: int = 1
    reserve_for_selftest: int = 0
    core_unit: str = "logical"        # logical＝以邏輯核計；physical＝以實體核為單位配槽
    lease_unit: str = "thread"        # 租約單位：thread＝邏輯 CPU（執行緒，預設新行為）；physical＝實體核（舊語意，過渡開關）
    one_thread_kinds: tuple = ()     # 這些種類的工作每顆實體核只用一條執行緒（另一條空著不給別人）：並行數減半、每個測試獨享一顆實體核，換不被兄弟執行緒拖慢；kind 例：baseline、loopprobe、nightly、point、probe、pretry
    threads: str = "all"             # physical 時：all＝實體核的兄弟執行緒都給同一個槽；one＝只給一條，另一條空著
    max_selftest_slots_with_batch: int = 0   # 有批測在跑或在等時，自測最多幾槽；0＝不另外限制
    max_selftest_slots: int = 0       # 同時自測槽數上限；0＝不限（只受核數限制）
    selftest_timeout_s: int = 600
    batch_timeout_s: int = 3600
    batch_max: int = 16
    handover: bool = True              # jet restart 時測試不排空不殺，留給下一代主行程接管
    drain_max_s: float = 300           # 優雅停機／重啟最多等手上的工作多久，超過就立刻收（工作留給啟動復原重排）；0＝一直等
    points: List[int] = field(default_factory=lambda: [2, 4, 8, 16])
    double_fail_halt: int = 2
    baseline_history: int = 5
    min_free_mem_mb: int = 0
    min_free_disk_mb: int = 0
    disk_quota_mb: int = 0              # 專案磁碟額度（MB）；>0 才開額度水位與自動清理，min_free_disk_mb 不再看
    disk_measure_paths: List[str] = field(default_factory=list)   # 算專案用量的路徑；空＝只算 work_dir/wt
    disk_idle_globs: List[str] = field(default_factory=list)      # 閒置可清的目錄（例：別處 worktree 的 game/.godot）
    disk_idle_exclude: List[str] = field(default_factory=list)    # 這些路徑（含底下）不清
    disk_idle_marker: List[str] = field(default_factory=list)     # idle 目錄的主人要有這些檔才清（確認是本專案）
    disk_target_ratio: float = 0.9      # 超額時清到 quota×這個比例
    disk_floor_free_mb: int = 10240     # 整顆碟剩不到這麼多也算資源不足
    disk_sweep_s: int = 600             # 多久清一輪
    disk_min_age_s: int = 1800          # 最近這麼久內有人動過的目錄不清
    disk_idle_age_s: int = 86400        # 閒置超過這麼久的 idle 目錄不管用量一律清
    disk_idle_owner_up: int = 2         # idle 目錄往上幾層算「主人」（.godot→game→worktree）：主人有人在用就不動
    disk_worktree_globs: List[str] = field(default_factory=list)   # 第二階段：快取清完還超額時，可整棵刪的閒置 worktree（glob，應在 measure_paths 底下）；空＝不啟用
    disk_worktree_exclude: List[str] = field(default_factory=list)  # 這些路徑（含底下）的 worktree 不刪（另加 idle_exclude 一起看）
    disk_worktree_remote: str = "origin"   # 判「已推上遠端」用的遠端名（不是 git.remote，那是網址）
    disk_worktree_min_age_s: int = 86400    # worktree 超過這麼久沒有檔案改動才可刪（預設 24 小時）
    disk_worktree_target_ratio: float = 0.95  # 第二階段：刪到 quota×這個比例就停（預設額度以下 5%）
    disk_blocked_after_s: int = 600      # 超額且有排隊單、等超過這麼久還不派單才叫 blocked: disk（預設 10 分鐘）
    jobs_enabled: bool = False        # 輪詢 jetjob/* 測試工作分支
    jobs_pattern: str = "jetjob/*"
    jobs_results_branch: str = "ci/results"
    jobs_results_prefix: str = "jetjob/"
    jobs_max_artifact_kb: int = 512
    jobs_url: str = ""                # 看板網址（有給就從看板領測試單，不看 jetjob/* 分支）
    jobs_token_file: str = ""
    wt_gc_mode: str = "on"             # wt_gc.mode：off 不清／dry 只印不刪（同 --dry-run）／on 照刪；主迴圈每輪讀（熱重載）
    wt_gc_board_token_file: str = ""   # wt_gc.board_token_file：wt-gc 專用看板 token 檔（_board_token_files 先讀它，不改 jobs.token_file）
    jobs_poll_s: int = 30
    lease_max_s: int = 7200           # 租約最長秒數上限
    lease_heartbeat_s: int = 180      # 拿到核後這麼久沒心跳就收回；0＝不看心跳
    lease_grace_s: int = 30           # 逾時先 SIGTERM，這麼久後還在就 SIGKILL
    lease_aging_s: int = 900          # 等超過這麼久升一級優先序；0＝不升
    lease_backfill_max_wait_s: int = 1800  # 排頭租約等核超過這麼久就停止回填（保它不餓死）；0＝關回填（排頭擋住全部）。只在 lease_reservation=false 的舊路徑生效
    lease_reservation: bool = True    # true＝預約：配不到核的排頭租約圈下一組具體執行緒／實體核（同時只圈一張），圈外照派、圈內不放新工作；false＝舊回填
    require_approval: bool = True
    test_cmd: List[str] = field(default_factory=list)
    classify_cmd: Optional[List[str]] = None
    times_file: Optional[str] = None  # 逐項耗時檔（相對工作目錄的 glob，TSV：項目\t開始\t結束，epoch 秒）；有設才記背景 loop 的逐項耗時
    metrics_file: Optional[str] = None  # 逐項畫面量測檔（相對工作目錄的 glob，JSON，格式見 docs/WORKFLOW.md）
    artifacts: Optional[List[str]] = None   # 測試跑完（含逾時）要留下的檔案（相對工作目錄的 glob）
    notify_url: Optional[str] = None
    notify_batch_s: int = 180
    notify_destinations: List[dict] = field(default_factory=list)   # 多個通知目的地（選配）
    snapshot_s: int = 300             # 每幾秒送一份現況快照（state_snapshot）給看板對帳；0＝不送
    listen: str = "127.0.0.1:8080"
    read_key_file: Optional[str] = None
    write_key_file: Optional[str] = None
    flaky_retry: bool = True          # 計時類項目（timing_items）新紅：先在同一個提交上只重跑那幾項，第二次綠就當抖動放過（門檻不放寬）
    gate_registry_dir: str = ""      # 例如 tests/shops：裡面 "gate": false 的店，項目名含該店 id 的紅項不算「main 自己紅」（只記錄）；空＝不啟用
    workflow_mode: str = "gate_batch"   # gate_batch＝批測閘門（預設）｜direct_merge＝自測綠就直接合，背景 loop 測最新 main、紅了自動二分找兇手
    loop_enabled: bool = True         # direct_merge 時是否跑背景 loop
    loop_cores: int = 0               # 背景 loop 每個工作用的核數；0＝同 cores.batch_cores
    loop_triage: str = "bisect"      # 背景測試紅了先怎麼找兇手：bisect＝直接二分；code_first＝先發 loop_triage 事件等看板回嫌疑分支（只驗證一次），逾時才二分
    loop_triage_wait_s: int = 900
    loop_rerun_green_until: int = 0      # 同一個 main 連續整輪綠不足 N 輪就再派一輪（湊滿停）；0＝關（綠了就停）
    loop_probe_parallel: int = 1      # 背景二分同時開幾個探測（1＝一次一個；2～3 讓二分更快、機器更滿）
    loop_timeout_s: int = 0           # 0＝同 limits 的批測逾時
    loop_interval_s: int = 0          # 已測過的 main 距上次完成滿這麼久就再派一輪 baseline；0＝關（只在 main 變化／湊綠輪數時派）
    loop_extra: tuple = ()            # 背景加項（TOOL-BG-FULL-NET）：每筆 {kind, only:[工作名…], cores, timeout_s}；背景整輪對某個 main 頭跑完後對同一個頭各排一次，優先序固定 background、不升、不擋合入
    loop_max_stale_s: int = 7200      # 背景整輪距上次完成超過這麼久就升 normal 優先序（防餓死）；0＝關
    loop_continuous: bool = False     # TOOL-ROUND-HEAVY：一輪接一輪（整輪＋該頭 extra 都完成、沒有待合卡就馬上用當下 main 頭開下一輪；同頭不重跑、不看 interval_s）
    loop_force_after_cards: int = 0   # 一輪接一輪時：距上一輪開跑已合入 ≥N 張卡，下一個空檔一定開一輪（不再讓位給待合卡）；0＝關
    loop_force_after_s: int = 0       # 同上，距上一輪開跑滿這麼多秒；0＝關
    nightly_at: str = ""              # 每日完整層時刻 "HH:MM"（本機時間）；空＝不跑。到點對 main 最新版跑 full 層一次，紅了只記錄、不擋 main、不二分
    nightly_cores: int = 0            # 完整層用的核數；0＝同 cores.batch_cores
    nightly_timeout_s: int = 0        # 完整層逾時；0＝同 limits 的批測逾時
    nightly_require: tuple = ()       # 完整層開跑前必須存在的檔案路徑（例：測試引擎）；缺一個就不開跑、送一筆「未測」，不算紅
    nightly_keep_days: int = 7        # 完整層的 log 與報告留在 state_dir/nightly/<日期>/ 的天數
    perf_note_prefixes: tuple = ()    # TOOL-JET-PERF-NOTES：perf 摘要附帶的 NOTE 行前綴白名單（設定 perf.note_prefixes）；預設空＝不收，行為跟現在一樣
    perf_note_max: int = 40           # 每輪最多附帶行數（設定 perf.note_max；預設 40）
    spread: bool = False              # 配核輪流（不再每次從最低編號開始），把測試攤到整個核池
    background: List[int] = field(default_factory=list)   # 背景效能迴圈（background_kinds）專用的獨立核段；空＝不分段。必須在 pool 裡
    background_unified: bool = True   # true＝背景整輪（baseline／loopprobe／nightly）與租約共用同一個池、不分段，one_thread_kinds 對這三種不生效；false＝舊分段行為
    background_kinds: tuple = ("baseline", "loopprobe")
    forbidden: List[int] = field(default_factory=list)   # 核池絕不能碰的核（例如給人用的核、別的開發線的核段）；pool 和它重疊就拒絕載入設定
    kill_orphans: bool = False        # 定期掃到孤兒測試行程（原主人已不在、還占著核）時是否自動殺；預設只回報事件
    job_env: tuple = ()               # 排隊器啟動時加進自己環境變數的 (名, 值) 清單（來自設定檔 env；例：TMPDIR 指到大碟，測試的暫存／log 就不寫在系統碟）
    main_red_ignore: tuple = ()       # 項目名符合其中一個正規式的，乾淨 main 上也紅時只記錄、不算「main 自己紅」（不擋批次）；預設空＝全部都算
    timing_items: tuple = ("loadtime", "perf", "timeout", "card_touch", "godot_time_")   # 項目名符合其中一個正規式就算計時類
    relative_ratio: float = 0.0       # >0＝計時類項目（timing_items）改比相對值：超過「最近幾輪 main 基準的中位數」這麼多倍才算紅；0＝不啟用
    relative_min_extra: float = 0.0   # 相對判定的下限：除了超過倍數，還要比基準多至少這麼多（單位同項目數字，例如毫秒），防抖動
    relative_keep: int = 5            # 每個計時項目記最近幾輪 main 基準的數字
    relative_value_re: str = r"ms=(\d+(?:\.\d+)?)"   # 從項目摘要抽出數字的正規式（第 1 組）
    recheck_red: bool = True          # 自測紅時，先把新紅項放在乾淨 main 上單獨重跑；main 也紅就不算這張卡的錯
    order: str = "parallel"           # review_first＝先審後測；parallel＝不分先後
    stable_advance: str = "off"       # 穩定線自動前進：off｜dry（照問照發事件，只印不推）｜push（條件成立就快轉 stable）
    stable_branch: str = "stable"
    cycle_mode: str = "off"           # TOOL-STAGING-CYCLE policy.cycle：off｜dry｜push（舊名 policy.stable_advance 照讀）
    cycle_cut_every_s: float = 14400  # cycle.cut_every_s：離上次切版多久就切
    cycle_wip_cap: int = 20           # cycle.wip_cap：main 領先 stable 幾張卡就切版（WIP 上限共用）
    cycle_midsync_s: float = 14400    # cycle.midsync_s：穩定化這麼久還沒推進、有修卡進 staging 就中途回流
    cycle_board_token_file: str = ""   # cycle.board_token_file：週期抓紅項（_card_red_items）專用看板讀取 token 檔（沒設退回 wt_gc.board_token_file，再沒有才 source.token_file；不改 jobs.token_file）
    cycle_hook_cmd: Optional[List[str]] = None    # commands.cycle_hook：事件 JSON 從 stdin 餵進去
    wip_cap_mode: str = "off"         # policy.wip_cap：off｜dry｜on
    stable_gate_cmd: Optional[List[str]] = None   # commands.stable_gate：閘門指令，{sha} {stable} {results} 會被換掉；要印 JSON（ok、new_red、unaccepted…）
    disk_hook: Optional[str] = None   # commands.disk_hook：blocked: disk 通知鉤子（字串或字串陣列，正規成字串；wt_gc 從 stdin 餵 JSON）
    guard_gate: str = "off"           # 護欄檔閘門：off｜mark（每張卡問分類指令有沒有碰護欄檔，發 card_class 給看板；只標示，不改狀態）
    early_conflict: bool = False      # 提早撞檔檢查：還沒放行的卡一推上來就試合，撞了發 conflict_early（只通知，不退回）
    compose_regen: Optional[dict] = None   # compose.regen（選配）：{cmd: [...], paths: [...], timeout_s, message}；沒設＝不重產
    source: Optional[dict] = None     # 外部來源（選配）：{url, token_file, poll_seconds, max_age_s, timeout_s}
    base_config_path: str = ""        # 載入時實際用的底設定檔路徑（只有載一份時為空）；給熱重載監看底檔用，不從設定內容來


def _nightly_at(v):
    import re
    v = "" if v is None else str(v).strip()
    if v and not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", v):
        raise ConfigError('workflow.nightly.at 必須是 "HH:MM"（24 小時制）或空字串')
    return v


def _snap_s(v):
    if isinstance(v, bool) or not isinstance(v, (int, float)) or v < 0:
        raise ConfigError("notify.snapshot_seconds 必須是 ≥0 的數字（0＝不送）")
    return int(v)


def _need(d, k, typ):
    if k not in d:
        raise ConfigError(f"缺少欄位：{k}")
    if not isinstance(d[k], typ):
        raise ConfigError(f"欄位型別錯：{k}")
    return d[k]


def _job_env(v) -> tuple:
    if v is None:
        return ()
    if not isinstance(v, dict) or not all(isinstance(k, str) and k and isinstance(x, str) for k, x in v.items()):
        raise ConfigError("env 必須是 {名: 字串值} 的物件")
    return tuple(sorted(v.items()))


def _disk_hook(v):
    """commands.disk_hook：非空字串原樣用；字串陣列用 shlex.join 正規成一個字串；其他型別／空值報錯。"""
    if v is None:
        return None
    if isinstance(v, str):
        return v.strip() or None
    if isinstance(v, list) and v and all(isinstance(x, str) and x for x in v):
        return shlex.join(v)
    raise ConfigError("commands.disk_hook 必須是非空字串或非空字串陣列")


def leftover_roots(cfg) -> tuple:
    """上一代遺留的測試行程一定待的目錄：work_dir。"""
    return (cfg.work_dir,)


def leftover_extra(cfg) -> tuple:
    """範圍大的額外目錄：設定檔 env 的 TMPDIR（測試的暫存工作目錄在那）。這裡面的行程要「釘在池內核上」才算遺留。"""
    return tuple(v for k, v in cfg.job_env if k == "TMPDIR" and v)


def _cycle_mode(pol: dict) -> str:
    """policy.cycle。舊名 policy.stable_advance 照讀、照舊做「整輪綠就快轉 stable」（舊行為與測試不變），
    但印一行 deprecated 提醒改用 policy.cycle；兩個都開時週期優先（sched_stable 會讓開）。"""
    old = pol.get("stable_advance")
    if old and old != "off":
        import logging
        logging.getLogger("jet").warning("CONFIG deprecated=policy.stable_advance use=policy.cycle value=%s", old)
    return pol.get("cycle", "off") or "off"


def parse(d: dict) -> Config:
    if not isinstance(d, dict):
        raise ConfigError("設定檔最外層必須是物件")
    git = _need(d, "git", dict)
    paths = d.get("paths", {})
    cores = _need(d, "cores", dict)
    lim = d.get("limits", {})
    dk = d.get("disk") or {}
    pol = d.get("policy", {})
    cmds = _need(d, "commands", dict)
    notify = d.get("notify", {})
    api = d.get("api", {})
    try:
        pool = parse_cores(_need(cores, "pool", str))
    except ValueError as e:
        raise ConfigError(str(e))
    try:
        bg = parse_cores(str(cores.get("background") or ""))
    except ValueError as e:
        raise ConfigError(str(e))
    perf_prefs, perf_max = _parse_perf(d)
    try:
        forb = parse_cores(str(cores.get("forbidden") or ""))
    except ValueError as e:
        raise ConfigError(str(e))
    cfg = Config(
        remote=_need(git, "remote", str),
        main_branch=git.get("main", "main"),
        branch_patterns=git.get("branch_patterns", ["*"]),
        staging_branch=str(git.get("staging") or ""),
        staging_patterns=list(git.get("staging_patterns") or []),
        scope=git.get("scope", "all"),
        fetch_interval_s=git.get("fetch_interval_s", 15),
        git_timeout_s=git.get("timeout_s", 900),
        fetch_timeout_s=git.get("fetch_timeout_s", 3600),
        sparse_exclude=git.get("sparse_exclude", []),
        state_dir=paths.get("state_dir", "state"),
        work_dir=paths.get("work_dir", "work"),
        pool=pool,
        selftest_cores=cores.get("selftest_cores", 1),
        batch_cores=cores.get("batch_cores", 1),
        reserve_for_selftest=cores.get("reserve_for_selftest", 0),
        core_unit=cores.get("unit", "logical"),
        lease_unit=cores.get("lease_unit", "thread"),
        threads=cores.get("threads", "all"),
        one_thread_kinds=tuple(str(x) for x in (cores.get("one_thread_kinds") or ())),
        max_selftest_slots=cores.get("max_selftest_slots", 0),
        max_selftest_slots_with_batch=cores.get("max_selftest_slots_with_batch", 0),
        selftest_timeout_s=lim.get("selftest_timeout_s", 600),
        batch_timeout_s=lim.get("batch_timeout_s", 3600),
        batch_max=lim.get("batch_max", 16),
        drain_max_s=lim.get("drain_max_s", 300),
        handover=lim.get("handover", True),
        points=lim.get("points", [2, 4, 8, 16]),
        double_fail_halt=lim.get("double_fail_halt", 2),
        baseline_history=lim.get("baseline_history", 5),
        min_free_mem_mb=lim.get("min_free_mem_mb", 0),
        min_free_disk_mb=lim.get("min_free_disk_mb", 0),
        disk_quota_mb=int(dk.get("quota_mb", 0)),
        disk_measure_paths=[str(x) for x in (dk.get("measure_paths") or [])],
        disk_idle_globs=[str(x) for x in (dk.get("idle_globs") or [])],
        disk_idle_exclude=[str(x) for x in (dk.get("idle_exclude") or [])],
        disk_idle_marker=[str(x) for x in (dk.get("idle_marker") or [])],
        disk_target_ratio=float(dk.get("target_ratio", 0.9)),
        disk_floor_free_mb=int(dk.get("floor_free_mb", 10240)),
        disk_sweep_s=int(dk.get("sweep_seconds", 600)),
        disk_min_age_s=int(dk.get("min_age_seconds", 1800)),
        disk_idle_age_s=int(dk.get("idle_age_seconds", 86400)),
        disk_idle_owner_up=int(dk.get("idle_owner_up", 2)),
        disk_worktree_globs=[str(x) for x in (dk.get("worktree_globs") or [])],
        disk_worktree_exclude=[str(x) for x in (dk.get("worktree_exclude") or [])],
        disk_worktree_remote=str(dk.get("worktree_remote") or "origin"),
        disk_worktree_min_age_s=int(dk.get("worktree_min_age_seconds", 86400)),
        disk_worktree_target_ratio=float(dk.get("worktree_target_ratio", 0.95)),
        disk_blocked_after_s=int(dk.get("blocked_after_seconds", 600)),
        lease_max_s=int(lim.get("lease_max_s", 7200)),
        jobs_enabled=bool((d.get("jobs") or {}).get("enabled", False)),
        jobs_pattern=str((d.get("jobs") or {}).get("pattern", "jetjob/*")),
        jobs_results_branch=str((d.get("jobs") or {}).get("results_branch", "ci/results")),
        jobs_results_prefix=str((d.get("jobs") or {}).get("results_prefix", "jetjob/")),
        jobs_max_artifact_kb=int((d.get("jobs") or {}).get("max_artifact_kb", 512)),
        jobs_url=str((d.get("jobs") or {}).get("url", "")).rstrip("/"),
        jobs_token_file=os.path.expanduser(str((d.get("jobs") or {}).get("token_file", ""))),
        wt_gc_mode=_wt_gc_mode((d.get("wt_gc") or {}).get("mode", "on")),
        wt_gc_board_token_file=os.path.expanduser(str((d.get("wt_gc") or {}).get("board_token_file", ""))),
        jobs_poll_s=int((d.get("jobs") or {}).get("poll_seconds", 30)),
        lease_heartbeat_s=int(lim.get("lease_heartbeat_s", 180)),
        lease_grace_s=int(lim.get("lease_grace_s", 30)),
        lease_aging_s=int(lim.get("lease_aging_s", 900)),
        lease_backfill_max_wait_s=int(lim.get("lease_backfill_max_wait_s", 1800)),
        lease_reservation=bool(lim.get("lease_reservation", True)),
        require_approval=pol.get("require_approval", True),
        test_cmd=_need(cmds, "test", list),
        classify_cmd=cmds.get("classify"),
        artifacts=cmds.get("artifacts"),
        times_file=cmds.get("times_file"),
        metrics_file=cmds.get("metrics_file"),
        notify_url=notify.get("url"),
        notify_batch_s=notify.get("batch_seconds", 60),
        notify_destinations=_parse_destinations(notify.get("destinations")),
        snapshot_s=_snap_s(notify.get("snapshot_seconds", 300)),
        listen=api.get("listen", "127.0.0.1:8080"),
        read_key_file=api.get("read_key_file"),
        write_key_file=api.get("write_key_file"),
        order=pol.get("order", "parallel"),
        early_conflict=pol.get("early_conflict", False),
        guard_gate=pol.get("guard_gate", "off"),
        stable_advance=pol.get("stable_advance", "off"),
        stable_branch=pol.get("stable_branch", "stable"),
        stable_gate_cmd=cmds.get("stable_gate"),
        cycle_mode=_cycle_mode(pol),
        cycle_cut_every_s=(d.get("cycle") or {}).get("cut_every_s", 14400),
        cycle_wip_cap=(d.get("cycle") or {}).get("wip_cap", 20),
        cycle_midsync_s=(d.get("cycle") or {}).get("midsync_s", 14400),
        cycle_board_token_file=os.path.expanduser(str((d.get("cycle") or {}).get("board_token_file", ""))),
        cycle_hook_cmd=cmds.get("cycle_hook"),
        wip_cap_mode=pol.get("wip_cap", "off"),
        disk_hook=_disk_hook(cmds.get("disk_hook")),
        recheck_red=pol.get("recheck_red", True),
        flaky_retry=pol.get("flaky_retry", True),
        main_red_ignore=tuple(pol.get("main_red_ignore", ())),
        job_env=_job_env(d.get("env")),
        kill_orphans=bool(cores.get("kill_orphans", False)),
        spread=bool(cores.get("spread", False)),
        background=bg,
        background_unified=bool(cores.get("background_unified", True)),
        forbidden=forb,
        background_kinds=tuple(str(x) for x in (cores.get("background_kinds") or ("baseline", "loopprobe"))),
        workflow_mode=str((d.get("workflow") or {}).get("mode", "gate_batch")),
        loop_enabled=bool(((d.get("workflow") or {}).get("loop") or {}).get("enabled", True)),
        loop_cores=int(((d.get("workflow") or {}).get("loop") or {}).get("cores", 0)),
        loop_triage=str(((d.get("workflow") or {}).get("loop") or {}).get("triage", "bisect")),
        loop_triage_wait_s=int(((d.get("workflow") or {}).get("loop") or {}).get("triage_wait_s", 900)),
        loop_rerun_green_until=int(((d.get("workflow") or {}).get("loop") or {}).get("rerun_green_until", 0)),
        loop_probe_parallel=int(((d.get("workflow") or {}).get("loop") or {}).get("probe_parallel", 1)),
        loop_timeout_s=int(((d.get("workflow") or {}).get("loop") or {}).get("timeout_s", 0)),
        loop_interval_s=int(((d.get("workflow") or {}).get("loop") or {}).get("interval_s", 0)),
        loop_max_stale_s=int(((d.get("workflow") or {}).get("loop") or {}).get("max_stale_s", 7200)),
        loop_extra=_parse_loop_extra(((d.get("workflow") or {}).get("loop") or {}).get("extra")),
        loop_continuous=((d.get("workflow") or {}).get("loop") or {}).get("continuous", False),
        loop_force_after_cards=int(((d.get("workflow") or {}).get("loop") or {}).get("force_after_cards", 0)),
        loop_force_after_s=int(((d.get("workflow") or {}).get("loop") or {}).get("force_after_s", 0)),
        nightly_at=_nightly_at((((d.get("workflow") or {}).get("nightly") or {}).get("at", ""))),
        nightly_cores=int(((d.get("workflow") or {}).get("nightly") or {}).get("cores", 0)),
        nightly_timeout_s=int(((d.get("workflow") or {}).get("nightly") or {}).get("timeout_s", 0)),
        nightly_require=tuple(str(x) for x in (((d.get("workflow") or {}).get("nightly") or {}).get("require") or ())),
        nightly_keep_days=int(((d.get("workflow") or {}).get("nightly") or {}).get("keep_days", 7)),
        perf_note_prefixes=perf_prefs,
        perf_note_max=perf_max,
        gate_registry_dir=str(pol.get("gate_registry_dir", "")),
        timing_items=tuple(pol.get("timing_items", ("loadtime", "perf", "timeout", "card_touch", "godot_time_"))),
        relative_ratio=float(pol.get("relative_ratio", 0.0)),
        relative_min_extra=float(pol.get("relative_min_extra", 0.0)),
        relative_keep=int(pol.get("relative_keep", 5)),
        relative_value_re=str(pol.get("relative_value_re", r"ms=(\d+(?:\.\d+)?)")),
        source=_parse_source(d.get("source")),
        compose_regen=_parse_regen((d.get("compose") or {}).get("regen")),
    )
    _validate(cfg)
    return cfg


def _parse_perf(d):
    """perf 段（TOOL-JET-PERF-NOTES）：{note_prefixes: [前綴…], note_max: 筆數}。
    沒設回 ((), 40)：不收任何行，送 perf 摘要的行為跟現在一樣。"""
    e = d.get("perf")
    if e is None:
        return (), 40
    if not isinstance(e, dict):
        raise ConfigError("perf 必須是物件")
    prefs = e.get("note_prefixes", [])
    if not isinstance(prefs, list) or not all(isinstance(x, str) and x for x in prefs):
        raise ConfigError("perf.note_prefixes 必須是非空字串陣列")
    mx = e.get("note_max", 40)
    if isinstance(mx, bool) or not isinstance(mx, int) or mx < 0:
        raise ConfigError("perf.note_max 必須是 ≥0 的整數")
    return tuple(prefs), mx


def _parse_destinations(d):
    from . import notify as _n
    try:
        return _n.check_destinations(d)
    except _n.NotifyError as ex:
        raise ConfigError(f"notify.destinations：{ex}")


def _parse_source(e):
    if e is None:
        return None
    if not isinstance(e, dict):
        raise ConfigError("source 必須是物件")
    from . import notify as _n
    out = {"url": e.get("url"), "token_file": e.get("token_file"), "poll_seconds": e.get("poll_seconds", 15),
           "max_age_s": e.get("max_age_s", 600), "timeout_s": e.get("timeout_s", 10)}
    try:
        _n.check_bearer_url(out["url"]) if out["token_file"] else _n.check_url(out["url"] or None)
    except _n.NotifyError as ex:
        raise ConfigError(f"source.url：{ex}")
    if not out["url"]:
        raise ConfigError("source.url 必填")
    if out["token_file"] is not None and (not isinstance(out["token_file"], str) or not out["token_file"]):
        raise ConfigError("source.token_file 必須是檔案路徑字串")
    for k in ("poll_seconds", "max_age_s", "timeout_s"):
        v = out[k]
        if isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0:
            raise ConfigError(f"source.{k} 必須 > 0")
    return out


def _parse_regen(e):
    if e is None:
        return None
    if not isinstance(e, dict):
        raise ConfigError("compose.regen 必須是物件")
    cmd, paths = e.get("cmd"), e.get("paths")
    if not isinstance(cmd, list) or not cmd or not all(isinstance(x, str) and x for x in cmd):
        raise ConfigError("compose.regen.cmd 必須是非空字串陣列")
    if not isinstance(paths, list) or not paths or not all(
            isinstance(x, str) and x and not os.path.isabs(x) and ".." not in x.split("/") and not any(ch in x for ch in "*?[")
            for x in paths):
        raise ConfigError("compose.regen.paths 必須是非空的相對檔名陣列（不用萬用字元）")
    t = e.get("timeout_s", 180)
    if not isinstance(t, (int, float)) or t <= 0:
        raise ConfigError("compose.regen.timeout_s 必須是正數")
    msg = e.get("message", "排隊器：重產產生檔")
    if not isinstance(msg, str) or not msg.strip():
        raise ConfigError("compose.regen.message 必須是非空字串")
    return {"cmd": list(cmd), "paths": list(paths), "timeout_s": float(t), "message": msg.strip()}


def regen_cfg(cfg):
    """Config → gitops.RegenCfg（沒設回 None）。"""
    r = getattr(cfg, "compose_regen", None)
    if not r:
        return None
    from .gitops import RegenCfg
    return RegenCfg(list(r["cmd"]), list(r["paths"]), float(r["timeout_s"]), r.get("message", RegenCfg.message))


def _validate(c: Config) -> None:
    if not c.test_cmd or not all(isinstance(x, str) for x in c.test_cmd):
        raise ConfigError("commands.test 必須是非空字串陣列")
    if c.artifacts is not None and not all(isinstance(x, str) and x and not os.path.isabs(x) and ".." not in x.split("/")
                                           for x in c.artifacts):
        raise ConfigError("commands.artifacts 必須是相對路徑的 glob 字串陣列（不能用絕對路徑或 ..）")
    if c.classify_cmd is not None and not all(isinstance(x, str) for x in c.classify_cmd):
        raise ConfigError("commands.classify 必須是字串陣列")
    if min(c.fetch_interval_s, c.git_timeout_s, c.fetch_timeout_s) <= 0:
        raise ConfigError("git.fetch_interval_s／timeout_s／fetch_timeout_s 必須 > 0")
    if not isinstance(c.sparse_exclude, list) or not all(
            isinstance(x, str) and x.strip("/") and "/" not in x.strip("/") and x.strip("/") not in (".", "..")
            for x in c.sparse_exclude):
        raise ConfigError("git.sparse_exclude 必須是根目錄資料夾名稱的字串陣列")
    if not c.branch_patterns or not all(isinstance(x, str) for x in c.branch_patterns):
        raise ConfigError("git.branch_patterns 必須是非空字串陣列")
    if not isinstance(c.staging_branch, str):
        raise ConfigError("git.staging 必須是字串")
    if c.staging_branch and (not c.staging_branch.strip() or c.staging_branch == c.main_branch):
        raise ConfigError("git.staging 必須是非空字串，而且不能是主線")
    if not all(isinstance(x, str) and x for x in c.staging_patterns):
        raise ConfigError("git.staging_patterns 必須是字串陣列（元素不可空）")
    if c.staging_patterns and not c.staging_branch:
        raise ConfigError("git.staging_patterns 有設時，git.staging 也要設（要合去哪條分支）")
    if c.scope not in ("all", "tracked"):
        raise ConfigError('git.scope 必須是 "all" 或 "tracked"')
    if not 1 <= c.loop_probe_parallel <= 4:
        raise ConfigError("workflow.loop.probe_parallel 要是 1～4 的整數")
    if c.relative_ratio < 0 or (c.relative_ratio and c.relative_ratio < 1) or c.relative_min_extra < 0 or c.relative_keep < 1:
        raise ConfigError("policy.relative_ratio 要是 0（不啟用）或 ≥1；relative_min_extra ≥0；relative_keep ≥1")
    try:
        import re as _re
        if _re.compile(c.relative_value_re).groups < 1:
            raise ConfigError("policy.relative_value_re 要有一個括號組（抽數字）")
    except _re.error:
        raise ConfigError("policy.relative_value_re 不是合法的正規式")
    if not isinstance(c.flaky_retry, bool):
        raise ConfigError("policy.flaky_retry 必須是 true 或 false")
    if c.workflow_mode not in ("gate_batch", "direct_merge"):
        raise ConfigError("workflow.mode 只能是 gate_batch 或 direct_merge")
    if not 0 <= c.loop_rerun_green_until <= 20:
        raise ConfigError("workflow.loop.rerun_green_until 要是 0～20 的整數（0＝關）")
    _validate_loop_extra(c.loop_extra)
    if c.loop_triage not in ("bisect", "code_first"):
        raise ConfigError("workflow.loop.triage 只能是 bisect 或 code_first")
    import re as _re
    for pat in c.main_red_ignore:
        try:
            _re.compile(pat)
        except (_re.error, TypeError):
            raise ConfigError("policy.main_red_ignore 每個都要是正規式字串：%r" % (pat,))
    for pat in c.timing_items:
        try:
            _re.compile(pat)
        except (TypeError, _re.error):
            raise ConfigError("policy.timing_items 每個都要是正規式字串：%r" % (pat,))
    if not isinstance(c.recheck_red, bool):
        raise ConfigError("policy.recheck_red 必須是 true 或 false")
    if c.order not in ("parallel", "review_first"):
        raise ConfigError('policy.order 必須是 "parallel" 或 "review_first"')
    if c.cycle_mode not in ("off", "dry", "push"):
        raise ConfigError('policy.cycle 必須是 "off"、"dry" 或 "push"')
    if c.wip_cap_mode not in ("off", "dry", "on"):
        raise ConfigError('policy.wip_cap 必須是 "off"、"dry" 或 "on"')
    for _k in ("cycle_cut_every_s", "cycle_midsync_s"):
        _v = getattr(c, _k)
        if isinstance(_v, bool) or not isinstance(_v, (int, float)) or _v < 0:
            raise ConfigError(f"cycle.{_k[6:]} 必須是 ≥0 的數字")
    if isinstance(c.cycle_wip_cap, bool) or not isinstance(c.cycle_wip_cap, int) or c.cycle_wip_cap < 0:
        raise ConfigError("cycle.wip_cap 必須是 ≥0 的整數")
    if c.cycle_hook_cmd is not None and (not isinstance(c.cycle_hook_cmd, list) or not all(isinstance(x, str) for x in c.cycle_hook_cmd)):
        raise ConfigError("commands.cycle_hook 必須是字串陣列")
    if c.cycle_mode != "off" and not c.stable_gate_cmd:
        raise ConfigError("policy.cycle 不是 off 時要設 commands.stable_gate")
    if c.cycle_mode != "off" and not c.staging_branch:
        raise ConfigError("policy.cycle 不是 off 時要設 git.staging")
    if c.stable_advance not in ("off", "dry", "push"):
        raise ConfigError('policy.stable_advance 必須是 "off"、"dry" 或 "push"')
    if not isinstance(c.stable_branch, str) or not c.stable_branch or c.stable_branch == c.main_branch:
        raise ConfigError("policy.stable_branch 必須是非空字串，而且不能是主線")
    if c.stable_gate_cmd is not None and not all(isinstance(x, str) for x in c.stable_gate_cmd):
        raise ConfigError("commands.stable_gate 必須是字串陣列")
    if c.staging_branch and c.staging_branch == c.stable_branch:
        raise ConfigError("git.staging 不能跟 policy.stable_branch 同一條")
    if c.disk_hook is not None and (not isinstance(c.disk_hook, str) or not c.disk_hook.strip()):
        raise ConfigError("commands.disk_hook 必須是非空字串")
    if c.stable_advance != "off" and not c.stable_gate_cmd:
        raise ConfigError("policy.stable_advance 不是 off 時要設 commands.stable_gate")
    if c.guard_gate not in ("off", "mark"):
        raise ConfigError('policy.guard_gate 必須是 "off" 或 "mark"')
    if not isinstance(c.early_conflict, bool):
        raise ConfigError("policy.early_conflict 必須是 true 或 false")
    if c.order == "review_first" and not c.require_approval:
        raise ConfigError("policy.order=review_first 需要 policy.require_approval=true")
    if c.source is not None and c.order != "review_first":
        raise ConfigError('有設 source 時 policy.order 必須是 "review_first"（清單搭先審後測）')
    if c.source is not None and c.scope != "tracked":
        raise ConfigError('有設 source 時 git.scope 必須是 "tracked"（清單裡有的才管）')
    if any(k not in ("selftest", "recheck", "point", "probe", "pretry", "baseline", "loopprobe", "nightly") for k in c.one_thread_kinds):
        raise ConfigError("cores.one_thread_kinds 只能列 selftest／recheck／point／probe／pretry／baseline／loopprobe／nightly")
    if any(k not in ("selftest", "recheck", "point", "probe", "pretry", "baseline", "loopprobe", "nightly") for k in c.background_kinds):
        raise ConfigError("cores.background_kinds 只能列 selftest／recheck／point／probe／pretry／baseline／loopprobe／nightly")
    if set(c.forbidden) & set(c.pool):
        raise ConfigError(f"cores.pool 和 cores.forbidden 重疊（排隊器不能碰這些核）：{sorted(set(c.forbidden) & set(c.pool))}")
    if c.background and not set(c.background) <= set(c.pool):
        raise ConfigError("cores.background 的核必須都在 cores.pool 裡")
    if c.core_unit not in ("logical", "physical") or c.threads not in ("all", "one"):
        raise ConfigError('cores.unit 要是 "logical" 或 "physical"，cores.threads 要是 "all" 或 "one"')
    if c.lease_unit not in ("thread", "physical"):
        raise ConfigError('cores.lease_unit 要是 "thread"（執行緒，預設）或 "physical"（實體核，舊語意）')
    if not isinstance(c.max_selftest_slots_with_batch, int) or c.max_selftest_slots_with_batch < 0:
        raise ConfigError("cores.max_selftest_slots_with_batch 不能是負的")
    if c.max_selftest_slots < 0:
        raise ConfigError("cores.max_selftest_slots 不能是負的")
    if c.baseline_history < 1:
        raise ConfigError("limits.baseline_history 必須 ≥ 1")
    if not (0 < c.disk_worktree_target_ratio <= 1):
        raise ConfigError("disk.worktree_target_ratio 要是 (0, 1] 的數字")
    if c.disk_worktree_min_age_s < 0 or c.disk_blocked_after_s < 0:
        raise ConfigError("disk.worktree_min_age_seconds／blocked_after_seconds 必須 ≥ 0")
    if not c.disk_worktree_remote.strip():
        raise ConfigError("disk.worktree_remote 不能是空的")
    if isinstance(c.lease_backfill_max_wait_s, bool) or c.lease_backfill_max_wait_s < 0:
        raise ConfigError("limits.lease_backfill_max_wait_s 必須是 ≥0 的數字（0＝關回填）")
    if not isinstance(c.lease_reservation, bool):
        raise ConfigError("limits.lease_reservation 必須是 true 或 false")
    if not isinstance(c.background_unified, bool):
        raise ConfigError("cores.background_unified 必須是 true 或 false")
    if isinstance(c.loop_interval_s, bool) or c.loop_interval_s < 0:
        raise ConfigError("workflow.loop.interval_s 必須是 ≥0 的數字（0＝關）")
    if isinstance(c.loop_max_stale_s, bool) or c.loop_max_stale_s < 0:
        raise ConfigError("workflow.loop.max_stale_s 必須是 ≥0 的數字（0＝關）")
    if not isinstance(c.loop_continuous, bool):
        raise ConfigError("workflow.loop.continuous 必須是 true 或 false")
    if c.loop_force_after_cards < 0 or c.loop_force_after_s < 0:
        raise ConfigError("workflow.loop.force_after_cards／force_after_s 必須 ≥0（0＝關）")
    if isinstance(c.drain_max_s, bool) or not isinstance(c.drain_max_s, (int, float)) or c.drain_max_s < 0:
        raise ConfigError("limits.drain_max_s 必須 ≥ 0（0＝一直等）")
    if not isinstance(c.handover, bool):
        raise ConfigError("limits.handover 必須是 true 或 false")
    if c.batch_max < 1:
        raise ConfigError("limits.batch_max 必須 ≥ 1")
    if sorted(c.points) != c.points or any(p < 1 for p in c.points):
        raise ConfigError("limits.points 必須由小到大、且 ≥ 1")
    if c.selftest_cores < 1 or c.batch_cores < 1:
        raise ConfigError("每個工作至少 1 顆核")
    need = c.batch_cores * len([p for p in set(c.points) | {c.batch_max} if p <= c.batch_max])
    if len(c.pool) < c.selftest_cores or len(c.pool) < c.batch_cores:
        raise ConfigError("核池比單一工作還小")
    if c.selftest_timeout_s <= 0 or c.batch_timeout_s <= 0:
        raise ConfigError("逾時必須 > 0")
    del need


def deep_merge(base: dict, override: dict) -> dict:
    """深層合併：兩邊同一個鍵都是物件就逐鍵合（覆寫缺鍵用底的）；其餘型別（含陣列）覆寫整份蓋掉。輸入不改到。"""
    if not isinstance(base, dict) or not isinstance(override, dict):
        raise ConfigError("deep_merge 兩邊都要是物件")
    out = copy.deepcopy(base)
    for k, v in override.items():
        if isinstance(out.get(k), dict) and isinstance(v, dict):
            out[k] = deep_merge(out[k], v)
        else:
            out[k] = copy.deepcopy(v)
    return out


def _leaf_paths(v, prefix: str, out: List[str]) -> None:
    if isinstance(v, dict) and v:
        for k in sorted(v, key=str):
            _leaf_paths(v[k], f"{prefix}.{k}" if prefix else str(k), out)
    else:
        out.append(prefix)


def diff_keys(base: dict, override: dict) -> List[str]:
    """覆寫跟底實際不同的葉鍵（點分隔、排序後回）。覆寫沒寫的鍵不算差異（那是刻意用底的），值相同也不算。
    只回鍵名，絕不回值（設定裡可能有路徑之類的值，不該進 log）。"""
    if not isinstance(base, dict) or not isinstance(override, dict):
        raise ConfigError("diff_keys 兩邊都要是物件")
    out: List[str] = []

    def walk(b: dict, o: dict, prefix: str) -> None:
        for k in sorted(o, key=str):
            p = f"{prefix}.{k}" if prefix else str(k)
            if k not in b:
                _leaf_paths(o[k], p, out)
            elif isinstance(b[k], dict) and isinstance(o[k], dict):
                walk(b[k], o[k], p)
            elif b[k] != o[k]:
                out.append(p)

    walk(base, override, "")
    return sorted(out)


def _read_json(path: str) -> dict:
    try:
        with open(path, encoding="utf-8") as f:
            d = json.load(f)
    except json.JSONDecodeError as e:
        raise ConfigError(f"JSON 格式錯：{e}")
    if not isinstance(d, dict):
        raise ConfigError("設定檔最外層必須是物件")
    return d


def _resolve_base(path: str, override: dict, base_path: Optional[str]) -> Optional[str]:
    """底檔路徑，優先序：顯式參數 ＞ 覆寫檔的 base_config 欄位 ＞ 環境變數 JET_BASE_CONFIG。
    顯式參數照一般的路徑慣例（相對路徑以目前工作目錄為準）；欄位與環境變數的相對路徑以覆寫檔所在目錄為準，跟著檔案走。"""
    if base_path:
        return os.path.expanduser(str(base_path))
    raw = override.get(BASE_KEY)
    if raw is not None:
        if not isinstance(raw, str) or not raw.strip():
            raise ConfigError(f"{BASE_KEY} 必須是非空字串（底設定檔的路徑）")
        raw = os.path.expanduser(raw.strip())
        return raw if os.path.isabs(raw) else os.path.join(os.path.dirname(os.path.abspath(str(path))), raw)
    env = os.environ.get(BASE_ENV) or ""
    if env.strip():
        env = os.path.expanduser(env.strip())
        return env if os.path.isabs(env) else os.path.join(os.path.dirname(os.path.abspath(str(path))), env)
    return None


def load(path: str, base_path: Optional[str] = None) -> Config:
    """載一份設定；有底檔時先載底、再深層合上覆寫檔，兩份都在就在 log 印 ``config_diff keys=...``。
    底檔來源擇一：base_path 參數、覆寫檔的 ``base_config`` 欄位、環境變數 JET_BASE_CONFIG。
    沒有底檔就照舊只載 path 這一份（舊呼叫端完全相容）。"""
    override = _read_json(path)
    resolved = _resolve_base(path, override, base_path)
    override = {k: v for k, v in override.items() if k != BASE_KEY}
    if not resolved or os.path.abspath(resolved) == os.path.abspath(os.path.expanduser(str(path))):
        return parse(override)
    base = _read_json(resolved)
    base = {k: v for k, v in base.items() if k != BASE_KEY}     # 只支援兩份：底檔自己宣告的 base_config 不連鎖解析
    log.info("config_diff keys=%s", ",".join(diff_keys(base, override)))
    cfg = parse(deep_merge(base, override))
    cfg.base_config_path = os.path.abspath(resolved)
    return cfg


WT_GC_MODES = ("off", "dry", "on")


def _wt_gc_mode(v) -> str:
    m = str(v if v is not None else "on").strip().lower()
    if m not in WT_GC_MODES:
        raise ConfigError(f"wt_gc.mode 只能是 {'／'.join(WT_GC_MODES)}，收到 {v!r}")
    return m


def safe_reload(path: str, old: Optional[Config], base_path: Optional[str] = None) -> Config:
    """換設定：新的壞了就沿用舊的。"""
    try:
        return load(path, base_path)
    except (ConfigError, OSError):
        if old is None:
            raise
        return old


BG_EXTRA_KIND_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")


def _parse_loop_extra(raw) -> tuple:
    """workflow.loop.extra：清單，每筆 {kind, only:[工作名…], cores, timeout_s}。格式錯交給 validate 報。"""
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ConfigError("workflow.loop.extra 要是清單")
    out = []
    for e in raw:
        if not isinstance(e, dict):
            raise ConfigError("workflow.loop.extra 每筆要是物件 {kind, only, cores, timeout_s}")
        out.append(dict(e))          # 未知鍵原樣保留（疊在上面的卡會加自己的鍵）
    return tuple(out)


def _validate_loop_extra(extra) -> None:
    seen = set()
    for e in extra:
        k = e.get("kind")
        if not isinstance(k, str) or not BG_EXTRA_KIND_RE.match(k):
            raise ConfigError("workflow.loop.extra 的 kind 要是小寫英數底線、英文字母開頭、≤32 字")
        if k in seen:
            raise ConfigError(f"workflow.loop.extra 的 kind 重複：{k}")
        seen.add(k)
        only = e.get("only")
        if not isinstance(only, list) or not only or not all(isinstance(x, str) and x and "," not in x for x in only):
            raise ConfigError(f"workflow.loop.extra[{k}].only 要是非空的工作名清單（不含逗號）")
        for key in ("cores", "timeout_s"):
            v = e.get(key)
            if isinstance(v, bool) or not isinstance(v, int) or v < 1:
                raise ConfigError(f"workflow.loop.extra[{k}].{key} 要是 ≥1 的整數")
        for key in ("per_job", "enabled"):                 # TOOL-ROUND-HEAVY
            if key in e and not isinstance(e[key], bool):
                raise ConfigError(f"workflow.loop.extra[{k}].{key} 要是 true 或 false")
        if "batch" in e and e["batch"] not in (1, 2):
            raise ConfigError(f"workflow.loop.extra[{k}].batch 只能是 1 或 2")
