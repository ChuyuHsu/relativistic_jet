"""SQLite 結構（DESIGN 第 8 節）。只有排隊器主行程寫。"""
import sqlite3

SCHEMA_VERSION = 1

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);

CREATE TABLE IF NOT EXISTS branches(
  name TEXT PRIMARY KEY,
  head_sha TEXT NOT NULL,
  content_id TEXT NOT NULL,          -- 內容指紋（patch-id）；重疊到新 main 不變
  parent TEXT REFERENCES branches(name),  -- 堆疊：父分支（NULL＝普通分支）
  state TEXT NOT NULL,
  seen_at REAL NOT NULL DEFAULT 0,   -- 首次看到時間（自測順序，換新提交不變）
  queued_at REAL,                    -- 首次排隊時間（順位保留用；內容變了才清）
  prio_override INTEGER NOT NULL DEFAULT 0,
  fail_count INTEGER NOT NULL DEFAULT 0,   -- 批測紅次數
  docs_only INTEGER,                 -- 分類指令結果：1 純文件／0 要測／NULL 未分類
  reject_reason TEXT,
  merged_sha TEXT,
  approved_sha TEXT,                 -- 外部來源清單上最後一次看到的放行版本（事件帶它）
  retest INTEGER,                    -- 外部來源清單上最後一次看到的重測計數
  updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS branches_state ON branches(state);

CREATE TABLE IF NOT EXISTS loop_runs(     -- 背景 loop 每次測試的性能量測
  run_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, main_sha TEXT, started_at REAL, finished_at REAL,
  wall_s REAL, cores_n INTEGER, cpu_s REAL, items_n INTEGER, status TEXT
);
CREATE TABLE IF NOT EXISTS item_metrics(  -- 逐項畫面量測（由 commands.metrics_file 解析）
  run_id INTEGER NOT NULL, item TEXT NOT NULL, secs REAL, draw_calls_avg REAL, draw_calls_max REAL,
  fps_avg REAL, fps_min REAL, objects REAL, mem_mb REAL,
  PRIMARY KEY(run_id, item)
);
CREATE TABLE IF NOT EXISTS item_times(    -- 逐項耗時（由 commands.times_file 解析）
  run_id INTEGER NOT NULL, item TEXT NOT NULL, secs REAL NOT NULL, start_ts REAL, end_ts REAL,
  PRIMARY KEY(run_id, item)
);

CREATE TABLE IF NOT EXISTS tracked(    -- 登記制：只管這張表裡的分支（設定 git.scope="tracked"）
  branch TEXT PRIMARY KEY,
  parent TEXT,                         -- 登記時帶的父分支（分支第一次被掃到時套用）
  parent_applied INTEGER NOT NULL DEFAULT 0,
  at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS approvals(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  branch TEXT NOT NULL, content_id TEXT NOT NULL,
  by TEXT, at REAL NOT NULL, revoked_at REAL
);
CREATE INDEX IF NOT EXISTS approvals_branch ON approvals(branch, content_id);

CREATE TABLE IF NOT EXISTS batches(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  base_sha TEXT NOT NULL, status TEXT NOT NULL,  -- testing|probing|merged|aborted
  started_at REAL NOT NULL, finished_at REAL, merged_sha TEXT, merged_count INTEGER
);
CREATE TABLE IF NOT EXISTS batch_members(
  batch_id INTEGER NOT NULL REFERENCES batches(id),
  pos INTEGER NOT NULL, branch TEXT NOT NULL, content_id TEXT NOT NULL,
  squash_sha TEXT, PRIMARY KEY(batch_id, pos)
);

CREATE TABLE IF NOT EXISTS runs(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  kind TEXT NOT NULL,                -- selftest|batch_point|probe|baseline|adhoc
  branch TEXT, batch_id INTEGER, size INTEGER,
  layer TEXT NOT NULL, commit_sha TEXT NOT NULL, base_sha TEXT,
  status TEXT NOT NULL,              -- queued|running|pass|fail|timeout|infra|cancelled
  cores TEXT, pgid INTEGER, started_at REAL, finished_at REAL,
  exit_code INTEGER, log_path TEXT, report_path TEXT
);
CREATE INDEX IF NOT EXISTS runs_status ON runs(status);

CREATE TABLE IF NOT EXISTS run_items(
  run_id INTEGER NOT NULL REFERENCES runs(id),
  item_id TEXT NOT NULL, status TEXT NOT NULL, summary TEXT,
  PRIMARY KEY(run_id, item_id)
);

CREATE TABLE IF NOT EXISTS baseline(   -- main 基準：該層在這個 main 上本來就紅的項目
  main_sha TEXT NOT NULL, layer TEXT NOT NULL,
  failed_items TEXT NOT NULL,        -- JSON 陣列
  recorded_at REAL NOT NULL,
  copied INTEGER NOT NULL DEFAULT 0, -- 1＝純文件更動時沿用上一份，不算一次新的 main 量測
  PRIMARY KEY(main_sha, layer)
);

CREATE TABLE IF NOT EXISTS events(     -- 待辦／通知事件
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  kind TEXT NOT NULL,                -- rejected|conflict|halted|queue_error
  branch TEXT, detail TEXT, at REAL NOT NULL, notified_at REAL, resolved_at REAL,
  commit_sha TEXT,                   -- 事件發生時分支的提交（給 webhook 用）
  approved_sha TEXT,                 -- 事件依據的放行版本（外部來源模式）
  retest INTEGER                     -- 事件依據的重測計數
);
CREATE TABLE IF NOT EXISTS shas(       -- 看過的每個提交對應的內容指紋（放行版本被覆蓋後還能比對）
  branch TEXT NOT NULL, sha TEXT NOT NULL, content_id TEXT NOT NULL,
  PRIMARY KEY(branch, sha)
);
CREATE TABLE IF NOT EXISTS leases(     -- 資源池租約：外部工作宣告要幾顆核、跑多久
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  owner TEXT NOT NULL, units INTEGER NOT NULL, est_s REAL NOT NULL, max_s REAL NOT NULL,
  prio INTEGER NOT NULL, note TEXT, grp TEXT,     -- grp：群組（不透明字串），同優先序照群組第一次出現時間排
  status TEXT NOT NULL,              -- waiting|granted|released|expired|lost|cancelled
  cores TEXT, pgid INTEGER, whole INTEGER NOT NULL DEFAULT 0,   -- whole=1：獨佔整顆實體核（兄弟執行緒不給別人）
  requested_at REAL NOT NULL, granted_at REAL, deadline REAL, heartbeat_at REAL,
  ended_at REAL, end_reason TEXT,
  cpu_s REAL, util REAL              -- 實際用掉的 CPU 秒數、用量（cpu_s ÷（時間 × 邏輯核數））
);
CREATE INDEX IF NOT EXISTS leases_status ON leases(status);
CREATE TABLE IF NOT EXISTS lease_groups(     -- 每個群組第一次出現的時間（群組開工時間，持久保存）
  grp TEXT PRIMARY KEY, first_seen_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS jetjobs(    -- 測試工作分支（jetjob/*）每個提交一筆
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL, sha TEXT NOT NULL, target_sha TEXT, spec TEXT,
  status TEXT NOT NULL,              -- queued|running|pass|fail|timeout|infra|invalid|interrupted|superseded
  lease_id INTEGER, pgid INTEGER, cores TEXT, workdir TEXT, log_path TEXT,
  queued_at REAL, started_at REAL, finished_at REAL, exit_code INTEGER, result_sha TEXT, reason TEXT,
  board_id TEXT, report TEXT         -- 看板測試單號；還沒送成功的結果
);
CREATE INDEX IF NOT EXISTS jetjobs_status ON jetjobs(status);
CREATE TABLE IF NOT EXISTS audit(      -- 所有寫入操作留紀錄
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  at REAL NOT NULL, actor TEXT, action TEXT NOT NULL, args TEXT
);
CREATE TABLE IF NOT EXISTS reuse_results(   -- 照 tree 沿用的逐項紀錄：key＝(tree, 指令, 項目, 工具版本) 的 sha；status=pass|bad（bad 不被 pass 蓋掉）
  key TEXT PRIMARY KEY, tree_hash TEXT NOT NULL, item TEXT NOT NULL, tool_version TEXT NOT NULL,
  cmd TEXT NOT NULL DEFAULT '', status TEXT NOT NULL, run_id INTEGER, source TEXT, commit_sha TEXT,
  wall_s REAL, cpu_s REAL, at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS reuse_results_tree ON reuse_results(tree_hash, tool_version);
CREATE TABLE IF NOT EXISTS reuse_item_sets( -- 每跑記一筆項目集合（complete=1 才是完整全綠整輪，候選只認這種）
  id INTEGER PRIMARY KEY AUTOINCREMENT, layer TEXT NOT NULL, tree_hash TEXT NOT NULL,
  commit_sha TEXT, base_sha TEXT, tool_version TEXT NOT NULL, items TEXT NOT NULL, diff_files TEXT NOT NULL,
  status TEXT NOT NULL, cmd TEXT NOT NULL DEFAULT '', complete INTEGER NOT NULL DEFAULT 0,
  run_id INTEGER, source TEXT, wall_s REAL, cpu_s REAL, at REAL NOT NULL
);
"""


def connect(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(path, isolation_level=None)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA foreign_keys=ON")
    migrate(con)
    return con


def migrate(con: sqlite3.Connection) -> None:
    con.executescript(SCHEMA)
    cols = [r[1] for r in con.execute("PRAGMA table_info(baseline)")]
    if "copied" not in cols:                                    # 舊資料庫補欄位
        con.execute("ALTER TABLE baseline ADD COLUMN copied INTEGER NOT NULL DEFAULT 0")
    cols = [r[1] for r in con.execute("PRAGMA table_info(events)")]
    if "commit_sha" not in cols:   # 舊資料庫補欄位
        con.execute("ALTER TABLE events ADD COLUMN commit_sha TEXT")
    for col, typ in (("approved_sha", "TEXT"), ("retest", "INTEGER")):
        if col not in cols:
            con.execute(f"ALTER TABLE events ADD COLUMN {col} {typ}")
    cols = [r[1] for r in con.execute("PRAGMA table_info(runs)")]
    for col, typ in (("workdir", "TEXT"), ("timeout_s", "REAL"), ("units", "INTEGER"),
                     ("approved_sha", "TEXT"), ("retest", "INTEGER")):    # 換版接管要用的
        if col not in cols:
            con.execute(f"ALTER TABLE runs ADD COLUMN {col} {typ}")
    cols = [r[1] for r in con.execute("PRAGMA table_info(branches)")]
    for col, typ in (("approved_sha", "TEXT"), ("retest", "INTEGER")):
        if col not in cols:
            con.execute(f"ALTER TABLE branches ADD COLUMN {col} {typ}")
    cols = [r[1] for r in con.execute("PRAGMA table_info(leases)")]
    for col in ("cpu_s", "util"):
        if col not in cols:
            con.execute(f"ALTER TABLE leases ADD COLUMN {col} REAL")
    if "client_token" not in cols:        # 命令列送單時帶的憑證：回 202 拿不到 id 時用它查回租約
        con.execute("ALTER TABLE leases ADD COLUMN client_token TEXT")
    if "whole" not in cols:               # 舊資料庫：整顆獨佔旗標，舊列是 0（執行緒租約）
        con.execute("ALTER TABLE leases ADD COLUMN whole INTEGER NOT NULL DEFAULT 0")
    if "grp" not in cols:                 # 舊資料庫：群組欄，舊列是 NULL（無群組，照送出時間排）
        con.execute("ALTER TABLE leases ADD COLUMN grp TEXT")
    con.execute("CREATE INDEX IF NOT EXISTS leases_token ON leases(client_token)")
    cols = [r[1] for r in con.execute("PRAGMA table_info(runs)")]
    if cols and "adopted" not in cols:        # 被換版接管（_adopt_runs）過的 run：沿用候選排除用（only 已遺失）
        con.execute("ALTER TABLE runs ADD COLUMN adopted INTEGER NOT NULL DEFAULT 0")
    cols = [r[1] for r in con.execute("PRAGMA table_info(reuse_results)")]
    if cols and "cmd" not in cols:        # 舊庫的沿用表補欄（舊紀錄鑰匙是舊版，無此欄一律不命中）
        con.execute("ALTER TABLE reuse_results ADD COLUMN cmd TEXT NOT NULL DEFAULT ''")
    cols = [r[1] for r in con.execute("PRAGMA table_info(reuse_item_sets)")]
    if cols and "cmd" not in cols:
        con.execute("ALTER TABLE reuse_item_sets ADD COLUMN cmd TEXT NOT NULL DEFAULT ''")
    if cols and "complete" not in cols:   # 舊集合一律不完整（候選只認新記的完整全綠整輪）
        con.execute("ALTER TABLE reuse_item_sets ADD COLUMN complete INTEGER NOT NULL DEFAULT 0")
    if con.execute("SELECT 1 FROM meta WHERE key='instance_id'").fetchone() is None:
        import secrets
        con.execute("INSERT INTO meta VALUES('instance_id', ?)", (secrets.token_hex(4),))   # 資料庫建立時產生，事件編號用它當前綴
    row = con.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
    if row is None:
        con.execute("INSERT INTO meta VALUES('schema_version', ?)", (str(SCHEMA_VERSION),))
    elif int(row[0]) > SCHEMA_VERSION:
        raise RuntimeError("資料庫版本比程式新，拒絕開啟")


def backup(con: sqlite3.Connection, dest_path: str) -> None:
    """用 SQLite 備份 API 做一致的本機備份（每小時一次）。"""
    dst = sqlite3.connect(dest_path)
    try:
        con.backup(dst)
    finally:
        dst.close()
