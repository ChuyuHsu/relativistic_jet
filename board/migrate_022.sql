-- 逐項測試結果：背景整輪與排隊器自測每跑完一項送一筆（POST /api/item-results，hook 權杖），供沿用判斷讀回看窗內的紅項
-- created_at 存毫秒（新表直接用毫秒，since/before 參數也是毫秒）；保留至少 14 天，超過由 housekeeping 定期清理
CREATE TABLE IF NOT EXISTS item_results (
  n INTEGER PRIMARY KEY AUTOINCREMENT,
  item TEXT NOT NULL DEFAULT '',       -- plan.py 工作名（presubmit 比對用）；缺工作名就空
  result_name TEXT NOT NULL DEFAULT '', -- 報告 RESULT 名（留給人看）
  dep_key TEXT NOT NULL DEFAULT '',
  branch TEXT,
  commit_sha TEXT,
  status TEXT NOT NULL,              -- pass|fail
  source TEXT,                       -- bg_gate|selftest|presubmit
  job_id TEXT,
  created_at INTEGER NOT NULL        -- 毫秒
);
CREATE INDEX IF NOT EXISTS item_results_created ON item_results(created_at);
CREATE INDEX IF NOT EXISTS item_results_item ON item_results(item);
