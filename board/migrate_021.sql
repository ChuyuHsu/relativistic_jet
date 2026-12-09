-- JET-JOBS 測試單：開發串在看板送一次測試（分支或提交＋指令＋核數＋時間），排隊器來領、跑完把結果送回
CREATE TABLE IF NOT EXISTS test_jobs (
  id TEXT PRIMARY KEY, branch TEXT, commit_sha TEXT, spec TEXT NOT NULL, actor TEXT, notify_thread TEXT,
  status TEXT NOT NULL,              -- queued|running|pass|fail|timeout|invalid|infra|cancelled
  created_at INTEGER NOT NULL, started_at INTEGER, finished_at INTEGER, ran_sha TEXT, result TEXT
);
CREATE INDEX IF NOT EXISTS test_jobs_status ON test_jobs(status);
CREATE INDEX IF NOT EXISTS test_jobs_created ON test_jobs(created_at);
