-- TOOL-JOB-WINDOW：排隊器領單時順便帶回「最近取消」的單（status='cancelled' AND finished_at >= ?），
-- 讓已回報 accepted、在本地等核的單取消後不會開跑；這個索引讓那一查只讀窗內的取消單。
CREATE INDEX IF NOT EXISTS test_jobs_status_fin ON test_jobs(status, finished_at);
