-- TOOL-JET-PERF-NOTES：loop_perf 加 notes（JSON：[{item, line}]，jet 每輪 baseline 摘要附帶的白名單 NOTE 行）；舊列 NULL，/api/perf 回 null
ALTER TABLE loop_perf ADD COLUMN notes TEXT;
