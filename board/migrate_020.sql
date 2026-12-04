-- JET-LOOP-STREAK 背景閘門每輪綠紅：loop_perf 加 result（green｜red｜error；探測為 NULL），/api/perf 回出並算 streak_green
ALTER TABLE loop_perf ADD COLUMN result TEXT;
