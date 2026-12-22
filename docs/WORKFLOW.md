# 工作流模式（workflow）

設定檔 `workflow` 區塊選擇合併流程。預設 `gate_batch`，行為與先前完全相同。

```json
"workflow": {
  "mode": "direct_merge",
  "loop": { "enabled": true, "cores": 0, "timeout_s": 0 }
}
```

| 模式 | 流程 |
|-|-|
| `gate_batch`（預設） | 放行＋自測綠 → 排隊 → 疊成一批 → 閘門批測（階梯＋探針）→ 沒有新紅就快轉合入 |
| `direct_merge` | 放行＋自測綠 → 逐張疊到最新主線、快轉合入（不批測）。背景 loop 持續對最新主線跑閘門層測試；出現新紅項時，從上次綠的主線到現在的提交二分（每步一次閘門測試）找出兇手，發 `loop_red`、`loop_culprit` 事件（含分支名），由通知管道送出 |

`loop.cores`、`loop.timeout_s` 為 0 時沿用批測的核數與逾時。loop 一次只跑一個工作，不與自測搶槽（自測照常最多 `max_selftest_slots`）。
`direct_merge` 時 `main_red` 守門仍然有效（主線紅時只放行能修它的卡）。換模式需要重啟排隊器。

## 背景 loop 找兇手：triage

`workflow.loop.triage`：

- `bisect`（預設）：背景測試出現新紅項就直接二分。
- `code_first`：先發 `loop_triage` 事件（`main_sha`、`green_sha`、`commits`［每個提交的 sha、分支、標題］、`failed_items`［項目＋失敗訊息原文］、`deadline_at`），等對方回報「嫌疑分支」；收到只驗證一次（嫌疑提交與它前一個提交各跑一次紅項），兩者符合（嫌疑紅、前一個綠）就直接發 `loop_culprit`，不符合才縮小範圍續二分；`triage_wait_s`（預設 900）內沒回報就改二分。
- **點名前先重測**：二分收尾與「從最後綠到現在紅只差一個提交」都一樣，先對兇手候選自己重測紅項一次，仍紅才發 `loop_culprit` 開急修卡；重測沒再紅＝抖動，發 `loop_green`（`unstable_items`，detail 寫明抖動、不點名）、不開急修。偶發紅的根因另外查。
- **連續綠與重跑**（`workflow.loop.rerun_green_until: N`，預設 0＝關）：對同一個 main 綠了就停；設 N 後，連續整輪全綠不足 N 輪就自動再派一輪 baseline（同 sha 重跑也各算一輪），湊滿停；main 前進則照常測新版並延續計數；綠＝零失敗項的整輪（有已知紅不算）；紅、已知紅、抖動結案、逾時都歸零；infra、cancelled（含換版砍掉的一輪）不算一輪也不斷連續。每輪 baseline 的結果隨 `loop_perf` 事件送看板（`perf.result`：green｜red｜known_red；探測與 infra 為空），`GET /api/perf` 回每輪 `result` 並算 `streak_green`（由新到舊數連續綠的 baseline 輪數）。看板庫要先跑 `migrate_020.sql`（`board/deploy.sh` 會補）。
- **背景加項**（`workflow.loop.extra`，清單，預設空）：每筆 `{"kind": "<小寫英數底線>", "only": ["<工作名>", …], "cores": N, "timeout_s": S}`。背景整輪（baseline）對某個 main 頭跑完（綠紅都算），對同一個頭每筆各排一次工作（kind `bgextra`，layer `gate`，`{only}`＝工作名逗號串，用同一個 `commands.test`）；同頭不重排；main 換頭時舊頭還沒開跑的取消、等新頭的背景整輪跑完再排。優先序固定 background(3)，永遠不升 normal、有更優先的租約在等或背景整輪升級中就讓；結果不擋合入、不動基準與二分。跑完逐項寫 `item_results`（source `bg_extra:<kind>`），紅或逾時發一則 `bg_extra_red` 事件（`main_sha`、`failed_items`、`extra_kind`）。最近結果在 meta `bg_extra_last`（每種：sha、status、failed_items、run_id）。排隊器重啟時跑到一半的加項不接管，那個頭不重跑。未知鍵原樣保留、`enabled: false` 停用該筆。
  - 加項的鍵（TOOL-ROUND-HEAVY）：`per_job: true` 把 only 每個工作名各開一個工作（kind 展開成 `<kind>:<工作名>`，各自同頭不重排、各自結果）；`batch: 1|2` 標第幾批（只影響每輪摘要的 `ROUND_LEN batch=`）；`enabled: false` 停用。加項開跑時帶環境變數 `JET_ROUND_SHA`（這輪的頭）與 `JET_ROUND_PREV_GREEN`（上一個綠輪的提交）。
- **一輪接一輪**（`workflow.loop.continuous: true`，預設關）：一輪＝某個 main 頭的背景整輪＋該頭所有啟用的加項。這輪全部完成才寫摘要、才開下一輪；開下一輪的條件是 main 已換頭（同頭閘門與加項都不重跑，`interval_s`／`rerun_green_until` 不用）而且沒有待合卡（放行的待自測、自測中、自測綠、排隊中；合入優先照舊），符合就馬上用當下的頭開，不等定時。這個模式下 main 換頭不取消舊頭還沒開跑的加項（只在排新頭時蓋掉）。
  - 防餓死：`force_after_cards: N`、`force_after_s: S`（0＝關）。距上一輪開跑已合入 ≥N 張、或滿 S 秒，就把背景整輪升 normal（照既有升級機制：暫停派新自測、等正在跑的讓出核），下一個空檔一定開，印 `ROUND_FORCED reason=cards|time n=<張數> mins=<分>`。加項永遠 background，不跟著升。
  - 每輪摘要：`state_dir/rounds/<sha>.json` ＝ `{sha, batch, started_at, finished_at, gate_s, extra_s, total_s, measured, unmeasured, red:[…], jobs:[{name, verdict, fail_lines≤5}]}`，閘門紅項（含 `fail`／`known`／`timeout`）都列在 gate 的 `fail_lines` 帶原行（≤5 行）；整輪沒有任何一項量到結果（零結果或只有 SKIP／INVALID）記紅 `unmeasured`。印 `ROUND_DONE sha= gate_s= extra_s= total_s= red=` 與 `ROUND_LEN batch= total_s=`，送 `loop_perf`（perf.kind＝round，看板 /api/perf）與 item_results（source `round`）。
    - **綠輪定義**（Opus High 補裁）：閘門層沒有 `fail`、沒有 `timeout` 就是綠輪。閘門只有 `known`（最近五輪紅過的已知紅）時算綠輪，`round_green_sha` 照樣前進；但摘要不藏：gate 的 `verdict` 是 `known_red`、`fail_lines` 照列項目與原行，`ROUND_DONE` 與摘要的 `red=` 欄照實寫 `known`（只有已知紅時是 `red=known`，不是 `-`、也不是 `gate`）。閘門有 `fail` 或 `timeout` 時 `red=gate`、不前進；加項紅／缺項與 `unmeasured` 照舊擋綠輪前進。`round_green_sha` 只給第二批 `det` 當比對基準（開跑時帶 `JET_ROUND_PREV_GREEN`＝上一個綠輪的提交）：已知紅在兩個頭上都紅，不影響逐格比對。stable 能不能往前不看這裡的綠輪，看 `stable_gate.py` 對起跑名單的判定，兩件事分開。

回報方式：清單回應（`/api/queue/desired`）的頂層物件加 `loop_suspect: {"main_sha": "<紅的那個 main>", "branch": "<嫌疑分支>"}`；`main_sha` 要對上 `loop_triage` 事件的 `main_sha`（前 12 碼相符），不符就忽略。

## 每日完整層與現況快照

- `workflow.nightly`：`at`（本機時間 `"HH:MM"`，空字串＝不跑）、`cores`（0＝同批測）、`timeout_s`（0＝同批測）。到點對 main 最新版跑 `full` 層一次、一天一次；結果送 `full_result` 事件（`main_sha`、`started_at`、`finished_at`、`total`、`red`［項目＋摘要］、`timeouts`［項目＋摘要］），欄位見 `docs/CARD_FLOW.md`。紅了只記錄，不擋 main、不二分、不動任何分支。基礎設施錯誤最多重試 3 次（間隔 10 分鐘），仍失敗就送一筆紅項「基礎設施錯誤」。
- `notify.snapshot_seconds`（預設 300，0＝不送）：定期送 `state_snapshot`（管理中每條分支的狀態、提交、放行版本、重測次數）給看板對帳。寫新快照前刪掉舊的，看板連不上時不會堆積。
- 看板支援 etag 時，清單輪詢帶 `If-None-Match`，304 沿用上次清單；推 main 前的那一次重拉一律無條件讀取。

## 性能量測

設定 `commands.times_file`（相對工作目錄的 glob，TSV：項目、開始、結束，epoch 秒）後，背景 loop 每次測試會把逐項耗時記進 `item_times`、整體耗時／核數／CPU 使用率記進 `loop_runs`，並送一筆 `loop_perf` 事件（`perf`：`wall_s`、`cores`、`cpu_util`、`items`、`top`［最慢 15 項］）。`jet perf [--last N] [--top K] [--json]` 看最近 N 次與平均最慢的項目。

### 逐項畫面量測（commands.metrics_file）

設定 `commands.metrics_file`（相對工作目錄的 glob）後，jet 會讀測試輸出的 JSON，存進 `item_metrics`，並把摘要放進 `loop_perf` 事件的 `perf.metrics`：

```json
{"schema": 1, "items": {"<項目名>": {"secs": 12.3, "draw_calls_avg": 900, "draw_calls_max": 1500,
                                     "fps_avg": 28.5, "fps_min": 12, "objects": 3000, "mem_mb": 400}}}
```

欄位都可省略（缺的當沒量）。`perf.metrics`：`items`、`fps_avg`、`fps_min`、`draw_calls_avg`、`draw_calls_max`、`lowest_fps`（FPS 最低 10 項 `{item,value}`）、`most_draw_calls`（繪製數最高 10 項）。`jet perf` 也會列 FPS 最低的項目。

## staging 週期（TOOL-STAGING-CYCLE，policy.cycle off／dry／push，預設 off）
ACCUMULATE → CUT（每 `cycle.cut_every_s` 或 main 領先 stable ≥ `cycle.wip_cap` 張；`main:refs/heads/staging` 只准快轉）
→ FULL_TEST（工作種類 `cycle`，urgent，跑 staging 頭；閘門 `commands.stable_gate … --cycle`）
→ STABILIZE（`dev/stg/*` 修卡合進 staging；頭一變先跑紅項子集 `cycle_subset`，全過才再全量；同項修 2 次還紅發 `revert_due`）
→ PROMOTE（stable 快轉到 staging）→ BACK_MERGE（`merge --no-ff staging` 進 main；撞檔停下、main 只收 `dev/backmerge-*`）→ ACCUMULATE。
狀態在 meta `cycle_state`；每次換狀態印 `CYCLE state=…`、發 `cycle` 事件、叫 `commands.cycle_hook`（stdin 事件 JSON，120 秒）。
週期工作等核時 normal／background 不發新核（`LEASE hold_low`），跑到一半的不動。dry 照算照印，不推任何分支、不擋任何合入。
`policy.wip_cap`（off／dry／on）：main 領先 stable ≥ `cycle.wip_cap` 時只合修卡（dev/fix-*、hotfix-*、revert-*、backmerge-*、stg/*），數字寫 `/api/state` 的 `wip`。
