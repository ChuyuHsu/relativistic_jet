# 測試單（jet jobs）

讓沒辦法登入跑測試機器的人（例如雲端的開發 agent）自己把一次測試丟給排隊器、自己拿結果。程式 `jet/jetjobs.py`，測試 `tests/test_jetjobs.py`、`board/test/jobs.test.mjs`。

兩種送法，設定擇一：

- **看板（建議）**：設定 `"jobs": {"enabled": true, "url": "<看板網址>", "token_file": "<HOOK_TOKEN 檔>"}`。送單的人在看板 `POST /api/jobs`，指定要測的分支（或提交），不用另開分支；排隊器每 `poll_seconds`（預設 30）秒 `GET /api/queue/jobs` 領單，照那個分支當下的尖端跑，開跑與跑完各回報一次 `POST /hooks/jobs`；結果存在看板，`GET /api/jobs/<單號>` 讀。設了 `notify_thread` 的話跑完會叫醒那條串（看板信箱 `job_done`）。
- **工作分支**：不設 `url` 時，改輪詢 `jetjob/*` 分支（尖端放 `job.json`），結果寫進 `ci/results` 分支、跑完刪工作分支。說明在本文後半。

## 看板送單

```sh
curl -X POST $BOARD/api/jobs -H "authorization: Bearer $TOKEN" -d '{
  "actor": "worker-1", "branch": "dev/my-card", "notify_thread": "<串號，選填>",
  "cmd": "python3 tools/x.py --flag", "cores": 2, "est_s": 600, "max_s": 1200,
  "capture": ["RESULT", "FAIL"], "tail": 80, "artifacts": ["tmp/report.json"], "note": "一行說明"}'
# → {"id":"J…","status":"queued"}
curl -H "authorization: Bearer $READ_TOKEN" $BOARD/api/jobs/J…        # status：queued→running→pass｜fail｜timeout｜invalid｜infra｜cancelled
curl -X POST $BOARD/api/jobs/J…/cancel -H "authorization: Bearer $TOKEN" -d '{"actor":"worker-1"}'   # 開跑前取消
```

`result`：`exit_code`、`reason`、`seconds`、`cores`、`captured`（含指定字的行）、`tail`（log 尾巴）、`artifacts`（`{路徑: {"text"|"base64": …}}`）、`log_on_host`。`ran_sha` 是實際測的提交。欄位意思同下表（`branch`／`commit` 取代 `job.json` 的 `commit`）。排隊器換版中斷的單會自己重跑。

## 逐項結果上看板（背景整輪與自測）

背景整輪（baseline）與合 main 前自測（selftest）跑完一輪（pass／fail），排隊器把每一項的結果送上看板 `POST /api/item-results`（既有 hook 權杖；看板網址與權杖檔沿用 `jobs` 設定，沒有再沿用 `source` 或 notify 目的地的連線）：`{items: [{item, result_name, dep_key, branch, commit_sha, status: pass|fail, source: bg_gate|selftest, job_id, created_at<毫秒>}]}`。`item` 是被測專案報告裡的工作名（對不到唯一工作就空）、`result_name` 是報告項目名（RESULT 名，留給人看）、`dep_key` 是報告自帶的沿用指紋（沒有就空）。

只送紅項（`status=fail`；下游沿用判斷只讀 `?status=fail`，pass 列不送，也省看板每日寫入列數），沒有紅項就不送。分批送，每批最多 40 筆（jet 常數 `ITEM_RESULTS_BATCH_MAX`：看板逐筆 INSERT，D1 Workers Free 每請求 50 次查詢、留 10 次餘裕；看板 `board/src/jobs.js` 一次 1000 筆是另一道上限）。某批失敗印一行 `ITEM_RESULTS post_fail batch=<第幾批>/<總批> n=<該批筆數> why=<原因>`，其餘批照送，最後補送一筆記號列（`item=""`、`dep_key=""`、`status=fail`、`result_name=ITEM_RESULTS_INCOMPLETE`，同 source／created_at），讓下游整窗不沿用；記號列只重試它自己，最多 3 次、總等待 6 秒，仍失敗印 `ITEM_RESULTS marker_fail`。全部成功印一行 `ITEM_RESULTS post_ok batches=<批數> n=<紅項數>`。一次送出總時限 15 秒（`TOTAL_BUDGET_S`，每次 POST 的逾時取剩餘時間）。某批沒拿到 HTTP 回應（連不上、逾時）或時限用完＝看板掛了：剩下的批不送、記號列只試一次，印 `ITEM_RESULTS board_down sent=<已送批>/<總批> pending=<筆>`，沒送出的紅項＋記號列寫進狀態夾 `item_results_pending.json`；下一輪先補送待送檔（同一個 15 秒時限），全送完刪檔、印 `ITEM_RESULTS pending_ok n=<筆>`；待送檔只留最近 3 輪，更舊的丟掉並印 `ITEM_RESULTS pending_drop`。連線設定就失敗（沒有看板網址、讀不到權杖）整輪只印一行 `ITEM_RESULTS post_fail n=<筆數> why=<原因>`。不影響該輪判定。

讀回：`GET /api/item-results?since=<毫秒>&before=<毫秒>&item=&status=&source=&limit=`，同測試單的翻頁法（回 `{items, next_before}`）。保留至少 14 天，超過由看板排程整理刪除。測試單列表的翻頁（`since`／`before`／`fields=summary`）見 `board/README.md`。

## 工作分支送法（不設 url 時）

推一條 `jetjob/<名>` 分支到排隊器管的 repo。分支尖端就是要測的程式碼，根目錄放 `job.json`：

```json
{
  "cmd": "python3 tools/x.py --flag",
  "cores": 2,
  "est_s": 600,
  "max_s": 1200,
  "prio": "normal",
  "capture": ["RESULT", "FAIL"],
  "tail": 80,
  "artifacts": ["tmp/report.json"],
  "env": {"FOO": "1"},
  "commit": null,
  "note": "一行說明"
}
```

| 欄位 | 必填 | 說明 |
|-|-|-|
| cmd | 是 | 字串（用 `bash -c` 跑）或字串陣列。工作目錄是那個提交的乾淨 worktree |
| cores | 是 | 幾顆實體核（同資源池租約） |
| est_s | 是 | 預估秒數 |
| max_s | 否 | 最長秒數，預設預估兩倍；到了整個行程群組先 TERM 再 KILL，結果記 `timeout` |
| prio | 否 | `urgent`／`selftest`／`normal`／`background` |
| group | 否 | 群組（不透明字串）：同優先序時照群組第一次出現的時間排（見 `docs/LEASES.md`） |
| capture | 否 | log 裡含這些字的行原樣抄進結果（最多 400 行），預設 `RESULT VERDICT FAIL "SCRIPT ERROR" PRESSURE_STAT` |
| tail | 否 | log 最後幾行（最多 400，預設 80） |
| artifacts | 否 | 跑完要帶回的小檔（worktree 內相對路徑 glob；單檔 ≤ `jobs.max_artifact_kb`） |
| env | 否 | 額外環境變數。另外一定有 `JET_CORES`（租到的邏輯核）、`JET_NCORES`、`JET_JOB` |
| commit | 否 | 改測別的提交（要在 repo 裡），不給就測分支尖端 |

## 結果

排隊器跑完會：

1. 把結果寫進結果分支（預設 `ci/results`）：`jetjob/<分支名>/<sha 前 12 碼>/result.json`、`log_tail.txt`、`artifacts/...`，另覆寫 `jetjob/<分支名>/latest.json`。
2. 刪掉那條 `jetjob/<名>` 分支（推了新提交就不刪，會接著跑新的）。

`result.json` 欄位：`status`（pass／fail／timeout／invalid／infra／interrupted）、`exit_code`、`reason`、`seconds`、`cores`、`captured`、`tail`、`artifacts`、`log_on_host`（完整 log 在跑測試的機器上的路徑）。

讀結果：

```sh
git fetch origin ci/results
git show origin/ci/results:jetjob/jetjob/<名>/latest.json
```

## 行為細節

- 同一條分支推新提交＝再跑一次；舊提交還在排隊就取消（`superseded`）。
- `job.json` 不對：不跑，結果記 `invalid` 附原因，分支刪掉。
- 排隊器換版重啟時正在跑的工作會被中斷（`interrupted`），分支不刪，新版起來後重跑。
- 核由資源池分配（`docs/LEASES.md`），和其他工作共用同一個池、同一套優先序。
- 能推分支的人就能在測試機器上跑指令：只給信得過的人推權限。
