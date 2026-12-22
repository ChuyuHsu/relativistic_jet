# 測試單（jet jobs）

讓沒辦法登入跑測試機器的人（例如雲端的開發 agent）自己把一次測試丟給排隊器、自己拿結果。程式 `jet/jetjobs.py`，測試 `tests/test_jetjobs.py`、`board/test/jobs.test.mjs`。

兩種送法，設定擇一：

- **看板（建議）**：設定 `"jobs": {"enabled": true, "url": "<看板網址>", "token_file": "<HOOK_TOKEN 檔>"}`。送單的人在看板 `POST /api/jobs`，指定要測的分支（或提交），不用另開分支；排隊器每 `poll_seconds`（預設 30）秒 `GET /api/queue/jobs` 領單（只回 `queued`，各一批上限 50），照那個分支當下的尖端跑；單收進本地佇列（租約已 request）後背景回報 `accepted`、開跑回報 `running`、跑完回報結束，都走 `POST /hooks/jobs`；結果存在看板，`GET /api/jobs/<單號>` 讀。排隊器啟動後第一輪帶 `?include_accepted=1` 領單，accepted 超過 50 張就照回應的 `next_accepted_after` 帶 `&accepted_after=<游標>` 往下翻，翻到 null 才算重收完成（中途失敗下一輪重翻）：本地缺的照新單收、不算進每輪 4 張上限、不再回報 accepted（換版或本地資料庫遺失時不會有單永遠卡在 accepted），本地已有的照 `board_id` 跳過。accepted 回報送不出時：看板回 4xx（舊版看板不認得）就不重送；本地已開跑／結束或已存著別的回報（例如 running 送失敗）不蓋掉。領單同時帶 `cancelled_since=<看板秒>`，看板回這之後取消的單號（`cancelled`，上限 200）與看板時間 `now`；本地還在等核的單（已回報 accepted 之後才取消）直接結束、不開跑，正在跑的殺掉；下一輪從 `now` 往前 120 秒再問（啟動第一輪問最近 24 小時）。每輪多一次查詢（索引 `test_jobs_status_fin`，`migrate_023.sql`），每天約 2880 輪（30 秒一輪）只讀窗內取消單、不寫入。**部署順序：先部署看板（含 migrate_023）再換 jet**（反過來也不會卡，只是 accepted 那段期間不生效）。設了 `notify_thread` 的話跑完會叫醒那條串（看板信箱 `job_done`）。
- **工作分支**：不設 `url` 時，改輪詢 `jetjob/*` 分支（尖端放 `job.json`），結果寫進 `ci/results` 分支、跑完刪工作分支。說明在本文後半。

## 看板送單

```sh
curl -X POST $BOARD/api/jobs -H "authorization: Bearer $TOKEN" -d '{
  "actor": "worker-1", "branch": "dev/my-card", "notify_thread": "<串號，選填>",
  "cmd": "python3 tools/x.py --flag", "cores": 2, "est_s": 600, "max_s": 1200,
  "capture": ["RESULT", "FAIL"], "tail": 80, "artifacts": ["tmp/report.json"], "note": "一行說明"}'
# → {"id":"J…","status":"queued"}
curl -H "authorization: Bearer $READ_TOKEN" $BOARD/api/jobs/J…        # status：queued→accepted（排隊器已收、等核）→running→pass｜fail｜timeout｜invalid｜infra｜cancelled；queued 也可直接 running
curl -X POST $BOARD/api/jobs/J…/cancel -H "authorization: Bearer $TOKEN" -d '{"actor":"worker-1"}'   # 開跑前取消（queued／accepted／running 都可）
```

`result`：`exit_code`、`reason`、`seconds`、`leased_seconds`（實際拿到核的秒數：租約授予到放掉；一次都沒拿到核是 0）、`cores`、`captured`（含指定字的行）、`tail`（log 尾巴）、`artifacts`（`{路徑: {"text"|"base64": …}}`）、`log_on_host`。`ran_sha` 是實際測的提交。欄位意思同下表（`branch`／`commit` 取代 `job.json` 的 `commit`）。排隊器換版中斷的單會自己重跑。

**D1 讀寫估算（accepted）**：每個請求的查詢次數不變（領單仍是一次 GET、回報仍是一次 UPDATE 起跳，Workers Free 每請求 50 次查詢的上限不受影響）；讀取列數只在啟動重收期間多一批 accepted（與 queued 各上限 50 列，收齊後不再帶 `include_accepted`）。寫入量每單多 1 列：`accepted` 回報是一筆影響 1 列的 UPDATE（送不出時照既有 report 重送，重送次數另計，順利時每單只多這 1 次）。以每日送單數 N 估：每天多約 N 列寫入，與原來的 `running`＋結束回報同量級（每單原本至少 2 次寫入，多這 1 次）；例如每天 200 張單，多約 200 列寫入。

## 逐項結果上看板（背景整輪與自測）

背景整輪（baseline）與合 main 前自測（selftest）跑完一輪（pass／fail），排隊器把每一項的結果送上看板 `POST /api/item-results`（既有 hook 權杖；看板網址與權杖檔沿用 `jobs` 設定，沒有再沿用 `source` 或 notify 目的地的連線）：`{items: [{item, result_name, dep_key, branch, commit_sha, status: pass|fail, source: bg_gate|selftest, job_id, created_at<毫秒>}]}`。`item` 是被測專案報告裡的工作名（對不到唯一工作就空）、`result_name` 是報告項目名（RESULT 名，留給人看）、`dep_key` 是報告自帶的沿用指紋（沒有就空）。

只送紅項（`status=fail`；下游沿用判斷只讀 `?status=fail`，pass 列不送，也省看板每日寫入列數），沒有紅項就不送。分批送，每批最多 40 筆（jet 常數 `ITEM_RESULTS_BATCH_MAX`：看板逐筆 INSERT，D1 Workers Free 每請求 50 次查詢、留 10 次餘裕；看板 `board/src/jobs.js` 一次 1000 筆是另一道上限）。某批失敗印一行 `ITEM_RESULTS post_fail batch=<第幾批>/<總批> n=<該批筆數> why=<原因>`，其餘批照送，最後補送一筆記號列（`item=""`、`dep_key=""`、`status=fail`、`result_name=ITEM_RESULTS_INCOMPLETE`，同 source／created_at），讓下游整窗不沿用；記號列只重試它自己，最多 3 次、總等待 6 秒，仍失敗印 `ITEM_RESULTS marker_fail`。全部成功印一行 `ITEM_RESULTS post_ok batches=<批數> n=<紅項數>`。送出不在排隊器主迴圈做：主迴圈只把這輪紅項丟進記憶體佇列就返回，一條背景執行緒照順序送；佇列最多 3 輪，滿了丟最舊一輪並印 `ITEM_RESULTS pending_drop n=<筆>`。丟過一輪就記旗標：背景執行緒下一次送任何東西前先補送一筆記號列（成功印 `ITEM_RESULTS drop_marker_ok`、清旗標；失敗照記號列規則重試 3 次、旗標留著）。送出端出例外吞掉印 `ITEM_RESULTS worker_error`，執行緒死了下一輪重開並印 `ITEM_RESULTS worker_restart`。佇列不寫檔：jet 重啟時還沒送的會丟（下一輪背景整輪會重跑）。連線設定就失敗（沒有看板網址、讀不到權杖）整輪只印一行 `ITEM_RESULTS post_fail n=<筆數> why=<原因>`。不影響該輪判定。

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

## 測試額度（TEST-QUOTA；看板加總，預設只記不擋）

每張卡合入前用了多少開發機時間（核心 × 秒）由看板加總。單屬於哪張卡：`group`（8+9 的 `submit_job.py --group`，預設就是卡號）對得到看板上的卡，或分支就是某張卡的分支；對不到卡的單（輪次、預熱、主線紅燈）不計入任何卡。跑完的單優先用排隊器回報的 `result.leased_seconds`（實際拿到核的秒數；`infra` 而且一次都沒拿到核就是 0、不算沒量到），沒有這個欄位的舊單照舊用 `result.seconds` / 起訖時間，在跑的算到現在，還在排的用預估（pending）；跑完卻沒有秒數也沒有起訖時間＝沒量到，用預估頂著算並在 `unmeasured_jobs` 標出來，不當 0。排隊器自測的用量不在這裡（之後要加由排隊器回報）。

- `POST /api/jobs` 回應多帶 `usage:{card, kind, used_core_min, pending_core_min, this_job_core_min, quota_core_min, over, mode}`；超過額度時記一筆在卡的紀錄與 `quota_notes`。
- `GET /api/usage?card=<卡號>`：一張卡的用量、額度、加額紀錄。`GET /api/usage[?hours=24]`：這段時間各群組用量、超過額度的卡、記下的事（每天一頁用）。
- `POST /api/usage/grant {card, core_min, actor, reason}`：加額，理由必填，記在卡的紀錄。
- 看板環境變數：`QUOTA_MODE`＝`off`｜`record`（預設）｜`enforce`（超過就 409 拒收）；`QUOTA_GENERAL_CORE_MIN`（預設 10）、`QUOTA_TOOL_CORE_MIN`（預設 60）；`QUOTA_WINDOW_DAYS`（預設 14）；`URGENT_ACTORS`（只有這些名字的單可以用 urgent，沒設不檢查；`record` 只記、`enforce` 回 403）；`GRANT_ACTORS`（誰可以加額，沒設不檢查）。卡的種類用排隊器回報的 `card_class`（沒有就看卡號是不是 `TOOL-` 開頭）。

## 結果

排隊器跑完會：

1. 把結果寫進結果分支（預設 `ci/results`）：`jetjob/<分支名>/<sha 前 12 碼>/result.json`、`log_tail.txt`、`artifacts/...`，另覆寫 `jetjob/<分支名>/latest.json`。
2. 刪掉那條 `jetjob/<名>` 分支（推了新提交就不刪，會接著跑新的）。

`result.json` 欄位：`status`（pass／fail／timeout／invalid／infra／interrupted）、`exit_code`、`reason`、`seconds`、`leased_seconds`、`cores`、`captured`、`tail`、`artifacts`、`log_on_host`（完整 log 在跑測試的機器上的路徑）。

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
