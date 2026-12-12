# 資源池租約（lease）

工作先宣告要幾顆核、預估多久，排隊器維護核池與請求佇列，負責分配、排隊、回收、逾時處理。設計與測試：`jet/leases.py`、`tests/test_leases.py`。

## 1. 請求格式（租約）

`POST /lease`，或命令列 `jet lease request|run|release|list`：

| 欄位 | 必填 | 說明 |
|-|-|-|
| owner | 是 | 誰要的（例如 `runner-1`），顯示與查詢用 |
| cores | 是 | 幾顆**實體核**（同 `selftest_cores` 單位；一顆實體核的兩條執行緒都給你，原本一個槽） |
| est_s | 是 | 預估秒數 |
| max_s | 否 | 最長秒數，到了收回；預設預估的 2 倍，上限 `limits.lease_max_s`（預設 7200） |
| prio | 否 | `urgent`／`selftest`／`normal`（預設）／`background` |
| note | 否 | 一行說明 |
| token | 否 | 送單憑證（8～64 個英數字、`-`、`_`）；同一憑證只建一張，`GET /leases?token=<憑證>` 查回那張 |

回 `{"id": N, "status": "waiting"}`。`GET /leases/<id>` 變 `granted` 時附 `cores`（邏輯核清單，直接給 `taskset -c`）和 `deadline`。另有 `/lease-heartbeat {id, pgid?}`、`/lease-release {id}`（等待中就是取消）。

跑手最省事的用法：
`jet lease run --owner runner-1 --cores 2 --est 900 -- <指令>`
主行程忙（例如看板一次進很多單）時，寫入 10 秒內沒處理完，介面回 `202 {"queued": true}`、沒有 id，命令仍在佇列裡；`jet lease run` 送單時帶憑證，遇到 202 就用憑證查回租約編號再照常等核，不會留下沒人管的租約。主迴圈一輪開看板單最多 2 張、「開跑了」回報在背景送；一輪超過 10 秒會在 log 寫一行（耗時、這輪開了幾張、佇列還有幾筆）。

排隊、拿到核後把指令釘在那幾顆核上跑（自成行程群組）、每 30 秒心跳、結束自動歸還，回傳指令的結束碼。指令的環境帶 `JET_CORES`（租到的邏輯核）、`JET_NCORES`、`JET_LEASE_ID`，跟執行器與看板單同一套：指令不用自己再綁核，要開幾條執行緒看 `JET_NCORES`。

## 2. 分配規則

- 租約與 jet 自己的工作共用同一個池、同一個實體核單位，一顆核任何時刻只屬於一個人。租約只拿主段，不碰背景效能迴圈專用段。
- 佇列照（優先序, 送出時間）。等超過 `limits.lease_aging_s`（預設 900 秒）升一級，不會餓死。
- **不中途殺人搶核**。改用排頭保留：排最前面但核不夠的租約，擋住所有比它低優先的新工作（含 jet 自己的），核一空先給它；同級或更高的照常派。
- jet 自己工作的優先序：自測、批測、重測、臨時測＝`selftest`；完整層、背景閘門、二分、基準＝`background`。所以 `urgent`會擋新自測；`normal`會擋完整層，不擋自測。
- 原本的槽數上限（`max_selftest_slots` 等）照舊，資源池是在它們之上多一道關。

## 3. 回收與逾時

- 歸還：`lease-release` 或 `jet lease run` 結束。
- 心跳：`limits.lease_heartbeat_s`（預設 180）內沒心跳就收回，跑手掛了不會永遠佔核。0＝不看。
- 逾時：過 deadline 收回；登記過行程群組的先 SIGTERM，`limits.lease_grace_s`（預設 30）後還在就 SIGKILL。
- 換版重啟：已核准的租約存在資料庫，新版啟動時把核重新記成占用，跑手不受影響。

