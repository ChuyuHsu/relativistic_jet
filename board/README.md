# 任務看板（board）

與專案無關的通用任務卡服務（認領、優先序、放行、排隊器對接），Cloudflare Worker + D1。這是選配元件：放在 `board/`，用 wrangler 單獨部署；Python 核心（`jet/`）仍只用標準庫，不依賴它，沒有它排隊器照常運作。專案自己的匯入腳本與使用說明放在使用它的專案裡，不放這裡。

## 設計：看板不連排隊器，排隊器自己來拉
完整的狀態流轉規格在 `docs/CARD_FLOW.md`（本元件與排隊器兩邊都以它為準）；這裡只列看板的實作要點。

- **卡片與分支一對一，分支名領卡時由看板給**：`<BRANCH_PREFIX><卡號小寫>`（`BRANCH_PREFIX` 預設 `dev/`），領卡後不變；還卡後重領拿到同一條。呼叫端不能自己填。
- **只存事實，狀態算出來**：儲存的只有 `status`（`open`／`claimed`／`merged`／`dropped`）、負責人、分支、父卡、送審版本、放行版本、審查退回原因、`retest` 計數，以及排隊器最近回報的 `phase`／`last_result`。對外看 **`stage`**：`new` 剛開卡、`developing` 開發中、`reviewing` 審查中、`selftesting` 審查通過自測中、`batching` 自測完畢批測中、`merged` 已合併、`rejected` 退回、`dropped` 放棄；`GET /api/cards?stage=reviewing,rejected` 可過濾。**列表預設只回進行中的卡**（`open`／`claimed`／`waiting` 與放棄待查），不含已合併與已放棄；要歷史帶 `?all=1`，或 `?stage=merged`、`?stage=dropped`、`?status=`。`GET /api/stats` 回各階段張數 `{stages:{…}, total}`（網頁頁首用）。退回的卡多一個 `rejected` 物件：`{source:"review"|"queue", halted, reason, failed_items}`。
- **動作**（轉移表以外一律 409 並回現在的 `stage`；同一動作重送結果一樣）：
  `POST /api/cards/<id>/submit {commit,actor}` 送審（`developing`／`reviewing`／`selftesting`／`batching`／`rejected` 可用；新版本會清放行、審查退回與排隊器結果，並叫醒 `REVIEW_THREADS`）·
  `approve {commit,actor}` 放行（只有 `reviewing`；版本必須等於送審的（前綴比對，≥7 碼）；放行的人不能是領卡的人）·
  `reject {reason,actor}` 審查退回（`reviewing`／`selftesting`／`batching`；清放行、叫醒負責串）·
  `revoke` 撤回放行（`selftesting`／`batching` 回 `reviewing`，保留送審版本）·
  `retest {actor}` 重測（只有被排隊器退回含暫停的卡；`retest` 加一、清排隊器結果、放行保留，回 `selftesting`；被審查退回的 409）·
  `PATCH /api/cards/<id> {"status":"open"}` 還卡（`developing`／`reviewing`／`rejected`；清負責人與送審放行結果，分支保留）·
  `{"status":"dropped"}` 放棄（除已合併外任何階段）；純文件卡直推 main 後，從沒送審過（`submitted_commit` 與 `approved_commit` 都空、stage 是 `new`／`developing`，有沒有分支名不管）可用 `PATCH … {"status":"merged","merged_commit":"<40 碼十六進位>"}` 收 merged，送審過的卡照舊 409 由排隊器收。`merged`、`dropped` 是結局，任何動作都 409。
- **放棄理由（`discard_reason`）的限制**：看板收到放棄時會檢查理由（worker.js `reasonProblem`），理由裡出現「父卡」、「等…合併」（「等」後 8 字內接「合併」）或「等待」就整個退回（HTTP 400）——這是給「還在等接手卡」的卡擋的，那種要帶 `superseded_by`；理由也不能少於 10 字、不能只有英數卡號。寫「已被 X 取代」本身不會被擋，被擋的是句子裡剛好夾了這幾個字（例：「X 取代，等 X 合併」「父卡已改」），換個說法即可（例：「已由 FH-LAYOUT-B-X 取代，X 已進 main」）。帶 `superseded_by` 的放棄還會經排隊器查驗：舊分支有改動不在 main、也不在接手卡裡就彈回；要明確丟棄那些改動就只帶 `discard_reason`（一律放棄，缺的檔另發通知）。
- **排隊器該管哪些分支與放行，由它定時來拉** `GET /api/queue/desired`（`Authorization: Bearer $HOOK_TOKEN` 或 `$READ_TOKEN`）：回所有「已領、未合併、未放棄」的卡 `[{"branch","parent"?,"approved_sha"?,"retest"}]`；`parent` 是父卡的分支（父卡已合併就省略），`approved_sha` 只在已放行時有。出錯一律回非 200，不會回空清單。**帶 `If-None-Match`（或 `?rev=`）時，版本沒變回 304**（只讀 `meta.rev` 一列），見 `docs/CARD_FLOW.md` 的「條件式讀取」；`/api/cards`、`/api/stats`、`/api/workflow`、`/api/perf` 同樣。升級要跑 `migrate_016.sql`（加 `rev` 與觸發器）。
- **結果由排隊器推回來** `POST /hooks/queue`（`Authorization: Bearer $HOOK_TOKEN`），body `{"events":[{"id","kind","branch","commit","approved_sha","retest","detail","from","to","failed_items"}]}`。依 branch 對到卡後：**過期回報不算數**——卡片沒放行或已放棄，或事件的 `approved_sha`／`retest` 跟卡片現在的不符，一律丟掉（回 200，`stale` 計數，不改卡）；以事件編號去重。有效事件更新 `phase`（取 `state`／`to`，沒有就依 kind：`pushed→pending`、`tested_green→selftest_green`、`tested_red／rejected／conflict→rejected`、`queued`、`merged`、`halted→halted`）與 `last_result`（kind、commit、detail、from、to、failed_items；`GET /api/cards/<id>` 與 `/tests` 回它）。`superseded`（內容變了）清掉送審、放行與結果，回 `developing`。`parent_blocked`（父卡擋住）只註記。
- **父卡資訊**：`GET /api/cards` 與單卡讀取，有父卡的卡多帶 `parent_stage`（父卡現在的階段，不存在回 `missing`）、`waiting_parent`（父卡還沒合併＝子卡就算放行也要等）、`parent_blocked`（父卡被放棄或不存在，需改接）。父卡被放棄時，已領的子卡會通知管理者改它的父卡；改父卡用 `PATCH parent`（可改成別張卡或清空，放行保留；拒絕自己、不存在、已放棄、循環）。網頁看板的子卡會顯示父卡是誰、是否在等父卡。
- **通知**（攢 `WAKE_BATCH_S`，預設 120 秒，同一對象合成一則，每小時最多 `WAKE_MAX_PER_HOUR` 次，失敗保留重送；沒設 `ROUTINE_ID`／`ROUTINE_KEY` 就靜默略過）：送審→`REVIEW_THREADS`；審查退回、被排隊器退回（測試紅、撞檔）、內容變了→領卡的串；暫停、父卡擋住、排隊器自己出問題、卡住太久（開發中／審查中／退回超過 `STUCK_HOURS`，預設 6 小時，有新動靜前不重複）→`ADMIN_THREADS`。合併不通知。cron 每分鐘檢查一次。

## API
**角色不驗證**：所有串共用 `TOKEN`，`actor` 是自報的，「放行的人不能是領卡的人」只比對字串；要真正防冒用得每個角色一把權杖，目前不做。

讀取要 `TOKEN` 或 `READ_TOKEN`，寫入要 `TOKEN`（`Authorization: Bearer …`，常數時間比對）。看板網頁是靜態的：打開後輸入一次讀取權杖，或開 `https://<你的網址>/#t=<讀取權杖>`（`#` 後面不會送到伺服器），權杖記在瀏覽器並從網址列移除。`READ_TOKEN` 只能讀，適合手機只看不改。
```sh
B=https://<你的網址>
curl -H "authorization: Bearer $READ_TOKEN" "$B/api/cards?status=open"       # 列卡（依優先序，數字小先）
curl -X POST $B/api/cards  -H "authorization: Bearer $TOKEN" -d '{"id":"UI-01","title":"…","area":"ui","priority":10,"parent":null}'
curl -X POST $B/api/claim  -H "authorization: Bearer $TOKEN" -d '{"owner":"worker-1","owner_thread":"…","area":"ui"}'   # 依優先序搶第一張；也可帶 "id" 指定；回傳的 branch 就是分支名
curl -X PATCH $B/api/cards/UI-01 -H "authorization: Bearer $TOKEN" -d '{"status":"open"}'   # 還卡；{"status":"dropped"} 放棄
curl -X POST $B/api/import -H "authorization: Bearer $TOKEN" -d '{"cards":[{"id":"…","title":"…"}]}'   # 已存在的 id 略過
```
認領是單句 `UPDATE … WHERE status='open'`，同一張卡只會有一條串成功，其他回 409。

## 部署（只做一次，在你的電腦或 Cloudflare 網頁）
1. `npm i -g wrangler && wrangler login`
2. `wrangler d1 create task-board`，把印出的 database_id 填進本機的 `wrangler.local.toml`（由 `wrangler.toml` 複製，不要提交）
3. `wrangler d1 execute task-board --remote --file=schema.sql`
4. 機密全用 `wrangler secret put`（自己想長亂碼，不要貼進聊天）：`TOKEN`（寫入）、`READ_TOKEN`（只讀，選配）、`HOOK_TOKEN`（排隊器用）、`ROUTINE_KEY`（叫醒用，選配）。設定（非機密）：`BRANCH_PREFIX`、`ROUTINE_ID`、`WAKE_BATCH_S`、`WAKE_MAX_PER_HOUR`、`REVIEW_THREADS`（送審時要叫醒的審查串 id，逗號分隔）、`ADMIN_THREADS`（卡住提醒對象）、`STUCK_HOURS`。串 id 屬於各專案私有設定，放本機的 `wrangler.local.toml`，不提交。
5. `wrangler deploy`，網址就是看板。

- **串號轉址（BD-07）**：`POST /api/redirect {from,to,actor}`（寫入權杖）登記「舊串→新串」，同時把未結案（open／claimed／waiting）卡片的 `owner_thread` 改成最終的新串；`GET /api/redirect` 列出。信箱 `outbox/claim` 領信時沿轉址鏈解析收件串（最多 10 跳，繞圈停在環前；登記時會繞圈直接 409），環境變數 `REVIEW_THREADS`／`ADMIN_THREADS` 裡的舊串號與舊信也經過同一個解析。重開串時只要打一次 redirect。升級要跑 `migrate_018.sql`。

- **清理與額度防呆（BD-04）**：`hook_seen`（排隊器事件去重）記 `at`，每 10 分鐘的整理刪 7 天前的（7 天內重送仍去重）；資料庫額度（讀取／寫入列數）用完時，所有端點回 **503 `{"error":"d1_quota"}`**（帶 `retry-after`），不再讓 Cloudflare 回 1101。升級要跑 `migrate_017.sql`。

**`POST /api/loop-reset`（寫入權杖＋actor，可帶 note）**：結束排隊器進行中的背景二分、對最新 main 重跑 gate，等同在開發機下 `jet loop-reset`，但不用碰開發機（開發機的自動模式分類器會擋這類指令）。看板存成 meta `loop_reset{id,at,actor,note}`，排隊器拉清單（`with=drop_checks`）時帶回，每個 id 只套一次；套用時清二分狀態與 `loop_tested`、停掉還在跑的探測，留 audit 與 `loop_reset` 事件；沒有進行中的二分就不動。

**測試單（JET-JOBS，`migrate_021.sql`；`accepted` 狀態不另建表、不用新 migration，`test_jobs.status` 是自由文字欄位）**：`POST /api/jobs {actor,branch|commit,cmd,cores,est_s,max_s?,prio?,capture?,tail?,artifacts?,env?,note?,notify_thread?}`（寫入權杖）送單、`GET /api/jobs[?status=]`、`GET /api/jobs/<id>`（讀取權杖）、`POST /api/jobs/<id>/cancel`；排隊器 `GET /api/queue/jobs` 只領 `queued`（排序與上限 50 不變；排隊器已收進本地佇列的單回報 `accepted` 後就離開這份清單，不再佔住領單窗），啟動重收時帶 `?include_accepted=1` 再補一批 `accepted`（每頁上限 50，與 queued 合併照 `created_at` 排序，回應多帶 `status` 欄位與 `next_accepted_after`；超過 50 張照它帶 `&accepted_after=<created_at>:<單號>` 翻下一頁，到底給 null）；`POST /hooks/jobs {id,status,ran_sha?,result?}`（HOOK_TOKEN）回報，狀態流 `queued→accepted→running→結束` 或 `queued→running`，`accepted` 可取消（cancel 的狀態白名單含 `accepted`）。`GET /api/jobs[?status=]` 與進度頁照實顯示 `accepted`（進度頁寫「已收等核」）。D1 估算：每請求查詢次數不變（領單一次 GET、`accepted` 回報一筆 1 列 UPDATE），寫入每單多 1 列（每日 N 單約多 N 列，不含回報失敗的重送），讀取只在啟動重收期間多 accepted 那批（≤50 列）、收齊後不再帶。跑完叫醒 `notify_thread`（`job_done`）。規格 `docs/JOBS.md`。

**測試單翻頁（`GET /api/jobs`）**：參數 `since=<毫秒>`、`before=<毫秒>` 照 `created_at` 篩（`test_jobs.created_at` 存秒，端點內換算；索引 `test_jobs_created`），`limit` 上限仍 200；`fields=summary` 只回小欄位 `id, branch, commit, commit_sha, actor, status, created_at, started_at, finished_at, ran_sha, note`（不帶 `spec`/`result` 大欄位；`note` 是小欄位，沿用判斷靠它先篩再抓明細）。有帶新參數時回應是 `{"jobs":[…], "next_before":<毫秒|null>}`：`next_before` 未到底給下一頁的 `before`，到底給 null；同一秒的單切到頁界時 `next_before` 是「毫秒:單號」組合游標（依 `created_at DESC, id DESC` 續翻，不漏不重）。**沒帶新參數時回應與舊版完全相同（直接回陣列）**，既有客戶端不用改。

**逐項結果（`item_results`，`migrate_022.sql`）**：欄位 `item`（工作名，沒有就空）, `result_name`（報告 RESULT 名，留給人看）, `dep_key, branch, commit_sha, status(pass|fail), source(bg_gate|selftest|presubmit), job_id, created_at`（毫秒）；索引 `created_at`、`item`。`POST /api/item-results {items:[…]}`（每次最多 1000 筆，HOOK_TOKEN，排隊器在背景整輪與合 main 前自測跑完一輪後一次送一批；送失敗只印一行，不影響判定）寫入，`GET /api/item-results?since=&before=&item=&status=&source=&limit=`（讀取權杖，同翻頁法）讀回。保留至少 14 天：超過的由排程整理（`housekeeping`）定期刪除。

**`GET /api/workflow` 的 `loop`：`state=running`（背景測試跑一輪中）時 `last_result`／`last_run_at` 一律是 null（上一輪是別的 commit，不能當現在 main 的結果），上一輪的結果放 `previous_result`／`previous_run_at`，正在測的 commit 是 `running_sha`。看板網頁與通知都照這個讀。**

**升級與部署一律用 `board/deploy.sh`**（`bash deploy.sh`）：讀 `meta.schema_version`，依序補跑還沒跑過的 `migrate_NNN.sql`（每支跑完記版本）→ `wrangler deploy` → 印出 Version ID → 打一次 `/api/workflow` 驗證（要設 `BOARD_URL`、`READ_TOKEN`，沒設會明講跳過）。**查詢失敗或輸出解析不了一律非零退出，不寫入、不部署**（絕不把正式庫誤判成空的）；全新空資料庫要明確加 `--init` 才會跑 `schema.sql` 建表，沒加就拒絕；第一次用在「手動跑過 migration、還沒有 schema_version」的舊資料庫時，要用 `--baseline <N>` 指定它現在跑到第幾支（例如 `--baseline 14`），不帶會拒絕，採用 baseline 時會立刻寫進 `meta`；`--dry-run` 只列出會跑哪些、不寫。**目前正式庫的實況要由部署串確認後才決定 baseline**：前幾批是手動跑的（015、016，接著 018），017 還沒跑，所以版本不是單純一個數字——第一次用 `deploy.sh` 前，部署串先手動補跑 017 與 019，再用 `--baseline 19`。新增 migration 時 `schema.sql` 末尾的 `schema_version` 要同步改成最大編號（有測試守著）。測試：`cd board && npm test`（Node 22，不需安裝套件）。

**寫程式的注意：條件式寫入不要用 `meta.changes` 判斷有沒有改到，要用 `RETURNING` 的列數**（`UPDATE … RETURNING id` 再數 `.all().results.length`）。`rev` 觸發器會讓 D1 回報的 `changes` 把觸發器改的列也算進去（一次更新變成 2），拿它判斷會把贏家當成輸家。測試用的假 D1（`test/faked1.mjs`）已照這個行為算，漏掉會立刻紅。

## 讀取量（D1 `rows_read`）

看板被輪詢，所以成本要看「每次輪詢讀幾列」，不是看卡有幾張。每次看板改版前後都要量一次、把前十名貼在這裡：

```sh
npx wrangler d1 insights task-board --remote --sort-type sum --sort-by reads --limit 10   # 依讀取列數排序的前十名查詢
```

判讀：看「讀取列數合計」與「執行次數」兩欄，`列數 ÷ 次數` 太大的是缺索引或掃全表（用 `EXPLAIN QUERY PLAN` 確認）；次數多的是被輪詢的端點。閒置時每次輪詢應該只讀 1 列（`meta.rev`，BD-03），讀取量跟「變動次數」成正比。

| 日期 | 版本 | 前十名查詢與讀取列數 | 一天合計 | 備註 |
| --- | --- | --- | --- | --- |
| 2026-11-24（BD-01／03 與 11-24 修補上線前） | 上線前 | 全天 1,134,523 列 | 1,134,523 | 部署串量 |
| 2026-11-24 22:45 UTC（上線後立刻量） | 4f179d76 | 最大三項仍是退回 LIKE、claimed 掃描、outbox 計數 | 1,126,603 | **不能當成效果**：`d1 insights` 最小是近 1 天滾動視窗，仍混著部署前的讀取 |
| 2026-11-25 22:00 UTC 前後（視窗全是新版，舊資料已滑出） | 4f179d76 | 前 40 名合計讀 859,076 列、執行 56,852 次。前七名（讀取列數／次數，括號是平均每次列數）：① `SELECT * FROM cards WHERE dropping_at IS NOT NULL AND status!='dropped'` 167,860／1,917（87）；② `status='claimed' ORDER BY priority,created_at` 128,719／1,739（74）；③ `SELECT status,count(*) … WHERE status IN ('merged','dropped') GROUP BY status` 107,253／263（407，單次最貴）；④ cards 的 open／claimed／waiting 或 dropping 條件查詢 77,044／361（213），同形另一條 37,872／253（149）；⑤ `DELETE FROM outbox WHERE sent_at …` 56,793／125（454）；⑥ `INSERT INTO meta('workflow')` 40,310／20,155（每次 2，但次數多）；⑦ `SELECT * FROM cards ORDER BY priority,created_at`（全表）37,720／35（1,077） | 859,076（前 40 名） | 部署串量。上線前 1,134,523 是全天總數、這次只加總前 40 名，所以降幅 ≥24% 是保守估計。還是大的：①②是被輪詢的整張卡掃描（卡數成長就跟著長）、③是統計掃已結案的卡（每次 407 列）、⑤outbox 清理每次掃 454 列，後續可考慮加索引或快取。`do_board_deploy.sh` 的 insights 選項可印前 40 名 |

## 信箱（收信端自己來領）

看板不主動叫醒任何人（打外部排程任務的 routine fire 預設關閉，要開才設 `FIRE_ENABLED=1`；失敗原因看 `fire_log`）。通知產生後立刻進信箱，由收信端（例如傳令串）定時來領：

- `POST /api/outbox/claim {actor}`（TOKEN）：回 `{messages:[{to_thread, ids, kinds, card_ids, created_at, text}]}`，每個收件串一則、已合併；`text` 含哪張卡、發生什麼、原因與紅項、下一步。領過的標記時間，5 分鐘內不重給；沒有收件串的（沒填負責串）改給 `ADMIN_THREADS` 第一個。
- `POST /api/outbox/ack {actor, ids}`（TOKEN）：ids 用 claim 回傳的 `ids`（全部攤平）；ack 過的不再給，沒 ack 的 5 分鐘後會再給一次。
- `GET /api/outbox/signal`（**不用權杖**，公開唯讀）：只回 `{pending, latest_id}`（未送信數與最新信 id），不含信件內容、收件人、卡號；isolate 記憶體內快取 5 秒（5 秒內同一 isolate 的請求不查資料庫，isolate 之間不共用，所以每個 isolate 最多每 5 秒讀一次；Cloudflare 不會依 cache-control 快取 Worker 動態回應，標頭只是給瀏覽器的提示）；單一聚合查詢只走未送信的部分索引。給收信端（傳令串）用 watch_url 訂閱：數字有變就醒來 claim 收信，不必定時輪詢。

## /hooks/queue 的批次處理

一個請求最多處理 200 筆事件（超過的回 `remaining`，對方用 `processed` 之後的接著送）；回 `{ok, applied, unmatched, duplicate, stale, processed, remaining}`。處理方式：先用幾次查詢預載已見過的事件編號與牽涉的卡，在記憶體裡依序處理，寫入收成語句用 D1 batch 一次送出（每個事件的語句整組同進同出）。事件編號去重，整批重送不會重複寫；一批 50 筆約個位數次 D1 往返。

### 發信端限額（claim 參數與 release）

發信端有每小時訊息上限時，用這些參數避免洗版、被限額就不丟信：
- `POST /api/outbox/claim {actor, min_gap_s?, max_messages?}`：`min_gap_s`＝同一收件串兩則之間至少隔幾秒（剛發過的先攢著，下次一起發）；`max_messages`＝這次最多給幾個收件串。沒輪到的不是丟掉，領取標記會放掉，下一次 claim 立刻再給。
- 同一收件串、同一張卡的通知只送最新一則（舊的在 claim 時直接標成已送）；同一輪同一收件串本來就合成一則。
- `POST /api/outbox/release {actor, ids, hold_s?}`：發信失敗（例如被限額）時把領走的信放回去，不 ack；`hold_s` 秒內不再給（預設 0，最多 300）。
- 只給看板看的事件（開始自測、開始批測、tested_green 等）本來就不進信箱，只更新卡片階段。

## 串名冊與閒置看門狗（JET-17）
- **串名冊**：全專案唯一一份，總指揮維護，雲端串整份 `POST /api/roster {actor, roster:{commander, reviewers:[{name,thread,letters,role?}], devs:[{name,thread,areas?}], others, messengers}}`（寫入權杖）推上來，`GET /api/roster` 讀回（沒有時是 `null`）。審查串清單（送審通知、閒置通知）以名冊為準；沒有名冊時退回環境變數 `REVIEW_THREADS`（目前正式環境沒有設）。`areas`（開發串可選）：它負責的卡片區域（陣列或逗號字串），看門狗只會推薦兩種卡給開發串：owner_thread 就是它的卡，或 owner_thread 空白且區域在 areas 裡的卡；`JET-*`（排隊器卡）永遠不推給遊戲開發串，沒填 areas 就不推空白名下的卡。`letters`：`A-E`、`F-N`、`O-Z` 或 `*`（補位）；卡號首字母決定歸誰審。
- **閒置看門狗**（cron 每 5 分鐘，需要名冊）：①送審 15 分鐘沒人審 → 叫該卡首字母對應的審查串（`watchdog_review`）、30 分鐘 → 再叫補位審查（letters＝`*`），同一送審版本各只叫一次；②開發串手上沒有在做的卡（developing／rejected）且閒置 45 分鐘～2 小時 → 叫它開工並附下一張可領的卡號（`watchdog_dev`，同一串最多 30 分鐘一次，兩個閒置的開發串不會拿到同一張）；看板沒有可領的卡 → 叫總指揮補卡（`watchdog_nocard`）；閒置超過 2 小時的串不叫醒，改通知總指揮換串（`watchdog_replace`，每段閒置一次）。
- **解除 main 紅**：`POST /api/main-red-ack {actor,note?}`（寫入權杖）收掉看板上的紅燈提示，並讓 `GET /api/queue/desired?with=drop_checks` 多帶 `main_red_ack{id,at,actor,main_sha,note}`；排隊器每個 id 只套一次（等同 `jet main-red-ack`）。
