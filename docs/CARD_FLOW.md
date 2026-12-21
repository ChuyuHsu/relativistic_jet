# 卡片狀態流轉（完整規格）

> 這份是看板（board/）與排隊器（jet/）之間「一張卡從開到合併」的唯一依據。
> 兩邊的實作、測試、文件都以這份為準；要改行為先改這份。
>
> 前提：這份描述的是排隊器設定成「先審後測」＋「外部來源」（見 DESIGN.md 第 3 節的兩種模式）、並搭配看板使用時的行為。排隊器設成「不分先後」或不接看板時，不適用這份。

## 1. 角色

| 角色 | 能做的動作 |
| --- | --- |
| 管理者 | 發卡、設父卡與先後、放棄卡、強制收回卡、重測 |
| 開發者 | 領卡、還卡、送審、放棄自己的卡 |
| 審查者 | 放行、退回、撤回放行、重測 |
| 排隊器 | 回報測試與合併的每一步 |
| 看板的定時器 | 卡住太久時提醒管理者 |

每張卡對應一條分支，分支名在領卡時由看板給定，之後不變。

## 2. 八個狀態

| 代號 | 顯示 | 意思 |
| --- | --- | --- |
| `new` | 剛開卡 | 發了卡，沒人領 |
| `developing` | 開發中 | 有人領了，還沒送審（或送審後內容又變了） |
| `reviewing` | 審查中 | 已送審某個版本，等審查者 |
| `selftesting` | 審查通過自測中 | 已放行；排隊器在等空槽、等父卡、或正在自測 |
| `batching` | 自測完畢批測中 | 自測綠；在排隊或正在批測 |
| `merged` | 已合併 | 進了主線（結局） |
| `rejected` | 退回 | 審查不過、自測紅、批測紅、撞檔，附原因 |
| `dropped` | 放棄 | 不做了（結局） |

## 3. 卡片上存什麼

看板只存事實，狀態是從事實算出來的，不另外存一份：

- **列表端點（BD-02）**：`GET /api/cards` 預設只回進行中的卡（`open`／`claimed`／`waiting` 與放棄待查）；`?all=1` 回全部，`?stage=a,b` 指名階段（含 `merged`、`dropped`），`?status=` 照舊。`GET /api/stats` 回 `{stages:{<階段>:張數}, total}`。排隊器只用 `/api/queue/desired`，不受影響。
- `status`：`open`／`claimed`／`merged`（已進 main；排隊器的 `merged` 事件寫入，輪詢掃不到）／`dropped`
- `owner`：誰領的
- `branch`、`parent`（父卡）
- `submitted_sha`：送審的版本
- `approved_sha`：放行的版本（一定等於當時的 `submitted_sha`）
- `review_reject`：審查退回的原因（有值表示被審查退回）
- `retest`：重測計數（每按一次重測加一）
- `queue`：排隊器對「目前這次放行」最後回報的階段、原因、紅項

### 狀態怎麼算（由上往下，先符合的算數）

1. `status` 是 `dropped` → `dropped`
2. 排隊器回報過這條分支已合併 → `merged`
3. `status` 是 `open` → `new`
4. `review_reject` 有值 → `rejected`
5. 沒有 `submitted_sha` → `developing`
6. 沒有 `approved_sha` → `reviewing`
7. `queue` 的階段是退回、撞檔或暫停 → `rejected`
8. `queue` 的階段是自測綠、排隊或批測中 → `batching`
9. 其他（排隊器還沒回報、等空槽、等父卡、自測中）→ `selftesting`

## 4. 完整轉移表

沒列在某個狀態底下的動作，看板一律拒絕（回 409 並說明現在是什麼狀態）。同一個動作重複送，結果一樣，不算錯。

### `new` 剛開卡

| 事件 | 誰 | 結果 | 附帶動作 |
| --- | --- | --- | --- |
| 領卡 | 開發者 | `developing` | 記 `owner`；給定 `branch` |
| 放棄 | 管理者 | `dropped` | |

### `developing` 開發中

| 事件 | 誰 | 結果 | 附帶動作 |
| --- | --- | --- | --- |
| 送審（帶版本） | 開發者 | `reviewing` | 記 `submitted_sha`；通知審查者 |
| 還卡 | 開發者、管理者 | `new` | 清 `owner`；分支名保留 |
| 放棄 | 開發者、管理者 | `dropped` | |
| 太久沒動 | 定時器 | 不變 | 提醒管理者 |

### `reviewing` 審查中

| 事件 | 誰 | 結果 | 附帶動作 |
| --- | --- | --- | --- |
| 放行（帶版本） | 審查者 | `selftesting` | 版本必須等於 `submitted_sha`，否則拒絕；放行的人不能是領卡的人；記 `approved_sha`，清空 `queue` |
| 退回（帶原因） | 審查者 | `rejected` | 記 `review_reject`；通知開發者 |
| 再送審（新版本） | 開發者 | `reviewing` | 更新 `submitted_sha` |
| 還卡 | 開發者、管理者 | `new` | 清 `owner`、`submitted_sha` |
| 放棄 | 開發者、管理者 | `dropped` | |
| 太久沒審 | 定時器 | 不變 | 提醒管理者 |

### `selftesting` 審查通過自測中

| 事件 | 誰 | 結果 | 附帶動作 |
| --- | --- | --- | --- |
| 自測綠 | 排隊器 | `batching` | |
| 自測紅或逾時 | 排隊器 | `rejected` | 記原因與紅項；通知開發者 |
| 跟主線撞檔 | 排隊器 | `rejected` | 記撞哪些檔；通知開發者 |
| 內容變了 | 排隊器 | `developing` | 清 `submitted_sha`、`approved_sha`、`queue`；通知開發者要重新送審 |
| 父卡擋住（父卡被放棄或不存在） | 排隊器 | 不變 | 通知管理者 |
| 撤回放行 | 審查者 | `reviewing` | 清 `approved_sha`、`queue` |
| 退回（帶原因） | 審查者 | `rejected` | 清 `approved_sha`；記 `review_reject` |
| 再送審（新版本） | 開發者 | `reviewing` | 更新 `submitted_sha`；清 `approved_sha`、`queue` |
| 放棄 | 開發者、管理者 | `dropped` | |

### `batching` 自測完畢批測中

| 事件 | 誰 | 結果 | 附帶動作 |
| --- | --- | --- | --- |
| 合併 | 排隊器 | `merged` | |
| 批測找出是它紅 | 排隊器 | `rejected` | 記原因與紅項；通知開發者 |
| 跟主線撞檔 | 排隊器 | `rejected` | 通知開發者 |
| 沒輪到、同批別人紅、父卡是兇手 | 排隊器 | 不變 | |
| 內容變了 | 排隊器 | `developing` | 同上 |
| 撤回放行 | 審查者 | `reviewing` | 清 `approved_sha`、`queue` |
| 退回（帶原因） | 審查者 | `rejected` | 清 `approved_sha`；記 `review_reject` |
| 再送審（新版本） | 開發者 | `reviewing` | 更新 `submitted_sha`；清 `approved_sha`、`queue` |
| 放棄 | 開發者、管理者 | `dropped` | |

### `rejected` 退回

| 事件 | 誰 | 結果 | 附帶動作 |
| --- | --- | --- | --- |
| 改好再送審（新版本） | 開發者 | `reviewing` | 更新 `submitted_sha`；清 `approved_sha`、`review_reject`、`queue` |
| 重測（內容不改） | 審查者、管理者 | `selftesting` | 只有被排隊器退回時可用；`retest` 加一、清 `queue`；放行保留 |
| 只是重新接到最新主線、內容沒變 | 排隊器 | `selftesting` | 只有被排隊器退回時會發生；放行保留，不用重審 |
| 還卡 | 開發者、管理者 | `new` | 清 `owner`、送審與放行紀錄 |
| 放棄 | 開發者、管理者 | `dropped` | |
| 太久沒動 | 定時器 | 不變 | 提醒管理者 |

同一個版本在批測被找出是它紅兩次，排隊器會暫停它：仍顯示 `rejected`，並標明「已暫停」。要再跑只能送新版本或按重測。

### `merged` 已合併、`dropped` 放棄

結局。任何動作都拒絕。合併後想改，另開一張卡。

### `dropping` 放棄待查（放棄防呆）

放棄任何一張卡前，都要先確認沒有改動被漏掉（沒領的卡、沒送審的卡也一樣：遠端可能已經有 `dev/<卡號小寫>` 分支）：

**放棄的端點**：沒有 `/drop`（打了回 404）。放棄走 `PATCH /api/cards/<卡號>`，body `{"status":"dropped","actor":"…","superseded_by":"<接手卡>"}` 或 `{"status":"dropped","actor":"…","discard_reason":"…"}`。回應 200 的卡是 `dropping`（放棄待查），不是已放棄，要等排隊器回 `drop_checked` 才結案。查驗不通過時卡回原階段、`superseded_by` 與 `discard_reason` 會被清掉，要重送。
- **唯一例外（開錯卡用）**：建卡的人（`actor` 相同）在卡還是 `new`、建卡後 10 分鐘內放棄 → 直接 `dropped`。
- 其餘一律：放棄請求必須帶 `superseded_by`（由哪張未放棄的另一張卡接手）或 `discard_reason`（真的不要了的原因，非空白），都沒帶回 400。帶了之後卡進 `dropping`（不算已放棄；清單上不再給排隊器測或合，改列在 `drop_checks`；沒人領的卡也不能再被領走；`branch` 欄空時用 `dev/<卡號小寫>` 當分支名送查，分支不存在排隊器回 `unmerged:false` 自然放行）。待查中的卡只能等結果，改任何欄位與其他動作一律 409（重送同一個放棄請求回 200）。`drop_checks` 每筆帶 `dropping_at`，事件若原樣帶回就比對；沒帶時比 `target`（等於現在接手卡的分支，或接手分支還不存在時排隊器回的 `main`）。對不上，就是上一輪晚到的，丟掉。
- 排隊器查完回 `drop_checked` 事件（第 7 節）。帶 `superseded_by` 的：沒有不在 main 的改動、或接手的卡全都涵蓋（`covered`）才轉 `dropped`；否則放棄不成立，卡回到原階段，通知負責串與管理者（附缺的檔）。只帶 `discard_reason` 的：一律轉 `dropped`；有不在 main 的改動時另發通知給管理者（卡號、原因、缺的檔數），事後看一眼。
- 卡片回傳 `dropped:{superseded_by, discard_reason, unmerged, checked_at}`（`dropping`、`dropped` 時才有）。
- 只帶 `discard_reason`（沒帶 `superseded_by`）時，理由至少 10 個字、不能只是卡號，要寫被哪張取代、哪個提交已在 main、或哪項定案撤掉；父卡放棄不是理由，看板也不會因父卡放棄而連帶放棄子卡（只通知管理者、子卡被擋）。已放棄的卡只允許 `PATCH {actor, discard_reason}` 補寫理由這一欄（同樣檢查），其他欄位與狀態仍是 409。
- **等待父卡**（`waiting_parent`，儲存值 `status=waiting`）：放棄帶 `superseded_by`、排隊器查驗通過，但接手卡還沒進 main（也沒被放棄）時，卡不算放棄，改進「等待父卡」；不進排隊清單、不能改。接手卡的 `merged` 事件進來時自動轉 `dropped`（結案）並通知負責串與管理者（`waiting_done`）；接手卡若被放棄，通知管理者（`parent_blocked`）要改接。放棄列表只放真的結案的卡：`discard_reason` 含「父卡」「等…合併」「等待」一律 400，請改帶 `superseded_by`。

## 5. 四條一定要守的規則

1. **放行跟著版本走。** 放行記的是「這個版本」。分支出現內容不同的新版本，放行自動失效，卡片回到開發中。只是重新接到最新主線、內容沒變的，放行繼續有效。內容有沒有變，由排隊器用內容指紋判斷，看板不判斷。
2. **過期的回報不算數。** 排隊器每筆回報都帶「它是依哪一次放行算的」（`approved_sha`）和重測計數。看板只接受跟卡片現在的放行、現在的重測計數相符的回報，其餘丟掉。這樣舊版本晚到的「退回」不會把已經重新送審的卡打回去。
3. **推上主線前再確認一次。** 排隊器在把一批推上主線之前，重新向看板拉一次清單。這一批裡只要有一條已被撤回、放棄或內容變了，這次結果就不推：能改推「不含它的最大綠點」就推那個，不能就整批重排。已經合併的不回頭，晚到的撤回會被看板拒絕。
4. **拉不到看板時，只測不合。** 推主線前那一次重拉必須成功，失敗就不推、下一輪再試；自測和批測照上一次的清單繼續。另外清單超過設定的時間（預設 10 分鐘）沒更新成功時，連新的批測也不開，等看板恢復。

## 6. 看板給排隊器的清單

排隊器定時拉。每筆是一張「已領、未合併、未放棄」的卡：

| 欄位 | 意思 |
| --- | --- |
| `branch` | 分支名 |
| `parent` | 父卡的分支名（沒有就省略；父卡已合併也省略） |
| `parent_status` | 父卡不在這份清單上時才有：`open`（父卡還沒人領或被還卡）或 `dropped`（父卡被放棄） |
| `approved_sha` | 放行的版本（沒放行就省略） |
| `retest` | 重測計數 |

另有放棄待查的卡：`GET /api/queue/desired?with=drop_checks` 回 `{cards:[…上表…], drop_checks:[{card, branch, superseded_by_branch|null}]}`（不帶 `with` 仍回純陣列，放棄待查的卡不在裡面）。

排隊器只管清單上的分支；只有帶 `approved_sha` 的才會自測。`retest` 比上次看到的大，就把這條分支的退回與暫停清掉，從待自測重來。

### 條件式讀取：版本號 `rev` 與 304（BD-03，給排隊器 JET-04 用）

- 看板在 `meta` 存一筆 `rev`（整數字串）。資料庫觸發器在 `cards` 新增／修改／刪除、`meta` 裡 `rev` 以外的鍵變動、`loop_perf` 新增時把它加一，所以不管哪條寫入路徑都不會漏。
- 這幾個 GET 端點的 200 回應帶 `etag: W/"<rev>"` 與 `cache-control: no-cache`：`/api/queue/desired`（含 `?with=drop_checks`）、`/api/cards`、`/api/stats`、`/api/workflow`、`/api/perf`。
- 輪詢時帶上次拿到的 etag（`If-None-Match`），或網址加 `?rev=<上次的版本號>`：版本沒變回 **304、空 body**，看板只讀 `rev` 一列；版本變了回 200 與新 etag。權杖照樣先驗，沒權杖或權杖錯一律 401（不能靠 304 探測）。
- etag 用的是「產生答案之前」讀到的版本，產生中途有寫入只會讓下一次多拉一次，不會拿到舊資料。
- 相容：舊版排隊器不帶 `If-None-Match`／`rev`，行為與以前完全一樣（多一個 etag 標頭）。看板還沒跑 `migrate_016.sql`（沒有 `rev`）時不帶 etag、照常回答。
- 排隊器建議做法：記住上次的 etag；收到 304 就沿用上次的清單、本輪不重算；收到 200 才更新。

## 7. 排隊器回報給看板的事件

每筆帶：分支、事件種類、分支當時的版本、依據的 `approved_sha`、`retest`、原因、紅項清單、時間、事件編號（看板用來去重）。

- 「依據的 `approved_sha`、`retest`」是這次測試**開跑時**的值，不是送出事件當下的值。
- 事件編號要跨資料庫重置仍唯一（帶資料庫建立時產生的識別碼）。
- 紅項：`rejected`、`tested_red`、`halted` 事件（自測與批測兇手都是）帶 `failed_items` 陣列，每項 `{item_id, status, summary}`（status 是 `fail` 或 `timeout`；逾時的 `item_id` 是「逾時」）；main 本來就紅的項目不列。人看的 `detail` 字串也有紅項摘要。每項的 `summary` 是失敗原因：報告 items[].summary 有寫就用它，沒寫就從測試記錄（all.log）抽該項失敗那幾行（找最後一個同行有失敗字眼的項目名，取 15 行；整份記錄沒提到就附最後 15 行），上限 1200 字（第 11 項起 200 字）；看板卡上摺疊顯示。
- 「合併」是既成事實：看板收到合併事件一律接受，不做過期比對。

| 事件 | 看板的 `queue` 階段 | 對應狀態 |
| --- | --- | --- |
| 開始等自測、等父卡、自測中 | 自測中 | `selftesting` |
| 自測綠、排隊、批測中 | 批測中 | `batching` |
| 自測紅、逾時、批測退回 | 退回（附紅項） | `rejected` |
| 撞檔 | 退回（附撞的檔） | `rejected` |
| 暫停（批測紅兩次） | 退回＋已暫停 | `rejected` |
| 內容變了 | 清空 | `developing` |
| 父卡擋住 | 自測中＋註記 | `selftesting` |
| 合併 | 已合併 | `merged` |

排隊器自己的問題（當機、暫停、機器異常）不是任何一張卡的事件，另外通知管理者，卡片狀態不動。

### `state_snapshot`（排隊器現況快照，BD-06）

進度事件有可能被看板當成過期丟掉（放行版本或重測次數對不上、事件先後顛倒），卡就會一直停在舊階段。排隊器定期（建議每 300 秒，JET-02）送一份「現況快照」，看板照它對帳：

```json
{"id": "<事件編號，不重複>", "kind": "state_snapshot", "at": <快照取樣的 unix 秒，可省略>,
 "branches": [{"branch": "dev/x", "state": "selftesting", "commit": "<分支現在的提交>", "approved_sha": "<排隊器手上的放行版本>", "retest": 0}]}
```

- `branches` 是排隊器管理中的每一條分支（最多 500 筆）；`state` 是排隊器的分支狀態名（與一般事件的 `state`／`to` 同一套，小寫英文與底線）。
- **對帳規則**（只看已認領、已放行、沒在放棄待查、`phase` 還不是 `merged` 的卡）：
  - 快照有這條分支，且 `approved_sha`（前綴比對）與 `retest` 都跟看板上的卡對得上、`state` 不同於卡的 `phase`、卡的 `phase_at` 不比快照的 `at` 新：照快照把 `phase` 改過去，記一則「快照對帳」事件；改成 `rejected` 通知領卡串、`halted` 通知管理者、`merged` 同時把 `status` 寫成 `merged`。
  - `approved_sha` 或 `retest` 對不上（卡已重新送審、重測）：不採用，不覆蓋。
  - 卡已放行超過 10 分鐘，快照裡卻沒有它：發一則 `queue_error` 給管理者，同一個放行版本只發一次。
- **快照必須與一般事件走同一條有序的送出佇列**，排在先前的 `merged` 等事件之後。否則分支合併後被刪、`merged` 事件還在待送批次裡，快照先到，就會對已放行超過 10 分鐘的卡誤發「不在快照裡」的 `queue_error`。
- 排隊器也會把**最近 2 小時內已合入**的分支列進 `branches`（`state` 是 `merged`），這樣看板的 `merged` 事件萬一沒送到或被當成過期丟掉，仍能靠快照對帳成已合併，不會被誤報「不在快照裡」。
- **等父卡、等空位的已放行分支也都要列在 `branches` 裡**（只要排隊器還在管它）；漏列就會被當成「不在快照裡」。
- 快照對帳改成 `merged` 時，與一般 `merged` 事件做一樣的事：等這張卡（當接手卡）的「等待父卡」卡自動結案並通知（`waiting_done`），接龍到底。
- 快照不改 `last_result`；送不出去不影響排隊器調度，下一份會補上。舊版排隊器不送快照，行為不變。

### `full_result`（每晚／發版前完整層的結果，NIGHT-02）

排隊器跑完一輪完整層後送一筆（不對應任何卡）：

```json
{"id": "<事件編號>", "kind": "full_result", "main_sha": "<跑的 main 提交>", "started_at": <unix 秒>, "finished_at": <unix 秒>,
 "total": 120, "red": [{"item": "<項目名>", "summary": "<失敗摘要，最多 800 字>"}], "timeouts": [{"item": "<逾時項名>", "summary": "…"}]}
```

- `main_sha`、`total`（數字）必填；`red`（也收 `failed_items`）與 `timeouts` 每筆都要有名字，沒名字整筆拒收（`stale`）。紅項、逾時項各最多 100 筆。全綠就送空陣列。
- 看板存最近 14 次（`nightly` 表，`migrate_019.sql`）。`GET /api/nightly`（READ／寫入權杖，帶 etag、304）回 `{latest, history}`，`latest` 沒有結果時是 `null`；每筆 `{at, main_sha, started_at, finished_at, total, red, timeouts}`。網頁頁首一行顯示最近一次。
- 兜底排程（NIGHT-03）讀這個端點；`at` 是看板收到的時間。

### `drop_checked`（放棄待查的結果）

`{kind:'drop_checked', card, branch, target, unmerged:true|false, covered:true|false, missing_count, missing_files:[…最多 20]}`。`unmerged` 是這條分支有沒有不在 main 的改動；`covered` 是接手的卡（`superseded_by_branch`）是否涵蓋。只對 `dropping` 的卡有效，其他情況當過期丟掉。

## 8. 誰會被通知

| 發生什麼 | 通知誰 |
| --- | --- |
| 卡片進審查中 | 審查者 |
| 退回（不論誰退的）、內容變了要重新送審 | 領卡的開發者 |
| 父卡擋住、卡片被暫停、卡住太久、排隊器自己出問題 | 管理者 |
| 合併 | 不通知，卡片自己顯示 |

通知會攢幾分鐘、同一個對象合成一則。

## 9. 父卡與子卡（堆疊）

卡片的 `parent` 表示「這張卡接在另一張還沒合併的卡後面」，可以一路接下去。子卡的分支從父卡的分支開出來。

- 子卡可以在父卡合併前就領、開發、送審、放行；也可以比父卡先被放行，但不會先合併。
- **審查**：只看子卡比父卡多出來的那一段。
- **自測**：疊在主線加整條父鏈上測。排隊器等父卡「已合併或也在隊伍裡」才測子卡；等的期間子卡停在審查通過自測中。
- **批測**：同一批裡父卡一定排在子卡前面；整條鏈可以在同一批合併。父卡不在最大綠點內，子卡就不在。
- **內容指紋只算子卡自己那一段**（相對於父卡的差異）。父卡改了內容、子卡重新接到新父卡上，只要子卡自己那一段沒變，放行繼續有效、不發「內容變了」；有變才回到開發中。
- 父卡被退回或內容變了：子卡回到待自測（看板上仍是審查通過自測中），父卡好了再測。
- 批測時兇手是父卡：子孫一起留到下一批，不算它們紅，不計入「批測紅兩次」。
- 父卡被放棄或不在清單上：子卡被擋住，通知管理者改父卡（管理者可以把 `parent` 改成別張卡或清空；改了之後放行保留，排隊器從待自測重來）。
- 父卡合併：子卡變成普通卡（清單上省略 `parent`），放行繼續有效。
- **父卡沒進主線，子卡絕不單獨進。** 清單上寫了 `parent` 的卡，只有在父卡已合併、或父卡在同一批排在它前面時才能合併。父卡的分支還沒推上來、父卡還沒人領、父卡被還卡：子卡一律等（不當成沒有父卡）。只有 `parent_status` 是 `dropped` 才發「父卡擋住」。
- **子卡必須接在父卡現在的版本上。** 父卡還沒合併時，父卡目前的版本必須是子卡的祖先；不是（父卡改版了、子卡還沒重新接上）就不測不合，子卡退回，原因寫「父卡已更新，請重新接到父卡上」，通知開發者。重新接上後自己那一段沒變，放行繼續有效。
- 不允許循環；父卡必須存在且不是已放棄的卡，否則看板拒絕設定。

## 9.5 提早撞檔檢查（還沒放行就查；`policy.early_conflict`，預設關）

原本只有放行之後（組批、別張卡合入後）才查撞檔，撞了退回——那時審查已經做完。開了這個開關：

- 清單上每張**還沒放行**的卡，只要分支頭或主線動了，排隊器就試合一次（跟退回用的是同一個判斷；只撞在 `compose.regen.paths` 裡的檔不算）。
- 沒有未合併的父卡：跟主線試合。有父卡、而且父卡現在的版本不在子卡裡：跟父卡現在的版本試合。父卡的版本已在子卡裡：不試（等父卡）。
- 撞了發一筆 `conflict_early`（帶 `base`、`files`、`count`）；之後不撞了發 `conflict_cleared`。同一個版本對同一個基準只發一次。
- **只通知，不改任何狀態**：不退回、不動放行、不動送審。看板收到後記在卡上、通知領卡的開發者；同一個版本還撞著時送審會被看板拒收（409），換了版本就照收。
- 已放行的卡不走這裡，照原本的「跟主線撞檔 → 退回」。
- 觀測：`jet status` 的 `early_conflicts`（目前撞著的分支與檔）。

## 9.6 舊放行沿用（放行後只有乾淨併 main；TOOL-MERGE-DAG，Opus High 12-19 19:30）

放行之後分支頭換了，合入守門（`_approved_sha_mismatch`、合入當下三方比、`_judge_approved`）照舊要「要合的版本＝放行版本」，**只有**下面三條都成立才沿用舊放行（`GitRepo.clean_merge_carry`）：

1. 放行版本是新頭的祖先；
2. 放行版本之後、不在 main 裡的每個新提交都是兩個父的 merge，其中一個父在 main 上（併的是 main，不是別張卡）；
3. 每個 merge 用 `git merge-tree --write-tree`（預設共同祖先、合併屬性取第一個父）重算，結果樹跟那個提交的樹逐位元相同（沒有手動解衝突、沒有夾帶改動）。

沿用：發 `approval_carried`（`reason=clean_merge`），照舊放行進自測，自測綠才合；看板記下新頭，合入稽核認它不告警。
任一條不成立：發 `approval_void`（`reason=` not_ancestor／non_merge／not_main_merge／merge_conflict／tree_differs／git_error），照舊擋住不合、看板通知領卡的開發串重新送審。同一對（新頭、放行版本）只發一次。

## 9.7 護欄檔閘門（GUARD-FILES；`policy.guard_gate`，預設關）

護欄檔＝測試判讀、基準與期望值、名單與帳本、門檻、檢查工具、流程規則。清單與判斷在被測專案裡（8+9：`tools/jet/guard_files.json`、`tools/jet/classify.py`、`tools/jet/guard_files.py`）；分類指令在「主線的檢出」裡跑，卡改不到自己的裁判。

- **排隊器**（`jet/sched_guard.py`，`policy.guard_gate: "mark"` 才開）：清單上每張卡（放行沒放行都算）分支頭一動就跑一次分類指令，多帶 `--base <main> --head <頭>`；結果記在 meta `gd:<分支>`，發 `card_class` 事件：`{commit, card_kind: general|tool|net, guard: true|false|null, files:[{path,group,why}], thresholds:[…], count}`。分類指令失敗、逾時、沒回 `guard` 欄＝`guard: null`（判不出來，當護欄卡）。主線上 `tools/jet/` 有變才全部重問，平常主線往前不重問。每輪最多問 6 張。只發事件，不改分支狀態、不退回、不動放行。觀測值 `obs_guard_cards`。
- **看板**：`card_class` 記在 meta `card_class:<卡>`；護欄卡（`guard` 不是 false）寫一筆紀錄、通知審查串與管理者（`guard_card`）。`GET /api/cards`、`GET /api/cards/<id>` 每張卡多一欄 `guard`（沒回報過是 null）；`GET /api/cards?guard=1` 只回護欄卡（每天一頁用）。
- **簽核**：`POST /api/cards/<id>/guard-sign {actor, commit}`，只對排隊器回報的那個版本有效，簽的人不能是領卡的人；設了 `GUARD_SIGNERS`（逗號分隔）就只收名單上的名字。名字是自己填的：每個角色一把鑰匙上線之前，這一步留紀錄、擋不住冒簽。
- **擋的開關**（看板環境變數 `GUARD_GATE=block`，預設不設＝只標示）：`/api/queue/desired` 只在「排隊器回報過這個放行版本沒碰護欄檔」或「這個版本有人簽過」時才帶 `approved_sha`；沒回報、判不出來、碰了沒簽都不帶（排隊器當成還沒放行）。已知限制：放行後乾淨併 main 沿用放行（9.6）的新頭在這個模式下要等排隊器回報新頭才放。
- **免放行**（看板環境變數 `AUTO_APPROVE_UNGUARDED=1`，預設不設；接 TOOL-JET-NO-APPROVE）：送審的完整 hash＝排隊器回報的版本、`guard === false`、種類在 `AUTO_APPROVE_KINDS`（預設 `general`）→ 看板自己放行，`approved_by` 記 `auto:unguarded`。其餘（護欄卡、工具卡、聯機卡、判不出來）照舊等人放行。排隊器端不用改：它照舊只認清單上的 `approved_sha`。

## 9.8 穩定線自動前進（STABLE-ADVANCE；`policy.stable_advance`，預設 off）

每輪背景測試（對 main 的整輪）結束，排隊器問被測專案的閘門指令（`commands.stable_gate`，8+9：`tools/dev/stable_gate.py check --stable {stable} --round {sha} --results {results} --json`），三個條件都成立（這一輪跑完、紅都在起跑名單內、區間的卡都驗收過）才把 `stable` 快轉到這一輪的提交。

- **排隊器**（`jet/sched_stable.py`）：`_loop_result` 之後呼叫。把這一輪的逐項結果寫成摘要檔 `{commit, finished, round, items:[{item,status,line}]}`（逾時、機器問題的輪次 `finished=false`）交給閘門；閘門回的 JSON 只有 `ok === true` 才算過（沒回、回錯、指令壞掉一律不推）。
  - `policy.stable_advance`：`off`（預設，什麼都不做）｜`dry`（照問照發事件，該推時只印 `STABLE_ADVANCE would_push=<sha>`）｜`push`（真的推）。`policy.stable_branch` 預設 `stable`，不准等於主線。
  - 只快轉：遠端 stable 不是這一輪提交的祖先 → 印 `STABLE_ADVANCE refused=nonff`、不推；推用 `GitRepo.push_branch_ff`（先比遠端現頭、再比祖先、push 不帶任何 force；不准用在主線）。遠端沒有 stable 分支 → `refused=nostable`（第一次要人開）。
  - 這一段出任何錯只記一筆 `queue_error`，不影響背景循環。
  - 事件 `stable_advance`：`{state: pushed|would_push|hold|refused, target, stable_before, refused, new_red, unaccepted, lag_cards, oldest_min, blockers, round, auto_accepted, ledger_line, error}`；同一個結論不重發。觀測值 `obs_stable`；推的時候寫一筆 audit `stable-advance`。
- **看板**：`stable_advance` 整份記在 meta `stable`，`GET /api/stable` 回現況與最近 20 筆前進帳。`pushed`、`refused` 通知管理者；`hold`、`would_push` 不通知。`pushed` 時把 `auto_accepted` 的卡記成驗收過（`accepted_by=round`），已有人工驗收的不蓋。
- **驗收欄位**（取代手寫驗收帳）：`GET /api/cards`、`GET /api/cards/<id>` 每張卡多 `accepted_merge_sha`、`accepted_job`、`accepted_by`（`round`｜`review`｜null）、`accepted_at`。`POST /api/cards/<id>/accept {actor, job?, note?, merge_sha?}`：一般卡只收已合併的卡；`DIRECT-<提交前8碼>` 放行卡例外，還沒合入（也還沒放棄）即可由審查記驗收，但要有提交可對（`merge_sha` 7~64 碼十六進位，短碼存原值；或卡上 `submitted_commit`／最新結果的 `commit`，兩者都沒有回 400）——閘門 `--board` 從進行中卡讀這些欄位放行對不回卡的直推。記的人不能是領卡的人、`note` 與 `job` 至少一個，`accepted_by` 一律 `review`；`DELETE` 同路徑帶 `reason` 撤回。存在 meta `accepted:<卡>`，沒加資料表欄位。

## 9.9 起跑名單從修卡產生（STABLE-ADVANCE 補件）

穩定線先容忍的紅（起跑名單）不由人維護。一項＝一張**還沒合入、沒放棄**的修卡登記的紅，而且審查點過頭：

- `POST /api/cards/<id>/red`：`{actor, items: [{item, signature, kind, jobs}]}`。`item`＝輪次裡的項目名；`signature`＝紅的原行要對得上的正規式（必填；空的不收，看板與閘門兩邊都拒）；`kind`＝`regression`（回歸，預設）或 `flaky`（不穩）；`jobs`＝單號。整份取代；內容有變就清掉點頭。`DELETE` 同路徑＝拿掉。已合入、已放棄的卡不收。
- `POST /api/cards/<id>/red_ack`：`{actor}`。只收環境變數 `RED_ACKERS`（逗號分隔的名字，填工具測試類審查串）上的人，**沒設就一律不收**；點頭的人不能是領卡的人，也不能是登記那份紅的人。`DELETE` 同路徑＝撤回（要寫 `reason`）。
- 卡片多兩欄：`red_items`（沒登記是 `[]`）、`red_ack`（`{by, at}` 或 `null`）。
- `GET /api/stable/startlist`：`{cards: [{id, stage, red_items, red_ack}]}`，只列還沒合入、沒放棄的卡（合入或放棄就自動不見）。夠不夠格進名單（有沒有點頭、不穩類兩張單號、回歸類一張）由遊戲 repo 的 `tools/dev/stable_gate.py` 判，規則只留那一份；看板只管形狀。

排隊器這一半沒有改：它照舊每輪呼叫 `commands.stable_gate`（帶 `--board`），閘門自己來讀這個端點；讀不到或看板還是舊版就退回讀 repo 裡的快照。
名字是自己填的，等每個角色一把鑰匙上線才擋得住冒名。

## 10. 純文件的卡

走同一條線。審查通過後，排隊器判定是純文件就不測，直接合併：看板上會從審查通過自測中直接變成已合併。有父卡的純文件卡，要等父卡合併了才合。

## 11. 放棄防呆（drop_checks）

人要放棄一張卡之前，先確認「它的改動是不是都已經在別處了」。排隊器只回答事實，要不要放棄由看板與人決定。

**來源清單的形狀**：除了舊的 JSON 陣列，也接受物件
`{"cards": [...同 §6...], "drop_checks": [{"card", "branch", "superseded_by_branch": 分支名或 null}]}`。
清單鍵名 `cards`（看板實際用的），`entries`、`items` 也接受。同一個 `card` 重複只留第一筆。

**判斷方式（結果比對，不比行數、沒有門檻）**：
- 目標 T＝`superseded_by_branch` 的頭；沒填、或那條分支已不存在，就是 main 的頭。
- 把被放棄的分支試合進 T（`git merge-tree --write-tree`，不寫任何 ref）。**沒有衝突，而且合出來的 tree 跟 T 的 tree 完全相同** → `covered=true`（合了什麼都不變＝已全部包含）。
- 有衝突、或 tree 不同 → `covered=false`；`missing_files`＝兩個 tree 的檔案差異加上衝突檔（最多 20 個），`missing_count` 是總數。
- `unmerged`：對 main 做同樣的比對（`true`＝還有東西不在 main 裡）。
- 被放棄的分支不存在：`covered=true`、`unmerged=false`。
- 沒有填 `superseded_by_branch` 時，`covered` 只看 main（等於 `not unmerged`）。
- 寧可誤擋不可誤放：被擋的由人決定（把內容接過去，或寫原因走「真的不要」）。

**事件 `drop_checked`**（機器事件，跟 §7 其他事件一樣經 notify 送出；`branch` 是被放棄的分支）：
`{card, branch, target, unmerged, covered, missing_count, missing_files, dropping_at?}`。清單項若帶 `dropping_at`（看板用來分辨是哪一次放棄），原樣帶回事件；它變了就算新一輪、結論相同也重發。
同一張卡「結論沒變」不重發；分支、目標或 main 變了、結論跟上次不同才再發一筆。git 查不出來時不發事件、下一輪再試。
排隊器不因 drop_checks 改變任何登記、測試或合併。

## 排序：看板優先序與手動優先序

看板清單每筆帶 `priority`（數字小的先，跟看板排序一致）。自測派工與批測成員挑選的排序鍵是
`(手動 jet priority 大的先, 看板 priority 小的先, 先來後到, 名字)`：手動值不同就照手動；同值（預設 0）才看看板；清單沒帶 priority 的排在有帶的後面。

## 12. 流程模式與背景循環（workflow）

排隊器有兩種流程模式（設定 `workflow.mode`）：

- `gate_batch`：自測綠的卡攢成一批，閘門測過才合 main（本文前面各章的流程）。
- `direct_merge`：自測綠就直接合 main；完整測試在背景對 main 循環跑，紅了自動 bisect 找兇手，並開急修卡給負責串。這個模式下沒有「批測」這一站：卡自測綠後馬上合併，看板上 `batching` 階段只是很短的過渡，畫面顯示成「自測完畢待合併」。階段名稱（API 值）兩種模式一致，不改。

看板不決定模式，只記錄排隊器回報的：

- 事件 `workflow_status`（`POST /hooks/queue`，不需要對應到卡）：`{kind:"workflow_status", mode:"gate_batch|direct_merge", loop:{state, last_run_at, last_result, main_sha, failed_items, culprit, next_run_at …}}`，整份取代上一份。`mode` 不是這兩個值就丟掉。`loop.state` 建議用 idle／running／red／bisecting／green。
- `GET /api/workflow`（TOKEN 或 READ_TOKEN）：回 `{mode, loop, reported_at, open_hotfix:[{id,title,status,owner,priority}]}`；看板頁首會顯示目前模式、背景循環狀態與未結的急修卡。
- 事件 `loop_culprit`：背景循環在 main 紅了、bisect 出兇手時送（帶兇手的分支名 `branch`，或 `culprit_branch`／`culprit_card`）：`{kind:"loop_culprit", branch, main_sha, culprit_commit, failed_items, detail, hotfix_id?}`。看板自動開一張急修卡（id 預設 `HOTFIX-<main_sha 前 8 碼>`、priority 0、area `hotfix`，`owner_thread` 預填兇手卡的負責串、內文附紅項），並通知兇手卡的負責串與管理者（通知種類 `loop_culprit`）。同一個急修卡 id 已存在就不重開。急修卡走一般流程（領、送審、放行、自測、合併）。
- 事件 `loop_red`／`loop_green`：只記錄 main 紅狀態供畫面與 `/api/workflow` 的 `main_red` 顯示（`{since, main_sha, failed_items, detail}`），不開卡；`loop_green`，或 `workflow_status` 帶 `loop.state` 或 `loop.last_result` 為 `green`，會清掉。

### 紅燈先判斷再驗證（loop_triage）

背景循環在 main 紅了，先請人讀 diff 判斷嫌疑分支（比直接二分快），看不出來再跑二分：

- 排隊器送事件 `loop_triage`：`{kind, id, main_sha, green_sha, commits:[{sha, branch, subject}], failed_items:[{item_id, summary}], deadline_at, detail}`（欄位名也接受 last_green_sha、range[{commit}]、failed_items[{item}]）。看板存起來（`/api/workflow` 與 `GET /api/triage` 讀得到）並通知管理者（`loop_triage`）。
- 管理者回報：`POST /api/triage`（TOKEN）`{actor, main_sha?, verdict:"suspects"|"unknown", suspects:[{branch, commit?, reason?}], note?}`；`main_sha` 帶了就要對得上（409）；`suspects` 至少一個；沒有待判斷的紅燈回 404。
- 排隊器讀：`GET /api/queue/desired?with=drop_checks` 的頂層多一個 `loop_suspect:{main_sha, branch}`（總指揮回報了 suspects 才有，與 `cards`、`drop_checks` 同層；多個嫌疑時給第一個）；也可 `GET /api/triage`（HOOK_TOKEN／READ_TOKEN／TOKEN）回 `{triage}`，`status` 為 `pending`（等人）、`answered`（已回報，看 `verdict`／`suspects`）、`resolved`（已送 `loop_culprit`）。排隊器讀到 `suspects` 只對嫌疑跑一次驗證，確認後照舊送 `loop_culprit` 開急修卡；`unknown` 就自己二分。
- 送 `loop_culprit` 會把這筆標成 `resolved`；`loop_green` 清掉。

### 背景測試效能（loop_perf）

排隊器每輪背景測試結束送事件 `loop_perf`：`{kind, id, main_sha, perf:{kind, wall_s, cores, cpu_util, items, top:[{item, secs}]}}`（`perf.wall_s` 必填；`top` 是最慢的項目）。看板留最近 200 輪（`loop_perf` 表，`migrate_012.sql`）。`GET /api/perf?n=30`（TOKEN 或 READ_TOKEN）回 `{runs:[新到舊], slowest:[{item, runs, avg_s, max_s, last_s}]}`，`slowest` 是這 n 輪裡各項目的平均、最慢與最近耗時排行。看板頁首的「背景測試效能」區塊顯示每輪總耗時長條（滑過看時間與 CPU）、最新一輪的耗時／CPU／核數／項數，以及最慢項目排行。

`perf` 也可帶畫面量測 `metrics:{items, fps_avg, fps_min, draw_calls_avg, draw_calls_max, lowest_fps:[{item,value}], most_draw_calls:[{item,value}]}`（`migrate_013.sql` 加欄位）。`GET /api/perf` 另回 `lowest_fps`（各項目近 n 輪 FPS，低的在前：平均／最低／最近）與 `most_draw_calls`（繪製數，高的在前：平均／最高／最近）；`runs[].metrics` 給趨勢。看板效能區塊多顯示 FPS、繪製數趨勢與兩個排行。
