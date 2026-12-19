# 部署

通用說明，不含任何專案的路徑或設定。專案自己的設定檔放在專案端或部署機本機，不進本公開庫。

## 1. 需求

Linux、Python ≥ 3.9、git ≥ 2.38、能讀寫目標 Git 遠端（推 `main`、刪已合入分支）。
不需要安裝套件：`git clone` 之後直接跑。

## 2. 目錄配置（建議）

```
$JET_HOME/
  releases/<版本>/     各版程式（git clone 或解壓）
  current  → releases/<現行版>
  previous → releases/<上一版>
  jet.json             設定檔（金鑰檔路徑只寫路徑，不寫金鑰本身）
  keys/read  keys/write   讀、寫兩把鑰匙（權限 600）
  state/state.sqlite   唯一的狀態檔
  state/backup/        每小時本機備份
  state/runs/<id>/     每個測試工作的輸出（output.log、report.json）
  work/                Git 鏡像與暫時 worktree（可整個砍掉重建）
  supervisor.log       守護輸出（crontab 範例導向這裡）
```

**狀態只在 `state/state.sqlite`。** `work/` 與 `state/runs/` 掉了不會影響正確性（`runs/` 只是舊輸出）。

## 3. 啟動

```sh
python3 -m jet check-config $JET_HOME/jet.json      # 先檢查設定檔
python3 -m jet init-keys --config $JET_HOME/jet.json   # 第一次：產生讀、寫鑰匙檔
python3 -m jet supervise --root $JET_HOME --config $JET_HOME/jet.json   # 長駐（守護＋主行程）
```

`supervise` 守著主行程（`jet serve`：調度主迴圈加 HTTP 查詢介面，預設只聽 127.0.0.1）：
掛了就重啟；現行版在短時間內連續當掉 3 次，自動把 `current` 切回 `previous`，並通知。
乾淨結束（退出碼 0）守護就跟著結束。收到 SIGTERM 會停止派新工作並正常結束。
下次啟動時，上次沒做完的測試與批測一律作廢重來，已經推進 `main` 但來不及記帳的批會自動補記。

**啟停不需要 kill**：
- `jet start --root $JET_HOME --config …`：把守護叫起來（背景，輸出 `supervisor.log`，`supervisor.pid`）。
- `jet stop --root $JET_HOME [--now] [--wait 秒]`：排隊器自己收尾退出，守護跟著停。預設不再派新工作、等手上的批測與自測做完；`--now` 立刻殺掉測試行程群組再退出（下次啟動自動接續）。
- `jet restart [--now]`：同樣收尾後退出（退出碼 75），守護不算當掉，重新解析 `current` 並 exec 自己成新版，再拉起排隊器。所以「切 `current` → `jet restart`」就是完整換版。
- `jet stop` 也會放一個 `<root>/STOP` 檔：就算排隊器已經掛了，守護下次看到子行程結束也不會再拉起。

只想前景跑（除錯）：`python3 -m jet serve --config $JET_HOME/jet.json`。

### 設定檔分成兩份：底＋覆寫（選配，不用就照舊一份）

專案庫裡那份完整設定當**底**，部署機本機只放一份**覆寫檔**（只寫跟底不同的鍵），合併後就是實際生效的設定。
底不用整份複製到部署機，底檔改了（例如多了新段）本機也不會漏掉——覆寫沒寫的段與鍵全用底的，深層合併：
同段只改一個鍵時，該段其他鍵還是底的值；陣列類的值整份覆蓋。

底路徑三種給法（擇一即可）：覆寫檔裡的欄位、環境變數、啟動旗標（旗標在有子行程的 `serve`／`supervise` 也會帶下去）：

```json
{ "base_config": "/path/to/project/jet.json",
  "cores": { "pool": "4-47" } }
```

```sh
JET_BASE_CONFIG=/path/to/project/jet.json python3 -m jet supervise --root $JET_HOME --config $JET_HOME/jet.json
# 或
python3 -m jet supervise --root $JET_HOME --config $JET_HOME/jet.json --base-config /path/to/project/jet.json
```

- 欄位與環境變數的**相對路徑**以覆寫檔所在目錄為準；旗標的相對路徑以執行當下工作目錄為準（旗標會先轉成絕對路徑）。
- 兩份都在時，載入會在 log 印一行 `config_diff keys=...`，列出覆寫跟底實際不同的**鍵名**（值相同或覆寫沒寫的不列；只印鍵名、不印值），沒不同就印 `keys=`。
- 熱重載同時監看兩份：底改了、就算覆寫檔沒動，也會重新合併載入（要重啟才能改的欄位照舊拒絕整份）。
- 底檔讀不到或格式壞就沿用舊設定（熱重載時）／直接報錯（開機時），不會默默只用覆寫檔那份殘缺設定。

## 4. 保活

守護本身要有人拉起來。crontab（`supervise` 同一時間只該有一份，建議用 `flock`）：

```cron
* * * * * flock -n /srv/jet/supervisor.lock python3 -m jet supervise --root /srv/jet --config /srv/jet/jet.json >>/srv/jet/supervisor.log 2>&1
```

systemd：

```ini
[Unit]
Description=jet
After=network-online.target

[Service]
WorkingDirectory=/srv/jet/current
ExecStart=/usr/bin/python3 -m jet supervise --root /srv/jet --config /srv/jet/jet.json
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

## 5. 換版與退版

排隊器的程式不經過它自己管的那條隊伍，所以壞了可以直接換。

```sh
cd $JET_HOME/releases && git clone <程式庫> v<新版>        # 或解壓
python3 -m jet check-config $JET_HOME/jet.json              # 用新版檢查設定檔格式（在新版目錄下跑）
python3 -m jet deploy --root $JET_HOME v<新版>              # previous←現行、current←新版
python3 -m jet restart --config $JET_HOME/jet.json          # 排隊器自己收尾退出，守護（連守護自己）用新版重新拉起；不需要 kill
python3 -m jet rollback --root $JET_HOME                    # 手動退版（current 與 previous 對調）
```

換版防呆：`jet deploy` 切 `current` 之前會先驗新 release 樹——樹裡的 `jet/required_features.txt` 每行一項（功能名、必須存在的函式或設定鍵、必須跑過的測試檔），目前十一項：QUEUE-GUARD（`_approved_sha_mismatch`）、CARD-ORDER（`lease_groups`）、GATE-QUEUE（`lease_reservation`）、CFG-DRIFT（`config_diff`）、DISK-STARVE（`disk_worktree_target_ratio`）、DISK-STARVE2（`own_shas`）、LOG-KEEP（`LOG_KEEP_S`）、MAINRED-CLEAR（`main_red_cleared`）、PUSH-RETRY（`PUSH_RETRY_DELAYS_S`）、SELFTEST-RESERVE（`reserve_for_selftest`）、WT-CLEAN（`DiskGuard`，該項只交迴歸測試）。清單缺檔、缺任一函式／設定鍵、缺任一測試檔、或測試在該 release 跑紅就拒切（印原因、`current` 不動，過了會逐行印 `REQUIRED_FEATURE_OK <功能名>`）。之後每張卡宣稱上線，同卡把自己加一行進清單。換版腳本也建議在 deploy 前做同一道外置檢查（不要只靠新樹自己的程式：樹裡若連守門都沒有，檢查程式也不在）。`rollback` 不做這道檢查：退回上一版是緊急出口，要能隨時退。
背景：守門曾經只活在 dev 分支、從該分支建 release 上線之後，又從不含它的主線建 release 換版，守門隨樹一起不見、沒人發現，直到一張未重新放行的新頭被合進主線。防呆就是擋這個形狀。

資料庫有版本號：新版程式可以升級舊資料庫，**舊版程式不會開比它新的資料庫**（會拒絕），
所以升級過結構之後要退版，先還原升級前的備份。換設定檔不用重啟：新設定先檢查格式，壞的不載、沿用舊的。

## 6. 備份與還原

排隊器每小時用 SQLite 備份 API 在 `state/backup/` 存一份。資料庫壞了：

1. 停掉排隊器。
2. `python3 -m jet restore --config $JET_HOME/jet.json`（預設用最新備份；`--from` 指定；`list-backups` 列出）。
3. 啟動。排隊器會重掃 Git 上的分支；備份之後才給的放行記號作廢、需重新確認（寧可重審，不可誤合）。

備份在同一台機器上，**不防整台機器壞**。要防的話，自己定期把 `state/backup/` 同步到別處。

## 7. 資源與安全

- 設定檔的 `cores.pool` 只放給排隊器用的核。每個工作綁自己專屬的核，不會共用；測試機上其他人的行程若占了池裡的核，派工前會被偵測到並避開。
- 記憶體或磁碟低於設定水位就暫停派新工作（`limits.min_free_mem_mb`、`min_free_disk_mb`）。
- 讀、寫用不同鑰匙；寫入都留在 `audit` 表。對外開放（改 `api.listen`）前先確認鑰匙檔權限，並放在反向代理或隧道後面。
- 排隊器對被測專案只做兩種寫入：快轉 `main`、刪已合入的分支。給它的 Git 憑證只需要這兩種權限。

## 8. 外部來源與先審後測（選配）

```json
"git":    {"remote": "…", "scope": "tracked"},
"policy": {"order": "review_first", "require_approval": true},
"source": {"url": "https://board.example.test/api/queue/desired", "token_file": "/path/to/token",
           "poll_seconds": 15, "max_age_s": 600, "timeout_s": 10}
```

- 排隊器每 `poll_seconds` 秒用 `GET`（`Authorization: Bearer <權杖>`，權杖每次從檔案讀）拉清單：
  `[{"branch", "parent"?, "approved_sha"?, "retest"?}]`。清單就是唯一依據：有的登記、沒有的取消；`approved_sha` 等於分支現在的提交、或內容指紋相同才算放行。
- 拉不到、非 200、逾時、格式錯：沿用上一份成功的清單，記一筆 `source_error`（同樣的錯只記一次），不取消登記、不撤回放行。空陣列是真的「一條都不管」。
- 推 main 前會再拉一次；放行被撤、分支不在清單、內容變了的成員（和它們的子孫）留下，只推最大的已測綠點，推不出就整批重排。清單超過 `max_age_s`（預設 600 秒）沒更新成功就只測不推。
- `policy.order`：`review_first` 沒放行的版本不測；`parallel` 一推上來就測。`source` 只往外連，不需要對外開放任何埠。
- 沒設 `source` 時，本機的 `/track`、`/approve` 命令照常可用。
- 升級：換新版、設定檔加上面三塊、重啟。資料庫自動補欄位（`branches.approved_sha／retest`、`events.approved_sha／retest`、`shas` 表）。換 `source` 設定要重啟。
- 事件欄位（送到通知目的地）多了 `approved_sha`、`retest`；新增事件種類 `superseded`、`parent_blocked`（要在 `notify.destinations[].kinds` 裡選，或用 `"all"`）。
  `source_error` 只記在本機事件表（資訊型），不送通知。

## 8.1 對外時的安全

- 所有資料（含進度頁用的）都要讀鑰匙，寫入要寫鑰匙，比對用常數時間；`/` 只回一個不含資料的頁面外殼。
- 請求內容上限 64 KB，連線 15 秒沒動就斷；回應裡本機的資料夾路徑與鑰匙字串一律遮蔽。
- 鑰匙檔權限 600；對外前先換掉預設產生的鑰匙以外的任何舊鑰匙。

## 8.2 留存測試產物（逾時也查得到哪一項最久）

設定 `commands.artifacts`＝相對工作目錄的 glob 清單，例如 `["**/all.log", "reports/*.json"]`。每次測試結束（含逾時、被殺）在清掉工作目錄前，符合的檔案會複製到 `<state_dir>/runs/<run id>/artifacts/`（單檔超過 5 MB 只留最後 5 MB，最多 50 個，指到工作目錄外的連結不留）。

## 9. 診斷（上線後看不到分支時）

只用 jet 自己的指令與 git：

```sh
python3 -m jet doctor --config $JET_HOME/jet.json        # 設定、remote 連線、分支樣式比對到幾條、測試指令、核池、鑰匙
python3 -m jet status --verbose --config $JET_HOME/jet.json   # 心跳、fetch 進度、最近一次掃描、最近錯誤
git --git-dir $JET_HOME/work/mirror.git for-each-ref refs/remotes/origin | wc -l   # 鏡像抓到幾個分支
du -sh $JET_HOME/work/mirror.git; ls -la $JET_HOME/work/mirror.git/objects/pack   # 第一次 fetch 進行中會看到 tmp_pack_* 在長大
```

怎麼判讀：

- `status --verbose` 的「fetch：進行中，已 N 秒」＝第一次抓大 repo 還在跑，等；超過 `git.fetch_timeout_s`（預設 3600）會中止並記錯誤。
- 「fetch：失敗 …」＝看錯誤字串（ssh 金鑰、網路、遠端路徑）。`doctor` 的「remote 連線」會用同樣的方式連一次。
- 「掃描：…遠端 0 條」或 `doctor` 的「分支樣式 ✗」＝`git.branch_patterns` 沒對上遠端分支名（樣式比對的是去掉 `origin/` 的名稱，例如 `dev/foo`）。
- 「心跳」超過 60 秒沒動＝主迴圈卡住，看 supervisor 輸出；所有 git 呼叫都有逾時（`git.timeout_s` 預設 900 秒），卡住的 ssh 會整群被殺。
- 鏡像（`work/mirror.git`）可以隨時整個刪掉重建，不影響正確性，只是下次要重新抓一次。

## 9. 通知與 webhook

設定檔 `notify.destinations` 可以放多個目的地（舊的 `notify.url` 仍可用，等於一個叫 `default` 的目的地，只收要人處理的事件）：

```json
"notify": {
  "destinations": [
    {"name": "board", "url": "https://board.example.test/hooks/queue", "token_file": "/path/to/board-token",
     "kinds": "all", "batch_seconds": 5},
    {"name": "people", "url": "https://chat.example.test/in", "kinds": ["rejected", "conflict", "halted", "queue_error"]}
  ]
}
```

- `kinds`：要收的事件種類，或 `"all"`。要人處理的：`rejected`、`conflict`、`halted`、`queue_error`；
  狀態變化：`pushed`（有新提交）、`tested_green`、`tested_red`（自測）、`queued`（進佇列）、`merged`、`approved`、`revoked`。
  只有某個目的地要收狀態變化時，排隊器才會寫那類事件。
- `token_file`：有就帶 `Authorization: Bearer <權杖>`（每次送出才從檔案讀）；帶權杖的網址只收 https（本機位址才可 http）。
- `batch_seconds`：最舊的事件滿這麼多秒才送一批（給機器的可以設很短，例如 5）。
- 每個目的地各有進度，事件依 id 由小到大送；送失敗就保留、退避重送（60 秒起倍增到 30 分鐘），不丟、不亂序。
  至少送一次，每筆帶 `id`（單調遞增，對方依此去重）。新加的目的地只收從加入起的事件，不重送歷史。

送出的內容（`POST`，JSON，`schema` 目前是 1，之後只會加欄位）：

```json
{"schema": 1, "sent_at": 1700000000.0, "destination": "board", "count": 1,
 "text": "合併佇列有 1 件事要看：...",
 "events": [{"id": 42, "kind": "tested_red", "branch": "feat-x", "commit": "<提交 hash>",
             "detail": "<hash 前 8 碼>｜原因｜紅項：t1、t2", "at": 1700000000.0,
             "from": "selftesting", "to": "rejected",
             "failed_items": [{"item_id": "t1", "status": "fail", "summary": "..."}]}]}
```

- 必有欄位：`id`、`kind`、`branch`（系統事件為 null）、`detail`、`at`；`commit` 是事件發生時分支的提交。
- `detail` 是給人看的一行（提交前 8 碼、原因、紅項），只讀這幾個欄位的對方就夠用。
- `from`／`to` 只在狀態變化類事件；`failed_items` 只在 `tested_red`、`rejected`（最近一次紅的測試的紅項）。
- 對方要查更多：`GET /branches/<名字>`（含 `last_selftest`、`last_batch` 與各自的紅項）；放行 `POST /approve` 要帶 `sha`（審過的提交），撤回 `POST /revoke`。

## 10. 遺留行程與放棄查核的自我檢查

- `jet doctor` 會列出「上一代留下、工作目錄在 work_dir 底下、還活著」的測試行程（引擎子行程在領頭結束後會變孤兒）；`jet reap` 一鍵清掉（`--dry-run` 只列、`--all` 連現在在跑的一起殺）。只認工作目錄在 work_dir 底下的，不是自己開的行程不碰。啟動復原（recover）也會做同樣的清理。
- `jet status -v` 有一行「放棄查核」：清單帶了幾筆、查了幾筆、發了幾個事件、失敗幾個。清單沒帶 drop_checks 要把 `source.url` 加上 `?with=drop_checks`；notify 目的地的 kinds 要含 `drop_checked`（或 `"all"`）。`jet doctor` 兩項都會警告。

## 11. 通知分批與送不出去的處理

每個目的地可設 `max_events`（每次請求最多幾筆，預設 10）、`timeout_s`（預設 30 秒）。一批送不出去（逾時或對方回錯）就對半切、5 秒後再試，成功後再慢慢放大；切到單筆還失敗，就改送它後面的一筆來比對：後面的送得出去、它卻不行，才確定是它有問題，記下並跳過（`jet status` 會警示，並寫一筆 queue_error）；後面的也失敗就是對方整個壞了，不會跳過任何事件、照退避重試。連續失敗超過 10 分鐘發一筆 queue_error 並寫 log。`jet status` 不加 -v 就會顯示通知異常。

## 12. 換版接管（jet restart 不排空、不殺測試）

`jet restart`（不加 --now）時，舊主行程立刻退出，在跑的測試（自測、批測點、基準）照跑；新主行程啟動時把資料庫裡 `status=running` 的 run 接管下來：
- 測試由啟動器包著跑（`jet/_launch.py --exit-file`）：領頭留著等指令結束，把 `{"v":1,"rc","signal","at"}` 原子寫進 `runs/<id>/exit.json`。新主行程看到群組結束＋exit.json 就收結果；群組還活著就繼續等，**逾時從原本的開跑時間算**；群組沒了又沒有 exit.json（被 SIGKILL、或舊版啟動器開的）才當 infra 重排。
- 核池記帳接回來（不超賣）；批測重建成員與前綴 sha（成員內容跟組批時不同就不接，整批重排）；已經跑完的測點不記，下一輪重跑，進行中的測點接管。
- 接管中的行程群組不會被啟動復原、`jet reap`、`jet doctor` 當孤兒（判斷看「最上層的親是不是 init」）。
- `limits.handover=false` 可關掉，退回「等手上的做完（上限 drain_max_s）」。`jet stop` 與 `jet restart --now` 仍是排空／立刻停。

仍做不到的情況：①換版前舊版啟動器開的測試（exec 版，沒有 exit.json）收不到退出碼，跑完會被當 infra 重排一次；②重啟當下那一步剛好在推 main，由原本的 pushing 復原處理（不是接管）；③已經跑完的批測點結果不保留，下一輪重跑；④exit.json 的 v 不是 1 時視同沒有（當 infra）。

## 13. 紅項複驗、main 自己紅、純文件保險

- **紅項複驗**（`policy.recheck_red`，預設開）：卡自測紅、而且有「基準裡沒有」的新紅項時，先不退回，把這些項目放在乾淨 main 上單獨重跑（`{only}`＝逗號分隔的項目 id；測試指令不認 `{only}` 也行，只是會整層跑）。main 上也紅的項目不算這張卡的錯：寫進這個 main 的基準（不進歷史，main 一動就失效）、發一筆 queue_error「main 自己紅了：…，最近合入：…」；剩下的才退回。
- **計時類抖動重跑**（`policy.flaky_retry`，預設開；`policy.timing_items` 是項目名的正規式清單，預設 loadtime、perf、timeout、card_touch、godot_time_）：自測或批測點出現新紅項、而且**全是計時類**時，不立刻判紅，先在**同一個提交**上只重跑那幾項（`{only}`，單獨一個工作，不和其他測項並行）。第二次綠就算綠，記一筆 `flaky_retry` 事件；還紅才照原流程（自測再去乾淨 main 複驗，批測找兇手）。同一個（分支, 提交）或同一個批測點只重跑一次；有非計時類新紅項時不重跑。門檻數字完全不動。
- **main 自己紅著時不推批次**：只有「自測時這些紅項是綠的」的卡（能修它的）可以進批；其他卡照常自測、排隊，但不進批；純文件直接合入也停。main 一動（修的卡合入）就自動解除；人確認處理完可用 `jet main-red-ack`（誰、何時留在 audit）。不在排隊器那台時，用看板 `POST /api/main-red-ack {actor,note?}`（寫入權杖）：看板把指令放進清單（`main_red_ack{id,at,actor}`），排隊器下次拉清單時套用，每個 id 只套一次，且 ack 比紅的宣告晚才算（舊 ack 解除不了後來的新紅）。`jet status` 不加 -v 就會顯示。
- **純文件保險**：每次純文件直接合入記下來；之後只要真的量過基準（不是沿用）或複驗發現 main 出現上一次真基準沒有的紅項，就點名這段期間所有純文件直接合入、發 queue_error，並暫停「純文件直接合入」（之後純文件卡照一般卡測）。查完用 `jet resume-docs` 恢復（誰、何時留在 audit）。

## 14. 測試行程知道自己分到幾顆核

執行器開測試時把環境變數 `JET_CORES`（分到的邏輯核清單，逗號分隔）與 `JET_NCORES`（個數）傳進去；`{ncores}` 佔位符是同一個數字。排隊器已用 `sched_setaffinity` 把整個測試群組（含所有子行程）綁在這些核上，**不會搶別的槽的核**；但程式自己決定開幾個執行緒時（例如遊戲引擎依「系統上線核數」而不是「可用核」開執行緒、或測試指令的 `-j`）可能開得比分到的多，造成槽內互搶、可執行行程過多。測試指令要用 `JET_NCORES` 決定 `-j` 與引擎執行緒數。

`cores.max_selftest_slots_with_batch`（預設 0＝不另外限制）：有批測在跑或在等時，自測最多同時幾槽，是硬上限。

## 磁碟額度與自動清理（`disk` 段）

碟不只給排隊器用時，水位改看「這個專案用了多少」，不看整顆碟剩多少。設 `disk.quota_mb` 才開；開了以後 `limits.min_free_disk_mb` 不再看。

```json
"disk": {
  "quota_mb": 204800,
  "measure_paths": ["~/jet/work", "/path/to/project/tmp"],
  "idle_globs": ["/path/to/project/tmp/wt_*/game/.godot"],
  "idle_exclude": ["/path/to/project/game/.godot"], "idle_marker": ["game/project.godot"],
  "target_ratio": 0.9, "floor_free_mb": 10240,
  "sweep_seconds": 600, "min_age_seconds": 1800, "idle_age_seconds": 86400, "idle_owner_up": 2,
  "worktree_globs": ["/path/to/project/tmp/wt_*"], "worktree_exclude": [],
  "worktree_remote": "origin", "worktree_min_age_seconds": 86400, "worktree_target_ratio": 0.95,
  "blocked_after_seconds": 600
}
```

- 每 `sweep_seconds` 背景清一輪：排隊器 `work/wt` 底下沒有工作在用的 worktree 一律清；`idle_globs` 的目錄閒置超過 `idle_age_seconds` 一律清；用量還超過 `quota_mb×target_ratio` 就從最舊的閒置目錄清起。
- `idle_globs` 的目錄還要過兩關才算候選：不在 `idle_exclude` 底下；往上 `idle_owner_up` 層的主人目錄裡 `idle_marker` 的檔全在（碟上有別的專案時用來確認是自己的檢出）。
- 不動的：資料庫裡排隊中／執行中工作的目錄、有活行程 cwd 或指令列指到的目錄（`idle_globs` 往上 `idle_owner_up` 層一起看）、`min_age_seconds` 內有人改過的目錄。
- 用量（`measure_paths` 的 du 總和）超過 `quota_mb`，或整顆碟剩不到 `floor_free_mb`，就不開新工作、看板單先等清理。狀態在 `/api/state` 的 `disk`。
- 第二階段（快取清完還是超額才跑）：`worktree_globs` 是可整棵刪的 worktree 目錄（glob，路徑要在 `measure_paths` 底下才算得到用量；排隊器自己的 `work/wt` 仍歸第一階段、`worktree_exclude`／`idle_exclude` 內的都不刪）。五個條件全過才刪：不在租約／排隊工作裡、沒有活行程 cwd 或指令列指到它、超過 `worktree_min_age_seconds`（預設 86400＝24 小時）沒有任何檔案改動、`git status` 乾淨、目前分支沒有未推上遠端的提交（有 upstream 看 upstream；沒 upstream 看 `worktree_remote`／分支的遠端分支；都沒有就當未推）。「沒推」有兩種豁免、其餘照舊：未推提交全部是排隊器自己產的（狀態檔快照裡的 sha，或作者與提交者都是排隊器身分建立的提交，不看提交訊息），或 `git cherry` 對遠端版本全 `-`（內容已在遠端）。從最舊（最新改動最久以前）的刪起，刪到用量降到 `quota_mb × worktree_target_ratio`（預設 0.95；開發機設定 0.85）就停。有改動或有未推提交的一律不刪，連同其他沒過條件的原因、分支名與大小列在「刪不掉的名單」印到 log，並放在狀態的 `undeletable_worktrees`。刪除先走 `git worktree remove --force` 登記才刪得掉，不行再整棵刪目錄。刪之前目錄若已不在（例如被外部每日腳本刪了），當成已清、不報錯。
- 清不下去要叫：用量超過額度、又有單在排隊、等超過 `blocked_after_seconds`（預設 600＝10 分鐘）還不派新單時，狀態出現 `blocked: disk`，含 `usage_mb`、`quota_mb`、`waited_min`（等了幾分鐘）、`undeletable`（刪不掉名單）。這份資訊在排隊器 `/status` 的 `scheduler.disk.blocked`，也隨 `workflow_status` 事件送到看板、由 `/api/workflow` 的 `blocked` 欄位回（任一原因都收、名單帶分支與大小）；看板網頁頂端另有一行紅字（`/api/workflow` 第一個欄位 `blocked_alert`：原因、幾分鐘、刪不掉名單前 5 棵），blocked 持續滿 20 分鐘才出現。用量降回額度內（恢復派單）就自動清掉、紅字也消失。不要用放寬額度或不看額度來消掉它。
