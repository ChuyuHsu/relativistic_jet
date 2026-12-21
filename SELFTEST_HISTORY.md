BROKE_SINCE=5f606a0
# jet 自測在看板單裡從哪版開始會壞（TOOL-JET-SELFTEST-IN-JOB 第 3 點）

## 結論（讀碼，未二分；交 Opus High 判）
- 撞自己租的核的邏輯（`cores.foreign_busy` 以 PID 1 親和當基準、`Executor.start` 有外人丟 `CoreBusy`、測試 `_free_cores`／`_free4` 不帶基準）從 jet 第一個提交 3dda97b（11-26）就在。
- 「在看板單裡跑測試」這條路從 5f606a0（12-09「測試單改從看板送」）才有：單的 `bash -c` 被綁在租到的核，是 PID 1 親和的真子集，pytest 的祖先不在測試 Executor 的 own_pgids → 被當外人。所以第一個「在單裡跑全部 jet 測試會壞」的版本＝5f606a0（之前根本沒有單）。
- 單外（雲端或開發機直接跑）不受影響：沒有被綁核的祖先。

## 5f606a0 之後、證據裡有 jet 全部測試的 jet 卡
| 卡 | jet 合入頭 | 證據單號 | 在單裡還是單外 | 備註 |
|-|-|-|-|-|
| TOOL-JET-REGEN | 1a32b36（分支 claude/project-thread-mm6m2i） | 全套：雲端（無單號）；點名 12 條：Jtpygdve61p8（本分支）、Jtpygdw1pndn（改前） | 全套在單外（雲端）；單裡只跑 12 條 | 判定 `greybox/TOOL-JET-REGEN/判定_06c84c089.md` 第 9 行：雲端 12 failed 兩邊相同 |
| TOOL-JET-DISK-STARVE | c3225ed（v95） | 裁定要求交件附 pytest 一行，未載單號 | 不明（裁定只說「pytest 一行」） | `greybox/TOOL-JET-DISK-STARVE/OpusHigh裁定_放行與看板部署_1218_0640.md` 第 2 行 |
| TOOL-JOB-WINDOW | 99210a4（進 jet main 6699e19） | Jtqcna1wme84 | 單裡，逐檔對照 main | branch_fail=29 main_fail=29，「jet測試全過」改記不擋（判定 c9f24061 第 9 行） |

## 這張卡的修法
只改測試：`tests/fakes.py` 加 `SELF_BASE`（測試行程自己的親和）、`free_cores()`、`make_executor()`；test_executor／test_e2e／test_handover 建 Executor 與算空核都用自己的親和當基準。`jet/` 正式程式沒動。
