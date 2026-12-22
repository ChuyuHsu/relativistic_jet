"""測試用核池（TEST-JET-CLOUD-POOL）：真的會綁核的測試別寫死開發機核段。

雲端容器只有少數核，寫死 92-95 時 sched_setaffinity 一律綁不上，
工作被判 infra，14 條測試假紅。這支從本行程的 affinity 取核。
"""
import os
from typing import List


def pool_cores(n: int) -> str:
    """本行程可用核的最後 n 顆，config 解析器吃的字串格式（連續給區間、否則逗號列表）。

    可用核不到 n 顆就 raise，訊息寫清要幾核——不准 skip 假裝過。
    """
    if n < 1:
        raise ValueError(f"pool_cores 核數要至少 1 顆，收到 {n}")
    allowed: List[int] = sorted(os.sched_getaffinity(0))
    if len(allowed) < n:
        raise RuntimeError(f"測試核池要 {n} 顆核，本行程只有 {len(allowed)} 顆可用：{allowed}")
    pick = allowed[-n:]
    if pick == list(range(pick[0], pick[-1] + 1)):
        return f"{pick[0]}-{pick[-1]}" if n > 1 else str(pick[0])
    return ",".join(map(str, pick))
