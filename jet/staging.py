"""TOOL-STAGING-BRANCH：分支名決定合入目標（共用判準，單一來源）。

判準：分支名符合 git.staging_patterns（8+9 設定為 ["dev/stg/*"]）就合進
git.staging 指定的分支（"staging"）；其他分支照舊合進主線（git.main）。
沒設 staging／staging_patterns（舊設定）時全部走主線，行為不變。

8+9 端照同一規則實作（tools/dev/merge_plan.py 的 presubmit_base、
tools/dev/presubmit.py 的 presubmit_base），改規則只改這裡再同步過去。

週期狀態不在這裡寫：TOOL-CYCLE-STATE 把狀態寫進 store meta「cycle_state」，
只有 "STABILIZE" 時 staging 卡才收；沒有這個 meta（下一張卡還沒上線）視為不在穩定化。
"""
import fnmatch
from typing import Iterable, Optional


def is_staging_branch(branch: Optional[str], staging_patterns: Optional[Iterable[str]]) -> bool:
    """分支名是不是 staging 卡（符合任一樣式）。樣式空＝全不是（預設關）。"""
    if not branch or not staging_patterns:
        return False
    return any(fnmatch.fnmatchcase(branch, str(p)) for p in staging_patterns)


def route_branch(branch: Optional[str], main_branch: str = "main", staging_branch: str = "",
                 staging_patterns: Optional[Iterable[str]] = ()) -> str:
    """這條分支要合去哪條分支：staging 卡回 staging_branch，其餘回 main_branch。
    沒設 staging_branch 或樣式空時一律回主線（舊設定相容、開關預設關）。"""
    if staging_branch and is_staging_branch(branch, staging_patterns):
        return staging_branch
    return main_branch


def is_stabilizing(cycle_state: Optional[str]) -> bool:
    """週期是不是穩定化（store meta cycle_state；沒有 meta 回 None＝不在穩定化）。
    meta 是 TOOL-STAGING-CYCLE 的 JSON（{"state": …}）；只有狀態字串的舊寫法照讀。"""
    if not cycle_state:
        return False
    if cycle_state == "STABILIZE":
        return True
    try:
        import json
        d = json.loads(cycle_state)
    except ValueError:
        return False
    return isinstance(d, dict) and d.get("state") == "STABILIZE"


def refusal_line(card: str) -> str:
    """不在穩定化、staging 卡放行了也不合時印的行（規格原字）。"""
    return f"STAGING_MERGE refused=not_stabilizing card={card}"
