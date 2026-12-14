"""照程式內容（tree）沿用已全綠的測試結果。

原則：鑰匙＝(tree hash, 正規化後的指令（展開 `{only}` 等佔位符後）＋測試項, 工具版本)，
不看提交 hash，只看內容。工具版本由指令模板、實際核數與逾時、Godot 版本與指定
工具檔（如測試選擇程式）在該提交的內容雜湊組成——任一不同都不沿用。

候選宇宙只認「完整、全綠的整輪」：同層一筆完整跑完且全 pass 的 item_set
（記錄時標 complete=1；只跑一部分的 run、recheck、pretry 不記候選），
`plan_reuse` 只接受 status=pass 且 complete=1、指令相同的候選。
只差文件改白名單：`docs/` 底下、或 game/、data/、tests/、tools/ 以外的 `*.md`。

同一鑰匙曾經紅過（FAIL／TIMEOUT／偶發紅）就永久不沿用：壞紀錄不會被後來的
綠紀錄蓋掉。存放先放本機狀態庫（DbReuseStore）；ReuseStore 介面（Protocol）
寫成可換存放處，日後要搬到共用的物件儲存時只換實作，呼叫端（排程器）不用改。
"""
from __future__ import annotations

import hashlib
import json
import time
from typing import Dict, Iterable, List, Optional, Protocol

VERSION = "reuse2"

# 白名單外（這些樹底下的任何檔都不算純文件，*.md 也不算）
NON_DOC_PREFIXES = ("game/", "data/", "tests/", "tools/")


def normalize_cmd(argv) -> str:
    """指令正規化：陣列／字串都切成 canonical 字串（空白併一、去空詞）。"""
    if argv is None:
        return ""
    if isinstance(argv, (list, tuple)):
        toks = [str(x) for x in argv]
    else:
        toks = str(argv).split()
    return " ".join(t for t in toks if t != "")


def expanded_cmd(cfg, layer, ncores, only=None) -> str:
    """測試指令依這次的層／核數／only 展開後的正規化字串（鑰匙用）。
    報告路徑、工作目錄與實際核清單換成佔位符，不進鑰匙（每次跑都值不同）。"""
    vals = {"{layer}": str(layer), "{ncores}": str(int(ncores or 0)),
            "{only}": only or "", "{report}": "{report}", "{workdir}": "{workdir}",
            "{cores}": "{cores}"}
    out = []
    for a in (getattr(cfg, "test_cmd", None) or []):
        a = str(a)
        for k, v in vals.items():
            a = a.replace(k, v)
        out.append(a)
    return normalize_cmd(out)


def normalize_item(item) -> str:
    return " ".join(str(item or "").split())


def tool_version(cfg, ncores=None, timeout_s=None, godot_version=None, tool_file_hashes=None) -> str:
    """工具版本：模組版號＋指令模板＋實際核數／逾時＋Godot 版本＋指定工具檔內容雜湊。
    任一組成不同 → 鑰匙不同 → 不沿用（每項都有自測樣本）。"""
    def _num(v):
        return int(v) if isinstance(v, (int, float)) and float(v).is_integer() else v
    payload = {"v": VERSION,
               "test_cmd": normalize_cmd(getattr(cfg, "test_cmd", None) or []),
               "ncores": _num(ncores), "timeout_s": _num(timeout_s),
               "godot": str(godot_version if godot_version is not None
                            else getattr(cfg, "reuse_godot_version", "") or ""),
               "tool_files": sorted(tool_file_hashes or {})}
    h = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
    files_part = ""
    for p in sorted(tool_file_hashes or {}):
        files_part += f"\0{p}\0{tool_file_hashes[p]}"
    h2 = hashlib.sha256((h + files_part).encode("utf-8")).hexdigest()
    return f"{VERSION}:{h2[:12]}"


def make_key(tree_hash: str, item: str, tver: str, cmd: str = "") -> str:
    payload = {"tree": str(tree_hash or "").strip().lower(), "item": normalize_item(item),
               "cmd": normalize_cmd(cmd), "tool": str(tver)}
    canon = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def denied_hit(files: Iterable[str], deny_prefixes) -> Optional[str]:
    """差分檔案裡第一個落在管制清單內的路徑；沒有回 None（舊介面保留，白名單下不再用）。"""
    deny = tuple(d for d in (deny_prefixes or ()) if d)
    for f in files or ():
        for d in deny:
            p = d if d.endswith("/") else d + "/"
            if f == d.rstrip("/") or f.startswith(p):
                return f
    return None


def is_doc_file(path: str) -> bool:
    """白名單：`docs/` 底下任意檔，或 game/、data/、tests/、tools/ 以外的 `*.md`。"""
    p = str(path or "")
    if p.startswith("docs/"):
        return True
    return p.endswith(".md") and not p.startswith(NON_DOC_PREFIXES)


def docs_equivalent(files, deny_prefixes=None) -> bool:
    """只差文件才算等價：差分非空、且每個檔都是白名單文件。"""
    files = list(files or ())
    return bool(files) and all(is_doc_file(f) for f in files)


def plan_reuse(store_r, repo, cfg, layer, cur_commit, cur_tree, cur_diff, tver,
               cmd="", allow_any_diff=False):
    """找得到候選項目集合才回決策，找不到回 None（照舊實跑）。

    候選只認完整全綠整輪：status=pass、complete=1（記錄時是非 partial 的整層跑、
    且報告每項都 pass）、指令與這次相同。滿足其一：
    - tree 完全相同；
    - 只差白名單文件（docs/、或 game/data/tests/tools 以外的 *.md）。
    selftest 層還要求 diff 檔案清單與這次相同（同一批選法選出的項目才可比），
    gate 這類固定層 allow_any_diff=True 只比項目集合本身。
    回 {"set": 候選, "src_tree": 來源 tree, "reusable": {項目: 紀錄}, "remaining": [要實跑的項目]}。
    """
    if not cur_tree:
        return None
    cur_diff = sorted({str(x) for x in (cur_diff or ())})
    cur_cmd = normalize_cmd(cmd)
    for cand in store_r.item_sets(layer, tver, status="pass", limit=30):
        if not cand.get("items"):
            continue
        if cand.get("status") != "pass" or not cand.get("complete"):
            continue                                    # 只認完整全綠整輪
        if normalize_cmd(cand.get("cmd") or "") != cur_cmd:
            continue                                    # 指令／旗標不同不沿用
        if not allow_any_diff and sorted(cand.get("diff_files") or []) != cur_diff:
            continue
        src_tree = cand.get("tree_hash") or ""
        if src_tree != cur_tree:
            fb = getattr(repo, "files_between", None)
            try:
                between = fb(cand.get("commit_sha"), cur_commit) if fb else []
            except Exception:
                between = []
            if not docs_equivalent(between):
                continue
        reusable, remaining = {}, []
        for item in cand["items"]:
            if store_r.has_bad(src_tree, item, tver, cmd=cur_cmd) or \
                    store_r.has_bad(cur_tree, item, tver, cmd=cur_cmd):
                remaining.append(item)
                continue
            row = store_r.lookup(cur_tree, item, tver, cmd=cur_cmd) or \
                store_r.lookup(src_tree, item, tver, cmd=cur_cmd)
            if row:
                reusable[item] = row
            else:
                remaining.append(item)
        return {"set": cand, "src_tree": src_tree, "reusable": reusable, "remaining": remaining}
    return None


def reuse_lines(dec) -> List[str]:
    """決策的沿用標示行：沿用 <來源>＠tree <前 9 碼>（逐來源一群一行，來源＝run 幾號或看板單號）。"""
    by_src: Dict[str, str] = {}
    for item, row in (dec.get("reusable") or {}).items():
        src = row.get("source") or (f"run {row.get('run_id')}" if row.get('run_id') else "run ?")
        by_src.setdefault(src, row.get("tree_hash") or dec.get("src_tree") or "")
    return [f"沿用 {src}＠tree {(t or '')[:9]}" for src, t in sorted(by_src.items())]


class ReuseStore(Protocol):
    """存放介面：本張用本機狀態庫實作（DbReuseStore），之後可換共用儲存。"""

    def record_pass(self, tree, item, tver, cmd="", run_id=None, source="", commit_sha="", wall_s=None, cpu_s=None, at=None) -> bool: ...
    def record_bad(self, tree, item, tver, cmd="", run_id=None, source="", commit_sha="", at=None) -> bool: ...
    def lookup(self, tree, item, tver, cmd="") -> Optional[dict]: ...
    def has_bad(self, tree, item, tver, cmd="") -> bool: ...
    def record_item_set(self, layer, tree, commit_sha, base_sha, tver, items, diff_files, status,
                        cmd="", complete=False, run_id=None, source="", wall_s=None, cpu_s=None, at=None) -> int: ...
    def item_sets(self, layer, tver, status=None, limit=20) -> List[dict]: ...


def _now(at):
    return float(at) if at is not None else time.time()


class DbReuseStore:
    """本機狀態庫實作：reuse_results（逐項綠／壞）＋reuse_item_sets（每跑的項目集合）。"""

    def __init__(self, con):
        self.con = con

    def _row(self, key):
        r = self.con.execute(
            "SELECT key,tree_hash,item,tool_version,cmd,status,run_id,source,commit_sha,wall_s,cpu_s,at"
            " FROM reuse_results WHERE key=?", (key,)).fetchone()
        return dict(r) if r is not None else None

    def record_pass(self, tree, item, tver, cmd="", run_id=None, source="", commit_sha="", wall_s=None, cpu_s=None, at=None) -> bool:
        if not tree or not normalize_item(item):
            return False
        key = make_key(tree, item, tver, cmd)
        old = self._row(key)
        if old is not None and old["status"] == "bad":
            return False                                      # 曾紅過：綠紀錄不蓋掉壞紀錄
        self.con.execute(
            "INSERT INTO reuse_results(key,tree_hash,item,tool_version,cmd,status,run_id,source,commit_sha,wall_s,cpu_s,at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(key) DO UPDATE SET status='pass',run_id=excluded.run_id,source=excluded.source,"
            "commit_sha=excluded.commit_sha,wall_s=excluded.wall_s,cpu_s=excluded.cpu_s,at=excluded.at",
            (key, str(tree), normalize_item(item), str(tver), normalize_cmd(cmd), "pass", run_id, str(source or ""),
             str(commit_sha or ""), wall_s, cpu_s, _now(at)))
        return True

    def record_bad(self, tree, item, tver, cmd="", run_id=None, source="", commit_sha="", at=None) -> bool:
        if not tree or not normalize_item(item):
            return False
        key = make_key(tree, item, tver, cmd)
        self.con.execute(
            "INSERT INTO reuse_results(key,tree_hash,item,tool_version,cmd,status,run_id,source,commit_sha,wall_s,cpu_s,at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(key) DO UPDATE SET status='bad',run_id=excluded.run_id,source=excluded.source,"
            "commit_sha=excluded.commit_sha,at=excluded.at",
            (key, str(tree), normalize_item(item), str(tver), normalize_cmd(cmd), "bad", run_id, str(source or ""),
             str(commit_sha or ""), None, None, _now(at)))
        return True

    def lookup(self, tree, item, tver, cmd="") -> Optional[dict]:
        if not tree:
            return None
        r = self._row(make_key(tree, item, tver, cmd))
        return r if r is not None and r["status"] == "pass" else None

    def has_bad(self, tree, item, tver, cmd="") -> bool:
        if not tree:
            return False
        r = self._row(make_key(tree, item, tver, cmd))
        return bool(r is not None and r["status"] == "bad")

    def record_item_set(self, layer, tree, commit_sha, base_sha, tver, items, diff_files, status,
                        cmd="", complete=False, run_id=None, source="", wall_s=None, cpu_s=None, at=None) -> int:
        cur = self.con.execute(
            "INSERT INTO reuse_item_sets(layer,tree_hash,commit_sha,base_sha,tool_version,items,diff_files,status,"
            "cmd,complete,run_id,source,wall_s,cpu_s,at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (str(layer), str(tree), str(commit_sha or ""), str(base_sha or ""), str(tver),
             json.dumps([normalize_item(x) for x in items], ensure_ascii=False),
             json.dumps(sorted({str(x) for x in (diff_files or ())}), ensure_ascii=False),
             str(status), normalize_cmd(cmd), 1 if complete else 0, run_id, str(source or ""), wall_s, cpu_s, _now(at)))
        return int(cur.lastrowid)

    def item_sets(self, layer, tver, status=None, limit=20) -> List[dict]:
        sql = ("SELECT id,layer,tree_hash,commit_sha,base_sha,tool_version,items,diff_files,status,"
               "cmd,complete,run_id,source,wall_s,cpu_s,at FROM reuse_item_sets WHERE layer=? AND tool_version=?")
        args: list = [str(layer), str(tver)]
        if status:
            sql += " AND status=?"
            args.append(str(status))
        sql += " ORDER BY id DESC LIMIT ?"
        args.append(int(limit))
        out = []
        for r in self.con.execute(sql, args).fetchall():
            d = dict(r)
            try:
                d["items"] = json.loads(d.pop("items") or "[]")
            except ValueError:
                d["items"] = []
            try:
                d["diff_files"] = json.loads(d.pop("diff_files") or "[]")
            except ValueError:
                d["diff_files"] = []
            out.append(d)
        return out
