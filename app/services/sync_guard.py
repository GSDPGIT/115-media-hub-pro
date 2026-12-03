"""目录树与增量同步「防误删熔断保护」引擎 (Generation-Bound Transactional Sync Remove-Guard — 修复 P1-06).

安全与一致性机制：
1. 完整不可变计划与全量指纹：使用 SQLite `pro_sync_guard_events` + `pro_sync_guard_items` 保存完整待删名单（无 10,000 条截断、无前 50 条哈希碰撞），并绑定触发当时的扫描世代 `generation_token`；
2. 单次显式执行（不留跨轮次幽灵放行票据）：管理员点击「批准执行」时逐条核验当前 `local_files` / `monitor_files` 所有权与 `scan_token`——若某路径已被后续扫描恢复或被其他监控任务接管，自动跳过并标为 `skipped_restored`；
3. 逐项事务落账：仅当物理 `.strm` 成功删除（或本已不存在）时才在同一事务内移除对应索引行；若文件或数据库异常，保留原索引行并将事件置为 `partial_failed` 支持安全重试，绝不吞错销账。
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Sequence


class SyncRemoveGuard:
    def __init__(self, state_file: str = "") -> None:
        self._lock = threading.Lock()
        self.state_file = state_file
        self._db_path = (state_file if state_file.endswith(".db") else (state_file + ".sqlite")) if state_file else ":memory:"
        self._mem_conn: Optional[sqlite3.Connection] = None
        self._init_db()

    def _conn(self) -> sqlite3.Connection:
        if self._db_path == ":memory:":
            if self._mem_conn is None:
                self._mem_conn = sqlite3.connect(":memory:", check_same_thread=False)
                self._mem_conn.row_factory = sqlite3.Row
            return self._mem_conn
        parent = os.path.dirname(self._db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(self._db_path, timeout=25)
        conn.row_factory = sqlite3.Row
        return conn

    def _close_if_disk(self, conn: sqlite3.Connection) -> None:
        if conn is not self._mem_conn:
            conn.close()

    def _init_db(self) -> None:
        with self._lock:
            conn = self._conn()
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pro_sync_guard_events (
                        event_id TEXT PRIMARY KEY,
                        scope_id TEXT NOT NULL,
                        generation_token TEXT NOT NULL DEFAULT '',
                        created_at INTEGER NOT NULL,
                        total_alive_count INTEGER NOT NULL,
                        delete_count INTEGER NOT NULL,
                        ratio REAL NOT NULL,
                        threshold_ratio REAL NOT NULL,
                        status TEXT NOT NULL DEFAULT 'pending_confirm',
                        sample_json TEXT NOT NULL DEFAULT '[]',
                        last_error TEXT NOT NULL DEFAULT ''
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS pro_sync_guard_items (
                        event_id TEXT NOT NULL,
                        rel_path TEXT NOT NULL,
                        expected_scan_token TEXT NOT NULL DEFAULT '',
                        item_status TEXT NOT NULL DEFAULT 'pending',
                        error_text TEXT NOT NULL DEFAULT '',
                        PRIMARY KEY (event_id, rel_path)
                    )
                    """
                )
                conn.commit()
            finally:
                self._close_if_disk(conn)

    def evaluate_deletion_batch(
        self,
        scope_id: str,
        total_alive_count: int,
        candidate_deletes: Sequence[Dict[str, Any]],
        max_ratio: float = 0.01,
        min_trigger_count: int = 20,
        generation_token: str = "",
    ) -> Dict[str, Any]:
        """评估本轮待删列表是否触发防误删熔断。返回 `allowed=True` 表示安全可删，`allowed=False` 表示已熔断挂起。"""
        del_count = len(candidate_deletes)
        if del_count == 0 or del_count < max(1, int(min_trigger_count)):
            return {"allowed": True, "reason": "below_min_count", "delete_count": del_count}

        denom = max(1, int(total_alive_count))
        ratio = del_count / denom
        if ratio <= float(max_ratio):
            return {"allowed": True, "reason": "within_safe_ratio", "delete_count": del_count, "ratio": round(ratio, 5)}

        # 对全量已排序候选路径与预期 scan_token 计算 SHA-256，杜绝前 50 条截断碰撞
        hasher = hashlib.sha256()
        hasher.update(f"{scope_id}|{generation_token}|{del_count}|".encode("utf-8"))
        normalized_items: List[Tuple[str, str]] = []
        for x in candidate_deletes:
            p = str(x.get("path") or x.get("id") or "").strip()
            tok = str(x.get("scan_token") or "").strip()
            if p:
                normalized_items.append((p, tok))
        normalized_items.sort(key=lambda pair: pair[0])
        for p, tok in normalized_items:
            hasher.update(f"{p}:{tok}\n".encode("utf-8"))

        safe_scope = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in str(scope_id or "root"))[:32]
        event_id = f"{safe_scope}-{hasher.hexdigest()[:16]}"

        with self._lock:
            conn = self._conn()
            try:
                existing = conn.execute("SELECT status FROM pro_sync_guard_events WHERE event_id = ?", (event_id,)).fetchone()
                if not existing or existing["status"] == "cancelled":
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO pro_sync_guard_events (
                            event_id, scope_id, generation_token, created_at,
                            total_alive_count, delete_count, ratio, threshold_ratio,
                            status, sample_json, last_error
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending_confirm', ?, '')
                        """,
                        (
                            event_id,
                            str(scope_id),
                            str(generation_token or ""),
                            int(time.time()),
                            denom,
                            len(normalized_items),
                            round(ratio, 4),
                            float(max_ratio),
                            json.dumps(list(candidate_deletes[:50]), ensure_ascii=False),
                        ),
                    )
                    conn.execute("DELETE FROM pro_sync_guard_items WHERE event_id = ?", (event_id,))
                    conn.executemany(
                        """
                        INSERT INTO pro_sync_guard_items(event_id, rel_path, expected_scan_token, item_status, error_text)
                        VALUES (?, ?, ?, 'pending', '')
                        """,
                        [(event_id, p, tok) for p, tok in normalized_items],
                    )
                    conn.commit()
            finally:
                self._close_if_disk(conn)

        return {
            "allowed": False,
            "reason": "circuit_breaker_tripped",
            "event_id": event_id,
            "delete_count": len(normalized_items),
            "total_alive_count": denom,
            "ratio": round(ratio, 4),
        }

    def list_events(self) -> List[Dict[str, Any]]:
        with self._lock:
            conn = self._conn()
            try:
                rows = conn.execute(
                    "SELECT * FROM pro_sync_guard_events ORDER BY created_at DESC"
                ).fetchall()
                out: List[Dict[str, Any]] = []
                for r in rows:
                    cnt_row = conn.execute(
                        "SELECT COUNT(*) FROM pro_sync_guard_items WHERE event_id = ? AND item_status IN ('pending', 'failed')",
                        (r["event_id"],),
                    ).fetchone()
                    d = dict(r)
                    try:
                        d["sample_items"] = json.loads(d.pop("sample_json", "[]"))
                    except Exception:
                        d["sample_items"] = []
                    d["held_count"] = int(cnt_row[0] or 0)
                    out.append(d)
                return out
            finally:
                self._close_if_disk(conn)

    def get_event(self, event_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            conn = self._conn()
            try:
                row = conn.execute("SELECT * FROM pro_sync_guard_events WHERE event_id = ?", (event_id,)).fetchone()
                if not row:
                    return None
                items = conn.execute(
                    "SELECT rel_path, expected_scan_token, item_status, error_text FROM pro_sync_guard_items WHERE event_id = ? ORDER BY rel_path",
                    (event_id,),
                ).fetchall()
                d = dict(row)
                d["held_paths"] = [r["rel_path"] for r in items if r["item_status"] in ("pending", "failed")]
                d["items"] = [dict(r) for r in items]
                return d
            finally:
                self._close_if_disk(conn)

    def execute_approved_event(
        self,
        event_id: str,
        app_db_path: str,
        delete_strm_fn: Callable[[str], bool],
        strm_root: str = "",
    ) -> Dict[str, Any]:
        """执行已确认的熔断计划：核验每条路径未被新扫描恢复或被其他任务接管，逐项事务删文件与索引。"""
        with self._lock:
            conn = self._conn()
            try:
                ev = conn.execute("SELECT * FROM pro_sync_guard_events WHERE event_id = ?", (event_id,)).fetchone()
                if not ev:
                    return {"ok": False, "msg": "熔断事件不存在", "deleted_strm_count": 0, "skipped_restored_count": 0, "failed_count": 0}
                if ev["status"] not in ("pending_confirm", "partial_failed"):
                    return {"ok": False, "msg": f"当前事件状态 ({ev['status']}) 不可重复执行", "deleted_strm_count": 0, "skipped_restored_count": 0, "failed_count": 0}
                pending_items = conn.execute(
                    "SELECT rel_path, expected_scan_token FROM pro_sync_guard_items WHERE event_id = ? AND item_status IN ('pending', 'failed')",
                    (event_id,),
                ).fetchall()
            finally:
                self._close_if_disk(conn)

        deleted_cnt = 0
        skipped_restored = 0
        failed_cnt = 0
        item_updates: List[Tuple[str, str, str, str]] = []

        app_conn: Optional[sqlite3.Connection] = None
        if app_db_path and os.path.isfile(app_db_path):
            app_conn = sqlite3.connect(app_db_path, timeout=25)
            app_conn.row_factory = sqlite3.Row

        try:
            has_local_files = False
            has_monitor_files = False
            if app_conn is not None:
                tbls = {r[0] for r in app_conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                has_local_files = "local_files" in tbls
                has_monitor_files = "monitor_files" in tbls

            for row in pending_items:
                rel_p = str(row["rel_path"])
                exp_tok = str(row["expected_scan_token"] or "")

                # 1. 所有权与世代校验：若后续扫描已刷新该文件的 scan_token，或普通监控任务正在引用该 STRM，严禁删除
                if app_conn is not None:
                    if has_local_files:
                        lf = app_conn.execute("SELECT scan_token FROM local_files WHERE relative_path = ?", (rel_p,)).fetchone()
                        if lf is None:
                            skipped_restored += 1
                            item_updates.append(("skipped_restored", "index_already_absent", event_id, rel_p))
                            continue
                        cur_tok = str(lf["scan_token"] or "")
                        if exp_tok and cur_tok and cur_tok != exp_tok:
                            skipped_restored += 1
                            item_updates.append(("skipped_restored", f"restored_by_scan_{cur_tok}", event_id, rel_p))
                            continue
                    if has_monitor_files:
                        stem_rel = rel_p[:-5] if rel_p.lower().endswith(".strm") else rel_p
                        mf = app_conn.execute(
                            "SELECT 1 FROM monitor_files WHERE local_rel_path = ? OR local_rel_path = ? LIMIT 1",
                            (stem_rel, rel_p),
                        ).fetchone()
                        if mf is not None:
                            skipped_restored += 1
                            item_updates.append(("skipped_restored", "referenced_by_monitor_task", event_id, rel_p))
                            continue

                # 2. 执行物理 STRM 删除并校验文件确实已不存在
                try:
                    did_del = bool(delete_strm_fn(rel_p))
                    still_exists = False
                    if strm_root:
                        cand = os.path.join(strm_root, rel_p.lstrip("/\\"))
                        still_exists = os.path.exists(cand)
                    if still_exists:
                        failed_cnt += 1
                        item_updates.append(("failed", "file_still_exists_after_delete", event_id, rel_p))
                        continue

                    if app_conn is not None and has_local_files:
                        if exp_tok:
                            app_conn.execute(
                                "DELETE FROM local_files WHERE relative_path = ? AND scan_token = ?",
                                (rel_p, exp_tok),
                            )
                        else:
                            app_conn.execute("DELETE FROM local_files WHERE relative_path = ?", (rel_p,))
                        app_conn.commit()

                    if did_del:
                        deleted_cnt += 1
                    item_updates.append(("deleted", "", event_id, rel_p))
                except Exception as exc:
                    if app_conn is not None:
                        try:
                            app_conn.rollback()
                        except Exception:
                            pass
                    failed_cnt += 1
                    item_updates.append(("failed", str(exc)[:180], event_id, rel_p))
        finally:
            if app_conn is not None:
                app_conn.close()

        with self._lock:
            conn = self._conn()
            try:
                conn.executemany(
                    "UPDATE pro_sync_guard_items SET item_status = ?, error_text = ? WHERE event_id = ? AND rel_path = ?",
                    item_updates,
                )
                if failed_cnt > 0:
                    conn.execute(
                        "UPDATE pro_sync_guard_events SET status = 'partial_failed', last_error = ? WHERE event_id = ?",
                        (f"{failed_cnt} 项删除失败，原索引已保留可重试", event_id),
                    )
                else:
                    conn.execute("DELETE FROM pro_sync_guard_items WHERE event_id = ?", (event_id,))
                    conn.execute("DELETE FROM pro_sync_guard_events WHERE event_id = ?", (event_id,))
                conn.commit()
            finally:
                self._close_if_disk(conn)

        return {
            "ok": failed_cnt == 0,
            "event_id": event_id,
            "deleted_strm_count": deleted_cnt,
            "skipped_restored_count": skipped_restored,
            "failed_count": failed_cnt,
        }

    def cancel_event(self, event_id: str) -> bool:
        with self._lock:
            conn = self._conn()
            try:
                conn.execute("DELETE FROM pro_sync_guard_items WHERE event_id = ?", (event_id,))
                cur = conn.execute("DELETE FROM pro_sync_guard_events WHERE event_id = ?", (event_id,))
                conn.commit()
                return int(cur.rowcount or 0) > 0
            finally:
                self._close_if_disk(conn)


_GLOBAL_GUARD_LOCK = threading.Lock()
_GLOBAL_GUARD_INSTANCE: Optional[SyncRemoveGuard] = None


def get_global_sync_guard(state_file: str) -> SyncRemoveGuard:
    global _GLOBAL_GUARD_INSTANCE
    with _GLOBAL_GUARD_LOCK:
        if _GLOBAL_GUARD_INSTANCE is None or (state_file and _GLOBAL_GUARD_INSTANCE.state_file != state_file):
            _GLOBAL_GUARD_INSTANCE = SyncRemoveGuard(state_file)
        return _GLOBAL_GUARD_INSTANCE
