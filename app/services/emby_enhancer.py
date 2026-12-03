"""Emby 高阶体验与播放安全总控：多版本合并、片头自动跳过 (IntroSkip)、客户端并发流控锁与家庭观影数据大屏.

安全与统计校准加固 (P1-10, P2-01, P2-03)：
1. 所有 Emby 上游请求统一通过 `X-Emby-Token` 请求头认证，杜绝 URL 泄露 `api_key`；
2. 同片多版本合并支持两阶段计划确认 (`dry_run=True` -> `plan_id` -> `confirm_plan_id`) 与逐组回执，失败不丢回执、重试幂等跳过已完成组；
3. 将 302 近期取链租约 (`recent_302_link_leases`) 与真实播放会话分离，观影大屏将 `play_302`（取链探测）与真实播放分开统计，并按 `(user_name, item_id)` 在 10 分钟窗口内去重，消除播放器预检/双入口虚高计数。
"""

from __future__ import annotations

import json
import os
import re
import secrets
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter
from typing import Any, Dict, List, Optional, Sequence, Tuple


DEFAULT_BLOCKED_SCRAPER_UAS = (
    "aria2",
    "thunder",
    "xunlei",
    "wget",
    "curl/",
    "python-requests",
    "go-http-client",
    "idm/",
    "fdm/",
    "motrix",
)


class PlaybackTrafficGuard:
    """保护 `/emby302` 免受第三方爬虫播放器预加载扫流与账号盗刷风控。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._ip_hits: Dict[str, List[float]] = {}
        self._active_leases: Dict[Tuple[str, str], float] = {}
        self._verified_sessions: Dict[Tuple[str, str], float] = {}
        self.blocked_count = 0

    def check_play_permission(
        self,
        client_ip: str,
        user_agent: str,
        item_id: str,
        ua_whitelist: Optional[Sequence[str]] = None,
        max_concurrent_streams: int = 0,
        max_requests_per_min: int = 45,
        lease_ttl_sec: int = 180,
        user_id: str = "",
        is_probe: bool = False,
    ) -> Dict[str, Any]:
        ip = str(client_ip or "unknown").strip()
        ua = str(user_agent or "").strip()
        ua_low = ua.lower()
        now = time.time()

        for bad in DEFAULT_BLOCKED_SCRAPER_UAS:
            if bad in ua_low:
                with self._lock:
                    self.blocked_count += 1
                return {"allowed": False, "code": 403, "reason": f"已拦截高危下载器/爬虫客户端 ({bad})"}

        allow_tokens = [str(x).strip().lower() for x in (ua_whitelist or []) if str(x).strip()]
        if allow_tokens and not any(tok in ua_low for tok in allow_tokens):
            with self._lock:
                self.blocked_count += 1
            return {"allowed": False, "code": 403, "reason": "当前客户端不在允许播放的机型白名单内"}

        with self._lock:
            hits = [t for t in self._ip_hits.get(ip, []) if now - t < 60.0]
            if max_requests_per_min > 0 and len(hits) >= int(max_requests_per_min):
                self.blocked_count += 1
                return {"allowed": False, "code": 429, "reason": "直链请求过于频繁（疑似批量扫流），已触发防风控限流保护"}
            hits.append(now)
            self._ip_hits[ip] = hits

            for k, exp in list(self._active_leases.items()):
                if now >= exp:
                    self._active_leases.pop(k, None)
            for sk, sexp in list(self._verified_sessions.items()):
                if now >= sexp:
                    self._verified_sessions.pop(sk, None)

            actor = str(user_id or ip).strip() or ip
            lease_key = (actor, str(item_id or ""))
            if not is_probe:
                if max_concurrent_streams > 0 and lease_key not in self._active_leases:
                    if len(self._active_leases) >= int(max_concurrent_streams):
                        self.blocked_count += 1
                        return {
                            "allowed": False,
                            "code": 429,
                            "reason": f"已达到系统设定的最大同时播放路数上限 ({max_concurrent_streams} 路)",
                        }
                self._active_leases[lease_key] = now + max(30, int(lease_ttl_sec))
            active_cnt = len(self._active_leases)

        return {
            "allowed": True,
            "active_streams": active_cnt,
            "recent_302_link_leases": active_cnt,
        }

    def notify_playback_session(self, user_name: str, item_id: str, stopped: bool = False, ttl_sec: int = 1200) -> None:
        key = (str(user_name or "").strip(), str(item_id or "").strip())
        with self._lock:
            if stopped:
                self._verified_sessions.pop(key, None)
                self._active_leases.pop(key, None)
            else:
                self._verified_sessions[key] = time.time() + max(60, int(ttl_sec))

    def stats(self) -> Dict[str, Any]:
        now = time.time()
        with self._lock:
            for k, exp in list(self._active_leases.items()):
                if now >= exp:
                    self._active_leases.pop(k, None)
            for sk, sexp in list(self._verified_sessions.items()):
                if now >= sexp:
                    self._verified_sessions.pop(sk, None)
            return {
                "active_streams": len(self._active_leases),
                "recent_302_link_leases": len(self._active_leases),
                "verified_emby_sessions": len(self._verified_sessions),
                "metric_semantics": "recent_302_link_leases",
                "blocked_requests": self.blocked_count,
            }


GLOBAL_TRAFFIC_GUARD = PlaybackTrafficGuard()


def _ensure_merge_plan_table(db_path: str) -> None:
    if not db_path:
        return
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=15)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_batch_plans (
                plan_id TEXT PRIMARY KEY,
                kind TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'planned',
                items_json TEXT NOT NULL DEFAULT '[]'
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def auto_merge_emby_movie_versions(
    emby_url: str,
    api_key: str,
    dry_run: bool = True,
    timeout: int = 25,
    db_path: str = "",
    confirm_plan_id: str = "",
) -> Dict[str, Any]:
    """扫描 Emby 全库电影，按两阶段确认将相同 TMDB ID 的重复卡片合并为多版本，并返回逐组状态回执。"""
    base = emby_url.rstrip("/")
    req_headers = {"Accept": "application/json", "X-Emby-Token": str(api_key or "").strip()}

    if not dry_run and confirm_plan_id and db_path:
        _ensure_merge_plan_table(db_path)
        conn = sqlite3.connect(db_path, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            prow = conn.execute(
                "SELECT * FROM pro_batch_plans WHERE plan_id = ? AND kind = 'merge_versions'",
                (confirm_plan_id,),
            ).fetchone()
            if not prow:
                raise ValueError(f"多版本合并计划不存在: {confirm_plan_id}")
            if int(time.time()) > int(prow["expires_at"]):
                raise ValueError("多版本合并计划已过期，请重新扫描预览")
            groups = json.loads(str(prow["items_json"] or "[]"))
        finally:
            conn.close()

        any_failed = False
        applied_count = 0
        for g in groups:
            if g.get("status") == "merged":
                g["action"] = "skipped_already_merged"
                continue
            ids = [str(x) for x in (g.get("merged_item_ids") or []) if x]
            if len(ids) < 2:
                g["status"] = "skipped"
                continue
            try:
                m_url = f"{base}/emby/Videos/MergeVersions?Ids={urllib.parse.quote(','.join(ids))}"
                with urllib.request.urlopen(urllib.request.Request(m_url, data=b"", method="POST", headers=req_headers), timeout=timeout) as mr:
                    mr.read()
                g["status"] = "merged"
                g["action"] = "merged"
                applied_count += 1
            except Exception as exc:
                any_failed = True
                g["status"] = "failed"
                g["action"] = "failed"
                g["error"] = str(exc)[:120]

        c_up = sqlite3.connect(db_path, timeout=15)
        try:
            c_up.execute(
                "UPDATE pro_batch_plans SET status = ?, items_json = ? WHERE plan_id = ?",
                ("partial_failed" if any_failed else "completed", json.dumps(groups, ensure_ascii=False), confirm_plan_id),
            )
            c_up.commit()
        finally:
            c_up.close()

        return {
            "ok": not any_failed,
            "dry_run": False,
            "plan_id": confirm_plan_id,
            "merged_group_count": applied_count,
            "groups": groups[:50],
        }

    url = (
        f"{base}/emby/Items?Recursive=true&IncludeItemTypes=Movie"
        f"&Fields=ProviderIds,MediaSources,Path&Limit=15000"
    )
    with urllib.request.urlopen(urllib.request.Request(url, headers=req_headers), timeout=timeout) as r:
        movies = (json.loads(r.read().decode("utf-8", "ignore")).get("Items")) or []

    by_tmdb: Dict[str, List[Dict[str, Any]]] = {}
    for m in movies:
        pids = m.get("ProviderIds") or {}
        tid = str(pids.get("Tmdb") or pids.get("tmdb") or "").strip()
        if tid:
            by_tmdb.setdefault(tid, []).append(m)

    merged_groups: List[Dict[str, Any]] = []
    any_failed = False
    for tid, group in by_tmdb.items():
        if len(group) < 2:
            continue
        ids = [str(x.get("Id") or "") for x in group if x.get("Id")]
        if len(ids) < 2:
            continue
        item_rec: Dict[str, Any] = {
            "tmdb_id": tid,
            "title": str(group[0].get("Name") or ""),
            "merged_item_ids": ids,
            "version_count": len(ids),
            "status": "planned" if dry_run else "merged",
        }
        if not dry_run:
            try:
                m_url = f"{base}/emby/Videos/MergeVersions?Ids={urllib.parse.quote(','.join(ids))}"
                with urllib.request.urlopen(urllib.request.Request(m_url, data=b"", method="POST", headers=req_headers), timeout=timeout) as mr:
                    mr.read()
            except Exception as exc:
                any_failed = True
                item_rec["status"] = "failed"
                item_rec["error"] = str(exc)[:120]
        merged_groups.append(item_rec)

    plan_id = ""
    if dry_run and db_path:
        _ensure_merge_plan_table(db_path)
        plan_id = f"mrg_{int(time.time())}_{secrets.token_hex(4)}"
        now_ts = int(time.time())
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            conn.execute(
                """
                INSERT INTO pro_batch_plans(plan_id, kind, created_at, expires_at, status, items_json)
                VALUES (?, 'merge_versions', ?, ?, 'planned', ?)
                """,
                (plan_id, now_ts, now_ts + 1800, json.dumps(merged_groups, ensure_ascii=False)),
            )
            conn.commit()
        finally:
            conn.close()

    return {
        "ok": not any_failed,
        "dry_run": dry_run,
        "plan_id": plan_id,
        "scanned_movies": len(movies),
        "merged_group_count": len(merged_groups),
        "groups": merged_groups[:50],
    }


def query_intro_timestamps(tmdb_id: str, season: int = 1, episode: int = 1, timeout: int = 10) -> Dict[str, Any]:
    """查询 TheIntroDB 社区片头时间戳库（支持追剧自动跳过片头，未收录时返回标准片头建议区间）。"""
    tid = str(tmdb_id or "").strip()
    if not tid.isdigit():
        raise ValueError("请输入数字格式的剧集 TMDB ID")
    qs = urllib.parse.urlencode({"tmdb_id": tid, "season": int(season), "episode": int(episode)})
    url = f"https://api.theintrodb.org/v1/media?{qs}"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "115-Media-Hub-Pro/1.0", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", "ignore"))
        intro = data.get("intro") or data
        start_ms = intro.get("start_ms") if "start_ms" in intro else (float(intro.get("start_sec", 0)) * 1000 if "start_sec" in intro else None)
        end_ms = intro.get("end_ms") if "end_ms" in intro else (float(intro.get("end_sec", 0)) * 1000 if "end_sec" in intro else None)
        if start_ms is not None and end_ms is not None and float(end_ms) > float(start_ms):
            return {
                "ok": True,
                "matched": True,
                "source": "theintrodb",
                "tmdb_id": tid,
                "season": int(season),
                "episode": int(episode),
                "intro_start_sec": round(float(start_ms) / 1000.0, 1),
                "intro_end_sec": round(float(end_ms) / 1000.0, 1),
            }
    except Exception:
        pass
    return {
        "ok": True,
        "matched": False,
        "source": "heuristic_default",
        "tmdb_id": tid,
        "season": int(season),
        "episode": int(episode),
        "intro_start_sec": 0.0,
        "intro_end_sec": 85.0,
    }


def ensure_analytics_table(db_path: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_playback_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at INTEGER NOT NULL,
                event_type TEXT NOT NULL DEFAULT 'play',
                item_id TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL DEFAULT '',
                media_type TEXT NOT NULL DEFAULT 'movie',
                user_name TEXT NOT NULL DEFAULT '家庭成员',
                client_name TEXT NOT NULL DEFAULT 'Emby',
                resolution TEXT NOT NULL DEFAULT ''
            )
            """
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_play_created ON pro_playback_events(created_at DESC)")
        conn.commit()
    finally:
        conn.close()


def record_playback_event(
    db_path: str,
    title: str,
    event_type: str = "play",
    item_id: str = "",
    media_type: str = "movie",
    user_name: str = "家庭成员",
    client_name: str = "Emby",
    resolution: str = "",
    dedup_window_sec: int = 600,
) -> None:
    """记录播放或 302 取链事件；对已认证的同用户+同条目在 `dedup_window_sec` 内去重，防止预检/重试或双入口抬高播放量。"""
    try:
        ensure_analytics_table(db_path)
        now_ts = int(time.time())
        ev_type = str(event_type or "play")[:32]
        iid = str(item_id or "")[:64]
        uname = str(user_name or "家庭成员")[:64]
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            if iid and dedup_window_sec > 0:
                if ev_type == "play_302":
                    dup = conn.execute(
                        """
                        SELECT 1 FROM pro_playback_events
                        WHERE event_type = 'play_302' AND item_id = ? AND user_name = ? AND created_at >= ?
                        LIMIT 1
                        """,
                        (iid, uname, now_ts - int(dedup_window_sec)),
                    ).fetchone()
                else:
                    dup = conn.execute(
                        """
                        SELECT 1 FROM pro_playback_events
                        WHERE event_type != 'play_302' AND item_id = ? AND user_name = ? AND created_at >= ?
                        LIMIT 1
                        """,
                        (iid, uname, now_ts - int(dedup_window_sec)),
                    ).fetchone()
                if dup:
                    return

            conn.execute(
                """
                INSERT INTO pro_playback_events(created_at, event_type, item_id, title, media_type, user_name, client_name, resolution)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now_ts,
                    ev_type,
                    iid,
                    str(title or "未知影片")[:200],
                    str(media_type or "movie")[:16],
                    uname,
                    str(client_name or "Emby")[:64],
                    str(resolution or "")[:16],
                ),
            )
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


def build_analytics_dashboard(db_path: str, strm_root: str, cache_stats: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """生成 Tautulli 风格媒体中心健康度与观影统计大屏数据（严格区分真实播放与 302 近期取链请求）。"""
    ensure_analytics_table(db_path)

    total_strm = 0
    res_counter: Counter[str] = Counter()
    hdr_counter: Counter[str] = Counter()
    cat_counter: Counter[str] = Counter()

    if strm_root and os.path.isdir(strm_root):
        for root, _dirs, files in os.walk(strm_root):
            for fn in files:
                if not fn.lower().endswith(".strm"):
                    continue
                total_strm += 1
                rel = os.path.relpath(os.path.join(root, fn), strm_root).replace("\\", "/")
                parts = [p for p in rel.split("/") if p]
                cat = parts[0] if len(parts) > 1 else "默认媒体库"
                cat_counter[cat] += 1

                probe = f"{rel}"
                if re.search(r"(?:4K|2160[pP]|UHD)", probe, re.I):
                    res_counter["4K"] += 1
                elif re.search(r"(?:2K|1440[pP])", probe, re.I):
                    res_counter["2K"] += 1
                elif re.search(r"1080[pPiI]", probe, re.I):
                    res_counter["1080P"] += 1
                else:
                    res_counter["其他/标准"] += 1

                if re.search(r"(?:Dolby\s*Vision|\bDoVi\b|\bDV\b|杜比视界)", probe, re.I):
                    hdr_counter["Dolby Vision"] += 1
                elif re.search(r"HDR", probe, re.I):
                    hdr_counter["HDR10/HDR10+"] += 1
                else:
                    hdr_counter["SDR"] += 1
                if total_strm >= 60000:
                    break
            if total_strm >= 60000:
                break

    since_30d = int(time.time()) - 30 * 86400
    conn = sqlite3.connect(db_path, timeout=15)
    try:
        verified_plays = int(
            conn.execute(
                "SELECT COUNT(*) FROM pro_playback_events WHERE created_at >= ? AND event_type != 'play_302'",
                (since_30d,),
            ).fetchone()[0]
            or 0
        )
        link_requests_30d = int(
            conn.execute(
                "SELECT COUNT(*) FROM pro_playback_events WHERE created_at >= ? AND event_type = 'play_302'",
                (since_30d,),
            ).fetchone()[0]
            or 0
        )
        # 若未配置 Webhook、仅有已认证 302 播放会话去重记录，则回退展示去重后的会话数，同时单独披露 link_requests_last_30d
        where_rank = "created_at >= ? AND event_type != 'play_302'" if verified_plays > 0 else "created_at >= ?"
        total_plays = verified_plays if verified_plays > 0 else link_requests_30d

        top_titles = [
            {"title": r[0], "plays": r[1]}
            for r in conn.execute(
                f"SELECT title, COUNT(*) AS c FROM pro_playback_events WHERE {where_rank} GROUP BY title ORDER BY c DESC LIMIT 10",
                (since_30d,),
            ).fetchall()
        ]
        top_users = [
            {"user": r[0], "plays": r[1]}
            for r in conn.execute(
                f"SELECT user_name, COUNT(*) AS c FROM pro_playback_events WHERE {where_rank} GROUP BY user_name ORDER BY c DESC LIMIT 8",
                (since_30d,),
            ).fetchall()
        ]
        top_clients = [
            {"client": r[0], "plays": r[1]}
            for r in conn.execute(
                f"SELECT client_name, COUNT(*) AS c FROM pro_playback_events WHERE {where_rank} GROUP BY client_name ORDER BY c DESC LIMIT 8",
                (since_30d,),
            ).fetchall()
        ]
    finally:
        conn.close()

    c_stats = cache_stats or {}
    hits = int(c_stats.get("hits") or 0)
    misses = int(c_stats.get("misses") or 0)
    hit_rate = round((hits / (hits + misses)) * 100.0, 1) if (hits + misses) > 0 else 100.0

    return {
        "ok": True,
        "total_strm_files": total_strm,
        "ratio_4k_pct": round((res_counter["4K"] / total_strm) * 100.0, 1) if total_strm else 0.0,
        "cache_hit_rate_pct": hit_rate,
        "plays_last_30d": total_plays,
        "verified_plays_last_30d": verified_plays,
        "link_requests_last_30d": link_requests_30d,
        "traffic_guard": GLOBAL_TRAFFIC_GUARD.stats(),
        "resolution_breakdown": dict(res_counter),
        "hdr_breakdown": dict(hdr_counter),
        "category_breakdown": dict(cat_counter.most_common(12)),
        "top_titles": top_titles,
        "top_users": top_users,
        "top_clients": top_clients,
    }
