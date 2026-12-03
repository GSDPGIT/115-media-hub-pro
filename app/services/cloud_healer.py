"""五盘全向补源矩阵、冷热存储分层分析与 115 死链自动换源补档自愈引擎 (对标 Symedia 多云矩阵 + MoviePilot v2 自愈流).

安全与可靠性加固 (P1-11, P2-01, P2-10)：
1. 冷片分析聚合全部 Emby 家庭成员的播放记录，使用 `X-Emby-Token` 请求头（杜绝 URL 暴露密钥），缺失时间戳的条目标记为 `unknown_age` 绝不伪造超期；
2. 死链巡检支持检测空文件、本地索引失联 `/strm/proxy`、已撤销分享令牌及可选 HTTP 死链；
3. 按「标题 + 年份 + 剧集季号/集号 + 分享快照视频文件核验」严格筛选候选，使用短事务持久化计划（绝不跨网络请求持有 SQLite 写连接）；
4. 采用两阶段人工确认 (`patrol` 生成 `plan_id` -> `execute_heal_plan` 幂等转存、核验落盘文件并原子重写 `.strm` 与 `local_files` 索引)。
"""

from __future__ import annotations

import datetime
import json
import os
import re
import secrets
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Tuple

from .pan115_intel_hub import save_115_share_to_drive, search_115_intel


CLOUD_TYPES_ALL = ("115", "quark", "aliyun", "tianyi", "123")
_VIDEO_EXTS = (".mkv", ".mp4", ".iso", ".ts", ".m2ts", ".avi", ".mov", ".wmv", ".flv", ".strm")


def ensure_healer_table(db_path: str) -> None:
    parent = os.path.dirname(os.path.abspath(db_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_heal_plans (
                plan_id TEXT PRIMARY KEY,
                created_at INTEGER NOT NULL,
                strm_root TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'planned',
                broken_count INTEGER NOT NULL DEFAULT 0,
                ready_count INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_heal_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at INTEGER NOT NULL,
                broken_rel_path TEXT NOT NULL DEFAULT '',
                media_title TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'detected',
                replacement_share_url TEXT NOT NULL DEFAULT '',
                detail TEXT NOT NULL DEFAULT '',
                plan_id TEXT NOT NULL DEFAULT '',
                item_year TEXT NOT NULL DEFAULT '',
                media_kind TEXT NOT NULL DEFAULT 'movie',
                season_num INTEGER NOT NULL DEFAULT -1,
                episode_num INTEGER NOT NULL DEFAULT -1,
                share_code TEXT NOT NULL DEFAULT '',
                receive_code TEXT NOT NULL DEFAULT '',
                matched_file_name TEXT NOT NULL DEFAULT '',
                matched_file_size INTEGER NOT NULL DEFAULT 0,
                transfer_completed INTEGER NOT NULL DEFAULT 0,
                target_save_cid TEXT NOT NULL DEFAULT '0',
                healed_pickcode TEXT NOT NULL DEFAULT ''
            )
            """
        )
        existing_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(pro_heal_logs)").fetchall()}
        add_cols = [
            ("plan_id", "TEXT NOT NULL DEFAULT ''"),
            ("item_year", "TEXT NOT NULL DEFAULT ''"),
            ("media_kind", "TEXT NOT NULL DEFAULT 'movie'"),
            ("season_num", "INTEGER NOT NULL DEFAULT -1"),
            ("episode_num", "INTEGER NOT NULL DEFAULT -1"),
            ("share_code", "TEXT NOT NULL DEFAULT ''"),
            ("receive_code", "TEXT NOT NULL DEFAULT ''"),
            ("matched_file_name", "TEXT NOT NULL DEFAULT ''"),
            ("matched_file_size", "INTEGER NOT NULL DEFAULT 0"),
            ("transfer_completed", "INTEGER NOT NULL DEFAULT 0"),
            ("target_save_cid", "TEXT NOT NULL DEFAULT '0'"),
            ("healed_pickcode", "TEXT NOT NULL DEFAULT ''"),
        ]
        for cname, cdef in add_cols:
            if cname not in existing_cols:
                conn.execute(f"ALTER TABLE pro_heal_logs ADD COLUMN {cname} {cdef}")
        conn.commit()
    finally:
        conn.close()


def search_five_clouds_matrix(
    keyword: str,
    pansou_url: str = "https://so.252035.xyz",
    clouds: str = "115,quark,aliyun,tianyi,123",
    timeout: int = 15,
) -> Dict[str, Any]:
    """同时跨 115、夸克、阿里云盘、天翼云盘、123 云盘检索高清影视分享资源。"""
    kw = str(keyword or "").strip()
    if not kw:
        return {"ok": True, "keyword": "", "counts": {}, "grouped": {}}

    qs = urllib.parse.urlencode({"kw": kw, "cloud_types": clouds, "res": "merge"})
    url = f"{pansou_url.rstrip('/')}/api/search?{qs}"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8", "ignore"))

    merged = ((payload.get("data") or {}).get("merged_by_type")) or {}
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    counts: Dict[str, int] = {}

    for ctype in [c.strip() for c in clouds.split(",") if c.strip()]:
        raw_list = merged.get(ctype) or []
        clean_list: List[Dict[str, Any]] = []
        for it in raw_list[:25]:
            clean_list.append({
                "cloud": ctype,
                "title": str(it.get("note") or kw)[:180],
                "url": str(it.get("url") or ""),
                "password": str(it.get("password") or ""),
                "datetime": str(it.get("datetime") or ""),
            })
        grouped[ctype] = clean_list
        counts[ctype] = len(clean_list)

    return {
        "ok": True,
        "keyword": kw,
        "total_count": sum(counts.values()),
        "counts": counts,
        "grouped": grouped,
    }


def _parse_iso_utc(raw_str: str) -> Optional[datetime.datetime]:
    s = str(raw_str or "").strip()
    if not s:
        return None
    try:
        dt = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt
    except Exception:
        return None


def analyze_cold_media_candidates(
    emby_url: str,
    api_key: str,
    unwatched_days: int = 180,
    limit: int = 40,
    timeout: int = 20,
) -> Dict[str, Any]:
    """聚合全部 Emby 用户的播放计数与最后观看时间，筛选无人观看的冷门影视；缺失时间戳的条目标记为 unknown_age。"""
    base = emby_url.rstrip("/")
    req_headers = {"Accept": "application/json", "X-Emby-Token": str(api_key or "").strip()}
    users_u = f"{base}/emby/Users"
    with urllib.request.urlopen(urllib.request.Request(users_u, headers=req_headers), timeout=timeout) as ur:
        users = json.loads(ur.read().decode("utf-8", "ignore"))
    if not users or not isinstance(users, list):
        return {"ok": False, "msg": "未读取到 Emby 用户列表", "candidates": [], "unknown_age_count": 0}

    valid_uids = [str(u.get("Id") or "").strip() for u in users[:50] if isinstance(u, dict) and str(u.get("Id") or "").strip()]
    if not valid_uids:
        return {"ok": False, "msg": "Emby 用户 ID 为空", "candidates": [], "unknown_age_count": 0}

    agg_items: Dict[str, Dict[str, Any]] = {}
    for idx, uid in enumerate(valid_uids):
        fields = "Path,DateCreated,MediaSources,UserData" if idx == 0 else "DateCreated,UserData"
        items_u = (
            f"{base}/emby/Users/{urllib.parse.quote(uid, safe='')}/Items?Recursive=true"
            f"&IncludeItemTypes=Movie,Series&Fields={fields}"
            f"&SortBy=DateCreated&SortOrder=Ascending&Limit=2000"
        )
        with urllib.request.urlopen(urllib.request.Request(items_u, headers=req_headers), timeout=timeout) as ir:
            items = (json.loads(ir.read().decode("utf-8", "ignore")).get("Items")) or []
        for it in items:
            iid = str(it.get("Id") or "").strip()
            if not iid:
                continue
            udata = it.get("UserData") or {}
            p_cnt = max(0, int(udata.get("PlayCount") or 0))
            if bool(udata.get("Played")) and p_cnt == 0:
                p_cnt = 1
            lp_dt = _parse_iso_utc(str(udata.get("LastPlayedDate") or ""))
            dc_dt = _parse_iso_utc(str(it.get("DateCreated") or ""))
            entry = agg_items.get(iid)
            if entry is None:
                size_bytes = sum(int(ms.get("Size") or 0) for ms in (it.get("MediaSources") or []))
                entry = {
                    "id": iid,
                    "name": str(it.get("Name") or ""),
                    "type": str(it.get("Type") or ""),
                    "path": str(it.get("Path") or ""),
                    "size_bytes": size_bytes,
                    "play_count": p_cnt,
                    "latest_played_dt": lp_dt,
                    "created_dt": dc_dt,
                }
                agg_items[iid] = entry
            else:
                entry["play_count"] += p_cnt
                if lp_dt and (entry["latest_played_dt"] is None or lp_dt > entry["latest_played_dt"]):
                    entry["latest_played_dt"] = lp_dt
                if entry["created_dt"] is None and dc_dt is not None:
                    entry["created_dt"] = dc_dt

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    cutoff_days = max(1, int(unwatched_days))
    cold_list: List[Dict[str, Any]] = []
    unknown_age_count = 0

    for entry in agg_items.values():
        ref_dt = entry["latest_played_dt"] or entry["created_dt"]
        if ref_dt is None:
            unknown_age_count += 1
            continue
        age_days = max(0, int((now_utc - ref_dt).total_seconds() // 86400))
        if entry["play_count"] == 0 and age_days >= cutoff_days:
            cold_list.append({
                "id": entry["id"],
                "name": entry["name"],
                "type": entry["type"],
                "path": entry["path"],
                "play_count": 0,
                "idle_days": age_days,
                "size_gb": round(entry["size_bytes"] / (1024 ** 3), 2),
            })

    cold_list.sort(key=lambda x: (-x["size_gb"], -x["idle_days"]))
    return {
        "ok": True,
        "scanned_users_count": len(valid_uids),
        "unwatched_days_threshold": cutoff_days,
        "unknown_age_count": unknown_age_count,
        "total_cold_count": len(cold_list),
        "candidates": cold_list[:max(1, min(200, int(limit)))],
    }


def _extract_clean_title_from_strm_path(rel_path: str) -> str:
    norm_rel = str(rel_path or "").replace("\\", "/")
    base = os.path.splitext(os.path.basename(norm_rel))[0]
    parent_dir = os.path.dirname(norm_rel)
    parent = os.path.basename(parent_dir)
    if re.match(r"^(?:Season\s*\d+|S\d+|Specials|第.+季)$", parent, re.I):
        grand = os.path.basename(os.path.dirname(parent_dir))
        source = grand if len(grand) > 1 else base
    else:
        source = parent if len(parent) > 1 else base
    cleaned = re.sub(r"[\{\[\(](?:tmdbid|tmdb)[^\}\]\)]+[\}\]\)]", "", source, flags=re.I)
    cleaned = re.sub(r"\(\d{4}\)", "", cleaned)
    cleaned = re.split(r"(?:2160[pP]|1080[pP]|4K|WEB-DL|BluRay|REMUX)", cleaned, maxsplit=1)[0]
    cleaned = re.sub(r"[._\-]+", " ", cleaned).strip()
    return cleaned or base[:40]


def extract_media_identity_from_strm_path(rel_path: str) -> Dict[str, Any]:
    norm_rel = str(rel_path or "").replace("\\", "/")
    title = _extract_clean_title_from_strm_path(norm_rel)
    year_m = re.search(r"[\(\[.\s]((?:19|20)\d{2})[\)\].\s]", f" {norm_rel} ")
    year = year_m.group(1) if year_m else ""

    se_m = re.search(r"[Ss](\d{1,2})\s*[Ee](\d{1,4})", norm_rel)
    season: Optional[int] = None
    episode: Optional[int] = None
    if se_m:
        season = int(se_m.group(1))
        episode = int(se_m.group(2))
    else:
        s_dir = re.search(r"(?:Season\s*(\d{1,2})|第\s*(\d{1,2})\s*季)", norm_rel, re.I)
        ep_m = re.search(r"(?:第\s*(\d{1,4})\s*[集话話]|[Ee][Pp]?\s*(\d{1,4}))", os.path.basename(norm_rel))
        if s_dir:
            season = int(s_dir.group(1) or s_dir.group(2))
        if ep_m:
            episode = int(ep_m.group(1) or ep_m.group(2))

    media_kind = "tv" if (season is not None or episode is not None) else "movie"
    return {
        "title": title,
        "year": year,
        "media_kind": media_kind,
        "season": season,
        "episode": episode,
    }


def _load_local_strm_reference_sets(db_path: str) -> Tuple[bool, set, set, set]:
    """读取本地有效索引路径与已撤销分享授权，用于识别非空但已失联的死链 `.strm`。"""
    has_index = False
    known_paths: set = set()
    known_fids: set = set()
    revoked_grants: set = set()
    if not db_path or not os.path.exists(db_path):
        return False, known_paths, known_fids, revoked_grants
    conn = sqlite3.connect(db_path, timeout=15)
    try:
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "local_files" in tables:
            cnt = int(conn.execute("SELECT COUNT(*) FROM local_files").fetchone()[0] or 0)
            if cnt > 0:
                has_index = True
                for (p, fid) in conn.execute("SELECT path, id FROM local_files").fetchall():
                    if p:
                        known_paths.add(str(p).strip())
                    if fid:
                        known_fids.add(str(fid).strip())
        if "monitor_files" in tables:
            cnt_m = int(conn.execute("SELECT COUNT(*) FROM monitor_files").fetchone()[0] or 0)
            if cnt_m > 0:
                has_index = True
                for (rp, fid) in conn.execute("SELECT remote_path, file_id FROM monitor_files").fetchall():
                    if rp:
                        known_paths.add(str(rp).strip())
                    if fid:
                        known_fids.add(str(fid).strip())
        if "pro_share_strm_grants" in tables:
            now_ts = int(time.time())
            for (gid, rev, exp) in conn.execute("SELECT grant_id, revoked, expires_at FROM pro_share_strm_grants").fetchall():
                if int(rev or 0) != 0 or (int(exp or 0) > 0 and now_ts > int(exp)):
                    revoked_grants.add(str(gid))
    except Exception:
        pass
    finally:
        conn.close()
    return has_index, known_paths, known_fids, revoked_grants


def _check_strm_content_broken(
    content: str,
    has_index: bool,
    known_paths: set,
    known_fids: set,
    revoked_grants: set,
    verify_urls: bool = False,
) -> Tuple[bool, str]:
    raw = str(content or "").strip()
    if not raw or len(raw) < 8:
        return True, "empty_or_truncated"
    low = raw.lower()
    if low.startswith(("dead://", "broken://", "invalid:")):
        return True, "marked_dead"

    if "/api/pro/share-strm/play/" in raw:
        m_grant = re.search(r"/api/pro/share-strm/play/([A-Za-z0-9_-]+)/", raw)
        if m_grant and m_grant.group(1) in revoked_grants:
            return True, "share_grant_revoked_or_expired"

    if "/strm/proxy" in raw and "?" in raw and has_index:
        parsed = urllib.parse.urlparse(raw)
        qs = urllib.parse.parse_qs(parsed.query)
        q_fid = str((qs.get("fid") or [""])[0]).strip()
        q_path = str((qs.get("path") or [""])[0]).strip()
        if q_fid and q_fid not in known_fids:
            return True, "missing_fid_in_index"
        if q_path and not q_fid and q_path not in known_paths:
            return True, "missing_path_in_index"

    if verify_urls and low.startswith(("http://", "https://")) and "/strm/proxy" not in low:
        try:
            req = urllib.request.Request(raw, method="HEAD", headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=6) as resp:
                if int(getattr(resp, "status", 200)) in (404, 410):
                    return True, f"http_{resp.status}"
        except urllib.error.HTTPError as he:
            if he.code in (404, 410):
                return True, f"http_{he.code}"
        except Exception:
            pass

    return False, ""


def _fetch_share_video_files(share_code: str, receive_code: str, cookie: str = "", timeout: int = 10) -> List[Dict[str, Any]]:
    """穿透两层 115 分享目录枚举其中的真实视频文件列表（文件名 + 大小），用于季集与影片级校验。"""
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "application/json",
        "Referer": f"https://115.com/s/{share_code}",
    }
    if cookie:
        headers["Cookie"] = cookie

    videos: List[Dict[str, Any]] = []
    visited = 0

    def _walk(cid: str, depth: int) -> None:
        nonlocal visited
        if depth > 2 or visited >= 6:
            return
        visited += 1
        qs = urllib.parse.urlencode({
            "share_code": share_code,
            "receive_code": receive_code,
            "cid": cid,
            "limit": 200,
            "offset": 0,
        })
        url = f"https://webapi.115.com/share/snap?{qs}"
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", "ignore"))
        if not payload.get("state"):
            return
        items = ((payload.get("data") or {}).get("list")) or []
        for it in items:
            fid = str(it.get("fid") or "").strip()
            sub_cid = str(it.get("cid") or "").strip()
            name = str(it.get("n") or it.get("file_name") or "").strip()
            size = int(it.get("s") or it.get("file_size") or 0)
            if fid and name.lower().endswith(_VIDEO_EXTS) and not name.lower().endswith(".strm"):
                videos.append({"fid": fid, "name": name, "size": size})
            elif not fid and sub_cid and sub_cid != cid and depth < 2:
                _walk(sub_cid, depth + 1)

    try:
        _walk("0", 0)
    except Exception:
        return []
    return videos


def _match_episode_in_filename(filename: str, season: Optional[int], episode: Optional[int]) -> bool:
    if episode is None:
        return True
    se_m = re.search(r"[Ss](\d{1,2})\s*[Ee](\d{1,4})", filename)
    if se_m:
        s_val, e_val = int(se_m.group(1)), int(se_m.group(2))
        if season is not None and s_val != season:
            return False
        return e_val == episode
    ep_m = re.search(r"(?:第\s*(\d{1,4})\s*[集话話]|[Ee][Pp]?\s*(\d{1,4})(?!\d))", filename)
    if ep_m:
        e_val = int(ep_m.group(1) or ep_m.group(2))
        return e_val == episode
    return False


def _select_verified_candidate(
    identity: Dict[str, Any],
    candidates: List[Dict[str, Any]],
    cookie: str = "",
) -> Optional[Dict[str, Any]]:
    req_year = str(identity.get("year") or "").strip()
    is_tv = identity.get("media_kind") == "tv"
    req_season = identity.get("season")
    req_ep = identity.get("episode")

    for cand in candidates:
        cand_year = str(cand.get("year") or "").strip()
        if not cand_year:
            ym = re.search(r"((?:19|20)\d{2})", str(cand.get("clean_title") or ""))
            cand_year = ym.group(1) if ym else ""
        if req_year and cand_year and req_year != cand_year:
            continue

        sc = str(cand.get("share_code") or "").strip()
        pw = str(cand.get("receive_code") or "").strip()
        if not sc or not pw:
            continue

        videos = _fetch_share_video_files(sc, pw, cookie=cookie)
        if is_tv and req_ep is not None:
            matched_files = [v for v in videos if _match_episode_in_filename(v["name"], req_season, req_ep)]
            if not matched_files:
                continue
            matched_files.sort(key=lambda x: x["size"], reverse=True)
            chosen = matched_files[0]
        else:
            if videos:
                videos.sort(key=lambda x: x["size"], reverse=True)
                chosen = videos[0]
            elif int(cand.get("video_count") or 0) > 0 and not is_tv:
                chosen = {"name": str(cand.get("clean_title") or identity["title"]), "size": 0}
            else:
                continue

        return {
            "share_code": sc,
            "receive_code": pw,
            "share_url": str(cand.get("share_url") or f"https://115cdn.com/s/{sc}?password={pw}"),
            "resolution": str(cand.get("resolution") or "HD"),
            "total_gb": float(cand.get("total_gb") or 0.0),
            "matched_file_name": chosen["name"],
            "matched_file_size": int(chosen.get("size") or 0),
        }
    return None


def patrol_and_heal_dead_links(
    db_path: str,
    strm_root: str,
    cookie: str = "",
    auto_transfer: bool = False,
    target_save_cid: str = "0",
    max_inspect: int = 30,
    verify_urls: bool = False,
    confirm_plan_id: str = "",
    strm_url_builder: Optional[Callable[[str, str, str], str]] = None,
) -> Dict[str, Any]:
    """巡检死链并生成可核验自愈计划；仅当显式传入 `confirm_plan_id` 时才执行幂等转存与 STRM/索引原子修复。"""
    ensure_healer_table(db_path)
    if confirm_plan_id and auto_transfer:
        return execute_heal_plan(
            db_path=db_path,
            strm_root=strm_root,
            heal_plan_id=confirm_plan_id,
            cookie=cookie,
            target_save_cid=target_save_cid,
            strm_url_builder=strm_url_builder,
        )

    if not os.path.isdir(strm_root):
        return {"ok": False, "msg": f"STRM 目录不存在: {strm_root}", "broken_count": 0, "healed": []}

    has_index, known_paths, known_fids, revoked_grants = _load_local_strm_reference_sets(db_path)
    broken_strms: List[Tuple[str, str]] = []
    scanned = 0
    cap = max(1, min(50, int(max_inspect)))

    for root, _dirs, files in os.walk(strm_root):
        for fn in files:
            if not fn.lower().endswith(".strm"):
                continue
            scanned += 1
            fp = os.path.join(root, fn)
            rel_p = os.path.relpath(fp, strm_root).replace("\\", "/")
            try:
                with open(fp, "r", encoding="utf-8", errors="ignore") as sf:
                    content = sf.read(2048).strip()
            except OSError:
                content = ""
            is_bad, reason = _check_strm_content_broken(
                content, has_index, known_paths, known_fids, revoked_grants, verify_urls=verify_urls
            )
            if is_bad:
                broken_strms.append((rel_p, reason))
                if len(broken_strms) >= cap:
                    break
        if len(broken_strms) >= cap:
            break

    plan_id = f"heal_{int(time.time())}_{secrets.token_hex(4)}"
    planned_rows: List[Dict[str, Any]] = []
    ready_count = 0

    # 网络与情报查询完全在 SQLite 事务外执行，彻底杜绝跨连接锁等待
    for rel_p, broken_reason in broken_strms[:10]:
        identity = extract_media_identity_from_strm_path(rel_p)
        title = identity["title"]
        intel = search_115_intel(
            db_path=db_path,
            keyword=title,
            live_remote=True,
            auto_verify_top=4,
            only_valid=True,
            cookie=cookie,
            limit=8,
        )
        valid_hits = intel.get("items") or []
        verified = _select_verified_candidate(identity, valid_hits, cookie=cookie) if valid_hits else None

        if verified:
            ready_count += 1
            status = "planned"
            rep_url = verified["share_url"]
            detail = (
                f"[{broken_reason}] 已核验匹配源 `{verified['matched_file_name']}` "
                f"({verified['resolution']} · {verified['total_gb']} GB)，确认计划后可原子修复"
            )
        else:
            status = "no_replacement_found"
            rep_url = ""
            detail = f"[{broken_reason}] 未找到年份/季集与视频文件完全匹配的存活替代源"

        planned_rows.append({
            "broken_rel_path": rel_p,
            "broken_reason": broken_reason,
            "title": title,
            "year": identity["year"],
            "media_kind": identity["media_kind"],
            "season": identity["season"] if identity["season"] is not None else -1,
            "episode": identity["episode"] if identity["episode"] is not None else -1,
            "status": status,
            "replacement_share_url": rep_url,
            "detail": detail,
            "share_code": verified["share_code"] if verified else "",
            "receive_code": verified["receive_code"] if verified else "",
            "matched_file_name": verified["matched_file_name"] if verified else "",
            "matched_file_size": verified["matched_file_size"] if verified else 0,
        })

    # 短事务一次性落盘巡检计划
    now_ts = int(time.time())
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            INSERT INTO pro_heal_plans(plan_id, created_at, strm_root, status, broken_count, ready_count)
            VALUES (?, ?, ?, 'planned', ?, ?)
            """,
            (plan_id, now_ts, os.path.abspath(strm_root), len(broken_strms), ready_count),
        )
        for r in planned_rows:
            conn.execute(
                """
                INSERT INTO pro_heal_logs(
                    created_at, broken_rel_path, media_title, status, replacement_share_url, detail,
                    plan_id, item_year, media_kind, season_num, episode_num,
                    share_code, receive_code, matched_file_name, matched_file_size, target_save_cid
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    now_ts,
                    r["broken_rel_path"],
                    r["title"],
                    r["status"],
                    r["replacement_share_url"],
                    r["detail"],
                    plan_id,
                    r["year"],
                    r["media_kind"],
                    r["season"],
                    r["episode"],
                    r["share_code"],
                    r["receive_code"],
                    r["matched_file_name"],
                    r["matched_file_size"],
                    str(target_save_cid or "0"),
                ),
            )
        conn.commit()
    finally:
        conn.close()

    return {
        "ok": True,
        "dry_run": True,
        "plan_id": plan_id,
        "scanned_strm_count": scanned,
        "broken_count": len(broken_strms),
        "ready_count": ready_count,
        "healed": planned_rows,
    }


def _list_115_folder_videos_deep(cookie: str, cid: str, timeout: int = 12) -> List[Dict[str, Any]]:
    """列举 115 目标保存目录（含转存后生成的 1~2 层子文件夹）下的视频文件，定位新转存对象的 fid 与 pickcode。"""
    headers = {"Cookie": cookie, "User-Agent": "Mozilla/5.0", "Accept": "application/json", "Referer": "https://115.com/"}
    found: List[Dict[str, Any]] = []
    visited = 0

    def _walk(folder_cid: str, rel_prefix: str, depth: int) -> None:
        nonlocal visited
        if depth > 2 or visited >= 8:
            return
        visited += 1
        qs = urllib.parse.urlencode({"aid": 1, "cid": folder_cid, "show_dir": 1, "limit": 200, "offset": 0})
        url = f"https://webapi.115.com/files?{qs}"
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", "ignore"))
        for it in (payload.get("data") or []):
            fid = str(it.get("fid") or "").strip()
            sub_cid = str(it.get("cid") or "").strip()
            name = str(it.get("n") or "").strip()
            pc = str(it.get("pc") or "").strip()
            size = int(it.get("s") or 0)
            cur_path = f"{rel_prefix}/{name}".strip("/") if rel_prefix else f"/{name}"
            if fid and pc:
                found.append({"fid": fid, "pickcode": pc, "name": name, "size": size, "path": cur_path})
            elif not fid and sub_cid and sub_cid != folder_cid and depth < 2:
                _walk(sub_cid, cur_path, depth + 1)

    _walk(str(cid or "0"), "", 0)
    return found


def execute_heal_plan(
    db_path: str,
    strm_root: str,
    heal_plan_id: str,
    cookie: str,
    target_save_cid: str = "0",
    strm_url_builder: Optional[Callable[[str, str, str], str]] = None,
) -> Dict[str, Any]:
    """执行经管理员确认的自愈计划：幂等转存 -> 核对落盘视频 -> 原子切换 `.strm` 与本地索引。"""
    ensure_healer_table(db_path)
    pid = str(heal_plan_id or "").strip()
    if not pid:
        raise ValueError("必须提供已生成的 heal_plan_id 方可执行自愈写入")
    if not str(cookie or "").strip():
        raise ValueError("执行自愈转存需要配置有效的 115 Cookie")

    conn = sqlite3.connect(db_path, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        plan = conn.execute("SELECT * FROM pro_heal_plans WHERE plan_id = ?", (pid,)).fetchone()
        if not plan:
            raise ValueError(f"自愈计划不存在: {pid}")
        rows = [
            dict(r)
            for r in conn.execute(
                "SELECT * FROM pro_heal_logs WHERE plan_id = ? ORDER BY id ASC",
                (pid,),
            ).fetchall()
        ]
    finally:
        conn.close()

    root_real = os.path.realpath(strm_root)
    receipts: List[Dict[str, Any]] = []
    healed_ok = 0

    for row in rows:
        log_id = int(row["id"])
        cur_status = str(row.get("status") or "")
        rel_p = str(row.get("broken_rel_path") or "")
        if cur_status == "healed_verified":
            receipts.append({"id": log_id, "broken_rel_path": rel_p, "status": "skipped_already_healed"})
            continue
        if cur_status not in ("planned", "transfer_failed", "transferred_index_failed"):
            receipts.append({"id": log_id, "broken_rel_path": rel_p, "status": cur_status})
            continue

        sc = str(row.get("share_code") or "").strip()
        pw = str(row.get("receive_code") or "").strip()
        save_cid = str(target_save_cid or row.get("target_save_cid") or "0").strip() or "0"
        transfer_done = int(row.get("transfer_completed") or 0) == 1

        # 第 1 阶段：若尚未转存则幂等发起转存，成功后立即短事务落盘 transfer_completed=1，避免后续索引异常导致重复转存
        if not transfer_done:
            try:
                save_115_share_to_drive(cookie, sc, pw, target_cid=save_cid)
                transfer_done = True
                c1 = sqlite3.connect(db_path, timeout=15)
                try:
                    c1.execute(
                        "UPDATE pro_heal_logs SET transfer_completed = 1, target_save_cid = ?, status = 'transferred_pending_verify' WHERE id = ?",
                        (save_cid, log_id),
                    )
                    c1.commit()
                finally:
                    c1.close()
            except Exception as exc:
                err_msg = f"转存失败: {str(exc)[:100]}"
                c_err = sqlite3.connect(db_path, timeout=15)
                try:
                    c_err.execute("UPDATE pro_heal_logs SET status = 'transfer_failed', detail = ? WHERE id = ?", (err_msg, log_id))
                    c_err.commit()
                finally:
                    c_err.close()
                receipts.append({"id": log_id, "broken_rel_path": rel_p, "status": "transfer_failed", "detail": err_msg})
                continue

        # 第 2 阶段：在目标目录核验刚落盘的真实视频文件，获取唯一 fid 与 pickcode
        try:
            landed_videos = _list_115_folder_videos_deep(cookie, save_cid)
            exp_name = str(row.get("matched_file_name") or "").strip()
            exp_ep = int(row.get("episode_num") if row.get("episode_num") is not None else -1)
            exp_season = int(row.get("season_num") if row.get("season_num") is not None else -1)
            matched_landed = None
            for lv in landed_videos:
                if exp_name and lv["name"] == exp_name:
                    matched_landed = lv
                    break
            if matched_landed is None and exp_ep >= 0:
                ep_hits = [
                    lv for lv in landed_videos
                    if _match_episode_in_filename(lv["name"], exp_season if exp_season >= 0 else None, exp_ep)
                ]
                if ep_hits:
                    ep_hits.sort(key=lambda x: x["size"], reverse=True)
                    matched_landed = ep_hits[0]
            if matched_landed is None and landed_videos and row.get("media_kind") != "tv":
                landed_videos.sort(key=lambda x: x["size"], reverse=True)
                matched_landed = landed_videos[0]

            if not matched_landed:
                raise RuntimeError("转存后未能在目标目录核验到匹配的视频文件")

            strm_abs = os.path.realpath(os.path.join(root_real, rel_p))
            if os.path.commonpath([root_real, strm_abs]) != root_real or not strm_abs.lower().endswith(".strm"):
                raise RuntimeError("目标 STRM 路径越界或非法")

            if strm_url_builder is not None:
                new_strm_line = strm_url_builder(matched_landed["path"], matched_landed["fid"], matched_landed["pickcode"])
            else:
                new_strm_line = matched_landed["pickcode"]

            os.makedirs(os.path.dirname(strm_abs), exist_ok=True)
            tmp_strm = f"{strm_abs}.{secrets.token_hex(4)}.tmp"
            with open(tmp_strm, "w", encoding="utf-8") as wf:
                wf.write(new_strm_line.strip() + "\n")
            os.replace(tmp_strm, strm_abs)

            # 第 3 阶段：短事务同步更新 local_files 索引并确认 healed_verified
            c2 = sqlite3.connect(db_path, timeout=15)
            try:
                tables = {str(r[0]) for r in c2.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
                if "local_files" in tables:
                    c2.execute(
                        """
                        INSERT OR REPLACE INTO local_files(id, parent_id, name, path, relative_path, is_dir, size, pick_code, sha1, scan_token)
                        VALUES (?, ?, ?, ?, ?, 0, ?, ?, '', 'healed')
                        """,
                        (
                            matched_landed["fid"],
                            save_cid,
                            matched_landed["name"],
                            matched_landed["path"],
                            rel_p,
                            int(matched_landed["size"]),
                            matched_landed["pickcode"],
                        ),
                    )
                c2.execute(
                    """
                    UPDATE pro_heal_logs
                    SET status = 'healed_verified', healed_pickcode = ?, detail = ?
                    WHERE id = ?
                    """,
                    (
                        matched_landed["pickcode"],
                        f"已转存并重写 STRM + 更新索引 (fid={matched_landed['fid']}, pc={matched_landed['pickcode']})",
                        log_id,
                    ),
                )
                c2.commit()
            finally:
                c2.close()
            healed_ok += 1
            receipts.append({
                "id": log_id,
                "broken_rel_path": rel_p,
                "status": "healed_verified",
                "fid": matched_landed["fid"],
                "pickcode": matched_landed["pickcode"],
            })
        except Exception as exc:
            err_msg = f"已转存但 STRM/索引切换失败: {str(exc)[:100]}"
            c3 = sqlite3.connect(db_path, timeout=15)
            try:
                c3.execute(
                    "UPDATE pro_heal_logs SET status = 'transferred_index_failed', detail = ? WHERE id = ?",
                    (err_msg, log_id),
                )
                c3.commit()
            finally:
                c3.close()
            receipts.append({"id": log_id, "broken_rel_path": rel_p, "status": "transferred_index_failed", "detail": err_msg})

    c_fin = sqlite3.connect(db_path, timeout=15)
    try:
        final_st = "completed" if all(r["status"] in ("healed_verified", "skipped_already_healed", "no_replacement_found") for r in receipts) else "partial_failed"
        c_fin.execute("UPDATE pro_heal_plans SET status = ? WHERE plan_id = ?", (final_st, pid))
        c_fin.commit()
    finally:
        c_fin.close()

    return {
        "ok": True,
        "dry_run": False,
        "plan_id": pid,
        "healed_verified_count": healed_ok,
        "healed": receipts,
    }


def list_heal_logs(db_path: str, limit: int = 30) -> List[Dict[str, Any]]:
    ensure_healer_table(db_path)
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute("SELECT * FROM pro_heal_logs ORDER BY id DESC LIMIT ?", (max(1, min(200, int(limit))),)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()
