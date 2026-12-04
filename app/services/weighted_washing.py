"""权重洗版与跨目录 TMDB 双层去重引擎 (Plan-Bound Quarantine Weighted Washing — 修复 P1-13).

安全与数据保护特性：
1. 严防误分组：
   - 区分多集打包（如 `S01E01-E03`、`S01E01E02`、`全集`）与单集（`S01E01`），绝不将合集包与单集混归同组；
   - 识别多篇章/分碟标识（`Part 1/2`、`Pt1/2`、`CD1/2`、`Disc 1/2`、`上/中/下集`、`前/后篇`、`第X章`、`Vol.X`），同 TMDB 不同章节绝不合并误删；
   - 剧集目录无可靠集号或无法确认同片等价时，仅允许按非空一致 `SHA1` 归组。
2. 服务端固定根目录 + 限时不可变计划确认 + 可逆隔离区 (`wash_quarantine`)：
   - 严禁客户端在执行接口指定任意扫描根目录；非法 `policy_id` 直接报错拒绝；
   - 扫描阶段生成带 15 分钟有效期的持久化 `plan_id`，逐文件记录受管状态、`mtime_ns` 与内容哈希；
   - 执行阶段强制绑定已确认的 `plan_id`，核验目标文件未被篡改后移入可逆隔离区 `wash_quarantine/<plan_id>/`（支持一键无损还原），同步更新 SQLite `local_files` / `monitor_files` 索引并返回逐项回执。
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shutil
import sqlite3
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple


DEFAULT_WASH_POLICIES: Dict[str, Dict[str, Any]] = {
    "direct_play_first": {
        "id": "direct_play_first",
        "name": "302 直连优先（4K MP4/MKV 优先，自动洗掉 ISO）",
        "description": "面向 VidHub / Infuse / Emby 302 外网直连场景：4K MP4/MKV/REMUX 绝对优先（同分优先 MP4），自动降权洗掉蓝光 ISO 原盘。",
        "weights": {
            "res_4k": 420,
            "res_2k": 280,
            "res_1080p": 160,
            "res_low": -200,
            "src_iso_bdmv": -260,
            "src_remux": 110,
            "src_bluray": 95,
            "src_webdl_hq": 85,
            "hdr_dovi": 60,
            "hdr_hdr10plus": 45,
            "hdr_hdr10": 35,
            "audio_atmos_truehd": 35,
            "audio_dtshdma": 25,
            "cn_dub_sub": 35,
            "fps_60": 15,
        },
    },
    "4k_quality_first": {
        "id": "4k_quality_first",
        "name": "4K 原盘画质优先（默认推荐）",
        "description": "4K/2160p 优先于 2K/1080p；同分辨率下 ISO/BDMV 原盘 > REMUX > BluRay >高码 WEB-DL，叠加杜比视界/HDR10+/全景声/国粤特效字幕加分。",
        "weights": {
            "res_4k": 400,
            "res_2k": 260,
            "res_1080p": 120,
            "res_low": -200,
            "src_iso_bdmv": 130,
            "src_remux": 115,
            "src_bluray": 75,
            "src_webdl_hq": 45,
            "hdr_dovi": 65,
            "hdr_hdr10plus": 50,
            "hdr_hdr10": 35,
            "audio_atmos_truehd": 40,
            "audio_dtshdma": 30,
            "cn_dub_sub": 35,
            "fps_60": 15,
        },
    },
    "dolby_vision_first": {
        "id": "dolby_vision_first",
        "name": "杜比视界优先",
        "description": "跨同档片源优先保留 Dolby Vision / DoVi 版本，其次 HDR10+ / REMUX。",
        "weights": {
            "res_4k": 380,
            "res_2k": 240,
            "res_1080p": 150,
            "res_low": -200,
            "src_iso_bdmv": 85,
            "src_remux": 95,
            "src_bluray": 60,
            "src_webdl_hq": 45,
            "hdr_dovi": 160,
            "hdr_hdr10plus": 80,
            "hdr_hdr10": 45,
            "audio_atmos_truehd": 50,
            "audio_dtshdma": 25,
            "cn_dub_sub": 30,
            "fps_60": 10,
        },
    },
}

_TMDB_RE = re.compile(r"(?:tmdbid|tmdb)[=:\-\s]*(\d+)", re.I)
# 多集打包匹配：如 S01E01-E03、S01E01-03、S01E01E02、EP01-EP12
_MULTI_EP_RANGE_RE = re.compile(
    r"(?:^|[\s._\-\[\(])(?:S(\d{1,2})\s*)?E(\d{1,4})\s*(?:[-~～]\s*E?(\d{1,4})|E(\d{1,4}))(?:[\s._\-\]\)]|$)",
    re.I,
)
_FULL_PACK_RE = re.compile(r"(?:全\s*\d+\s*[集话期]|Complete|全集|合集)", re.I)
_EP_RE = re.compile(r"(?:^|[\s._\-\[\(])S(\d{1,2})\s*E(\d{1,4})(?![\-\~～E\d])(?:[\s._\-\]\)]|$)", re.I)
_SEASON_DIR_RE = re.compile(r"(?:Season\s*(\d{1,2})|第\s*(\d{1,2})\s*季|(?:^|[/\\\s._\-])S(\d{1,2})(?:[/\\\s._\-]|$))", re.I)
_ONLY_EP_RE = re.compile(r"(?:(?:^|[\s._\-\[\(])(?:EP?|第)\s*(\d{1,4})\s*[集话期]?(?![\-\~～\d])|^\s*(\d{1,4})\s*$)", re.I)
# 分碟/分篇/章节特征：防止同 TMDB 不同章节/上下集被合并删除
_PART_CHAPTER_RE = re.compile(
    r"(?:(?:\b(?:Part|Pt|CD|Disc|Disk|Vol|Chapter|Episode)[.\s_\-]*([0-9IVX]{1,4})\b)|"
    r"(?:第\s*([0-9一二三四五六七八九十百]+)\s*[部篇章回幕节])|"
    r"(?:(?:^|[\s._\-\[\(【])(上集|中集|下集|上篇|中篇|下篇|前篇|后篇|上部|下部|剧场版|番外|特别篇|OVA|SP)(?:[\s._\-\]\)】]|$)))",
    re.I,
)

_RES_4K_RE = re.compile(r"(?<![A-Za-z0-9])(?:4K|2160[pP]|UHD)(?![A-Za-z0-9])", re.I)
_RES_2K_RE = re.compile(r"(?<![A-Za-z0-9])(?:2K|1440[pP]|1608[pP])(?![A-Za-z0-9])", re.I)
_RES_1080_RE = re.compile(r"(?<![A-Za-z0-9])1080[pPiI](?![A-Za-z0-9])", re.I)
_RES_LOW_RE = re.compile(r"(?<![A-Za-z0-9])(?:720[pP]|576[pP]|480[pP])(?![A-Za-z0-9])", re.I)

_ISO_RE = re.compile(r"(?:\.iso$|\bBDMV\b|原盘|DIY中字原盘)", re.I)
_REMUX_RE = re.compile(r"\bREMUX\b", re.I)
_BLURAY_RE = re.compile(r"(?:Blu[\s\-]?Ray|BDRip)", re.I)
_WEBDL_HQ_RE = re.compile(r"(?:MAXPLUS|臻彩|高码|HQ[\s._\-]?WEB|60fps)", re.I)

_DOVI_RE = re.compile(r"(?:Dolby[\s._\-]*Vision|\bDoVi\b|\bDV\b|杜比视界)", re.I)
_HDR10P_RE = re.compile(r"HDR10\+", re.I)
_HDR_RE = re.compile(r"\b(?:HDR10|HLG|HDR|EDR)\b", re.I)

_ATMOS_RE = re.compile(r"(?:\bAtmos\b|\bTrueHD\b|全景声)", re.I)
_DTSHD_RE = re.compile(r"(?:DTS[\s\-]*HD|DTS[\s\-]*X|\bLPCM\b)", re.I)
_CN_SUB_AUDIO_RE = re.compile(r"(?:国粤|国配|台配|粤语|特效字幕|双语特效|简繁特效)", re.I)
_FPS60_RE = re.compile(r"(?:60fps|60帧|120帧|120fps)", re.I)


@dataclass
class MediaCandidate:
    fid: str
    parent_id: str
    name: str
    path: str
    size: int = 0
    sha1: str = ""
    tmdb_id: str = ""
    category: str = ""
    is_dir: bool = False
    score: float = 0.0
    tags: List[str] = field(default_factory=list)


def validate_wash_policy_id(policy_id: str) -> str:
    pid = str(policy_id or "4k_quality_first").strip()
    if pid not in DEFAULT_WASH_POLICIES:
        raise ValueError(f"不支持的洗版策略 ID: {pid}")
    return pid


def score_media_item(
    name_or_path: str,
    size_bytes: int = 0,
    policy_id: str = "4k_quality_first",
    custom_rules: Optional[Sequence[Dict[str, Any]]] = None,
) -> Tuple[float, List[str]]:
    """计算单个影视条目或文件的综合洗版权重分与命中标签。"""
    valid_pid = policy_id if policy_id in DEFAULT_WASH_POLICIES else "4k_quality_first"
    policy = DEFAULT_WASH_POLICIES[valid_pid]
    w = policy["weights"]
    text = str(name_or_path or "")
    score = 0.0
    tags: List[str] = []

    if _RES_4K_RE.search(text):
        score += w["res_4k"]
        tags.append("4K")
    elif _RES_2K_RE.search(text):
        score += w["res_2k"]
        tags.append("2K")
    elif _RES_1080_RE.search(text):
        score += w["res_1080p"]
        tags.append("1080P")
    elif _RES_LOW_RE.search(text):
        score += w["res_low"]
        tags.append("SD/720P")

    if _ISO_RE.search(text):
        score += w["src_iso_bdmv"]
        tags.append("ISO原盘")
    elif _REMUX_RE.search(text):
        score += w["src_remux"]
        tags.append("REMUX")
    elif _BLURAY_RE.search(text):
        score += w["src_bluray"]
        tags.append("BluRay")
    elif _WEBDL_HQ_RE.search(text):
        score += w["src_webdl_hq"]
        tags.append("高码WEB")

    if _DOVI_RE.search(text):
        score += w["hdr_dovi"]
        tags.append("杜比视界")
    if _HDR10P_RE.search(text):
        score += w["hdr_hdr10plus"]
        tags.append("HDR10+")
    elif _HDR_RE.search(text):
        score += w["hdr_hdr10"]
        tags.append("HDR")

    if _ATMOS_RE.search(text):
        score += w["audio_atmos_truehd"]
        tags.append("Atmos/TrueHD")
    elif _DTSHD_RE.search(text):
        score += w["audio_dtshdma"]
        tags.append("DTS-HD")

    if _CN_SUB_AUDIO_RE.search(text):
        score += w["cn_dub_sub"]
        tags.append("国粤配/特效字")
    if _FPS60_RE.search(text):
        score += w["fps_60"]
        tags.append("高帧率")

    if valid_pid == "direct_play_first" and re.search(r"\.mp4\b|\bMP4\b", text, re.I) and "ISO原盘" not in tags:
        score += 15.0
        tags.append("MP4直连")

    gb = max(0.0, float(size_bytes or 0) / (1024 ** 3))
    score += min(45.0, round(gb * 0.55, 2))

    for rule in custom_rules or []:
        pat = str(rule.get("pattern") or "").strip()
        try:
            pts = float(rule.get("points") or 0)
        except (TypeError, ValueError):
            continue
        if pat and pts:
            try:
                if re.search(pat, text, re.I):
                    score += pts
                    tags.append(str(rule.get("name") or pat))
            except re.error:
                continue

    return round(score, 2), tags


def _extract_part_suffix(name: str) -> str:
    m = _PART_CHAPTER_RE.search(str(name or ""))
    if not m:
        return ""
    tok = (m.group(1) or m.group(2) or m.group(3) or "").strip().lower()
    return f":part_{tok}" if tok else ""


def build_dedup_key(item: MediaCandidate) -> str:
    """构建严格等价去重分组键（区分多集包、单集与分碟/上下篇章，无法证明等价时仅认相同 SHA1）。"""
    text = f"{item.path} {item.name}"
    tmdb = item.tmdb_id or ""
    if not tmdb:
        m = _TMDB_RE.search(text)
        if m:
            tmdb = m.group(1)

    part_suffix = _extract_part_suffix(item.name)

    # 1. 多集范围合集包（如 S01E01-E03、S01E01E02）绝不与单集归入同组
    multi_m = _MULTI_EP_RANGE_RE.search(item.name)
    if tmdb and multi_m:
        season_m = _SEASON_DIR_RE.search(item.path) or _SEASON_DIR_RE.search(item.name)
        s_num = int(multi_m.group(1)) if multi_m.group(1) else int(next((g for g in (season_m.groups() if season_m else ()) if g), 1))
        e_start = int(multi_m.group(2))
        e_end = int(multi_m.group(3) or multi_m.group(4))
        return f"tv_pack:{tmdb}:S{s_num:02d}E{e_start:03d}-E{e_end:03d}{part_suffix}"

    if tmdb and _FULL_PACK_RE.search(item.name) and item.is_dir:
        season_m = _SEASON_DIR_RE.search(text)
        s_num = int(next((g for g in (season_m.groups() if season_m else ()) if g), 1))
        return f"tv_season_pack:{tmdb}:S{s_num:02d}{part_suffix}"

    # 2. 标准单集 SxxExx
    ep_m = _EP_RE.search(item.name) or _EP_RE.search(item.path)
    if tmdb and ep_m:
        return f"tv:{tmdb}:S{int(ep_m.group(1)):02d}E{int(ep_m.group(2)):03d}{part_suffix}"

    # 3. 剧集目录上下文（Season XX / 剧集分类）
    season_m = _SEASON_DIR_RE.search(item.path) or _SEASON_DIR_RE.search(item.name)
    is_tv_context = bool(season_m or any(k in item.path for k in ("剧集", "电视剧", "动漫", "番剧", "综艺")))
    if tmdb and is_tv_context:
        s_num = int(next((g for g in (season_m.groups() if season_m else ()) if g), 1))
        only_ep = _ONLY_EP_RE.search(item.name)
        if only_ep and not _FULL_PACK_RE.search(item.name):
            e_num = int(only_ep.group(1) or only_ep.group(2))
            return f"tv:{tmdb}:S{s_num:02d}E{e_num:03d}{part_suffix}"
        return f"sha1:{item.sha1.upper()}" if item.sha1 else ""

    # 4. 电影条目：若文件名含独立集号/未知序号而无分篇匹配，避免把同 TMDB 下的多段特典合并误删
    if tmdb:
        if re.search(r"(?:^|[\s._\-\[\(])(?:EP?\s*\d{1,3}|第\s*\d+\s*[集话期])(?:[\s._\-\]\)]|$)", item.name, re.I):
            return f"sha1:{item.sha1.upper()}" if item.sha1 else ""
        return f"media:{tmdb}{part_suffix}"

    if item.sha1:
        return f"sha1:{item.sha1.upper()}"
    return ""


def plan_weighted_wash(
    candidates: Sequence[MediaCandidate],
    policy_id: str = "4k_quality_first",
    preferred_categories: Optional[Sequence[str]] = None,
    custom_rules: Optional[Sequence[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """对候选条目执行分组评分，输出保留项、淘汰项与预计释放空间（纯只读规划）。"""
    valid_pid = validate_wash_policy_id(policy_id)
    pref_rank = {cat: idx for idx, cat in enumerate(preferred_categories or ["漫威电影", "港台华语电影", "内地华语电影", "国外高分电影"])}
    groups: Dict[str, List[MediaCandidate]] = {}

    for cand in candidates:
        sc, tags = score_media_item(
            f"{cand.path} {cand.name}",
            size_bytes=cand.size,
            policy_id=valid_pid,
            custom_rules=custom_rules,
        )
        cand.score = sc
        cand.tags = tags
        key = build_dedup_key(cand)
        if key:
            groups.setdefault(key, []).append(cand)

    plan_groups: List[Dict[str, Any]] = []
    recycle_fids: List[str] = []
    reclaim_bytes = 0

    for key, members in groups.items():
        if len(members) < 2:
            continue
        top_score = max(m.score for m in members)
        ordered = sorted(
            members,
            key=lambda m: (
                m.score if (top_score - m.score) > 15.0 else top_score,
                -pref_rank.get(m.category, 999),
                m.score,
                m.size,
            ),
            reverse=True,
        )
        winner = ordered[0]
        losers = ordered[1:]
        for l_item in losers:
            recycle_fids.append(l_item.fid)
            reclaim_bytes += max(0, int(l_item.size))

        plan_groups.append({
            "group_key": key,
            "keep": {
                "fid": winner.fid,
                "name": winner.name,
                "path": winner.path,
                "category": winner.category,
                "size": winner.size,
                "score": winner.score,
                "tags": winner.tags,
            },
            "remove": [
                {
                    "fid": x.fid,
                    "name": x.name,
                    "path": x.path,
                    "category": x.category,
                    "size": x.size,
                    "score": x.score,
                    "tags": x.tags,
                }
                for x in losers
            ],
        })

    return {
        "ok": True,
        "policy_id": valid_pid,
        "duplicate_group_count": len(plan_groups),
        "remove_count": len(recycle_fids),
        "reclaim_bytes": reclaim_bytes,
        "reclaim_gb": round(reclaim_bytes / (1024 ** 3), 2),
        "remove_fids": recycle_fids,
        "groups": plan_groups,
    }


def ensure_wash_plan_tables(db_path: str) -> None:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_wash_plans (
                plan_id TEXT PRIMARY KEY,
                policy_id TEXT NOT NULL,
                strm_root TEXT NOT NULL,
                created_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'planned',
                plan_json TEXT NOT NULL,
                items_snapshot_json TEXT NOT NULL
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def _file_fingerprint(fp: str) -> Tuple[int, str]:
    st = os.stat(fp)
    with open(fp, "rb") as f:
        digest = hashlib.sha256(f.read(65536)).hexdigest()
    return int(st.st_mtime_ns), digest


def create_local_wash_plan(
    db_path: str,
    strm_root: str,
    policy_id: str = "4k_quality_first",
    ttl_seconds: int = 900,
) -> Dict[str, Any]:
    """扫描服务端受管 `STRM_ROOT`（仅纳入受管 `.strm`），生成带限时指纹的可核验洗版计划 `plan_id`。"""
    valid_pid = validate_wash_policy_id(policy_id)
    ensure_wash_plan_tables(db_path)
    root_real = os.path.realpath(strm_root)
    if not os.path.isdir(root_real):
        return {"ok": True, "plan_id": "", "scanned_strm_count": 0, "duplicate_group_count": 0, "remove_count": 0, "groups": []}

    # 若数据库已有受管索引（local_files / monitor_files），仅允许洗版受管索引内的 .strm，保护外部手放文件
    managed_rel_set = set()
    enforce_db_managed = False
    if os.path.isfile(db_path):
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            tbls = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            if "local_files" in tbls:
                rows = conn.execute("SELECT relative_path FROM local_files").fetchall()
                managed_rel_set.update(str(r[0]).replace("\\", "/").lstrip("/") for r in rows if r and r[0])
            if "monitor_files" in tbls:
                mrows = conn.execute("SELECT local_rel_path FROM monitor_files").fetchall()
                for (mp,) in mrows:
                    if mp:
                        rel_m = str(mp).replace("\\", "/").lstrip("/")
                        managed_rel_set.add(rel_m if rel_m.lower().endswith(".strm") else (rel_m + ".strm"))
            enforce_db_managed = len(managed_rel_set) > 0
        finally:
            conn.close()

    cands: List[MediaCandidate] = []
    snapshots: Dict[str, Dict[str, Any]] = {}
    for root, _dirs, files in os.walk(root_real):
        for fn in files:
            if not fn.lower().endswith(".strm"):
                continue
            fp = os.path.realpath(os.path.join(root, fn))
            if os.path.commonpath([root_real, fp]) != root_real or os.path.islink(os.path.join(root, fn)):
                continue
            rel = os.path.relpath(fp, root_real).replace("\\", "/")
            if enforce_db_managed and rel not in managed_rel_set:
                continue
            try:
                mtime_ns, sha_hex = _file_fingerprint(fp)
            except OSError:
                continue
            parts = [p for p in rel.split("/") if p]
            cat = parts[0] if len(parts) > 1 else ""
            cands.append(
                MediaCandidate(
                    fid=rel,
                    parent_id=os.path.dirname(rel),
                    name=os.path.splitext(fn)[0],
                    path="/" + rel,
                    category=cat,
                )
            )
            snapshots[rel] = {"mtime_ns": mtime_ns, "sha256": sha_hex}
            if len(cands) >= 50000:
                break
        if len(cands) >= 50000:
            break

    plan = plan_weighted_wash(cands, policy_id=valid_pid)
    plan["scanned_strm_count"] = len(cands)
    now_ts = int(time.time())
    exp_ts = now_ts + max(60, int(ttl_seconds))
    plan_id = f"wash_{secrets.token_hex(10)}"

    remove_snapshots = {rel_p: snapshots[rel_p] for rel_p in (plan.get("remove_fids") or []) if rel_p in snapshots}
    # 同时记录每组胜出保留项的指纹，执行时必须确认保留项依然完好无损才允许隔离淘汰项
    keep_snapshots = {}
    for grp in plan.get("groups") or []:
        k_rel = str((grp.get("keep") or {}).get("fid") or "")
        if k_rel in snapshots:
            keep_snapshots[k_rel] = snapshots[k_rel]

    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            INSERT INTO pro_wash_plans(plan_id, policy_id, strm_root, created_at, expires_at, status, plan_json, items_snapshot_json)
            VALUES (?, ?, ?, ?, ?, 'planned', ?, ?)
            """,
            (
                plan_id,
                valid_pid,
                root_real,
                now_ts,
                exp_ts,
                json.dumps(plan, ensure_ascii=False),
                json.dumps({"remove": remove_snapshots, "keep": keep_snapshots}, ensure_ascii=False),
            ),
        )
        conn.commit()
    finally:
        conn.close()

    plan["plan_id"] = plan_id
    plan["expires_at"] = exp_ts
    return plan


def execute_local_wash_plan(
    db_path: str,
    strm_root: str,
    plan_id: str,
    quarantine_root: str,
) -> Dict[str, Any]:
    """基于已确认的 `plan_id` 执行可逆隔离洗版，核验胜出项完好、淘汰项未变更，并原子同步 SQLite 索引。"""
    pid = str(plan_id or "").strip()
    if not pid:
        raise ValueError("执行洗版必须提供先期扫描生成的有效 plan_id（禁止无计划盲删）")

    ensure_wash_plan_tables(db_path)
    root_real = os.path.realpath(strm_root)
    now_ts = int(time.time())

    conn = sqlite3.connect(db_path, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT * FROM pro_wash_plans WHERE plan_id = ?", (pid,)).fetchone()
        if not row:
            raise ValueError("指定的洗版计划不存在")
        if row["status"] != "planned":
            raise ValueError(f"洗版计划当前状态 ({row['status']}) 不可重复执行")
        if now_ts > int(row["expires_at"] or 0):
            raise ValueError("洗版计划已过期，请重新扫描确认后再执行")
        if os.path.normcase(os.path.realpath(str(row["strm_root"]))) != os.path.normcase(root_real):
            raise ValueError("服务端 STRM 根目录已变更，旧洗版计划已失效")

        plan_obj = json.loads(row["plan_json"])
        snap_obj = json.loads(row["items_snapshot_json"])
    finally:
        conn.close()

    keep_snaps: Dict[str, Dict[str, Any]] = snap_obj.get("keep") or {}
    rem_snaps: Dict[str, Dict[str, Any]] = snap_obj.get("remove") or {}
    q_dir = os.path.abspath(os.path.join(quarantine_root, pid))
    os.makedirs(q_dir, exist_ok=True)

    receipts: List[Dict[str, Any]] = []
    quarantined_rels: List[str] = []

    for grp in plan_obj.get("groups") or []:
        keep_rel = str((grp.get("keep") or {}).get("fid") or "")
        keep_fp = os.path.realpath(os.path.join(root_real, keep_rel))
        k_exp = keep_snaps.get(keep_rel)
        # 核验保留版本依然存在且内容未变，否则整组跳过严禁移除副本
        keep_ok = False
        if k_exp and os.path.commonpath([root_real, keep_fp]) == root_real and os.path.isfile(keep_fp):
            try:
                km, ks = _file_fingerprint(keep_fp)
                keep_ok = (km == int(k_exp["mtime_ns"]) and ks == str(k_exp["sha256"]))
            except OSError:
                keep_ok = False

        for rem in grp.get("remove") or []:
            rel_p = str(rem.get("fid") or "")
            if not keep_ok:
                receipts.append({"path": rel_p, "status": "skipped_keep_changed"})
                continue
            r_exp = rem_snaps.get(rel_p)
            cand_fp = os.path.realpath(os.path.join(root_real, rel_p))
            if not r_exp or os.path.commonpath([root_real, cand_fp]) != root_real or not os.path.isfile(cand_fp):
                receipts.append({"path": rel_p, "status": "skipped_missing_or_unmanaged"})
                continue
            try:
                cm, cs = _file_fingerprint(cand_fp)
                if cm != int(r_exp["mtime_ns"]) or cs != str(r_exp["sha256"]):
                    receipts.append({"path": rel_p, "status": "skipped_modified_since_plan"})
                    continue
                dest_q = os.path.abspath(os.path.join(q_dir, rel_p))
                if os.path.commonpath([q_dir, dest_q]) != q_dir:
                    receipts.append({"path": rel_p, "status": "skipped_invalid_rel"})
                    continue
                os.makedirs(os.path.dirname(dest_q), exist_ok=True)
                shutil.move(cand_fp, dest_q)
                quarantined_rels.append(rel_p)
                receipts.append({"path": rel_p, "status": "quarantined"})
            except OSError as exc:
                receipts.append({"path": rel_p, "status": "failed", "error": str(exc)[:120]})

    # 同步清理 SQLite local_files 与 monitor_files 索引并记录计划完成状态
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        tbls = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if quarantined_rels:
            if "local_files" in tbls:
                conn.executemany("DELETE FROM local_files WHERE relative_path = ?", [(p,) for p in quarantined_rels])
            if "monitor_files" in tbls:
                stems = [(p[:-5] if p.lower().endswith(".strm") else p,) for p in quarantined_rels]
                conn.executemany("DELETE FROM monitor_files WHERE local_rel_path = ?", stems)
        conn.execute("UPDATE pro_wash_plans SET status = 'executed' WHERE plan_id = ?", (pid,))
        conn.commit()
    finally:
        conn.close()

    # 自底向上移除变空的受管二级子目录（保护一级分类目录）
    top_cats = {os.path.realpath(os.path.join(root_real, d)) for d in os.listdir(root_real) if os.path.isdir(os.path.join(root_real, d))}
    removed_dirs = 0
    for root, _dirs, _files in os.walk(root_real, topdown=False):
        cur_real = os.path.realpath(root)
        if cur_real == root_real or cur_real in top_cats:
            continue
        try:
            if not os.listdir(cur_real):
                os.rmdir(cur_real)
                removed_dirs += 1
        except OSError:
            pass

    return {
        "ok": True,
        "plan_id": pid,
        "policy_id": plan_obj.get("policy_id", ""),
        "deleted_strm_count": len(quarantined_rels),
        "quarantined_count": len(quarantined_rels),
        "quarantine_dir": q_dir,
        "removed_empty_dirs": removed_dirs,
        "receipts": receipts,
    }


def restore_wash_quarantine(db_path: str, strm_root: str, plan_id: str, quarantine_root: str) -> Dict[str, Any]:
    """一键从隔离区无损恢复指定 `plan_id` 移出的全部 `.strm` 文件。"""
    pid = re.sub(r"[^A-Za-z0-9_-]", "", str(plan_id or "").strip())
    if not pid:
        raise ValueError("缺少有效的洗版计划 ID")
    q_dir = os.path.abspath(os.path.join(quarantine_root, pid))
    root_real = os.path.realpath(strm_root)
    if not os.path.isdir(q_dir):
        return {"ok": False, "msg": "未找到对应隔离备份目录", "restored_count": 0}

    restored = 0
    for root, _dirs, files in os.walk(q_dir):
        for fn in files:
            src_fp = os.path.join(root, fn)
            rel_p = os.path.relpath(src_fp, q_dir)
            dest_fp = os.path.abspath(os.path.join(root_real, rel_p))
            if os.path.commonpath([root_real, dest_fp]) != root_real:
                continue
            os.makedirs(os.path.dirname(dest_fp), exist_ok=True)
            if not os.path.exists(dest_fp):
                shutil.move(src_fp, dest_fp)
                restored += 1

    if os.path.isfile(db_path):
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            conn.execute("UPDATE pro_wash_plans SET status = 'restored' WHERE plan_id = ?", (pid,))
            conn.commit()
        except Exception:
            pass
        finally:
            conn.close()

    return {"ok": True, "plan_id": pid, "restored_count": restored}


def find_empty_folders_bottom_up(
    nodes: Sequence[Dict[str, Any]],
    protected_ids: Optional[Sequence[str]] = None,
    video_only: bool = False,
    video_exts: Tuple[str, ...] = (".mp4", ".mkv", ".iso", ".ts", ".m2ts", ".avi", ".mov", ".strm", ".bdmv"),
    **kwargs: Any,
) -> List[Dict[str, Any]]:
    """根据目录树节点自底向上找出所有空目录（或不含任何视频文件的纯残余目录）。"""
    if "video_Only" in kwargs:
        video_only = bool(kwargs["video_Only"])
    protected = {str(x) for x in (protected_ids or [])}
    by_id: Dict[str, Dict[str, Any]] = {}
    children: Dict[str, List[str]] = {}
    for n in nodes:
        nid = str(n.get("id") or "")
        pid = str(n.get("parent_id") or "0")
        if not nid:
            continue
        by_id[nid] = n
        children.setdefault(pid, []).append(nid)

    has_keep_content: Dict[str, bool] = {}

    def dfs(nid: str) -> bool:
        if nid in has_keep_content:
            return has_keep_content[nid]
        node = by_id.get(nid)
        if not node:
            return False
        if not node.get("is_dir"):
            if not video_only:
                has_keep_content[nid] = True
                return True
            name_low = str(node.get("name") or "").lower()
            keep = name_low.endswith(video_exts)
            has_keep_content[nid] = keep
            return keep
        any_child = False
        for ch_id in children.get(nid, []):
            if dfs(ch_id):
                any_child = True
        has_keep_content[nid] = any_child
        return any_child

    for nid in list(by_id.keys()):
        dfs(nid)

    empty_dirs: List[Dict[str, Any]] = []
    for nid, node in by_id.items():
        if node.get("is_dir") and nid not in protected and not has_keep_content.get(nid, False):
            pid = str(node.get("parent_id") or "0")
            if pid in by_id and by_id[pid].get("is_dir") and pid not in protected and not has_keep_content.get(pid, True):
                continue
            empty_dirs.append({
                "id": nid,
                "parent_id": pid,
                "name": str(node.get("name") or ""),
                "path": str(node.get("path") or ""),
            })
    return empty_dirs
