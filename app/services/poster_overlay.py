"""单影片海报「评分 + 4K 杜比角标」自动贴纸与智能合集 (BoxSet) 编排引擎 (对标 Kometa / Symedia 合集助手).

安全与可靠性加固 (P1-10, P2-01, P2-10)：
1. 所有 Emby 上游请求均通过 `X-Emby-Token` 请求头传递令牌，绝不在 URL 查询参数中暴露 `api_key`；
2. 首次处理前按 `{server_hash}_{item_id}.orig.img` 隔离备份 Emby **原始无缩放无压缩海报**，并记录 `Content-Type` 与 SHA-256 校验值；
3. 智能合集 BoxSet 同步支持两阶段计划确认 (`dry_run=True` 生成 `plan_id` -> `confirm_plan_id` 提交)，逐项捕获执行回执且重试自动跳过已成功的合集。
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import re
import secrets
import sqlite3
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Sequence

try:
    from PIL import Image, ImageDraw, ImageOps
    from .poster_master import _find_font
    PIL_OK = True
except ImportError:  # pragma: no cover
    PIL_OK = False


PRESET_COLLECTION_RULES: List[Dict[str, Any]] = [
    {
        "id": "marvel_universe",
        "name": "漫威电影宇宙典藏",
        "keywords": ["漫威", "复仇者联盟", "钢铁侠", "美国队长", "雷神", "蜘蛛侠", "奇异博士", "银河护卫队", "死侍", "金刚狼", "黑豹", "毒液", "Marvel"],
        "min_rating": 0.0,
    },
    {
        "id": "top_masterpieces",
        "name": "殿堂级 8.5+ 必看神作",
        "keywords": [],
        "min_rating": 8.5,
    },
    {
        "id": "uhd_dolby_vision",
        "name": "4K 杜比视界原盘臻享",
        "path_keywords": ["dolby", "dovi", ".dv.", "杜比视界", "remux", ".iso"],
        "min_rating": 0.0,
    },
    {
        "id": "stephen_chow",
        "name": "周星驰无厘头喜剧全集",
        "people": ["周星驰", "Stephen Chow"],
        "keywords": ["周星驰", "唐伯虎点秋香", "大话西游", "功夫", "少林足球", "喜剧之王", "九品芝麻官", "逃学威龙", "食神", "国产凌凌漆"],
        "min_rating": 0.0,
    },
    {
        "id": "christopher_nolan",
        "name": "克里斯托弗·诺兰烧脑全集",
        "people": ["克里斯托弗·诺兰", "Christopher Nolan"],
        "keywords": ["星际穿越", "盗梦空间", "奥本海默", "信条", "蝙蝠侠：黑暗骑士", "敦刻尔克", "致命魔术", "记忆碎片"],
        "min_rating": 0.0,
    },
    {
        "id": "crime_revenge_thriller",
        "name": "高分犯罪悬疑与复仇爽片",
        "genres": ["犯罪", "悬疑", "惊悚", "Crime", "Thriller", "Mystery"],
        "min_rating": 7.8,
    },
]


def _server_scope_prefix(emby_url: str) -> str:
    norm = str(emby_url or "").strip().rstrip("/").lower()
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()[:10]


def extract_item_spec_badges(path_or_title: str, media_sources: Optional[List[Dict[str, Any]]] = None) -> Dict[str, str]:
    """从文件路径及 Emby `MediaSources` 提取右上角画质标签与右下角音字标签。"""
    blob = str(path_or_title or "")
    width = 0
    has_cn_sub = bool(re.search(r"(?:中字|简繁|双语|特效|国粤|国配)", blob, re.I))
    has_atmos = bool(re.search(r"(?:Atmos|TrueHD|全景声|DTS-HD)", blob, re.I))
    has_dv = bool(re.search(r"(?:Dolby\s*Vision|\bDoVi\b|\bDV\b|杜比视界)", blob, re.I))
    has_hdr = bool(re.search(r"(?:HDR10\+|HDR10|\bHDR\b)", blob, re.I))

    for ms in media_sources or []:
        for st in ms.get("MediaStreams") or []:
            stype = str(st.get("Type") or "")
            if stype == "Video":
                width = max(width, int(st.get("Width") or 0))
                vr = str(st.get("VideoRange") or "") + " " + str(st.get("DisplayTitle") or "")
                if "dolby" in vr.lower() or "dovi" in vr.lower():
                    has_dv = True
                elif "hdr" in vr.lower():
                    has_hdr = True
            elif stype == "Audio":
                at = str(st.get("DisplayTitle") or "") + " " + str(st.get("Codec") or "")
                if any(k in at.lower() for k in ("atmos", "truehd", "dts-hd")):
                    has_atmos = True
            elif stype == "Subtitle":
                lang = str(st.get("Language") or "").lower()
                if lang in ("chi", "zho", "zh", "chs", "cht", "zh-cn", "zh-tw"):
                    has_cn_sub = True

    res_tag = ""
    if width >= 3200 or re.search(r"(?:4K|2160[pP]|UHD)", blob, re.I):
        res_tag = "4K"
    elif width >= 2200 or re.search(r"(?:2K|1440[pP])", blob, re.I):
        res_tag = "2K"
    elif width >= 1700 or re.search(r"1080[pPiI]", blob, re.I):
        res_tag = "1080P"

    top_parts = [p for p in [res_tag, "DV" if has_dv else ("HDR" if has_hdr else "")] if p]
    if not top_parts and re.search(r"REMUX", blob, re.I):
        top_parts.append("REMUX")

    bot_parts: List[str] = []
    if has_atmos:
        bot_parts.append("ATMOS")
    if re.search(r"(?:国粤|国语|国配|粤语)", blob, re.I):
        bot_parts.append("国粤")
    elif has_cn_sub:
        bot_parts.append("中字")

    return {
        "top_right": " · ".join(top_parts),
        "bottom_right": " · ".join(bot_parts),
    }


def apply_badge_overlay_to_poster(
    poster_bytes: bytes,
    rating: Optional[float] = None,
    top_right_tag: str = "",
    bottom_right_tag: str = "",
) -> bytes:
    """在单张竖版海报 (`600x900`) 四角绘制流媒体风格半透明高颜值角标，返回 PNG 字节。"""
    if not PIL_OK:
        raise RuntimeError("未安装 Pillow，无法渲染海报角标")

    w, h = 600, 900
    src = Image.open(io.BytesIO(poster_bytes)).convert("RGBA")
    canvas = ImageOps.fit(src, (w, h), method=Image.Resampling.LANCZOS)
    overlay = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)

    f_rate = _find_font("", 28)
    f_tag = _find_font("", 24)

    def _pill(x: int, y: int, text: str, bg_rgba: tuple, fg_rgba: tuple, font_obj: Any, align_right: bool = False) -> None:
        bbox = draw.textbbox((0, 0), text, font=font_obj)
        tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
        pw, ph = tw + 30, max(44, th + 18)
        px = (x - pw) if align_right else x
        draw.rounded_rectangle((px, y, px + pw, y + ph), radius=14, fill=bg_rgba, outline=(255, 255, 255, 95), width=2)
        draw.text((px + 15, y + (ph - th) // 2 - 2), text, font=font_obj, fill=fg_rgba)

    if rating is not None and float(rating) > 0:
        _pill(22, 22, f"★ {float(rating):.1f}", (217, 119, 6, 232), (255, 255, 255, 255), f_rate, align_right=False)

    if top_right_tag:
        bg = (124, 58, 237, 228) if "DV" in top_right_tag else (15, 23, 42, 228)
        _pill(w - 22, 22, top_right_tag, bg, (248, 250, 252, 255), f_tag, align_right=True)

    if bottom_right_tag:
        _pill(w - 22, h - 68, bottom_right_tag, (6, 95, 70, 228), (236, 253, 245, 255), f_tag, align_right=True)

    canvas.alpha_composite(overlay)
    out = io.BytesIO()
    canvas.convert("RGB").save(out, format="PNG", optimize=True)
    return out.getvalue()


def batch_badge_emby_items(
    emby_url: str,
    api_key: str,
    library_id: str,
    backup_dir: str,
    limit: int = 30,
    timeout: int = 20,
) -> Dict[str, Any]:
    """批量为 Emby 指定媒体库内的影片海报贴上评分与 4K/杜比角标（按实例隔离备份原始无缩放图）。"""
    base = emby_url.rstrip("/")
    srv_prefix = _server_scope_prefix(base)
    os.makedirs(backup_dir, exist_ok=True)
    req_headers = {"Accept": "application/json", "X-Emby-Token": str(api_key or "").strip()}
    url = (
        f"{base}/emby/Items?ParentId={urllib.parse.quote(str(library_id), safe='')}"
        f"&Recursive=true&IncludeItemTypes=Movie,Series&Fields=Path,CommunityRating,MediaSources"
        f"&ImageTypes=Primary&SortBy=DateCreated&SortOrder=Descending&Limit={max(1, min(120, int(limit)))}"
    )
    with urllib.request.urlopen(urllib.request.Request(url, headers=req_headers), timeout=timeout) as r:
        items = (json.loads(r.read().decode("utf-8", "ignore")).get("Items")) or []

    updated = 0
    errors: List[str] = []
    for it in items:
        iid = str(it.get("Id") or "").strip()
        if not iid or not re.match(r"^[A-Za-z0-9_-]{1,64}$", iid):
            continue
        backup_fp = os.path.join(backup_dir, f"{srv_prefix}_{iid}.orig.img")
        meta_fp = os.path.join(backup_dir, f"{srv_prefix}_{iid}.orig.json")
        try:
            if os.path.isfile(backup_fp):
                with open(backup_fp, "rb") as bf_in:
                    raw_poster = bf_in.read()
            else:
                # 下载原始未缩放、未有损重压缩的 Primary 原图
                img_u = f"{base}/emby/Items/{urllib.parse.quote(iid, safe='')}/Images/Primary"
                img_req = urllib.request.Request(img_u, headers={"X-Emby-Token": str(api_key or "").strip()})
                with urllib.request.urlopen(img_req, timeout=15) as img_resp:
                    raw_poster = img_resp.read()
                    orig_ct = str(img_resp.headers.get("Content-Type") or "image/jpeg").split(";")[0].strip() or "image/jpeg"
                tmp_fp = f"{backup_fp}.{secrets.token_hex(4)}.tmp"
                with open(tmp_fp, "wb") as bf:
                    bf.write(raw_poster)
                os.replace(tmp_fp, backup_fp)
                with open(meta_fp, "w", encoding="utf-8") as mf:
                    json.dump(
                        {
                            "emby_url": base,
                            "item_id": iid,
                            "content_type": orig_ct,
                            "sha256": hashlib.sha256(raw_poster).hexdigest(),
                            "saved_at": int(time.time()),
                        },
                        mf,
                    )

            badges = extract_item_spec_badges(str(it.get("Path") or it.get("Name") or ""), it.get("MediaSources"))
            rating = it.get("CommunityRating")
            stamped = apply_badge_overlay_to_poster(
                raw_poster,
                rating=float(rating) if rating else None,
                top_right_tag=badges["top_right"],
                bottom_right_tag=badges["bottom_right"],
            )
            up_u = f"{base}/emby/Items/{urllib.parse.quote(iid, safe='')}/Images/Primary"
            up_req = urllib.request.Request(
                up_u,
                data=base64.b64encode(stamped),
                method="POST",
                headers={"Content-Type": "image/png", "X-Emby-Token": str(api_key or "").strip()},
            )
            with urllib.request.urlopen(up_req, timeout=15) as ur:
                if ur.status in (200, 204):
                    updated += 1
        except Exception as exc:
            errors.append(f"{it.get('Name', iid)}: {str(exc)[:80]}")

    return {"ok": True, "processed": len(items), "updated_count": updated, "errors": errors[:10]}


def restore_emby_item_posters(emby_url: str, api_key: str, backup_dir: str, timeout: int = 15) -> Dict[str, Any]:
    """按当前 Emby 实例隔离前缀校验 SHA-256 并无损还原原始海报。"""
    if not os.path.isdir(backup_dir):
        return {"ok": True, "restored_count": 0, "failed_count": 0}
    base = emby_url.rstrip("/")
    srv_prefix = _server_scope_prefix(base)
    restored = 0
    failed = 0

    for fn in os.listdir(backup_dir):
        iid = ""
        meta_fp = ""
        if fn.startswith(f"{srv_prefix}_") and fn.endswith(".orig.img"):
            iid = fn[len(srv_prefix) + 1 : -9]
            meta_fp = os.path.join(backup_dir, f"{srv_prefix}_{iid}.orig.json")
        elif fn.endswith(".orig.png") and "_" not in fn[:-9]:
            # 兼容旧版备份文件
            iid = fn[:-9]
        else:
            continue

        fp = os.path.join(backup_dir, fn)
        try:
            with open(fp, "rb") as rf:
                raw = rf.read()
            orig_ct = "image/png"
            if meta_fp and os.path.isfile(meta_fp):
                with open(meta_fp, "r", encoding="utf-8") as mf:
                    meta = json.load(mf)
                exp_sha = str(meta.get("sha256") or "")
                if exp_sha and hashlib.sha256(raw).hexdigest() != exp_sha:
                    failed += 1
                    continue
                orig_ct = str(meta.get("content_type") or "image/jpeg")

            up_u = f"{base}/emby/Items/{urllib.parse.quote(iid, safe='')}/Images/Primary"
            req = urllib.request.Request(
                up_u,
                data=base64.b64encode(raw),
                method="POST",
                headers={"Content-Type": orig_ct, "X-Emby-Token": str(api_key or "").strip()},
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status in (200, 204):
                    restored += 1
                    os.remove(fp)
                    if meta_fp and os.path.isfile(meta_fp):
                        os.remove(meta_fp)
        except Exception:
            failed += 1
    return {"ok": True, "restored_count": restored, "failed_count": failed}


def match_items_for_collection_rule(items: Sequence[Dict[str, Any]], rule: Dict[str, Any]) -> List[str]:
    """纯函数规则匹配：从 Emby 条目列表中筛选符合某合集规则的 Item ID 列表。"""
    matched_ids: List[str] = []
    min_r = float(rule.get("min_rating") or 0.0)
    kws = [k.lower() for k in (rule.get("keywords") or []) if k]
    pkws = [k.lower() for k in (rule.get("path_keywords") or []) if k]
    genres_req = {g.lower() for g in (rule.get("genres") or []) if g}
    people_req = {p.lower() for p in (rule.get("people") or []) if p}

    for it in items:
        iid = str(it.get("Id") or "")
        if not iid:
            continue
        rating = float(it.get("CommunityRating") or 0.0)
        if min_r > 0 and rating < min_r:
            continue

        title_blob = f"{it.get('Name', '')} {it.get('OriginalTitle', '')} {it.get('Overview', '')}".lower()
        path_blob = str(it.get("Path") or "").lower()
        item_genres = {str(g).lower() for g in (it.get("Genres") or [])}
        item_people = {str(p.get("Name") or "").lower() for p in (it.get("People") or []) if isinstance(p, dict)}

        cond_checks: List[bool] = []
        if kws or people_req:
            kw_ok = any(k in title_blob for k in kws) if kws else False
            pp_ok = bool(people_req & item_people) if people_req else False
            cond_checks.append(kw_ok or pp_ok)
        if pkws:
            cond_checks.append(any(pk in path_blob for pk in pkws))
        if genres_req:
            cond_checks.append(bool(genres_req & item_genres))

        if all(cond_checks):
            matched_ids.append(iid)
    return matched_ids


def _ensure_batch_plan_table(db_path: str) -> None:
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


def sync_smart_collections_to_emby(
    emby_url: str,
    api_key: str,
    rules: Optional[Sequence[Dict[str, Any]]] = None,
    dry_run: bool = True,
    timeout: int = 25,
    db_path: str = "",
    confirm_plan_id: str = "",
) -> Dict[str, Any]:
    """扫描 Emby 全库电影，按两阶段计划确认创建或更新 BoxSet 智能合集，并返回逐项执行回执。"""
    base = emby_url.rstrip("/")
    req_headers = {"Accept": "application/json", "X-Emby-Token": str(api_key or "").strip()}

    box_url = f"{base}/emby/Items?Recursive=true&IncludeItemTypes=BoxSet&Limit=1000"
    with urllib.request.urlopen(urllib.request.Request(box_url, headers=req_headers), timeout=timeout) as br:
        existing_boxes = {
            str(b.get("Name") or ""): str(b.get("Id") or "")
            for b in (json.loads(br.read().decode("utf-8", "ignore")).get("Items") or [])
        }

    # 若以 confirm_plan_id 执行已确认计划，则读取持久化的逐项计划，支持部分失败后幂等续跑
    if not dry_run and confirm_plan_id and db_path:
        _ensure_batch_plan_table(db_path)
        conn = sqlite3.connect(db_path, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            prow = conn.execute(
                "SELECT * FROM pro_batch_plans WHERE plan_id = ? AND kind = 'collections'",
                (confirm_plan_id,),
            ).fetchone()
            if not prow:
                raise ValueError(f"合集同步计划不存在: {confirm_plan_id}")
            if int(time.time()) > int(prow["expires_at"]):
                raise ValueError("合集同步计划已过期，请重新预览生成新计划")
            planned_items = json.loads(str(prow["items_json"] or "[]"))
        finally:
            conn.close()

        summary: List[Dict[str, Any]] = []
        any_failed = False
        for entry in planned_items:
            cname = str(entry.get("name") or "").strip()
            ids = list(entry.get("ids") or [])
            prev_status = str(entry.get("status") or "planned")
            if prev_status in ("created", "updated", "skipped_too_few"):
                summary.append({
                    "name": cname,
                    "matched_count": len(ids),
                    "action": "skipped_already_applied" if prev_status in ("created", "updated") else prev_status,
                })
                continue
            if len(ids) < 2:
                entry["status"] = "skipped_too_few"
                summary.append({"name": cname, "matched_count": len(ids), "action": "skipped_too_few"})
                continue
            try:
                ids_csv = ",".join(ids[:200])
                if cname in existing_boxes and existing_boxes[cname]:
                    box_id = existing_boxes[cname]
                    u = f"{base}/emby/Collections/{urllib.parse.quote(box_id, safe='')}/Items?Ids={urllib.parse.quote(ids_csv)}"
                    with urllib.request.urlopen(urllib.request.Request(u, data=b"", method="POST", headers=req_headers), timeout=timeout) as cr:
                        cr.read()
                    entry["status"] = "updated"
                else:
                    u = f"{base}/emby/Collections?Name={urllib.parse.quote(cname)}&Ids={urllib.parse.quote(ids_csv)}"
                    with urllib.request.urlopen(urllib.request.Request(u, data=b"", method="POST", headers=req_headers), timeout=timeout) as cr:
                        cr.read()
                    entry["status"] = "created"
                summary.append({"name": cname, "matched_count": len(ids), "action": entry["status"]})
            except Exception as exc:
                any_failed = True
                entry["status"] = "failed"
                entry["error"] = str(exc)[:120]
                summary.append({"name": cname, "matched_count": len(ids), "action": "failed", "error": entry["error"]})

        c_up = sqlite3.connect(db_path, timeout=15)
        try:
            c_up.execute(
                "UPDATE pro_batch_plans SET status = ?, items_json = ? WHERE plan_id = ?",
                ("partial_failed" if any_failed else "completed", json.dumps(planned_items, ensure_ascii=False), confirm_plan_id),
            )
            c_up.commit()
        finally:
            c_up.close()

        return {
            "ok": not any_failed,
            "dry_run": False,
            "plan_id": confirm_plan_id,
            "collections": summary,
        }

    active_rules = list(rules or PRESET_COLLECTION_RULES)
    q_url = (
        f"{base}/emby/Items?Recursive=true&IncludeItemTypes=Movie"
        f"&Fields=OriginalTitle,Overview,Genres,CommunityRating,Path,People&Limit=10000"
    )
    with urllib.request.urlopen(urllib.request.Request(q_url, headers=req_headers), timeout=timeout) as r:
        all_movies = (json.loads(r.read().decode("utf-8", "ignore")).get("Items")) or []

    summary = []
    plan_entries: List[Dict[str, Any]] = []
    any_failed = False

    for rule in active_rules:
        if not isinstance(rule, dict):
            continue
        cname = str(rule.get("name") or "").strip()
        if not cname:
            continue
        ids = match_items_for_collection_rule(all_movies, rule)
        if len(ids) < 2:
            summary.append({"name": cname, "matched_count": len(ids), "action": "skipped_too_few"})
            plan_entries.append({"name": cname, "ids": ids, "status": "skipped_too_few"})
            continue

        if dry_run:
            summary.append({"name": cname, "matched_count": len(ids), "action": "preview"})
            plan_entries.append({"name": cname, "ids": ids[:200], "status": "planned"})
        else:
            try:
                ids_csv = ",".join(ids[:200])
                if cname in existing_boxes and existing_boxes[cname]:
                    box_id = existing_boxes[cname]
                    u = f"{base}/emby/Collections/{urllib.parse.quote(box_id, safe='')}/Items?Ids={urllib.parse.quote(ids_csv)}"
                    with urllib.request.urlopen(urllib.request.Request(u, data=b"", method="POST", headers=req_headers), timeout=timeout) as cr:
                        cr.read()
                    action = "updated"
                else:
                    u = f"{base}/emby/Collections?Name={urllib.parse.quote(cname)}&Ids={urllib.parse.quote(ids_csv)}"
                    with urllib.request.urlopen(urllib.request.Request(u, data=b"", method="POST", headers=req_headers), timeout=timeout) as cr:
                        cr.read()
                    action = "created"
                summary.append({"name": cname, "matched_count": len(ids), "action": action})
            except Exception as exc:
                any_failed = True
                summary.append({"name": cname, "matched_count": len(ids), "action": "failed", "error": str(exc)[:120]})

    plan_id = ""
    if dry_run and db_path:
        _ensure_batch_plan_table(db_path)
        plan_id = f"col_{int(time.time())}_{secrets.token_hex(4)}"
        now_ts = int(time.time())
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            conn.execute(
                """
                INSERT INTO pro_batch_plans(plan_id, kind, created_at, expires_at, status, items_json)
                VALUES (?, 'collections', ?, ?, 'planned', ?)
                """,
                (plan_id, now_ts, now_ts + 1800, json.dumps(plan_entries, ensure_ascii=False)),
            )
            conn.commit()
        finally:
            conn.close()

    return {
        "ok": not any_failed,
        "scanned_movies": len(all_movies),
        "dry_run": dry_run,
        "plan_id": plan_id,
        "collections": summary,
    }
