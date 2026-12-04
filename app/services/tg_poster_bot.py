"""Telegram 遥控机器人、多源聚合搜片与高颜值海报通知中心 (修复 P1-14).

安全与幂等约束：
1. 通知与遥控指令严格解耦：仅配置 `tg_bot_token` + `tg_chat_id` 时只做单向通知推送，绝不隐式启动指令轮询；
   必须显式开启 `tg_bot_commands_enabled=True` 才启用指令，且网盘写指令 `/save` 默认关闭（需显式开启 `tg_bot_allow_save=True`）；
2. 发送者身份核验：同时校验 `chat.id == allowed_chat_id` 与发送者 `message.from.id` 白名单（群聊下未配置 `allowed_user_ids` 一律拒绝执行指令，严防普通群成员越权写入网盘）；
3. 持久化幂等去重与成功后确认：在 SQLite `pro_tg_bot_updates` 按 `(bot_hash, update_id)` 记录处理状态，换绑 Bot 互不串偏移，仅在指令执行成功后才推进确认状态（失败自动有限次重试后转入 `dead_letter`）。
"""

from __future__ import annotations

import concurrent.futures
import hashlib
import html
import io
import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Sequence

try:
    from PIL import Image, ImageDraw, ImageOps
    try:
        from .poster_master import _find_font
    except ImportError:
        from poster_master import _find_font  # type: ignore
    PIL_OK = True
except ImportError:  # pragma: no cover
    PIL_OK = False


def render_notification_card(
    title: str,
    subtitle: str,
    meta_line: str = "",
    overview: str = "",
    badge_text: str = "EMBY 正在播放",
    backdrop_bytes: Optional[bytes] = None,
) -> Optional[bytes]:
    """合成 1280x720 高颜值影视动态通知图（玻璃拟态渐变底栏 + 评分/分辨率徽章）。"""
    if not PIL_OK:
        return None

    w, h = 1280, 720
    canvas = Image.new("RGBA", (w, h), (16, 23, 42, 255))
    if backdrop_bytes:
        try:
            bg = Image.open(io.BytesIO(backdrop_bytes)).convert("RGBA")
            canvas = ImageOps.fit(bg, (w, h), method=Image.Resampling.LANCZOS)
        except Exception:
            pass

    grad = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    gdraw = ImageDraw.Draw(grad)
    for y in range(h // 3, h):
        t = (y - h // 3) / max(1, (h - h // 3 - 1))
        alpha = int(235 * (t ** 1.15))
        gdraw.line([(0, y), (w, y)], fill=(10, 15, 28, min(242, alpha)))
    canvas.alpha_composite(grad)

    draw = ImageDraw.Draw(canvas)
    f_badge = _find_font("", 26)
    f_title = _find_font("", 58)
    f_sub = _find_font("", 30)
    f_desc = _find_font("", 24)

    draw.rounded_rectangle((56, 46, 316, 98), radius=26, fill=(234, 179, 8, 235))
    draw.text((82, 57), badge_text[:18], font=f_badge, fill=(15, 23, 42, 255))

    base_y = h - 235
    draw.text((60, base_y), title[:26], font=f_title, fill=(255, 255, 255, 255))
    draw.text((60, base_y + 76), subtitle[:54], font=f_sub, fill=(148, 197, 255, 240))
    if meta_line:
        draw.text((60, base_y + 120), meta_line[:70], font=f_desc, fill=(203, 213, 225, 225))
    if overview:
        short_ov = overview.replace("\n", " ").strip()
        if len(short_ov) > 64:
            short_ov = short_ov[:63] + "…"
        draw.text((60, base_y + 158), short_ov, font=f_desc, fill=(168, 182, 204, 210))

    buf = io.BytesIO()
    canvas.convert("RGB").save(buf, format="JPEG", quality=90)
    return buf.getvalue()


def fetch_emby_item_backdrop(emby_url: str, api_key: str, item_id: str, series_id: str = "", timeout: int = 8) -> Optional[bytes]:
    """从 Emby 获取播放条目的横版 Backdrop（使用请求头传递 Token，绝不在 URL 暴露 api_key）。"""
    base = str(emby_url or "").strip().rstrip("/")
    key = str(api_key or "").strip()
    if not base or not key:
        return None
    candidates: List[str] = []
    for cid in [series_id, item_id]:
        cid_s = str(cid or "").strip()
        if cid_s:
            candidates.append(f"{base}/emby/Items/{urllib.parse.quote(cid_s)}/Images/Backdrop?maxWidth=1280&quality=88")
            candidates.append(f"{base}/emby/Items/{urllib.parse.quote(cid_s)}/Images/Primary?maxWidth=1280&quality=88")
    for u in candidates:
        try:
            req = urllib.request.Request(u, headers={"X-Emby-Token": key, "User-Agent": "115-Media-Hub-Pro/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
                if data and len(data) > 512:
                    return data
        except Exception:
            continue
    return None


def parse_emby_webhook_event(payload: Dict[str, Any]) -> Dict[str, Any]:
    """解析 Emby 标准 Webhook JSON 载荷，提取事件类型、片名、年份、用户、设备与 TMDB ID。"""
    event = str(payload.get("Event") or payload.get("NotificationType") or "system.notification")
    item = payload.get("Item") or {}
    user = payload.get("User") or {}
    session = payload.get("Session") or {}

    name = str(item.get("SeriesName") or item.get("Name") or payload.get("Title") or "未知媒体")
    ep_suffix = ""
    if item.get("SeriesName") and item.get("IndexNumber") is not None:
        s_idx = int(item.get("ParentIndexNumber") or 1)
        e_idx = int(item.get("IndexNumber") or 1)
        ep_suffix = f" S{s_idx:02d}E{e_idx:02d} · {item.get('Name', '')}"

    year = item.get("ProductionYear") or ""
    provider_ids = item.get("ProviderIds") or {}
    tmdb_id = str(provider_ids.get("Tmdb") or provider_ids.get("tmdb") or "")
    overview = str(item.get("Overview") or payload.get("Description") or "")

    badge_map = {
        "playback.start": "▶ 正在播放",
        "playback.stop": "⏹ 播放结束",
        "library.new": "✨ 新片入库",
    }
    badge = badge_map.get(event.lower(), "🔔 媒体中心通知")
    user_name = str(user.get("Name") or "系统")
    client_name = str(session.get("Client") or session.get("DeviceName") or "Emby")

    return {
        "event": event,
        "badge": badge,
        "item_id": str(item.get("Id") or ""),
        "series_id": str(item.get("SeriesId") or ""),
        "session_id": str(session.get("Id") or ""),
        "title": f"{name} ({year})" if year else name,
        "subtitle": f"{ep_suffix.strip()} | 用户: {user_name} · 终端: {client_name}".strip(" |"),
        "tmdb_id": tmdb_id,
        "media_type": "tv" if item.get("SeriesName") or item.get("Type") in ("Series", "Episode") else "movie",
        "overview": overview,
    }


def format_safe_html_caption(badge: str, title: str, subtitle: str, overview: str = "") -> str:
    """构造经 HTML 转义的安全 Telegram 富文本说明，防止片名/简介含 `&`、`<`、`>` 导致推送 400 报错。"""
    b = html.escape(str(badge or ""))
    t = html.escape(str(title or ""))
    s = html.escape(str(subtitle or ""))
    lines = [f"<b>{b}</b>", f"🎬 <b>{t}</b>", f"📌 {s}"]
    if overview:
        lines.append(f"📝 {html.escape(str(overview)[:180])}")
    return "\n".join(lines)


def send_telegram_photo_or_text(
    bot_token: str,
    chat_id: str,
    caption: str,
    photo_bytes: Optional[bytes] = None,
    timeout: int = 15,
    proxy_url: str = "",
    reply_markup: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """向 Telegram 指定管理员/频道发送带合成海报封面的通知（支持内联键盘按钮，无图时自动降级发送富文本）。"""
    token = bot_token.strip()
    cid = str(chat_id).strip()
    if not token or not cid:
        raise ValueError("未配置 Telegram Bot Token 或 Chat ID")

    if photo_bytes:
        boundary = "----115MediaHubProBoundary7MA4YWxkTrZu0gW"
        parts: List[bytes] = []
        fields = [("chat_id", cid), ("caption", caption[:1024]), ("parse_mode", "HTML")]
        if reply_markup:
            fields.append(("reply_markup", json.dumps(reply_markup, ensure_ascii=False)))
        for k, v in fields:
            parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode("utf-8"))
        parts.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="photo"; filename="notify.jpg"\r\nContent-Type: image/jpeg\r\n\r\n'.encode("utf-8")
            + photo_bytes
            + f"\r\n--{boundary}--\r\n".encode("utf-8")
        )
        body = b"".join(parts)
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendPhoto",
            data=body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        )
    else:
        payload_dict: Dict[str, Any] = {"chat_id": cid, "text": caption[:4000], "parse_mode": "HTML"}
        if reply_markup:
            payload_dict["reply_markup"] = json.dumps(reply_markup, ensure_ascii=False)
        body = urllib.parse.urlencode(payload_dict).encode("utf-8")
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=body,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
        )

    if proxy_url:
        from ..http_utils import build_http_opener

        with build_http_opener(proxy_url).open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", "ignore"))
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))


DEFAULT_TG_BOT_COMMANDS: List[Dict[str, str]] = [
    {"command": "search", "description": "🔎 搜全网115资源（带一键转存按钮）"},
    {"command": "save", "description": "📥 转存115链接并3~5秒刷新Emby"},
    {"command": "translate", "description": "🌐 查看AI字幕翻译状态与外挂字幕"},
    {"command": "status", "description": "💎 查看情报库规模与系统运行状态"},
    {"command": "help", "description": "📖 使用指南与直接粘贴115链接说明"},
]


def _tg_api_post_json(bot_token: str, method: str, payload: Dict[str, Any], proxy_url: str = "", timeout: int = 12) -> Dict[str, Any]:
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{bot_token.strip()}/{method}",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    if proxy_url:
        from ..http_utils import build_http_opener

        with build_http_opener(proxy_url).open(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", "ignore"))
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))


def sync_telegram_bot_commands(bot_token: str, proxy_url: str = "", timeout: int = 12) -> Dict[str, Any]:
    """清理 Telegram Bot 遗留的所有失效旧菜单命令，并注册当前 115 Media Hub Pro 的有效菜单命令。"""
    tk = str(bot_token or "").strip()
    if not tk:
        return {"ok": False, "msg": "缺少 Bot Token"}
    for scope in ({"type": "default"}, {"type": "all_private_chats"}, {"type": "all_group_chats"}):
        try:
            _tg_api_post_json(tk, "deleteMyCommands", {"scope": scope}, proxy_url=proxy_url, timeout=timeout)
        except Exception:
            pass
    res = _tg_api_post_json(
        tk,
        "setMyCommands",
        {"commands": DEFAULT_TG_BOT_COMMANDS, "scope": {"type": "default"}},
        proxy_url=proxy_url,
        timeout=timeout,
    )
    return {"ok": bool(res.get("ok")), "commands_count": len(DEFAULT_TG_BOT_COMMANDS), "response": res}


def omni_search_resources(
    keyword: str,
    pansou_url: str = "https://so.252035.xyz",
    prowlarr_url: str = "",
    prowlarr_api_key: str = "",
    nullbr_app_id: str = "",
    nullbr_api_key: str = "",
    timeout: int = 12,
) -> Dict[str, Any]:
    """多线程并发聚合搜索 PanSou (115 分享) + Prowlarr (PT/BT 索引器) + Nullbr 资源。"""
    kw = keyword.strip()
    if not kw:
        return {"ok": True, "keyword": "", "count": 0, "items": [], "errors": {}}

    results: List[Dict[str, Any]] = []
    errors: Dict[str, str] = {}

    def _search_pansou() -> List[Dict[str, Any]]:
        if not pansou_url:
            return []
        u = f"{pansou_url.rstrip('/')}/api/search?kw={urllib.parse.quote(kw)}&cloud_types=115&res=merge"
        req = urllib.request.Request(u, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            d = json.loads(r.read().decode("utf-8", "ignore"))
        out: List[Dict[str, Any]] = []
        for it in (d.get("data") or {}).get("merged_by_type", {}).get("115", [])[:30]:
            out.append({
                "source": "pansou_115",
                "title": str(it.get("note") or kw)[:160],
                "url": str(it.get("url") or ""),
                "password": str(it.get("password") or ""),
                "kind": "115_share",
            })
        return out

    def _search_prowlarr() -> List[Dict[str, Any]]:
        if not (prowlarr_url and prowlarr_api_key):
            return []
        pu = f"{prowlarr_url.rstrip('/')}/api/v1/search?query={urllib.parse.quote(kw)}&type=search"
        preq = urllib.request.Request(pu, headers={"X-Api-Key": prowlarr_api_key, "Accept": "application/json"})
        with urllib.request.urlopen(preq, timeout=timeout) as pr:
            pdata = json.loads(pr.read().decode("utf-8", "ignore"))
        out: List[Dict[str, Any]] = []
        for pit in (pdata if isinstance(pdata, list) else [])[:25]:
            dl = str(pit.get("magnetUrl") or pit.get("downloadUrl") or "")
            if dl:
                out.append({
                    "source": f"prowlarr:{pit.get('indexer', '')}",
                    "title": str(pit.get("title") or kw),
                    "url": dl,
                    "size": int(pit.get("size") or 0),
                    "seeders": int(pit.get("seeders") or 0),
                    "kind": "magnet",
                })
        return out

    def _search_nullbr() -> List[Dict[str, Any]]:
        if not (nullbr_app_id and nullbr_api_key):
            return []
        nu = f"https://api.nullbr.eu.org/search?query={urllib.parse.quote(kw)}"
        nreq = urllib.request.Request(
            nu,
            headers={"X-APP-ID": nullbr_app_id, "X-API-KEY": nullbr_api_key, "User-Agent": "115-Media-Hub-Pro/1.0"},
        )
        with urllib.request.urlopen(nreq, timeout=timeout) as nr:
            ndata = json.loads(nr.read().decode("utf-8", "ignore"))
        out: List[Dict[str, Any]] = []
        for nit in (ndata.get("items") or [])[:20]:
            out.append({
                "source": "nullbr",
                "title": f"{nit.get('title', '')} ({str(nit.get('release_date', ''))[:4]})",
                "tmdb_id": nit.get("tmdbid") or nit.get("id"),
                "media_type": nit.get("media_type", "movie"),
                "kind": "nullbr_meta",
            })
        return out

    jobs = [("pansou", _search_pansou), ("prowlarr", _search_prowlarr), ("nullbr", _search_nullbr)]
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        futs = {pool.submit(fn): name for name, fn in jobs}
        for fut in concurrent.futures.as_completed(futs):
            name = futs[fut]
            try:
                results.extend(fut.result())
            except Exception as exc:
                errors[name] = str(exc)[:120]

    return {"ok": True, "keyword": kw, "count": len(results), "items": results, "errors": errors}


def _ensure_tg_bot_table(db_path: str) -> None:
    parent = os.path.dirname(db_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_tg_bot_updates (
                bot_hash TEXT NOT NULL,
                update_id INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                updated_at INTEGER NOT NULL,
                PRIMARY KEY (bot_hash, update_id)
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_tg_search_sessions (
                session_id TEXT PRIMARY KEY,
                keyword TEXT NOT NULL DEFAULT '',
                filter_label TEXT NOT NULL DEFAULT '',
                items_json TEXT NOT NULL DEFAULT '[]',
                created_at INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def _save_tg_search_session(
    db_path: str,
    keyword: str,
    filter_label: str,
    items: Sequence[Dict[str, Any]],
) -> str:
    import secrets as _sec

    sid = _sec.token_hex(4)
    now_ts = int(time.time())
    compact = [
        {
            "share_code": str(it.get("share_code") or ""),
            "receive_code": str(it.get("receive_code") or ""),
            "share_url": str(it.get("share_url") or ""),
            "clean_title": str(it.get("clean_title") or ""),
            "resolution": str(it.get("resolution") or ""),
            "total_gb": float(it.get("total_gb") or 0.0),
            "alive_status": str(it.get("alive_status") or "unknown"),
            "channel_id": str(it.get("channel_id") or ""),
            "is_pack": bool(it.get("_is_pack")),
            "is_fallback": bool(it.get("_is_fallback_source")),
        }
        for it in items
        if it.get("share_code")
    ]
    conn = sqlite3.connect(db_path, timeout=15)
    try:
        conn.execute("DELETE FROM pro_tg_search_sessions WHERE created_at < ?", (now_ts - 21600,))
        conn.execute(
            "INSERT OR REPLACE INTO pro_tg_search_sessions(session_id, keyword, filter_label, items_json, created_at) VALUES (?, ?, ?, ?, ?)",
            (sid, keyword[:120], filter_label[:40], json.dumps(compact, ensure_ascii=False), now_ts),
        )
        conn.commit()
    finally:
        conn.close()
    return sid


def _load_tg_search_session(db_path: str, session_id: str) -> Optional[Dict[str, Any]]:
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute(
            "SELECT session_id, keyword, filter_label, items_json, created_at FROM pro_tg_search_sessions WHERE session_id = ?",
            (str(session_id or "").strip(),),
        ).fetchone()
        if not row:
            return None
        return {
            "session_id": row["session_id"],
            "keyword": row["keyword"],
            "filter_label": row["filter_label"],
            "items": json.loads(row["items_json"] or "[]"),
            "created_at": int(row["created_at"] or 0),
        }
    finally:
        conn.close()


def _render_tg_search_page(
    session_id: str,
    keyword: str,
    filter_label: str,
    items: Sequence[Dict[str, Any]],
    page: int = 1,
    page_size: int = 6,
) -> tuple[str, Optional[Dict[str, Any]]]:
    total = len(items)
    total_pages = max(1, (total + page_size - 1) // page_size)
    cur_page = max(1, min(total_pages, int(page or 1)))
    start = (cur_page - 1) * page_size
    page_items = list(items[start : start + page_size])

    flt_txt = f" · 区间 {html.escape(filter_label)}" if filter_label else ""
    lines = [
        f"🔎 <b>{html.escape(keyword)}</b>{flt_txt}（第 {cur_page}/{total_pages} 页 · 共 {total} 条 · 同源优选）"
    ]
    kb_rows: List[List[Dict[str, str]]] = []
    for offset_idx, it in enumerate(page_items):
        idx = start + offset_idx + 1
        st = "✅存活" if it.get("alive_status") == "valid" else ("❌失效" if it.get("alive_status") == "dead" else "⏳待验")
        gb = f" · {it['total_gb']}GB" if it.get("total_gb") else ""
        res_tag = f" · {it['resolution']}" if it.get("resolution") else ""
        pack_tag = "📦合集 · " if it.get("is_pack") else ("🧩补漏 · " if it.get("is_fallback") else "")
        sc = str(it.get("share_code") or "")
        lines.append(
            f"{idx}. <b>{html.escape(str(it.get('clean_title') or sc)[:46])}</b> [{pack_tag}{st}{res_tag}{gb}]\n"
            f"<code>{html.escape(str(it.get('share_url') or ''))}</code>"
        )
        if sc and it.get("alive_status") != "dead":
            kb_rows.append([
                {"text": f"📥 #{idx} 一键转存刷Emby", "callback_data": f"save:{sc}"},
                {"text": f"⚡ #{idx} 免转存秒生STRM", "callback_data": f"strm:{sc}"},
            ])

    # 翻页控制栏
    if total_pages > 1:
        nav_row: List[Dict[str, str]] = []
        if cur_page > 1:
            nav_row.append({"text": "⬅️ 上一页", "callback_data": f"pg:{session_id}:{cur_page - 1}"})
        nav_row.append({"text": f"📄 {cur_page}/{total_pages} (共{total}条)", "callback_data": "noop"})
        if cur_page < total_pages:
            nav_row.append({"text": "➡️ 下一页", "callback_data": f"pg:{session_id}:{cur_page + 1}"})
        kb_rows.append(nav_row)

    # 追剧党专属：一键全存本页 / 一键打包全存全部
    if len(page_items) >= 2:
        batch_row: List[Dict[str, str]] = [
            {"text": f"📦 一键全存本页 ({len(page_items)}项)", "callback_data": f"savepg:{session_id}:{cur_page}"}
        ]
        if total > len(page_items):
            cap_n = min(total, 30)
            batch_row.append({"text": f"🚀 一键全存全部 ({cap_n}项)", "callback_data": f"saveall:{session_id}"})
        kb_rows.append(batch_row)

    markup = {"inline_keyboard": kb_rows} if kb_rows else None
    return "\n\n".join(lines), markup


def _is_authorized_tg_sender(
    msg: Dict[str, Any],
    allowed_chat_id: str,
    allowed_user_ids: Sequence[str],
) -> bool:
    chat = msg.get("chat") or {}
    chat_id = str(chat.get("id") or "").strip()
    if not chat_id or chat_id != str(allowed_chat_id).strip():
        return False

    sender = msg.get("from") or {}
    sender_id = str(sender.get("id") or "").strip()
    if not sender_id or bool(sender.get("is_bot")):
        return False

    explicit_users = {str(u).strip() for u in (allowed_user_ids or []) if str(u).strip()}
    if explicit_users:
        return sender_id in explicit_users

    # 若未显式配置发送者白名单，仅允许一对一私聊（private）且发送者 ID == allowed_chat_id；群聊一律拒绝普通成员触发指令
    chat_type = str(chat.get("type") or "private").strip().lower()
    return chat_type == "private" and sender_id == chat_id


def poll_telegram_bot_commands_once(
    bot_token: str,
    allowed_chat_id: str,
    db_path: str,
    cookie_115: str = "",
    default_save_cid: str = "0",
    commands_enabled: bool = False,
    allow_save_command: bool = False,
    allowed_user_ids: Optional[Sequence[str]] = None,
    max_retries: int = 3,
    timeout: int = 10,
    proxy_url: str = "",
    strm_root: str = "",
    strm_proxy_base_url: str = "",
    strm_play_secret: str = "",
    emby_url: str = "",
    emby_api_key: str = "",
    tmdb_api_key: str = "",
    danmu_api_base: str = "",
) -> int:
    """受控双向 Telegram 遥控机器人（默认关闭，开启后严格校验发送者身份并在 SQLite 持久化幂等状态）。"""
    if not commands_enabled:
        return 0
    tk = str(bot_token or "").strip()
    auth_cid = str(allowed_chat_id or "").strip()
    if not (tk and auth_cid and db_path):
        return 0

    _ensure_tg_bot_table(db_path)
    bot_hash = hashlib.sha256(tk.encode("utf-8")).hexdigest()[:16]

    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        # 仅将连续已终态 (completed / ignored / dead_letter) 的最小前沿作为 Telegram ack offset，避免失败项被服务端丢弃
        pending_min = conn.execute(
            "SELECT MIN(update_id) FROM pro_tg_bot_updates WHERE bot_hash = ? AND status = 'retryable'",
            (bot_hash,),
        ).fetchone()[0]
        max_done = conn.execute(
            "SELECT MAX(update_id) FROM pro_tg_bot_updates WHERE bot_hash = ? AND status IN ('completed', 'ignored', 'dead_letter')",
            (bot_hash,),
        ).fetchone()[0]
        if pending_min is not None:
            offset = int(pending_min)
        elif max_done is not None:
            offset = int(max_done) + 1
        else:
            offset = 0
    finally:
        conn.close()

    params: Dict[str, Any] = {
        "limit": 10,
        "timeout": 0,
        "allowed_updates": json.dumps(["message", "callback_query"]),
    }
    if offset > 0:
        params["offset"] = offset
    url = f"https://api.telegram.org/bot{tk}/getUpdates?{urllib.parse.urlencode(params)}"
    if proxy_url:
        from ..http_utils import build_http_opener

        with build_http_opener(proxy_url).open(url, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", "ignore"))
    else:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8", "ignore"))
    if not data.get("ok"):
        return 0

    user_list = list(allowed_user_ids or [])
    handled = 0
    now_ts = int(time.time())
    _send_kw = {"proxy_url": proxy_url} if proxy_url else {}

    for upd in data.get("result") or []:
        uid = int(upd.get("update_id") or 0)
        if uid <= 0:
            continue

        conn = sqlite3.connect(db_path, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            existing = conn.execute(
                "SELECT status, attempts FROM pro_tg_bot_updates WHERE bot_hash = ? AND update_id = ?",
                (bot_hash, uid),
            ).fetchone()
            if existing and existing["status"] in ("completed", "ignored", "dead_letter"):
                continue
            prev_attempts = int(existing["attempts"] or 0) if existing else 0
        finally:
            conn.close()

        # 优先处理 Inline Keyboard 一键转存 / 秒生 STRM 按钮回调
        cb = upd.get("callback_query")
        if isinstance(cb, dict):
            cb_id = str(cb.get("id") or "")
            cb_data = str(cb.get("data") or "").strip()
            cb_msg = cb.get("message") or {}
            cb_chat = cb_msg.get("chat") or {}
            cb_from = cb.get("from") or {}
            synth_msg = {"chat": cb_chat, "from": cb_from}
            if not _is_authorized_tg_sender(synth_msg, auth_cid, user_list):
                try:
                    _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "无权限操作"}, proxy_url=proxy_url)
                except Exception:
                    pass
                conn = sqlite3.connect(db_path, timeout=15)
                try:
                    conn.execute(
                        "INSERT OR REPLACE INTO pro_tg_bot_updates(bot_hash, update_id, status, attempts, last_error, updated_at) VALUES (?, ?, 'ignored', 1, '', ?)",
                        (bot_hash, uid, now_ts),
                    )
                    conn.commit()
                finally:
                    conn.close()
                continue

            attempt_no = prev_attempts + 1
            try:
                if cb_data == "noop":
                    try:
                        _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id}, proxy_url=proxy_url)
                    except Exception:
                        pass
                elif cb_data.startswith("pg:"):
                    parts_pg = cb_data.split(":")
                    sid = parts_pg[1] if len(parts_pg) > 1 else ""
                    target_pg = int(parts_pg[2]) if len(parts_pg) > 2 and parts_pg[2].isdigit() else 1
                    sess = _load_tg_search_session(db_path, sid)
                    if not sess:
                        _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "搜索结果已过期，请重新 /search"}, proxy_url=proxy_url)
                    else:
                        items_s = list(sess.get("items") or [])
                        # 对翻到的目标页中未验活的链接懒验活
                        p_size = 6
                        st_i = max(0, (target_pg - 1) * p_size)
                        slice_items = items_s[st_i : st_i + p_size]
                        need_v = [
                            {"share_code": it["share_code"], "receive_code": it.get("receive_code", "")}
                            for it in slice_items
                            if it.get("receive_code") and it.get("alive_status") == "unknown"
                        ]
                        if need_v:
                            try:
                                from .pan115_intel_hub import verify_115_links_batch

                                vmap = {v["share_code"]: v for v in verify_115_links_batch(db_path, need_v, cookie=cookie_115, max_workers=4)}
                                for it in items_s:
                                    vr = vmap.get(it.get("share_code"))
                                    if vr:
                                        it["alive_status"] = vr.get("alive_status", it["alive_status"])
                                        if vr.get("total_gb"):
                                            it["total_gb"] = vr["total_gb"]
                                        if vr.get("detected_resolution") and not it.get("resolution"):
                                            it["resolution"] = vr["detected_resolution"]
                                conn_u = sqlite3.connect(db_path, timeout=15)
                                try:
                                    conn_u.execute(
                                        "UPDATE pro_tg_search_sessions SET items_json = ? WHERE session_id = ?",
                                        (json.dumps(items_s, ensure_ascii=False), sid),
                                    )
                                    conn_u.commit()
                                finally:
                                    conn_u.close()
                            except Exception:
                                pass
                        page_txt, page_mk = _render_tg_search_page(
                            sid, sess["keyword"], sess["filter_label"], items_s, page=target_pg, page_size=p_size
                        )
                        try:
                            _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": f"已切换至第 {target_pg} 页"}, proxy_url=proxy_url)
                        except Exception:
                            pass
                        edit_payload: Dict[str, Any] = {
                            "chat_id": cb_chat.get("id") or auth_cid,
                            "message_id": cb_msg.get("message_id"),
                            "text": page_txt,
                            "parse_mode": "HTML",
                            "disable_web_page_preview": True,
                        }
                        if page_mk:
                            edit_payload["reply_markup"] = page_mk
                        _tg_api_post_json(tk, "editMessageText", edit_payload, proxy_url=proxy_url)
                elif cb_data.startswith(("savepg:", "saveall:")):
                    if not allow_save_command:
                        _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "未开启网盘写入权限"}, proxy_url=proxy_url)
                    else:
                        parts_b = cb_data.split(":")
                        sid = parts_b[1] if len(parts_b) > 1 else ""
                        sess = _load_tg_search_session(db_path, sid)
                        if not sess:
                            _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "搜索结果已过期，请重新 /search"}, proxy_url=proxy_url)
                        else:
                            all_items = [it for it in (sess.get("items") or []) if it.get("share_code") and it.get("alive_status") != "dead"]
                            if cb_data.startswith("savepg:"):
                                pg_n = int(parts_b[2]) if len(parts_b) > 2 and parts_b[2].isdigit() else 1
                                batch_targets = all_items[(pg_n - 1) * 6 : pg_n * 6]
                            else:
                                batch_targets = all_items[:30]
                            try:
                                _tg_api_post_json(
                                    tk,
                                    "answerCallbackQuery",
                                    {"callback_query_id": cb_id, "text": f"📦 正在批量转存 {len(batch_targets)} 项并归并同一剧集目录..."},
                                    proxy_url=proxy_url,
                                )
                            except Exception:
                                pass
                            from .pan115_intel_hub import save_115_share_and_sync_emby, trigger_emby_library_refresh

                            ok_cnt = 0
                            fail_cnt = 0
                            total_strm = 0
                            total_dm = 0
                            last_subroot = ""
                            for idx_b, bt in enumerate(batch_targets):
                                try:
                                    # 仅在最后一项触发 Emby 刷新，避免连续 12 次刷新请求
                                    is_last = idx_b == len(batch_targets) - 1
                                    sres = save_115_share_and_sync_emby(
                                        cookie=cookie_115,
                                        share_code=str(bt.get("share_code") or ""),
                                        receive_code=str(bt.get("receive_code") or ""),
                                        target_cid=default_save_cid,
                                        strm_root=strm_root,
                                        strm_proxy_base_url=strm_proxy_base_url,
                                        strm_play_secret=strm_play_secret,
                                        emby_url=emby_url if is_last else "",
                                        emby_api_key=emby_api_key if is_last else "",
                                        db_path=db_path,
                                        title_hint=str(bt.get("clean_title") or sess.get("keyword") or ""),
                                        tmdb_api_key=tmdb_api_key,
                                        proxy_url=proxy_url,
                                        danmu_api_base=danmu_api_base,
                                    )
                                    ok_cnt += 1
                                    total_strm += int(sres.get("strm_created") or 0)
                                    total_dm += int(sres.get("danmu_saved") or 0)
                                    if sres.get("emby_subroot"):
                                        last_subroot = str(sres["emby_subroot"])
                                except Exception:
                                    fail_cnt += 1
                            if ok_cnt > 0 and emby_url and emby_api_key:
                                try:
                                    trigger_emby_library_refresh(emby_url, emby_api_key)
                                except Exception:
                                    pass
                            sub_info = f"\n📂 归类目录：<code>{html.escape(last_subroot)}</code>" if last_subroot else ""
                            dm_info = f"\n💬 自动落地弹幕：<b>{total_dm}</b> 集（.xml + .ass）" if total_dm > 0 else ""
                            send_telegram_photo_or_text(
                                tk,
                                auth_cid,
                                f"📦 <b>一键打包转存完成！</b>\n"
                                f"🎬 {html.escape(sess.get('keyword') or '')}\n"
                                f"✅ 成功转存：<b>{ok_cnt}</b> 项" + (f"（跳过/失败 {fail_cnt} 项）" if fail_cnt else "") +
                                f"\n⚡ 共秒生 <b>{total_strm}</b> 个 STRM 并已通知 Emby 合并刷新！{sub_info}{dm_info}",
                                **_send_kw,
                            )
                elif cb_data.startswith("save:"):
                    if not allow_save_command:
                        _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "未开启网盘写入权限"}, proxy_url=proxy_url)
                    else:
                        sc = cb_data.split(":", 1)[1].strip()
                        from .pan115_intel_hub import lookup_intel_item_by_code, save_115_share_and_sync_emby

                        item_rec = lookup_intel_item_by_code(db_path, sc) or {}
                        pw = str(item_rec.get("receive_code") or "")
                        t_hint = str(item_rec.get("clean_title") or "")
                        try:
                            _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "⏳ 正在转存 115 并刷新 Emby..."}, proxy_url=proxy_url)
                        except Exception:
                            pass
                        sres = save_115_share_and_sync_emby(
                            cookie=cookie_115,
                            share_code=sc,
                            receive_code=pw,
                            target_cid=default_save_cid,
                            strm_root=strm_root,
                            strm_proxy_base_url=strm_proxy_base_url,
                            strm_play_secret=strm_play_secret,
                            emby_url=emby_url,
                            emby_api_key=emby_api_key,
                            db_path=db_path,
                            title_hint=t_hint,
                            tmdb_api_key=tmdb_api_key,
                            proxy_url=proxy_url,
                            danmu_api_base=danmu_api_base,
                        )
                        strm_n = int(sres.get("strm_created") or 0)
                        emby_ok = bool(sres.get("emby_refreshed"))
                        subroot = str(sres.get("emby_subroot") or "")
                        dm_n = int(sres.get("danmu_saved") or 0)
                        extra = f"\n⚡ 已秒生 <b>{strm_n}</b> 个 STRM" + (" 并通知 Emby 刷新，约 3~5 秒即可播放！" if emby_ok else "") if strm_n > 0 else ""
                        if subroot:
                            extra += f"\n📂 归类目录：<code>{html.escape(subroot)}</code>"
                        if dm_n > 0:
                            extra += f"\n💬 自动落地弹幕：<b>{dm_n}</b> 集（.xml + .ass）"
                        send_telegram_photo_or_text(
                            tk,
                            auth_cid,
                            f"🎉 <b>一键转存成功！</b>\n🎬 {html.escape(t_hint or sc)}{extra}",
                            **_send_kw,
                        )
                elif cb_data.startswith("strm:"):
                    sc = cb_data.split(":", 1)[1].strip()
                    from .pan115_intel_hub import lookup_intel_item_by_code, trigger_emby_library_refresh
                    from .share_strm import generate_strm_from_share

                    item_rec = lookup_intel_item_by_code(db_path, sc) or {}
                    s_url = str(item_rec.get("share_url") or f"https://115cdn.com/s/{sc}")
                    t_hint = str(item_rec.get("clean_title") or sc)
                    try:
                        _tg_api_post_json(tk, "answerCallbackQuery", {"callback_query_id": cb_id, "text": "⚡ 正在免转存秒生 STRM..."}, proxy_url=proxy_url)
                    except Exception:
                        pass
                    gres = generate_strm_from_share(
                        share_url=s_url,
                        cookie=cookie_115,
                        output_dir=os.path.join(strm_root or "/app/strm", "影视相关", "分享免转存"),
                        base_play_url=(strm_proxy_base_url or "http://192.168.1.100:18080"),
                        grant_db_path=db_path,
                    )
                    if emby_url and emby_api_key:
                        try:
                            trigger_emby_library_refresh(emby_url, emby_api_key)
                        except Exception:
                            pass
                    send_telegram_photo_or_text(
                        tk,
                        auth_cid,
                        f"⚡ <b>免转存秒生 STRM 完成！</b>\n🎬 {html.escape(t_hint)}\n生成 <b>{int(gres.get('strm_count') or 0)}</b> 个 STRM 并已触发 Emby 刷新！",
                        **_send_kw,
                    )
                conn = sqlite3.connect(db_path, timeout=15)
                try:
                    conn.execute(
                        "INSERT OR REPLACE INTO pro_tg_bot_updates(bot_hash, update_id, status, attempts, last_error, updated_at) VALUES (?, ?, 'completed', ?, '', ?)",
                        (bot_hash, uid, attempt_no, int(time.time())),
                    )
                    conn.commit()
                finally:
                    conn.close()
                handled += 1
            except Exception as exc:
                next_status = "dead_letter" if attempt_no >= max(1, int(max_retries)) else "retryable"
                conn = sqlite3.connect(db_path, timeout=15)
                try:
                    conn.execute(
                        "INSERT OR REPLACE INTO pro_tg_bot_updates(bot_hash, update_id, status, attempts, last_error, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                        (bot_hash, uid, next_status, attempt_no, str(exc)[:180], int(time.time())),
                    )
                    conn.commit()
                finally:
                    conn.close()
                try:
                    send_telegram_photo_or_text(tk, auth_cid, f"⚠️ 按钮执行失败：{html.escape(str(exc)[:160])}", **_send_kw)
                except Exception:
                    pass
            continue

        msg = upd.get("message") or {}
        text = str(msg.get("text") or "").strip()
        is_direct_115_link = bool(
            allow_save_command
            and re.search(r"https?://(?:115cdn\.com|115cdn\.net|115vod\.com|share\.115\.com|115\.com|anxia\.com)/s/[A-Za-z0-9]{8,20}", text, re.I)
        )

        if (not text.startswith("/") and not is_direct_115_link) or not _is_authorized_tg_sender(msg, auth_cid, user_list):
            conn = sqlite3.connect(db_path, timeout=15)
            try:
                conn.execute(
                    "INSERT OR REPLACE INTO pro_tg_bot_updates(bot_hash, update_id, status, attempts, last_error, updated_at) VALUES (?, ?, 'ignored', 1, '', ?)",
                    (bot_hash, uid, now_ts),
                )
                conn.commit()
            finally:
                conn.close()
            continue

        attempt_no = prev_attempts + 1
        try:
            if text.startswith(("/search", "/s ")):
                parts = text.split(None, 1)
                kw = parts[1].strip() if len(parts) > 1 else ""
                if not kw:
                    send_telegram_photo_or_text(
                        tk,
                        auth_cid,
                        "🔎 用法：\n• <code>/search 庆余年</code>（合集优先 + 单集同源去重）\n• <code>/search 黑手党时代 E08</code>（搜单集）\n• <code>/search 黑手党时代 E01-E12</code> 或 <code>第6-12集</code>（按区间筛选 + 一键全存）",
                        **_send_kw,
                    )
                else:
                    from .pan115_intel_hub import search_115_intel
                    try:
                        from ..config import get_config as _get_app_cfg
                        _pro_direct = bool(((_get_app_cfg().get("pro_suite") or {})).get("prefer_direct_play_format", True))
                    except Exception:
                        _pro_direct = True

                    res = search_115_intel(
                        db_path=db_path,
                        keyword=kw,
                        live_remote=True,
                        auto_verify_top=6,
                        cookie=cookie_115,
                        proxy_url=proxy_url,
                        limit=48,
                        prefer_single_source=True,
                        prefer_direct_play=_pro_direct,
                    )
                    items = res.get("items") or []
                    if not items:
                        send_telegram_photo_or_text(tk, auth_cid, f"🔎 未检索到 <b>{html.escape(kw)}</b> 的有效 115 资源", **_send_kw)
                    else:
                        flt_lbl = str(res.get("episode_filter") or "")
                        disp_kw = str(res.get("base_keyword") or kw)
                        sid = _save_tg_search_session(db_path, disp_kw, flt_lbl, items)
                        page_txt, markup = _render_tg_search_page(sid, disp_kw, flt_lbl, items, page=1, page_size=6)
                        send_telegram_photo_or_text(
                            tk,
                            auth_cid,
                            page_txt,
                            **({"reply_markup": markup} if markup else {}),
                            **_send_kw,
                        )

            elif text.startswith("/save") or is_direct_115_link:
                if not allow_save_command:
                    send_telegram_photo_or_text(tk, auth_cid, "🔒 网盘写入指令 `/save` 默认已禁用，请在「旗舰增强工坊」安全设置中显式开启。", **_send_kw)
                else:
                    parts = text.split(None, 1)
                    raw_link = (parts[1].strip() if len(parts) > 1 else "") if text.startswith("/save") else text
                    if not raw_link:
                        send_telegram_photo_or_text(tk, auth_cid, "📥 用法：<code>/save https://115cdn.com/s/xxx?password=xxxx</code>，或者直接把 115 分享链接发给我即可！", **_send_kw)
                    else:
                        from .pan115_intel_hub import save_115_share_and_sync_emby
                        from .share_strm import parse_115_share_link

                        sc, pw = parse_115_share_link(raw_link)
                        sres = save_115_share_and_sync_emby(
                            cookie=cookie_115,
                            share_code=sc,
                            receive_code=pw,
                            target_cid=default_save_cid,
                            strm_root=strm_root,
                            strm_proxy_base_url=strm_proxy_base_url,
                            strm_play_secret=strm_play_secret,
                            emby_url=emby_url,
                            emby_api_key=emby_api_key,
                            db_path=db_path,
                            tmdb_api_key=tmdb_api_key,
                            proxy_url=proxy_url,
                            danmu_api_base=danmu_api_base,
                        )
                        strm_n = int(sres.get("strm_created") or 0)
                        emby_ok = bool(sres.get("emby_refreshed"))
                        subroot = str(sres.get("emby_subroot") or "")
                        dm_n = int(sres.get("danmu_saved") or 0)
                        extra = f"\n⚡ 已自动生成 <b>{strm_n}</b> 个 STRM" + (" 并通知 Emby 刷新，约 3~5 秒即可播放！" if emby_ok else "") if strm_n > 0 else ""
                        if subroot:
                            extra += f"\n📂 归类目录：<code>{html.escape(subroot)}</code>"
                        if dm_n > 0:
                            extra += f"\n💬 自动落地弹幕：<b>{dm_n}</b> 集（.xml + .ass）"
                        send_telegram_photo_or_text(
                            tk,
                            auth_cid,
                            f"📥 <b>转存成功！</b>\n已保存 <code>{html.escape(sc)}</code> 至目录 CID={html.escape(default_save_cid)}{extra}",
                            **_send_kw,
                        )

            elif text.startswith("/translate"):
                from .subtitle_engine import list_translatable_local_subtitles

                scan_sub = list_translatable_local_subtitles(strm_root or "/app/strm", limit=8)
                cnt = int(scan_sub.get("count") or 0)
                preview = "\n".join(f"• <code>{html.escape(it['rel_path'][:65])}</code>" for it in (scan_sub.get("items") or [])[:5])
                msg_tr = (
                    f"🌐 <b>DeepSeek AI 字幕翻译中心</b>\n"
                    f"• 待翻译外挂外语字幕：<b>{cnt}</b> 个\n"
                    + (f"{preview}\n\n" if preview else "• 当前目录未发现缺中文译本的外挂英文字幕\n\n")
                    + "请打开 Web 面板「旗舰增强工坊 → AI 字幕与语音翻译」一键精翻或实时同传。"
                )
                send_telegram_photo_or_text(tk, auth_cid, msg_tr, **_send_kw)

            elif text.startswith("/status"):
                from .pan115_intel_hub import get_intel_stats

                st = get_intel_stats(db_path)
                reply = (
                    f"💎 <b>115 Media Hub Pro 运行状态</b>\n"
                    f"• 115 Cookie：{'✅ 已就绪' if cookie_115 else '❌ 未配置'}\n"
                    f"• 情报库沉淀：<b>{st['total_items']}</b> 条（4K: {st['items_4k']} 条 / 启用频道: {st['enabled_channels']} 个）"
                )
                send_telegram_photo_or_text(tk, auth_cid, reply, **_send_kw)

            elif text.startswith(("/help", "/start")):
                help_txt = (
                    "📖 <b>115 Media Hub Pro 遥控指令</b>\n\n"
                    "• <code>/search 片名</code> — 搜全网 115 资源并自动验活，<b>直接点按钮一键转存刷 Emby</b>\n"
                    "• <code>/save 115链接</code> — 转存到 115、自动生成签名 STRM 并 3~5 秒刷新 Emby\n"
                    "• <b>直接粘贴 115 链接</b> — 无需命令前缀，自动极速转存并刷新 Emby\n"
                    "• <code>/translate</code> — 查看 DeepSeek AI 待翻译外语字幕列表\n"
                    "• <code>/status</code> — 查看系统与情报库实时规模"
                )
                send_telegram_photo_or_text(tk, auth_cid, help_txt, **_send_kw)

            # 严格仅在指令业务与通知发送均无异常后标记 completed
            conn = sqlite3.connect(db_path, timeout=15)
            try:
                conn.execute(
                    "INSERT OR REPLACE INTO pro_tg_bot_updates(bot_hash, update_id, status, attempts, last_error, updated_at) VALUES (?, ?, 'completed', ?, '', ?)",
                    (bot_hash, uid, attempt_no, int(time.time())),
                )
                conn.commit()
            finally:
                conn.close()
            handled += 1

        except Exception as exc:
            next_status = "dead_letter" if attempt_no >= max(1, int(max_retries)) else "retryable"
            conn = sqlite3.connect(db_path, timeout=15)
            try:
                conn.execute(
                    "INSERT OR REPLACE INTO pro_tg_bot_updates(bot_hash, update_id, status, attempts, last_error, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (bot_hash, uid, next_status, attempt_no, str(exc)[:180], int(time.time())),
                )
                conn.commit()
            finally:
                conn.close()
            if next_status == "dead_letter":
                try:
                    send_telegram_photo_or_text(tk, auth_cid, f"⚠️ 指令重试超限已终止：{html.escape(str(exc)[:160])}")
                except Exception:
                    pass

    return handled
