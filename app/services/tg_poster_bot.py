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
) -> Dict[str, Any]:
    """向 Telegram 指定管理员/频道发送带合成海报封面的通知（无图时自动降级发送富文本）。"""
    token = bot_token.strip()
    cid = str(chat_id).strip()
    if not token or not cid:
        raise ValueError("未配置 Telegram Bot Token 或 Chat ID")

    if photo_bytes:
        boundary = "----115MediaHubProBoundary7MA4YWxkTrZu0gW"
        parts: List[bytes] = []
        for k, v in [("chat_id", cid), ("caption", caption[:1024]), ("parse_mode", "HTML")]:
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
        body = urllib.parse.urlencode({"chat_id": cid, "text": caption[:4000], "parse_mode": "HTML"}).encode("utf-8")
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
        conn.commit()
    finally:
        conn.close()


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

    params: Dict[str, Any] = {"limit": 10, "timeout": 0}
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

        msg = upd.get("message") or {}
        text = str(msg.get("text") or "").strip()
        is_direct_115_link = bool(
            allow_save_command
            and re.search(r"https?://(?:115cdn\.com|share\.115\.com|115\.com|anxia\.com)/s/[A-Za-z0-9]{8,20}", text, re.I)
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
        _send_kw = {"proxy_url": proxy_url} if proxy_url else {}
        try:
            if text.startswith(("/search ", "/s ")):
                kw = text.split(None, 1)[1].strip()
                from .pan115_intel_hub import search_115_intel

                res = search_115_intel(
                    db_path=db_path,
                    keyword=kw,
                    live_remote=True,
                    auto_verify_top=5,
                    cookie=cookie_115,
                    proxy_url=proxy_url,
                    limit=5,
                )
                items = res.get("items") or []
                if not items:
                    send_telegram_photo_or_text(tk, auth_cid, f"🔎 未检索到 <b>{html.escape(kw)}</b> 的有效 115 资源", **_send_kw)
                else:
                    lines = [f"🔎 <b>{html.escape(kw)} · 实时验活结果</b>"]
                    for idx, it in enumerate(items[:5], 1):
                        st = "✅存活" if it.get("alive_status") == "valid" else "⏳待验"
                        gb = f" · {it['total_gb']}GB" if it.get("total_gb") else ""
                        lines.append(
                            f"{idx}. <b>{html.escape(it['clean_title'][:50])}</b> [{st}{gb}]\n"
                            f"<code>{html.escape(it['share_url'])}</code>"
                        )
                    send_telegram_photo_or_text(tk, auth_cid, "\n\n".join(lines), **_send_kw)

            elif text.startswith("/save ") or is_direct_115_link:
                if not allow_save_command:
                    send_telegram_photo_or_text(tk, auth_cid, "🔒 网盘写入指令 `/save` 默认已禁用，请在「旗舰增强工坊」安全设置中显式开启。", **_send_kw)
                else:
                    raw_link = text.split(None, 1)[1].strip() if text.startswith("/save ") else text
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
                    )
                    strm_n = int(sres.get("strm_created") or 0)
                    emby_ok = bool(sres.get("emby_refreshed"))
                    extra = f"\n⚡ 已自动生成 <b>{strm_n}</b> 个 STRM" + (" 并通知 Emby 刷新，约 3~5 秒即可播放！" if emby_ok else "") if strm_n > 0 else ""
                    send_telegram_photo_or_text(
                        tk,
                        auth_cid,
                        f"📥 <b>转存成功！</b>\n已保存 <code>{html.escape(sc)}</code> 至目录 CID={html.escape(default_save_cid)}{extra}",
                        **_send_kw,
                    )

            elif text.startswith("/status"):
                from .pan115_intel_hub import get_intel_stats

                st = get_intel_stats(db_path)
                reply = (
                    f"💎 <b>115 Media Hub Pro 运行状态</b>\n"
                    f"• 115 Cookie：{'✅ 已就绪' if cookie_115 else '❌ 未配置'}\n"
                    f"• 情报库沉淀：{st['total_items']} 条（4K: {st['items_4k']} 条 / 启用频道: {st['enabled_channels']} 个）"
                )
                send_telegram_photo_or_text(tk, auth_cid, reply, **_send_kw)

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
