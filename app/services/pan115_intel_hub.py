"""无感云端 115 频道情报库与全网实时搜验一体引擎 (Zero-Subscription 115 TG Intel Hub & Live Share Validator).

核心设计：
1. 无需个人 Telegram 账号订阅任何吵杂频道：后台通过 `https://t.me/s/<channel>` 公共网页流按 `last_message_id` 游标每日增量抓取 20+ 顶级 115 资源频道；
2. 深度去广告净化器 (`clean_tg_channel_post`)：剥离频道引流话术、机场/博彩推广、无关网盘链接、群组水印与口令尾巴，仅提炼纯净片名、年份、4K/杜比/中字规格标签与剧情简介落库；
3. 双擎混合实时检索 (`search_115_intel`)：本地无广告 SQLite 情报库毫秒级检索 + 可选全网 TG 频道 `?q=` 与 PanSou 实时穿透补抓，新抓结果自动净化沉淀入库；
4. 115 分享链接实时验活与穿透预览 (`verify_115_links_batch`)：调用 `webapi.115.com/share/snap` 实时判定 `valid`（存活并提取真实总大小、视频数与样本文件名）/ `dead`（失效或取消）/ `bad_pwd`（访问码错误），并支持一键转存至个人 115 网盘。
"""

from __future__ import annotations

import concurrent.futures
import html
import json
import os
import re
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Tuple

from ..http_utils import build_http_opener


DEFAULT_115_CHANNELS: List[Dict[str, str]] = [
    {"id": "QukanMovie", "name": "115影视资源分享频道"},
    {"id": "Channel_Shares_115", "name": "Shares_115_Channel"},
    {"id": "gimy115", "name": "剧迷115影视热更频道"},
    {"id": "gimy100", "name": "剧迷115影视完结频道"},
    {"id": "gimy115iso", "name": "剧迷115影视原盘频道"},
    {"id": "vip115hot", "name": "懒狗集中营115高分影视"},
    {"id": "dianying4k", "name": "4K影视屋蓝光无损"},
    {"id": "ysxb48", "name": "115网盘资源发布"},
    {"id": "oneonefivewpfx", "name": "115网盘资源收藏"},
    {"id": "yydf_hzl", "name": "网盘资源合集频道"},
    {"id": "clouddriveresources", "name": "CloudDriveResources"},
    {"id": "leoziyuan", "name": "LEO网盘4K搜集"},
    {"id": "yunpanx", "name": "云盘影库4K影视"},
    {"id": "XiangxiuNBB", "name": "4K影视综合云盘站"},
    {"id": "peccxinpd", "name": "盘链4K资源频道"},
    {"id": "SharePanFilms", "name": "网盘高分影视分享"},
    {"id": "yunpanNB", "name": "4K影视综合电影站"},
    {"id": "PanjClub", "name": "盘酱酱4K俱乐部"},
]

_SHARE_115_RE = re.compile(
    r"https?://(?:115cdn\.com|115cdn\.net|115vod\.com|share\.115\.com|115\.com|anxia\.com)/s/([A-Za-z0-9]{8,20})(?:[^\s<>\"']*?(?:password=|访问码[：:\s]*|提取码[：:\s]*)([A-Za-z0-9]{4}))?",
    re.I,
)
_PWD_NEAR_RE = re.compile(r"(?:访问码|提取码|密码|password)[：:\s=]*([A-Za-z0-9]{4})(?![A-Za-z0-9])", re.I)
_YEAR_RE = re.compile(r"(?:19[5-9]\d|20[0-3]\d)")
_VIDEO_EXTS = (".mkv", ".mp4", ".iso", ".ts", ".m2ts", ".avi", ".mov", ".bdmv", ".wmv")

_AD_LINE_PATTERNS = re.compile(
    r"(?:"
    r"频道|群组|交流群|讨论群|防失联|备用群|投稿|商务合作|广告|招租|机场|梯子|节点|VPN|专线|免费领|红包|福利|"
    r"点击加入|扫码关注|长按识别|资源来源于网络|侵删|版权归|严禁商用|免责声明|复制这段内容|可在115生活|"
    r"pan\.baidu\.com|pan\.quark\.cn|aliyundrive\.com|alipan\.com|pan\.xunlei\.com|uc\.cn|123pan\.com|"
    r"t\.me/|telegram\.me/|@[A-Za-z0-9_]{4,}"
    r")",
    re.I,
)

_TITLE_PREFIX_RE = re.compile(
    r"^(?:资源名称|影片名称|影视名称|名称|片名|剧名|译名|Title|📺\s*电视剧|🎬\s*电影|🎥\s*影视)[：:\s｜|]+(.+)$",
    re.I,
)

_INTEL_LOCK = threading.Lock()
_TABLES_READY_FOR: Optional[str] = None


def ensure_intel_tables(db_path: str) -> None:
    global _TABLES_READY_FOR
    if _TABLES_READY_FOR == db_path and os.path.exists(db_path):
        return
    with _INTEL_LOCK:
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        conn = sqlite3.connect(db_path, timeout=30)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA busy_timeout = 20000")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pan115_intel_channels (
                    channel_id TEXT PRIMARY KEY,
                    channel_name TEXT NOT NULL DEFAULT '',
                    enabled INTEGER NOT NULL DEFAULT 1,
                    last_message_id INTEGER NOT NULL DEFAULT 0,
                    oldest_message_id INTEGER NOT NULL DEFAULT 0,
                    backfill_done INTEGER NOT NULL DEFAULT 0,
                    last_synced_at INTEGER NOT NULL DEFAULT 0,
                    total_harvested INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            # 幂等平滑迁移旧表列（支持断点续爬全历史游标）
            ch_cols = {r[1] for r in conn.execute("PRAGMA table_info(pan115_intel_channels)").fetchall()}
            if "oldest_message_id" not in ch_cols:
                conn.execute("ALTER TABLE pan115_intel_channels ADD COLUMN oldest_message_id INTEGER NOT NULL DEFAULT 0")
            if "backfill_done" not in ch_cols:
                conn.execute("ALTER TABLE pan115_intel_channels ADD COLUMN backfill_done INTEGER NOT NULL DEFAULT 0")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pan115_intel_items (
                    share_code TEXT PRIMARY KEY,
                    receive_code TEXT NOT NULL DEFAULT '',
                    share_url TEXT NOT NULL DEFAULT '',
                    clean_title TEXT NOT NULL DEFAULT '',
                    clean_content TEXT NOT NULL DEFAULT '',
                    year TEXT NOT NULL DEFAULT '',
                    resolution TEXT NOT NULL DEFAULT '',
                    quality_tags TEXT NOT NULL DEFAULT '',
                    channel_id TEXT NOT NULL DEFAULT '',
                    message_id INTEGER NOT NULL DEFAULT 0,
                    published_at TEXT NOT NULL DEFAULT '',
                    alive_status TEXT NOT NULL DEFAULT 'unknown',
                    verified_at INTEGER NOT NULL DEFAULT 0,
                    total_size INTEGER NOT NULL DEFAULT 0,
                    video_count INTEGER NOT NULL DEFAULT 0,
                    sample_files_json TEXT NOT NULL DEFAULT '[]',
                    updated_at INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_intel_updated ON pan115_intel_items(updated_at DESC)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_intel_alive ON pan115_intel_items(alive_status)")
            conn.execute("CREATE INDEX IF NOT EXISTS idx_intel_title ON pan115_intel_items(clean_title)")

            cur = conn.execute("SELECT COUNT(*) FROM pan115_intel_channels")
            if int(cur.fetchone()[0] or 0) == 0:
                conn.executemany(
                    "INSERT OR IGNORE INTO pan115_intel_channels(channel_id, channel_name, enabled) VALUES (?, ?, 1)",
                    [(c["id"], c["name"]) for c in DEFAULT_115_CHANNELS],
                )
            conn.commit()
            _TABLES_READY_FOR = db_path
        finally:
            conn.close()


def _extract_quality_metadata(text: str) -> Tuple[str, List[str]]:
    resolution = ""
    if re.search(r"(?<![A-Za-z0-9])(?:4K|2160[pP]|UHD)(?![A-Za-z0-9])", text, re.I):
        resolution = "4K"
    elif re.search(r"(?<![A-Za-z0-9])(?:2K|1440[pP])(?![A-Za-z0-9])", text, re.I):
        resolution = "2K"
    elif re.search(r"(?<![A-Za-z0-9])1080[pPiI](?![A-Za-z0-9])", text, re.I):
        resolution = "1080P"
    elif re.search(r"(?<![A-Za-z0-9])720[pP](?![A-Za-z0-9])", text, re.I):
        resolution = "720P"

    tags: List[str] = []
    if resolution:
        tags.append(resolution)
    tag_rules = [
        ("ISO原盘", r"(?:\.iso\b|BDMV|原盘)"),
        ("REMUX", r"\bREMUX\b"),
        ("杜比视界", r"(?:Dolby\s*Vision|\bDoVi\b|\bDV\b|杜比视界)"),
        ("HDR10+", r"HDR10\+"),
        ("HDR", r"\b(?:HDR10|HDR|HLG)\b"),
        ("全景声", r"(?:Atmos|TrueHD|全景声)"),
        ("高帧率", r"(?:60fps|60帧|120帧)"),
        ("特效中字", r"(?:特效字幕|简英特效|双语特效)"),
        ("中字", r"(?:中字|中文字幕|简繁|双语字幕|内封简)"),
        ("国粤配音", r"(?:国语|粤语|国粤|台配|多国配)"),
    ]
    for label, pat in tag_rules:
        if label == "HDR" and "HDR10+" in tags:
            continue
        if label == "中字" and "特效中字" in tags:
            continue
        if re.search(pat, text, re.I):
            tags.append(label)
    return resolution, tags


def clean_tg_channel_post(raw_html_or_text: str) -> Dict[str, Any]:
    """将混杂广告、推广口令与多网盘链接的 TG 频道贴文净化为纯净结构化影视卡片信息。"""
    text = re.sub(r"<br\s*/?>", "\n", str(raw_html_or_text or ""), flags=re.I)
    text = re.sub(r"</(?:p|div|li|tr|h[1-6])>", "\n", text, flags=re.I)
    text = re.sub(r"<[^>]+>", "", text)
    text = html.unescape(text)

    clean_lines: List[str] = []
    extracted_title = ""

    for raw_line in text.splitlines():
        line = re.sub(r"[ \t\u200b\u200c\ufeff]+", " ", raw_line).strip()
        if not line:
            continue
        # 移除行内裸 URL 与 115 访问码口令尾巴
        line_no_url = re.sub(r"https?://\S+", "", line).strip()
        line_no_url = re.sub(r"^(?:访问码|提取码|密码|链接|直达链接|115网盘|115云盘|云盘链接)[：:\s]*[A-Za-z0-9#]*$", "", line_no_url, flags=re.I).strip()
        if not line_no_url:
            continue
        if _AD_LINE_PATTERNS.search(line_no_url):
            continue
        # 剔除纯 hashtag 刷屏行或底部浏览量时间戳噪音（如 1.2K 10:25）
        if re.fullmatch(r"(?:#[^\s#]+\s*)+", line_no_url):
            continue
        if re.fullmatch(r"[\d.,]+[KkMmWw]?\s*(?:\d{1,2}:\d{2})?", line_no_url):
            continue
        line_no_tags = re.sub(r"(?:\s+#[^\s#]+)+\s*$", "", line_no_url).strip()
        if not line_no_tags:
            continue

        tm = _TITLE_PREFIX_RE.match(line_no_tags)
        if tm and not extracted_title:
            extracted_title = tm.group(1).strip()

        clean_lines.append(line_no_tags)

    if not extracted_title and clean_lines:
        # 选取首条非纯简介/评分的干净行作为主标题
        for candidate in clean_lines[:4]:
            if not re.match(r"^(?:评分|豆瓣|IMDb|类型|地区|语言|主演|导演|编剧|简介|剧情简介|描述|大小|体积|格式|集数)[：:\s]", candidate, re.I):
                extracted_title = candidate[:120]
                break
        if not extracted_title:
            extracted_title = clean_lines[0][:120]

    extracted_title = re.sub(r"^(?:🔥|✨|🎬|📺|🎥|🍿|📌|【[^】]{1,10}】)+\s*", "", extracted_title).strip()
    body = "\n".join(clean_lines[:10])[:800]
    full_probe = f"{extracted_title}\n{body}"
    ym = _YEAR_RE.search(full_probe)
    year = ym.group(0) if ym else ""
    resolution, qtags = _extract_quality_metadata(full_probe)

    return {
        "clean_title": extracted_title or "未命名 115 影视资源",
        "clean_content": body,
        "year": year,
        "resolution": resolution,
        "quality_tags": qtags,
    }


def extract_115_entries_from_tg_page(page_html: str, default_channel: str = "") -> Tuple[List[Dict[str, Any]], int]:
    """解析 `t.me/s/<channel>` HTML，按独立消息气泡精确切分（杜绝跨贴串访问码），返回净化条目列表与最大 msg_id。"""
    chunks = re.split(r'(?=<div class="tgme_widget_message_wrap\b|<div class="tgme_widget_message\b)', str(page_html or ""))
    entries: List[Dict[str, Any]] = []
    max_msg_id = 0

    for chunk in chunks:
        if not any(h in chunk for h in ("115.com/s/", "115cdn.com/s/", "115cdn.net/s/", "115vod.com/s/", "anxia.com/s/")):
            pm_only = re.search(r'data-post="([^"/]+)/(\d+)"', chunk)
            if pm_only:
                max_msg_id = max(max_msg_id, int(pm_only.group(2)))
            continue

        post_m = re.search(r'data-post="([^"/]+)/(\d+)"', chunk)
        ch_id = post_m.group(1) if post_m else default_channel
        msg_id = int(post_m.group(2)) if post_m else 0
        if msg_id > max_msg_id:
            max_msg_id = msg_id

        time_m = re.search(r'<time[^>]+datetime="([^"]+)"', chunk)
        pub_at = time_m.group(1) if time_m else ""

        msg_body_m = re.search(r'<div class="tgme_widget_message_text[^>]*>(.*?)</div>', chunk, re.S)
        raw_msg_html = msg_body_m.group(1) if msg_body_m else chunk
        plain_for_pwd = re.sub(r"<[^>]+>", " ", html.unescape(raw_msg_html))

        cleaned = clean_tg_channel_post(raw_msg_html)
        seen_codes = set()
        for m in _SHARE_115_RE.finditer(chunk):
            sc = m.group(1).strip()
            if sc in seen_codes:
                continue
            seen_codes.add(sc)
            pw = (m.group(2) or "").strip()
            if not pw:
                # 优先从当前链接紧随其后的 HTML 片段就近提取（支持单贴多超链接各自独立提取码）
                tail_plain = re.sub(r"<[^>]+>", " ", html.unescape(chunk[m.end():m.end() + 260]))
                pm_tail = _PWD_NEAR_RE.search(tail_plain)
                if pm_tail:
                    pw = pm_tail.group(1).strip()
                else:
                    pos = plain_for_pwd.find(sc)
                    window = plain_for_pwd[pos:pos + 160] if pos >= 0 else plain_for_pwd
                    pm = _PWD_NEAR_RE.search(window)
                    if pm:
                        pw = pm.group(1).strip()

            share_url = f"https://115cdn.com/s/{sc}" + (f"?password={pw}" if pw else "")
            entries.append({
                "share_code": sc,
                "receive_code": pw,
                "share_url": share_url,
                "clean_title": cleaned["clean_title"],
                "clean_content": cleaned["clean_content"],
                "year": cleaned["year"],
                "resolution": cleaned["resolution"],
                "quality_tags": ",".join(cleaned["quality_tags"]),
                "channel_id": ch_id,
                "message_id": msg_id,
                "published_at": pub_at,
            })

    return entries, max_msg_id


def _upsert_intel_entries(db_path: str, entries: Sequence[Dict[str, Any]]) -> int:
    if not entries:
        return 0
    ensure_intel_tables(db_path)
    now_ts = int(time.time())
    conn = sqlite3.connect(db_path, timeout=30)
    try:
        saved = 0
        for e in entries:
            sc = str(e.get("share_code") or "").strip()
            if not sc:
                continue
            pw = str(e.get("receive_code") or "").strip()
            s_url = str(e.get("share_url") or f"https://115cdn.com/s/{sc}" + (f"?password={pw}" if pw else ""))
            conn.execute(
                """
                INSERT INTO pan115_intel_items (
                    share_code, receive_code, share_url, clean_title, clean_content,
                    year, resolution, quality_tags, channel_id, message_id, published_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(share_code) DO UPDATE SET
                    receive_code = CASE WHEN excluded.receive_code <> '' THEN excluded.receive_code ELSE pan115_intel_items.receive_code END,
                    share_url = CASE WHEN excluded.receive_code <> '' THEN excluded.share_url ELSE pan115_intel_items.share_url END,
                    clean_title = CASE WHEN length(excluded.clean_title) > 2 THEN excluded.clean_title ELSE pan115_intel_items.clean_title END,
                    clean_content = CASE WHEN length(excluded.clean_content) > length(pan115_intel_items.clean_content) THEN excluded.clean_content ELSE pan115_intel_items.clean_content END,
                    resolution = CASE WHEN excluded.resolution <> '' THEN excluded.resolution ELSE pan115_intel_items.resolution END,
                    quality_tags = CASE WHEN excluded.quality_tags <> '' THEN excluded.quality_tags ELSE pan115_intel_items.quality_tags END,
                    updated_at = excluded.updated_at
                """,
                (
                    sc,
                    pw,
                    s_url,
                    str(e.get("clean_title") or "")[:200],
                    str(e.get("clean_content") or "")[:1000],
                    str(e.get("year") or "")[:8],
                    str(e.get("resolution") or "")[:16],
                    str(e.get("quality_tags") or "")[:160],
                    str(e.get("channel_id") or "")[:64],
                    int(e.get("message_id") or 0),
                    str(e.get("published_at") or "")[:40],
                    now_ts,
                ),
            )
            saved += 1
        conn.commit()
        return saved
    finally:
        conn.close()


def list_intel_channels(db_path: str) -> List[Dict[str, Any]]:
    ensure_intel_tables(db_path)
    conn = sqlite3.connect(db_path, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        rows = conn.execute("SELECT * FROM pan115_intel_channels ORDER BY enabled DESC, total_harvested DESC, channel_id ASC").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def upsert_intel_channel(db_path: str, channel_id: str, channel_name: str = "", enabled: bool = True) -> Dict[str, Any]:
    ensure_intel_tables(db_path)
    cid = re.sub(r"^.*t\.me/(?:s/)?", "", str(channel_id or "").strip()).strip("/@ ")
    if not re.match(r"^[A-Za-z][A-Za-z0-9_]{3,60}$", cid):
        raise ValueError("TG 频道标识格式无效（示例：QukanMovie 或 https://t.me/QukanMovie）")
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            INSERT INTO pan115_intel_channels(channel_id, channel_name, enabled)
            VALUES (?, ?, ?)
            ON CONFLICT(channel_id) DO UPDATE SET
                channel_name = CASE WHEN excluded.channel_name <> '' THEN excluded.channel_name ELSE pan115_intel_channels.channel_name END,
                enabled = excluded.enabled
            """,
            (cid, channel_name.strip() or cid, 1 if enabled else 0),
        )
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "channel_id": cid}


def delete_intel_channel(db_path: str, channel_id: str) -> bool:
    ensure_intel_tables(db_path)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        cur = conn.execute("DELETE FROM pan115_intel_channels WHERE channel_id = ?", (str(channel_id or "").strip(),))
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def get_intel_stats(db_path: str) -> Dict[str, Any]:
    ensure_intel_tables(db_path)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        total = int(conn.execute("SELECT COUNT(*) FROM pan115_intel_items").fetchone()[0] or 0)
        valid = int(conn.execute("SELECT COUNT(*) FROM pan115_intel_items WHERE alive_status = 'valid'").fetchone()[0] or 0)
        dead = int(conn.execute("SELECT COUNT(*) FROM pan115_intel_items WHERE alive_status = 'dead'").fetchone()[0] or 0)
        cnt_4k = int(conn.execute("SELECT COUNT(*) FROM pan115_intel_items WHERE resolution = '4K'").fetchone()[0] or 0)
        ch_cnt = int(conn.execute("SELECT COUNT(*) FROM pan115_intel_channels WHERE enabled = 1").fetchone()[0] or 0)
        return {
            "total_items": total,
            "valid_items": valid,
            "dead_items": dead,
            "items_4k": cnt_4k,
            "enabled_channels": ch_cnt,
        }
    finally:
        conn.close()


def harvest_channels_incremental(
    db_path: str,
    proxy_url: str = "",
    pages_per_channel: int = 2,
    max_workers: int = 6,
    timeout: int = 12,
) -> Dict[str, Any]:
    """并发增量抓取所有已启用的 115 TG 公共频道最新资源并去广告入库（零 TG 账号登录依赖）。"""
    channels = [c for c in list_intel_channels(db_path) if int(c.get("enabled") or 0) == 1]
    if not channels:
        return {"ok": True, "channels_polled": 0, "harvested_count": 0, "errors": {}}

    opener = build_http_opener(proxy_url)
    ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"
    max_pages = max(1, min(6, int(pages_per_channel or 2)))

    def _crawl_one(ch: Dict[str, Any]) -> Tuple[str, List[Dict[str, Any]], int, bool, str]:
        cid = ch["channel_id"]
        watermark = int(ch.get("last_message_id") or 0)
        collected: List[Dict[str, Any]] = []
        newest_id = watermark
        before_cursor = 0
        caught_up = False

        try:
            for page_idx in range(max_pages):
                url = f"https://t.me/s/{urllib.parse.quote(cid)}"
                if before_cursor > 0:
                    url += f"?before={before_cursor}"
                req = urllib.request.Request(url, headers={"User-Agent": ua})
                with opener.open(req, timeout=timeout) as resp:
                    page_html = resp.read().decode("utf-8", "ignore")

                batch, page_max_id = extract_115_entries_from_tg_page(page_html, default_channel=cid)
                if page_max_id > newest_id:
                    newest_id = page_max_id

                fresh = [x for x in batch if int(x.get("message_id") or 0) > watermark or watermark == 0]
                collected.extend(fresh)

                # 若已追平上次水位线（或首次初始化抓取完），标记 caught_up=True 才允许推进水位
                msg_ids = [int(m) for m in re.findall(rf'data-post="{re.escape(cid)}/(\d+)"', page_html)]
                if not msg_ids:
                    caught_up = True
                    break
                min_id = min(msg_ids)
                if watermark > 0 and min_id <= watermark:
                    caught_up = True
                    break
                if watermark == 0 and page_idx + 1 == max_pages:
                    caught_up = True
                    break
                before_cursor = min_id
                if page_idx + 1 < max_pages:
                    time.sleep(0.25)
            return cid, collected, newest_id, caught_up, ""
        except Exception as exc:
            # P2-07：翻页中途失败绝不推进水位，防止旧水位与已读页之间形成永久缺口
            return cid, collected, watermark, False, str(exc)[:120]

    all_collected: List[Dict[str, Any]] = []
    ch_updates: List[Tuple[int, int, int, bool, str]] = []
    errors: Dict[str, str] = {}
    now_ts = int(time.time())

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(10, int(max_workers)))) as pool:
        for cid, items, newest_id, caught_up, err in pool.map(_crawl_one, channels):
            if err:
                errors[cid] = err
            elif not caught_up:
                errors[cid] = "分页达到上限尚未追平旧水位，保留旧水位等待下次继续追赶"
            if items:
                all_collected.extend(items)
            ch_updates.append((newest_id, now_ts, len(items), caught_up and not err, cid))

    saved_count = _upsert_intel_entries(db_path, all_collected)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        for newest_id, sync_ts, delta_cnt, can_advance, cid in ch_updates:
            if can_advance:
                conn.execute(
                    """
                    UPDATE pan115_intel_channels
                    SET last_message_id = MAX(last_message_id, ?),
                        last_synced_at = ?,
                        total_harvested = total_harvested + ?
                    WHERE channel_id = ?
                    """,
                    (newest_id, sync_ts, delta_cnt, cid),
                )
            else:
                conn.execute(
                    """
                    UPDATE pan115_intel_channels
                    SET last_synced_at = ?,
                        total_harvested = total_harvested + ?
                    WHERE channel_id = ?
                    """,
                    (sync_ts, delta_cnt, cid),
                )
        conn.commit()
    finally:
        conn.close()

    return {
        "ok": True,
        "channels_polled": len(channels),
        "harvested_count": saved_count,
        "errors": errors,
        "stats": get_intel_stats(db_path),
    }


def harvest_channels_backfill(
    db_path: str,
    proxy_url: str = "",
    pages_per_channel: int = 25,
    max_workers: int = 4,
    timeout: int = 14,
    continue_from_oldest: bool = True,
) -> Dict[str, Any]:
    """全频道断点续爬深度历史回溯：沿 `oldest_message_id` 向历史持续翻页搬空全部历史 115 资源。
    - `continue_from_oldest=True`：从上次已爬到的 `oldest_message_id` 继续往更早翻页，永不重复抓旧页；
    - 到达频道最早一条消息时自动标记 `backfill_done=1`；
    - 绝不倒退已有高水位 `last_message_id`，不影响每日增量追新。
    """
    ensure_intel_tables(db_path)
    all_chs = [c for c in list_intel_channels(db_path) if int(c.get("enabled") or 0) == 1]
    channels = (
        [c for c in all_chs if int(c.get("backfill_done") or 0) == 0]
        if continue_from_oldest
        else all_chs
    )
    if not channels:
        return {
            "ok": True,
            "mode": "backfill",
            "channels_polled": 0,
            "harvested_count": 0,
            "all_backfill_done": True,
            "errors": {},
            "stats": get_intel_stats(db_path),
        }

    opener = build_http_opener(proxy_url)
    ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"
    max_pages = max(1, min(120, int(pages_per_channel or 25)))

    def _backfill_one(ch: Dict[str, Any]) -> Tuple[str, List[Dict[str, Any]], int, int, bool, int, str]:
        cid = ch["channel_id"]
        collected: List[Dict[str, Any]] = []
        newest_id = int(ch.get("last_message_id") or 0)
        oldest_id = int(ch.get("oldest_message_id") or 0) if continue_from_oldest else 0
        before_cursor = oldest_id
        pages_done = 0
        reached_origin = False
        try:
            for page_idx in range(max_pages):
                url = f"https://t.me/s/{urllib.parse.quote(cid)}"
                if before_cursor > 0:
                    url += f"?before={before_cursor}"
                req = urllib.request.Request(url, headers={"User-Agent": ua})
                with opener.open(req, timeout=timeout) as resp:
                    page_html = resp.read().decode("utf-8", "ignore")

                batch, page_max_id = extract_115_entries_from_tg_page(page_html, default_channel=cid)
                if page_max_id > newest_id:
                    newest_id = page_max_id
                if batch:
                    collected.extend(batch)
                pages_done += 1

                msg_ids = [int(m) for m in re.findall(rf'data-post="{re.escape(cid)}/(\d+)"', page_html)]
                if not msg_ids:
                    reached_origin = True
                    break
                min_id = min(msg_ids)
                if oldest_id == 0 or min_id < oldest_id:
                    oldest_id = min_id
                if before_cursor > 0 and min_id >= before_cursor:
                    reached_origin = True
                    break
                before_cursor = min_id
                if min_id <= 1:
                    reached_origin = True
                    break
                # 首次冷爬若前 3 页连续 0 条 115 链接且库内无记录，提前止损
                if page_idx == 2 and not collected and int(ch.get("total_harvested") or 0) == 0:
                    reached_origin = True
                    break
                if page_idx + 1 < max_pages:
                    time.sleep(0.18)
            return cid, collected, newest_id, oldest_id, reached_origin, pages_done, ""
        except Exception as exc:
            return cid, collected, newest_id, oldest_id, False, pages_done, str(exc)[:120]

    all_collected: List[Dict[str, Any]] = []
    ch_updates: List[Tuple[int, int, int, int, str]] = []
    errors: Dict[str, str] = {}
    pages_map: Dict[str, int] = {}
    now_ts = int(time.time())

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(8, int(max_workers)))) as pool:
        for cid, items, newest_id, oldest_id, reached_origin, pages_done, err in pool.map(_backfill_one, channels):
            pages_map[cid] = pages_done
            if err:
                errors[cid] = err
            if items:
                all_collected.extend(items)
            ch_updates.append((newest_id, oldest_id, 1 if reached_origin else 0, now_ts, cid))

    saved_count = _upsert_intel_entries(db_path, all_collected)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        for newest_id, oldest_id, done_flag, sync_ts, cid in ch_updates:
            conn.execute(
                """
                UPDATE pan115_intel_channels
                SET last_message_id = MAX(last_message_id, ?),
                    oldest_message_id = CASE
                        WHEN ? > 0 AND (oldest_message_id = 0 OR ? < oldest_message_id) THEN ?
                        ELSE oldest_message_id
                    END,
                    backfill_done = CASE WHEN ? = 1 THEN 1 ELSE backfill_done END,
                    last_synced_at = ?,
                    total_harvested = (
                        SELECT COUNT(*) FROM pan115_intel_items WHERE channel_id = ?
                    )
                WHERE channel_id = ?
                """,
                (newest_id, oldest_id, oldest_id, oldest_id, done_flag, sync_ts, cid, cid),
            )
        conn.commit()
    finally:
        conn.close()

    return {
        "ok": True,
        "mode": "backfill",
        "channels_polled": len(channels),
        "harvested_count": saved_count,
        "pages_by_channel": pages_map,
        "errors": errors,
        "stats": get_intel_stats(db_path),
    }


def lookup_intel_item_by_code(db_path: str, share_code: str) -> Optional[Dict[str, Any]]:
    """按 share_code 精确查找情报库条目（供 TG 内联按钮一键转存与秒生 STRM 回调使用）。"""
    sc = str(share_code or "").strip()
    if not sc:
        return None
    ensure_intel_tables(db_path)
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT * FROM pan115_intel_items WHERE share_code = ? LIMIT 1", (sc,)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def prune_stale_dead_intel_items(db_path: str, dead_older_than_days: int = 30) -> int:
    """清理超过指定天数的已确认失效死链，确保本地情报库常年保持轻巧高速。"""
    ensure_intel_tables(db_path)
    cutoff = int(time.time()) - max(1, int(dead_older_than_days or 30)) * 86400
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        cur = conn.execute(
            "DELETE FROM pan115_intel_items WHERE alive_status = 'dead' AND verified_at > 0 AND verified_at < ?",
            (cutoff,),
        )
        conn.commit()
        return int(cur.rowcount or 0)
    finally:
        conn.close()


def verify_single_115_share(
    share_code: str,
    receive_code: str = "",
    cookie: str = "",
    timeout: int = 12,
) -> Dict[str, Any]:
    """实时请求 `webapi.115.com/share/snap` 检测 115 分享链接是否存活，并穿透首层目录统计体积与视频数。"""
    sc = str(share_code or "").strip()
    pw = str(receive_code or "").strip()
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36",
        "Referer": "https://115.com/",
    }
    if cookie:
        headers["Cookie"] = cookie

    def _snap(cid: str = "0") -> Dict[str, Any]:
        qs = urllib.parse.urlencode({"share_code": sc, "receive_code": pw, "offset": 0, "limit": 100, "cid": cid})
        req = urllib.request.Request(f"https://webapi.115.com/share/snap?{qs}", headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", "ignore"))

    try:
        r0 = _snap("0")
    except Exception as exc:
        return {"share_code": sc, "alive_status": "unknown", "error": f"网络超时: {exc}"}

    if not r0.get("state"):
        err = str(r0.get("error") or r0.get("msg") or "分享不可用")
        if any(k in err for k in ("访问码", "提取码", "密码")):
            status = "bad_pwd"
        elif any(k in err for k in ("取消", "失效", "删除", "违规", "不存在", "过期", "屏蔽")):
            status = "dead"
        else:
            status = "dead" if not pw else "unknown"
        return {"share_code": sc, "alive_status": status, "error": err, "total_size": 0, "video_count": 0, "sample_files": []}

    data = r0.get("data") or {}
    sinfo = data.get("shareinfo") or {}
    share_title = str(sinfo.get("share_title") or "").strip()
    top_list = data.get("list") or []

    total_bytes = 0
    video_count = 0
    sample_files: List[str] = []
    sub_dirs: List[str] = []

    for item in top_list:
        nm = str(item.get("n") or "")
        if item.get("fid"):
            sz = int(item.get("s") or 0)
            total_bytes += sz
            if nm.lower().endswith(_VIDEO_EXTS):
                video_count += 1
                if len(sample_files) < 5:
                    sample_files.append(nm)
        elif item.get("cid"):
            sub_dirs.append(str(item["cid"]))

    # 若顶层是文件夹包装（支持双层穿透，兼容 剧名 -> Season 01 -> S01E01.mkv 结构），统计真实视频文件与体积
    depth2_dirs: List[str] = []
    for sub_cid in sub_dirs[:2]:
        try:
            sub_r = _snap(sub_cid)
            if sub_r.get("state"):
                for sf in (sub_r.get("data") or {}).get("list") or []:
                    snm = str(sf.get("n") or "")
                    if sf.get("fid"):
                        total_bytes += int(sf.get("s") or 0)
                        if snm.lower().endswith(_VIDEO_EXTS):
                            video_count += 1
                            if len(sample_files) < 5:
                                sample_files.append(snm)
                    elif sf.get("cid"):
                        depth2_dirs.append(str(sf["cid"]))
        except Exception:
            pass

    if video_count == 0 and depth2_dirs:
        for d2_cid in depth2_dirs[:2]:
            try:
                d2_r = _snap(d2_cid)
                if d2_r.get("state"):
                    for sf2 in (d2_r.get("data") or {}).get("list") or []:
                        snm2 = str(sf2.get("n") or "")
                        if sf2.get("fid"):
                            total_bytes += int(sf2.get("s") or 0)
                            if snm2.lower().endswith(_VIDEO_EXTS):
                                video_count += 1
                                if len(sample_files) < 5:
                                    sample_files.append(snm2)
            except Exception:
                pass

    return {
        "share_code": sc,
        "alive_status": "valid",
        "share_title": share_title,
        "total_size": total_bytes,
        "total_gb": round(total_bytes / (1024 ** 3), 2),
        "video_count": video_count,
        "sample_files": sample_files,
        "error": "",
    }


def verify_115_links_batch(
    db_path: str,
    links: Sequence[Dict[str, str]],
    cookie: str = "",
    max_workers: int = 4,
) -> List[Dict[str, Any]]:
    """批量实时检测 115 链接有效性并将存活状态、体积、视频数写回本地情报库。"""
    ensure_intel_tables(db_path)
    tasks: List[Tuple[str, str]] = []
    for item in links[:30]:
        raw = str(item.get("share_url") or item.get("share_code") or "").strip()
        pw = str(item.get("receive_code") or "").strip()
        m = _SHARE_115_RE.search(raw)
        if m:
            sc = m.group(1)
            pw = pw or (m.group(2) or "")
        else:
            sc = re.sub(r"[^A-Za-z0-9]", "", raw)[:20]
        if sc:
            tasks.append((sc, pw))

    if not tasks:
        return []

    def _check(pair: Tuple[str, str]) -> Dict[str, Any]:
        return verify_single_115_share(pair[0], pair[1], cookie=cookie)

    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(6, int(max_workers)))) as pool:
        results = list(pool.map(_check, tasks))

    now_ts = int(time.time())
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        for res in results:
            sc = res["share_code"]
            status = res["alive_status"]
            if status in ("valid", "dead", "bad_pwd"):
                sample_blob = " ".join(res.get("sample_files") or [])
                det_res, det_tags = _extract_quality_metadata(f"{res.get('share_title', '')} {sample_blob}")
                existing_row = conn.execute(
                    "SELECT quality_tags FROM pan115_intel_items WHERE share_code = ?",
                    (sc,),
                ).fetchone()
                old_tags = [t for t in str(existing_row[0] if existing_row else "").split(",") if t]
                merged_tags = list(dict.fromkeys(det_tags + old_tags))
                merged_tags_str = ",".join(merged_tags)
                res["detected_resolution"] = det_res
                res["detected_tags"] = merged_tags_str
                conn.execute(
                    """
                    UPDATE pan115_intel_items
                    SET alive_status = ?,
                        verified_at = ?,
                        total_size = CASE WHEN ? > 0 THEN ? ELSE total_size END,
                        video_count = CASE WHEN ? > 0 THEN ? ELSE video_count END,
                        sample_files_json = CASE WHEN ? <> '[]' THEN ? ELSE sample_files_json END,
                        resolution = CASE WHEN resolution = '' AND ? <> '' THEN ? ELSE resolution END,
                        quality_tags = CASE WHEN ? <> '' THEN ? ELSE quality_tags END
                    WHERE share_code = ?
                    """,
                    (
                        status,
                        now_ts,
                        int(res.get("total_size") or 0),
                        int(res.get("total_size") or 0),
                        int(res.get("video_count") or 0),
                        int(res.get("video_count") or 0),
                        json.dumps(res.get("sample_files") or [], ensure_ascii=False),
                        json.dumps(res.get("sample_files") or [], ensure_ascii=False),
                        det_res,
                        det_res,
                        merged_tags_str,
                        merged_tags_str,
                        sc,
                    ),
                )
        conn.commit()
    finally:
        conn.close()
    return results


def search_115_intel(
    db_path: str,
    keyword: str = "",
    live_remote: bool = True,
    auto_verify_top: int = 8,
    only_valid: bool = False,
    resolution_filter: str = "",
    cookie: str = "",
    pansou_url: str = "https://so.252035.xyz",
    proxy_url: str = "",
    limit: int = 60,
) -> Dict[str, Any]:
    """全网 115 即时搜验一体引擎：本地去广告情报库 + 实时全频道穿透补抓 + 自动验活排序。"""
    ensure_intel_tables(db_path)
    kw = str(keyword or "").strip()
    live_added = 0

    # 1. 若有搜索词且开启实时穿透：并发搜 Top 10 活跃 TG 频道 + PanSou，净化后实时入库
    if kw and live_remote:
        opener = build_http_opener(proxy_url)
        ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"
        active_chs = [c["channel_id"] for c in list_intel_channels(db_path) if int(c.get("enabled") or 0) == 1][:10]
        discovered: List[Dict[str, Any]] = []

        def _live_tg(cid: str) -> List[Dict[str, Any]]:
            url = f"https://t.me/s/{urllib.parse.quote(cid)}?q={urllib.parse.quote(kw)}"
            req = urllib.request.Request(url, headers={"User-Agent": ua})
            with opener.open(req, timeout=8) as r:
                page = r.read().decode("utf-8", "ignore")
            items, _ = extract_115_entries_from_tg_page(page, default_channel=cid)
            return items

        def _live_pansou() -> List[Dict[str, Any]]:
            if not pansou_url:
                return []
            u = f"{pansou_url.rstrip('/')}/api/search?kw={urllib.parse.quote(kw)}&cloud_types=115&res=merge"
            req = urllib.request.Request(u, headers={"User-Agent": ua})
            with urllib.request.urlopen(req, timeout=10) as r:
                d = json.loads(r.read().decode("utf-8", "ignore"))
            out: List[Dict[str, Any]] = []
            for it in ((d.get("data") or {}).get("merged_by_type") or {}).get("115", [])[:35]:
                raw_u = str(it.get("url") or "")
                pw = str(it.get("password") or "")
                note = str(it.get("note") or kw)
                m = _SHARE_115_RE.search(raw_u)
                if not m:
                    continue
                sc = m.group(1)
                pw = pw or (m.group(2) or "")
                cleaned = clean_tg_channel_post(note)
                out.append({
                    "share_code": sc,
                    "receive_code": pw,
                    "share_url": f"https://115cdn.com/s/{sc}" + (f"?password={pw}" if pw else ""),
                    "clean_title": cleaned["clean_title"] if len(cleaned["clean_title"]) > 1 else kw,
                    "clean_content": cleaned["clean_content"],
                    "year": cleaned["year"],
                    "resolution": cleaned["resolution"],
                    "quality_tags": ",".join(cleaned["quality_tags"]),
                    "channel_id": "pansou_live",
                    "message_id": 0,
                    "published_at": "",
                })
            return out

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            futs = [pool.submit(_live_tg, cid) for cid in active_chs]
            futs.append(pool.submit(_live_pansou))
            for fut in concurrent.futures.as_completed(futs):
                try:
                    discovered.extend(fut.result())
                except Exception:
                    pass

        if discovered:
            live_added = _upsert_intel_entries(db_path, discovered)

    # 2. 查询本地无广告 SQLite 情报库
    verify_n = max(0, min(20, int(auto_verify_top or 0)))
    conn = sqlite3.connect(db_path, timeout=20)
    conn.row_factory = sqlite3.Row
    try:
        where_clauses = ["1=1"]
        params: List[Any] = []
        if kw:
            for token in [t for t in re.split(r"\s+", kw) if t][:5]:
                like = f"%{token}%"
                where_clauses.append("(clean_title LIKE ? OR clean_content LIKE ? OR share_code = ?)")
                params.extend([like, like, token])
        if resolution_filter:
            where_clauses.append("resolution = ?")
            params.append(resolution_filter.strip().upper())
        # P2-07：当 only_valid=True 且开启了实时验活时，必须先放行新收录的 unknown 候选参与验活，再按验活后状态过滤！
        if only_valid and verify_n == 0:
            where_clauses.append("alive_status = 'valid'")
        elif only_valid and verify_n > 0:
            where_clauses.append("alive_status IN ('valid', 'unknown')")
        else:
            where_clauses.append("alive_status <> 'dead'")

        sql = f"""
            SELECT * FROM pan115_intel_items
            WHERE {' AND '.join(where_clauses)}
            ORDER BY
                CASE alive_status WHEN 'valid' THEN 0 WHEN 'unknown' THEN 1 ELSE 2 END ASC,
                CASE resolution WHEN '4K' THEN 0 WHEN '2K' THEN 1 WHEN '1080P' THEN 2 ELSE 3 END ASC,
                updated_at DESC
            LIMIT ?
        """
        params.append(max(1, min(200, int(limit))))
        rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()

    # 3. 对前 N 条尚未验活（或超过 6 小时未复核）的结果实时执行 115 share/snap 验活！
    now_ts = int(time.time())
    if verify_n > 0 and rows:
        need_verify = [
            {"share_code": r["share_code"], "receive_code": r["receive_code"]}
            for r in rows
            if r.get("receive_code") and (r.get("alive_status") == "unknown" or (now_ts - int(r.get("verified_at") or 0)) > 21600)
        ][:verify_n]
        if need_verify:
            verified_map = {
                v["share_code"]: v
                for v in verify_115_links_batch(db_path, need_verify, cookie=cookie, max_workers=5)
            }
            for r in rows:
                v = verified_map.get(r["share_code"])
                if v:
                    r["alive_status"] = v["alive_status"]
                    r["total_size"] = int(v.get("total_size") or r.get("total_size") or 0)
                    r["video_count"] = int(v.get("video_count") or r.get("video_count") or 0)
                    if not r.get("resolution") and v.get("detected_resolution"):
                        r["resolution"] = v["detected_resolution"]
                    if v.get("detected_tags"):
                        r["quality_tags"] = v["detected_tags"]
                    if v.get("sample_files"):
                        r["sample_files_json"] = json.dumps(v["sample_files"], ensure_ascii=False)

    # 过滤掉刚刚验出已死链的结果（当 !only_valid 时把死链沉底或按开关剔除）
    final_items: List[Dict[str, Any]] = []
    for r in rows:
        if only_valid and r.get("alive_status") != "valid":
            continue
        r["total_gb"] = round(int(r.get("total_size") or 0) / (1024 ** 3), 2)
        try:
            r["sample_files"] = json.loads(r.get("sample_files_json") or "[]")
        except Exception:
            r["sample_files"] = []
        r.pop("sample_files_json", None)
        final_items.append(r)

    final_items.sort(
        key=lambda x: (
            0 if x.get("alive_status") == "valid" else (1 if x.get("alive_status") == "unknown" else 2),
            0 if x.get("resolution") == "4K" else (1 if x.get("resolution") == "2K" else 2),
            -int(x.get("updated_at") or 0),
        )
    )

    return {
        "ok": True,
        "keyword": kw,
        "live_harvested": live_added,
        "count": len(final_items),
        "items": final_items,
        "stats": get_intel_stats(db_path),
    }


def save_115_share_to_drive(
    cookie: str,
    share_code: str,
    receive_code: str,
    target_cid: str = "0",
    timeout: int = 20,
) -> Dict[str, Any]:
    """一键将验活通过的 115 分享链接转存至个人 115 网盘指定目录 CID。"""
    if not cookie:
        raise ValueError("尚未配置 115 Cookie，无法转存")
    sc = str(share_code or "").strip()
    pw = str(receive_code or "").strip()
    body = urllib.parse.urlencode({
        "share_code": sc,
        "receive_code": pw,
        "cid": str(target_cid or "0"),
    }).encode("utf-8")
    req = urllib.request.Request(
        "https://webapi.115.com/share/receive",
        data=body,
        headers={
            "Cookie": cookie,
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Referer": "https://115.com/",
            "Content-Type": "application/x-www-form-urlencoded",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        res = json.loads(resp.read().decode("utf-8", "ignore"))
    if not res.get("state"):
        raise RuntimeError(str(res.get("error") or res.get("msg") or "115 转存失败"))
    return {"ok": True, "share_code": sc, "target_cid": str(target_cid or "0"), "response": res}


def _safe_fs_segment(name: str, fallback: str = "media") -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]+', " ", str(name or "")).strip().strip(".")
    return cleaned[:120] or fallback


def _choose_auto_emby_subroot(strm_root: str, folder_or_title: str, video_names: Sequence[str]) -> str:
    """优先复用用户 Emby 已挂载的二级分类目录（零新增库），不存在时自动回退至 `影视相关/新片速递`。"""
    probe = f"{folder_or_title} {' '.join(video_names[:5])}"
    is_series = bool(
        len(video_names) >= 3
        or re.search(r"(?:S\d{1,2}E\d{1,2}|Season\s*\d+|第\s*\d+\s*[季集]|EP\d{2}|全\d+集)", probe, re.I)
    )
    has_cjk = bool(re.search(r"[\u4e00-\u9fff]{2,}", folder_or_title))
    is_hk_tw = bool(re.search(r"(?:港版|香港|台版|台湾|粤语|TVB|國粵|国粤)", probe, re.I))

    candidates: List[str] = []
    if is_series:
        candidates = (
            ["影视相关/华语剧集", "影视相关/国外高分剧集"]
            if has_cjk
            else ["影视相关/国外高分剧集", "影视相关/华语剧集"]
        )
    else:
        if is_hk_tw:
            candidates = ["影视相关/港台华语电影", "影视相关/内地华语电影", "影视相关/国外高分电影"]
        elif has_cjk:
            candidates = ["影视相关/内地华语电影", "影视相关/港台华语电影", "影视相关/国外高分电影"]
        else:
            candidates = ["影视相关/国外高分电影", "影视相关/内地华语电影"]

    for rel in candidates:
        if os.path.isdir(os.path.join(strm_root, rel)):
            return rel
    return "影视相关/新片速递"


def _collect_115_videos_recursive(
    cookie: str,
    cid: str,
    rel_prefix: str = "",
    *,
    max_depth: int = 4,
    max_files: int = 300,
    out: Optional[List[Dict[str, str]]] = None,
) -> List[Dict[str, str]]:
    from ..providers.pan115 import list_115_entries

    acc = out if out is not None else []
    if len(acc) >= max_files or max_depth < 0:
        return acc
    entries = list_115_entries(cookie, str(cid))
    for item in entries or []:
        if len(acc) >= max_files:
            break
        name = str(item.get("name") or "").strip()
        if not name:
            continue
        if item.get("is_dir"):
            sub_cid = str(item.get("id") or item.get("cid") or "").strip()
            if sub_cid and max_depth > 0:
                next_prefix = f"{rel_prefix}/{_safe_fs_segment(name)}" if rel_prefix else _safe_fs_segment(name)
                _collect_115_videos_recursive(
                    cookie,
                    sub_cid,
                    next_prefix,
                    max_depth=max_depth - 1,
                    max_files=max_files,
                    out=acc,
                )
        else:
            low = name.lower()
            pc = str(item.get("pick_code") or item.get("pc") or "").strip()
            if pc and low.endswith(_VIDEO_EXTS):
                acc.append({"name": name, "pick_code": pc, "rel_dir": rel_prefix})
    return acc


def trigger_emby_library_refresh(emby_url: str, emby_api_key: str, timeout: int = 8) -> bool:
    """使用 X-Emby-Token 头通知 Emby 立即扫描入库（绝不将 api_key 拼入 URL）。"""
    base = str(emby_url or "").strip().rstrip("/")
    key = str(emby_api_key or "").strip()
    if not (base and key):
        return False
    req = urllib.request.Request(
        f"{base}/emby/Library/Refresh",
        data=b"",
        method="POST",
        headers={"X-Emby-Token": key, "User-Agent": "115-Media-Hub-Pro/1.0"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return 200 <= int(getattr(resp, "status", 200) or 200) < 300


def save_115_share_and_sync_emby(
    *,
    cookie: str,
    share_code: str,
    receive_code: str,
    target_cid: str = "0",
    strm_root: str = "",
    strm_proxy_base_url: str = "",
    strm_play_secret: str = "",
    emby_url: str = "",
    emby_api_key: str = "",
    db_path: str = "",
    title_hint: str = "",
) -> Dict[str, Any]:
    """一键极速闭环：转存 115 → 自动定位新增视频 → 秒生 HMAC 签名 STRM → 触发 Emby 刷新入库（约 3~5 秒可播）。"""
    from ..core import sign_strm_play_query
    from ..providers.pan115 import list_115_entries

    t_cid = str(target_cid or "0").strip() or "0"
    before_ids = set()
    if strm_root:
        try:
            for it in list_115_entries(cookie, t_cid) or []:
                eid = str(it.get("id") or it.get("fid") or it.get("cid") or "").strip()
                if eid:
                    before_ids.add(eid)
        except Exception:
            before_ids = set()

    save_res = save_115_share_to_drive(cookie, share_code, receive_code, target_cid=t_cid)

    strm_paths: List[str] = []
    emby_refreshed = False
    sync_note = ""

    if strm_root and strm_play_secret:
        try:
            new_entries: List[Dict[str, Any]] = []
            for attempt in range(2):
                after_items = list_115_entries(cookie, t_cid) or []
                new_entries = [
                    it for it in after_items
                    if str(it.get("id") or it.get("fid") or it.get("cid") or "").strip() not in before_ids
                ]
                if new_entries or attempt == 1:
                    break
                time.sleep(0.8)

            videos: List[Dict[str, str]] = []
            top_label = title_hint
            for item in new_entries[:10]:
                name = str(item.get("name") or "").strip()
                if name and not top_label:
                    top_label = name
                if item.get("is_dir"):
                    sub_cid = str(item.get("id") or item.get("cid") or "").strip()
                    if sub_cid:
                        _collect_115_videos_recursive(
                            cookie,
                            sub_cid,
                            _safe_fs_segment(name),
                            max_depth=4,
                            max_files=300,
                            out=videos,
                        )
                else:
                    pc = str(item.get("pick_code") or item.get("pc") or "").strip()
                    if pc and name.lower().endswith(_VIDEO_EXTS):
                        folder = _safe_fs_segment(os.path.splitext(name)[0])
                        videos.append({"name": name, "pick_code": pc, "rel_dir": folder})

            if videos:
                subroot = _choose_auto_emby_subroot(strm_root, top_label or videos[0]["name"], [v["name"] for v in videos])
                base_u = str(strm_proxy_base_url or "").strip().rstrip("/")
                written_rels: List[str] = []
                for v in videos:
                    pc = v["pick_code"]
                    sig = sign_strm_play_query(strm_play_secret, "", pc)
                    qs = urllib.parse.urlencode({"pickcode": pc, "sig": sig})
                    play_url = f"{base_u}/strm/proxy?{qs}" if base_u else f"/strm/proxy?{qs}"
                    stem = _safe_fs_segment(os.path.splitext(v["name"])[0])
                    rel_dir = v["rel_dir"].strip("/")
                    rel_strm = f"{subroot}/{rel_dir}/{stem}.strm" if rel_dir else f"{subroot}/{stem}.strm"
                    abs_strm = os.path.join(strm_root, rel_strm)
                    os.makedirs(os.path.dirname(abs_strm), exist_ok=True)
                    tmp_p = abs_strm + ".tmp"
                    with open(tmp_p, "w", encoding="utf-8") as sf:
                        sf.write(play_url + "\n")
                    os.replace(tmp_p, abs_strm)
                    written_rels.append(rel_strm)
                strm_paths = written_rels

                if db_path and written_rels:
                    try:
                        conn = sqlite3.connect(db_path, timeout=15)
                        try:
                            for rp in written_rels:
                                conn.execute(
                                    "INSERT OR REPLACE INTO local_files (relative_path, scan_token) VALUES (?, 'intel_quick_save')",
                                    (rp,),
                                )
                            conn.commit()
                        finally:
                            conn.close()
                    except Exception:
                        pass

                if emby_url and emby_api_key:
                    try:
                        emby_refreshed = trigger_emby_library_refresh(emby_url, emby_api_key)
                    except Exception as exc:
                        sync_note = f"STRM 已生成但通知 Emby 刷新异常: {str(exc)[:100]}"
            else:
                sync_note = "已转存至 115，未在新入库顶层条目中检测到视频文件（可能已在网盘同名存在或为压缩包）"
        except Exception as exc:
            sync_note = f"已转存至 115，自动生 STRM 阶段异常: {str(exc)[:120]}"

    save_res["strm_created"] = len(strm_paths)
    save_res["strm_paths"] = strm_paths[:20]
    save_res["emby_refreshed"] = emby_refreshed
    if sync_note:
        save_res["sync_note"] = sync_note
    return save_res
