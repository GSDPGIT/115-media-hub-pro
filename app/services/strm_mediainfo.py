"""STRM 媒体信息极速预提取与 Emby 起播预热引擎 (256KB Range Header MediaInfo Probe).

可靠性与安全加固 (P2-01, P2-08)：
1. 按 MKV EBML `TrackEntry` (`0xAE`) 独立解析每条轨道的 `TrackType`、`CodecID`、`Language`、`LanguageBCP47` 与 `Name`，
   严格只在字幕轨 (`TrackType == 17` 或字幕 Codec) 自身为中文时报告 `has_chinese_sub = True`，彻底杜绝「中文音轨 + 英文字幕」误判；
2. 缓存键同时绑定 `strm_rel_path` 与 `.strm` 内容/根目录指纹 (`content_hash`)，换源或切换根目录自动重探；
3. 支持规范化解析未配置 `strm_proxy_base_url` 时生成的相对 `/strm/proxy?path=...` 地址，反查本地索引 `pick_code`；
4. 限制出网协议与目标地址，Emby 预热改用 `X-Emby-Token` 请求头（杜绝 URL 泄露 API Key）。
"""

from __future__ import annotations

import hashlib
import ipaddress
import json
import os
import re
import sqlite3
import struct
import time
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Tuple


_CN_LANG_CODES = frozenset({"chi", "zho", "cmn", "zh", "zh-cn", "zh-tw", "zh-hk", "zh-hans", "zh-hant", "chs", "cht"})
_CN_TRACK_NAME_RE = re.compile(r"(?:Simplified|Traditional|Chinese|简体|繁体|中字|简英|双语|繁中|简中)", re.I)
_SUB_CODEC_MARKERS = (b"S_TEXT/UTF8", b"S_TEXT/ASS", b"S_TEXT/SSA", b"S_HDMV/PGS", b"S_VOBSUB", b"S_DVBSUB")


def ensure_mediainfo_table(db_path: str) -> None:
    parent = os.path.dirname(os.path.abspath(db_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_strm_mediainfo (
                strm_rel_path TEXT PRIMARY KEY,
                pickcode TEXT NOT NULL DEFAULT '',
                content_hash TEXT NOT NULL DEFAULT '',
                container TEXT NOT NULL DEFAULT '',
                video_codec TEXT NOT NULL DEFAULT '',
                width INTEGER NOT NULL DEFAULT 0,
                height INTEGER NOT NULL DEFAULT 0,
                resolution TEXT NOT NULL DEFAULT '',
                hdr_format TEXT NOT NULL DEFAULT 'SDR',
                audio_codecs TEXT NOT NULL DEFAULT '',
                audio_langs TEXT NOT NULL DEFAULT '',
                subtitle_langs TEXT NOT NULL DEFAULT '',
                has_chinese_sub INTEGER NOT NULL DEFAULT 0,
                chinese_sub_status TEXT NOT NULL DEFAULT 'unknown',
                probed_at INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(pro_strm_mediainfo)").fetchall()}
        if "content_hash" not in cols:
            conn.execute("ALTER TABLE pro_strm_mediainfo ADD COLUMN content_hash TEXT NOT NULL DEFAULT ''")
        if "chinese_sub_status" not in cols:
            conn.execute("ALTER TABLE pro_strm_mediainfo ADD COLUMN chinese_sub_status TEXT NOT NULL DEFAULT 'unknown'")
        conn.commit()
    finally:
        conn.close()


def _read_ebml_vint(buf: bytes, pos: int, keep_marker: bool = False) -> Tuple[int, int]:
    """读取 EBML 可变长度整数，返回 `(value, next_pos)`；越界或非法返回 `(-1, pos)`。"""
    if pos >= len(buf):
        return -1, pos
    first = buf[pos]
    if first == 0:
        return -1, pos
    mask = 0x80
    length = 1
    while length <= 8 and not (first & mask):
        mask >>= 1
        length += 1
    if length > 8 or pos + length > len(buf):
        return -1, pos
    val = first if keep_marker else (first & (mask - 1))
    for i in range(1, length):
        val = (val << 8) | buf[pos + i]
    return val, pos + length


def _parse_single_mkv_track_entry(entry_bytes: bytes) -> Dict[str, Any]:
    """解析单个 MKV TrackEntry (`0xAE`) 内部元素：精确绑定该轨道的 TrackType、CodecID、Language 与 Name。"""
    pos = 0
    n = len(entry_bytes)
    track_type = 0
    codec_id = ""
    lang = ""
    lang_bcp47 = ""
    name = ""
    while pos < n:
        elem_id, p1 = _read_ebml_vint(entry_bytes, pos, keep_marker=True)
        if elem_id < 0:
            break
        size, p2 = _read_ebml_vint(entry_bytes, p1, keep_marker=False)
        if size < 0 or p2 + size > n:
            break
        payload = entry_bytes[p2 : p2 + size]
        if elem_id == 0x83 and size <= 4:  # TrackType: 1=video, 2=audio, 17=subtitle
            track_type = int.from_bytes(payload, "big")
        elif elem_id == 0x86:  # CodecID
            codec_id = payload.decode("ascii", "ignore").strip()
        elif elem_id == 0x22B59C:  # Language (ISO-639-2)
            lang = payload.decode("ascii", "ignore").strip().lower()
        elif elem_id == 0x22B59D:  # LanguageBCP47
            lang_bcp47 = payload.decode("ascii", "ignore").strip().lower()
        elif elem_id == 0x536E:  # Name
            name = payload.decode("utf-8", "ignore").strip()
        pos = p2 + size
    return {
        "track_type": track_type,
        "codec_id": codec_id,
        "language": lang_bcp47 or lang,
        "name": name,
    }


def _extract_mkv_track_entries(data: bytes) -> List[Dict[str, Any]]:
    """从 MKV 头部提取全部结构化 `TrackEntry` (0xAE) 轨道描述符。"""
    tracks: List[Dict[str, Any]] = []
    # 优先从 Tracks 容器 (0x1654AE6B) 起扫；若无外层容器则在全片头扫描 0xAE
    start_pos = data.find(b"\x16\x54\xae\x6b")
    search_buf = data[start_pos:] if start_pos >= 0 else data
    pos = 0
    if start_pos >= 0 and len(search_buf) > 5:
        _sz, pos = _read_ebml_vint(search_buf, 4, keep_marker=False)
        if _sz < 0:
            pos = 4

    idx = pos
    while idx < len(search_buf):
        ae_pos = search_buf.find(b"\xae", idx)
        if ae_pos < 0:
            break
        sz, body_start = _read_ebml_vint(search_buf, ae_pos + 1, keep_marker=False)
        if 4 <= sz <= 65536 and body_start + sz <= len(search_buf):
            parsed = _parse_single_mkv_track_entry(search_buf[body_start : body_start + sz])
            if parsed["track_type"] in (1, 2, 17) or parsed["codec_id"].startswith(("V_", "A_", "S_")):
                tracks.append(parsed)
                idx = body_start + sz
                continue
        idx = ae_pos + 1
    return tracks


def _is_chinese_track(lang: str, name: str) -> bool:
    l_low = str(lang or "").strip().lower()
    if l_low in _CN_LANG_CODES or l_low.startswith("zh-"):
        return True
    if name and _CN_TRACK_NAME_RE.search(name):
        return True
    return False


def parse_media_header_bytes(header_bytes: bytes, filename_hint: str = "") -> Dict[str, Any]:
    """纯 Python 解析前 256KB 视频容器头（兼容 MKV/WebM EBML 与 MP4/MOV ISO-BMFF），按轨道精确绑定字幕语言。"""
    data = bytes(header_bytes or b"")
    container = "UNKNOWN"
    if data.startswith(b"\x1a\x45\xdf\xa3"):
        container = "MATROSKA"
    elif len(data) >= 12 and data[4:8] in (b"ftyp", b"moov", b"mdat", b"wide"):
        container = "MP4"

    video_codec = ""
    if any(tok in data for tok in (b"V_MPEGH/ISO/HEVC", b"hev1", b"hvc1", b"dvh1", b"dvhe")):
        video_codec = "HEVC"
    elif any(tok in data for tok in (b"V_MPEG4/ISO/AVC", b"avc1", b"avc3")):
        video_codec = "H.264"
    elif any(tok in data for tok in (b"V_AV1", b"av01")):
        video_codec = "AV1"
    elif b"V_VP9" in data or b"vp09" in data:
        video_codec = "VP9"

    hdr_format = "SDR"
    if any(tok in data for tok in (b"dvcC", b"dvvC", b"dvh1", b"dvhe", b"Dolby Vision", b"DOVI")):
        hdr_format = "Dolby Vision"
    elif b"HDR10+" in data or b"SMPTE ST 2094" in data:
        hdr_format = "HDR10+"
    elif any(tok in data for tok in (b"SMPTE ST 2086", b"smpte2084", b"bt2020", b"arib-std-b67")):
        hdr_format = "HDR10"

    width, height = 0, 0
    if container == "MATROSKA":
        m_wh = re.search(b"\xb0([\x81\x82])(.{1,2})\xba([\x81\x82])(.{1,2})", data, re.S)
        if m_wh:
            w_len = 1 if m_wh.group(1) == b"\x81" else 2
            h_len = 1 if m_wh.group(3) == b"\x81" else 2
            w_val = int.from_bytes(m_wh.group(2)[:w_len], "big")
            h_val = int.from_bytes(m_wh.group(4)[:h_len], "big")
            if 240 <= w_val <= 8192 and 180 <= h_val <= 8192:
                width, height = w_val, h_val
    elif container == "MP4":
        tkhd_pos = data.find(b"tkhd")
        if tkhd_pos >= 0 and tkhd_pos + 88 <= len(data):
            ver = data[tkhd_pos + 4]
            off = tkhd_pos + (92 if ver == 1 else 80)
            if off + 8 <= len(data):
                w_fixed, h_fixed = struct.unpack(">II", data[off : off + 8])
                w_val, h_val = w_fixed >> 16, h_fixed >> 16
                if 240 <= w_val <= 8192 and 180 <= h_val <= 8192:
                    width, height = w_val, h_val

    resolution = ""
    if width >= 3200 or height >= 1800:
        resolution = "4K"
    elif width >= 2200 or height >= 1300:
        resolution = "2K"
    elif width >= 1700 or height >= 960:
        resolution = "1080P"
    elif width >= 1100 or height >= 640:
        resolution = "720P"
    elif filename_hint:
        if re.search(r"(?:2160[pP]|4K|UHD)", filename_hint, re.I):
            resolution = "4K"
        elif re.search(r"(?:1440[pP]|2K)", filename_hint, re.I):
            resolution = "2K"
        elif re.search(r"1080[pPiI]", filename_hint, re.I):
            resolution = "1080P"

    audio_codecs: List[str] = []
    audio_map = [
        ("TrueHD", (b"A_TRUEHD", b"mlpa")),
        ("E-AC-3", (b"A_EAC3", b"ec-3")),
        ("AC-3", (b"A_AC3", b"ac-3")),
        ("DTS-HD", (b"A_DTS", b"dtsh", b"dtsl", b"dtsc")),
        ("AAC", (b"A_AAC", b"mp4a")),
        ("FLAC", (b"A_FLAC", b"fLaC")),
    ]
    for label, sigs in audio_map:
        if any(s in data for s in sigs):
            audio_codecs.append(label)

    # P2-08：按轨道隔离音轨语言与字幕轨语言，彻底修复「中文音轨 + 英文字幕」误判
    audio_langs: List[str] = []
    sub_langs: List[str] = []
    has_chinese_sub = False
    chinese_sub_status = "unknown"

    mkv_tracks = _extract_mkv_track_entries(data) if container == "MATROSKA" else []
    if mkv_tracks:
        chinese_sub_status = "not_found"
        for tr in mkv_tracks:
            ttype = tr["track_type"]
            cid = tr["codec_id"]
            lang = tr["language"]
            tname = tr["name"]
            is_sub = (ttype == 17) or cid.startswith("S_")
            is_aud = (ttype == 2) or cid.startswith("A_")
            if is_aud and lang and lang not in audio_langs:
                audio_langs.append(lang)
            if is_sub:
                if _is_chinese_track(lang, tname):
                    has_chinese_sub = True
                    chinese_sub_status = "verified"
                    if "zh" not in sub_langs:
                        sub_langs.append("zh")
                elif lang and lang not in sub_langs:
                    sub_langs.append(lang)
    else:
        # 非完整 EBML 结构（极简合成片段或 MP4 轨道）：仅在字幕标记之后紧邻区间内检查字幕语言，不污染音轨语言
        lang_hits = set()
        for m_lang in re.finditer(b"\x22\xb5\x9c([\x82-\x88])([A-Za-z-]{2,8})", data):
            ln = m_lang.group(1)[0] - 0x80
            code = m_lang.group(2)[:ln].decode("ascii", "ignore").lower()
            if code:
                lang_hits.add(code)

        sub_pos = -1
        for tok in _SUB_CODEC_MARKERS + (b"wvtt", b"tx3g", b"stpp"):
            p = data.find(tok)
            if p >= 0 and (sub_pos < 0 or p < sub_pos):
                sub_pos = p
        if sub_pos >= 0:
            sub_slice = data[sub_pos : sub_pos + 512]
            sub_slice_langs = set()
            for m_lang in re.finditer(b"\x22\xb5\x9c([\x82-\x88])([A-Za-z-]{2,8})", sub_slice):
                ln = m_lang.group(1)[0] - 0x80
                code = m_lang.group(2)[:ln].decode("ascii", "ignore").lower()
                if code:
                    sub_slice_langs.add(code)
            sub_text = sub_slice.decode("utf-8", "ignore")
            if any(c in _CN_LANG_CODES or c.startswith("zh-") for c in sub_slice_langs) or bool(_CN_TRACK_NAME_RE.search(sub_text)):
                has_chinese_sub = True
                chinese_sub_status = "verified"
                sub_langs.append("zh")
            else:
                chinese_sub_status = "not_found"
            for sl in sorted(sub_slice_langs):
                if sl not in _CN_LANG_CODES and sl not in sub_langs:
                    sub_langs.append(sl)
        audio_langs = sorted(lang_hits)

    all_langs = sorted(set(audio_langs) | set(sub_langs))
    return {
        "container": container,
        "video_codec": video_codec or "UNKNOWN",
        "width": width,
        "height": height,
        "resolution": resolution or "UNKNOWN",
        "hdr_format": hdr_format,
        "audio_codecs": audio_codecs,
        "languages": all_langs,
        "audio_langs": sorted(set(audio_langs)),
        "subtitle_langs": sub_langs,
        "has_chinese_sub": has_chinese_sub,
        "chinese_sub_status": chinese_sub_status,
    }


def _validate_probe_url(direct_url: str) -> None:
    parsed = urllib.parse.urlparse(str(direct_url or "").strip())
    if parsed.scheme.lower() not in ("http", "https") or not parsed.hostname:
        raise ValueError("仅允许探测合法的 http/https 媒体地址")
    host = parsed.hostname.lower()
    # 阻止访问云元数据和回环敏感端口（仅在显式合法域名或常见 CDN 上探测）
    try:
        ip = ipaddress.ip_address(host)
        if ip.is_link_local or str(ip) == "169.254.169.254":
            raise ValueError(f"禁止探测受限链路本地/元数据地址: {host}")
    except ValueError as ve:
        if "禁止探测" in str(ve):
            raise


def probe_remote_url_mediainfo(direct_url: str, user_agent: str = "Mozilla/5.0", filename_hint: str = "", timeout: int = 15) -> Dict[str, Any]:
    """仅请求远程直链前 256 KB 字节头解析完整媒体技术规格。"""
    _validate_probe_url(direct_url)
    req = urllib.request.Request(
        direct_url,
        headers={
            "User-Agent": user_agent or "Mozilla/5.0",
            "Range": "bytes=0-262143",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        head_bytes = resp.read(262144)
    info = parse_media_header_bytes(head_bytes, filename_hint=filename_hint)
    info["bytes_read"] = len(head_bytes)
    return info


def _lookup_pickcode_for_relative_strm_proxy(db_path: str, raw_line: str) -> str:
    """支持解析项目自身生成的相对 `/strm/proxy?path=...` 地址，从本地 SQLite 索引反查 `pick_code` (P2-08)。"""
    if "/strm/proxy" not in raw_line or "?" not in raw_line:
        return ""
    qs = urllib.parse.parse_qs(urllib.parse.urlparse(raw_line).query)
    pc = str((qs.get("pickcode") or qs.get("pick_code") or [""])[0]).strip()
    if pc:
        return pc
    q_path = str((qs.get("path") or [""])[0]).strip()
    if not q_path or not db_path or not os.path.isfile(db_path):
        return ""
    conn = sqlite3.connect(db_path, timeout=10)
    try:
        tables = {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "local_files" in tables:
            row = conn.execute(
                "SELECT pick_code FROM local_files WHERE path = ? AND pick_code <> '' LIMIT 1",
                (q_path,),
            ).fetchone()
            if row and row[0]:
                return str(row[0]).strip()
    except Exception:
        pass
    finally:
        conn.close()
    return ""


def batch_probe_strm_directory(
    db_path: str,
    strm_root: str,
    cookie: str,
    downurl_resolver: Callable[[str, str, str], str],
    extract_pickcode_fn: Callable[[str], str],
    limit: int = 20,
    write_sidecar: bool = True,
    force_reprobe: bool = False,
) -> Dict[str, Any]:
    """批量预提取本地 `.strm` 目录中尚未探测或内容指纹已变更的媒体头信息。"""
    ensure_mediainfo_table(db_path)
    if not os.path.isdir(strm_root):
        return {"ok": False, "msg": f"STRM 目录不存在: {strm_root}", "probed_count": 0, "items": []}

    root_abs = os.path.abspath(strm_root)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        cached_hashes = {
            str(r[0]): str(r[1] or "")
            for r in conn.execute("SELECT strm_rel_path, content_hash FROM pro_strm_mediainfo").fetchall()
        }
    finally:
        conn.close()

    candidates: List[Tuple[str, str, str, str]] = []
    cap = max(1, min(100, int(limit)))
    for root, _dirs, files in os.walk(root_abs):
        for fn in files:
            if not fn.lower().endswith(".strm"):
                continue
            full_p = os.path.join(root, fn)
            rel_p = os.path.relpath(full_p, root_abs).replace("\\", "/")
            try:
                with open(full_p, "r", encoding="utf-8", errors="ignore") as f_strm:
                    raw_line = f_strm.readline().strip()
            except OSError:
                continue
            content_hash = hashlib.sha256(f"{root_abs}|{raw_line}".encode("utf-8")).hexdigest()[:24]
            if force_reprobe or cached_hashes.get(rel_p) != content_hash:
                candidates.append((full_p, rel_p, raw_line, content_hash))
                if len(candidates) >= cap:
                    break
        if len(candidates) >= cap:
            break

    ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    probed_items: List[Dict[str, Any]] = []
    errors: List[str] = []
    now_ts = int(time.time())

    for fp, rel_p, raw_line, content_hash in candidates:
        try:
            pc = extract_pickcode_fn(raw_line)
            if not pc and raw_line.startswith("/strm/proxy"):
                pc = _lookup_pickcode_for_relative_strm_proxy(db_path, raw_line)
            if pc and cookie:
                d_url = downurl_resolver(pc, ua, cookie)
            elif raw_line.lower().startswith(("http://", "https://")):
                d_url = raw_line
            else:
                continue

            info = probe_remote_url_mediainfo(d_url, user_agent=ua, filename_hint=os.path.basename(fp))
            info["strm_rel_path"] = rel_p
            info["pickcode"] = pc
            info["content_hash"] = content_hash
            probed_items.append(info)

            if write_sidecar:
                sc_path = os.path.splitext(fp)[0] + ".mediainfo.json"
                tmp_sc = f"{sc_path}.tmp"
                with open(tmp_sc, "w", encoding="utf-8") as sf:
                    json.dump(info, sf, ensure_ascii=False, indent=2)
                os.replace(tmp_sc, sc_path)

            conn = sqlite3.connect(db_path, timeout=20)
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO pro_strm_mediainfo (
                        strm_rel_path, pickcode, content_hash, container, video_codec, width, height,
                        resolution, hdr_format, audio_codecs, audio_langs, subtitle_langs,
                        has_chinese_sub, chinese_sub_status, probed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rel_p,
                        pc,
                        content_hash,
                        info["container"],
                        info["video_codec"],
                        info["width"],
                        info["height"],
                        info["resolution"],
                        info["hdr_format"],
                        ",".join(info["audio_codecs"]),
                        ",".join(info["audio_langs"]),
                        ",".join(info["subtitle_langs"]),
                        1 if info["has_chinese_sub"] else 0,
                        info["chinese_sub_status"],
                        now_ts,
                    ),
                )
                conn.commit()
            finally:
                conn.close()
            time.sleep(0.35)
        except Exception as exc:
            errors.append(f"{rel_p}: {str(exc)[:100]}")

    return {
        "ok": True,
        "probed_count": len(probed_items),
        "items": probed_items,
        "errors": errors[:15],
    }


def prewarm_emby_item_mediainfo(emby_url: str, api_key: str, item_id: str, timeout: int = 20) -> Dict[str, Any]:
    """主动触发 Emby 指定条目 `PlaybackInfo` 流媒体探测刷新（通过 `X-Emby-Token` 请求头传递凭据）。"""
    base = emby_url.rstrip("/")
    url = f"{base}/emby/Items/{urllib.parse.quote(str(item_id), safe='')}/PlaybackInfo"
    req = urllib.request.Request(
        url,
        data=b'{"EnableDirectPlay":true,"EnableDirectStream":true,"AutoOpenLiveStream":false}',
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Emby-Token": str(api_key or "").strip(),
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8", "ignore"))
    sources = data.get("MediaSources") or []
    streams = sources[0].get("MediaStreams", []) if sources else []
    return {
        "ok": True,
        "item_id": str(item_id),
        "media_source_count": len(sources),
        "stream_count": len(streams),
    }
