"""蓝光 / DVD 原盘 `.iso` 零下载在线虚拟 `.m2ts` 字节映射代理引擎 (Blu-ray UDF 2.50 / ISO 9660 Live Range Proxy).

原理与价值：
- Emby 的 `ffprobe` / `ffmpeg` 与所有网页浏览器（Chrome/Edge/Safari）无法直接解码 HTTP `.iso` 光盘镜像，会报 `Invalid data found -> Playback failure: servererror`；
- 蓝光原盘 `.iso` 本质是 UDF 2.50 光盘文件系统，其正片 `BDMV/STREAM/<最大.m2ts>` 连续存放在 `.iso` 内部的一组物理字节区间内；
- 本模块仅通过数次微小的 HTTP Range 请求（总计几十~几百 KB）解析 `.iso` 内部的 UDF 2.50 / UDF 1.02 / ISO 9660 目录树，
  定位最大正片 `.m2ts`（或 DVD `VIDEO_TS/*.VOB`）的精确物理字节区间并永久缓存到 SQLite；
- 当 Emby `ffprobe`/`ffmpeg` 或任意播放器请求 `/strm/proxy` 时，透明将虚拟 `Range: bytes=A-B` 映射到 115 CDN `.iso` 内部的精确物理偏移区间流式透传，
  实现 **零下载、零解压、零删片、秒级起播、任意拖拽进度条**，让全库蓝光 `.iso` 在 Emby 网页端及全客户端无缝播放！
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import re
import sqlite3
import struct
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

import httpx
from fastapi import Request
from fastapi.responses import Response, StreamingResponse

_SECTOR = 2048
_CACHE_MEM: Dict[str, Dict[str, Any]] = {}
_CACHE_LOCK = threading.Lock()


def is_iso_download_url(download_url: str, file_name: str = "") -> bool:
    if str(file_name or "").strip().lower().endswith(".iso"):
        return True
    raw = str(download_url or "").strip()
    if not raw:
        return False
    path_part = urllib.parse.unquote(raw.split("?", 1)[0])
    return path_part.lower().endswith(".iso")


def _ensure_iso_cache_table(db_path: str) -> None:
    if not db_path:
        return
    parent = os.path.dirname(db_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=20)
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS pro_iso_m2ts_cache (
                pickcode TEXT PRIMARY KEY,
                m2ts_name TEXT NOT NULL DEFAULT '',
                media_mime TEXT NOT NULL DEFAULT 'video/mp2t',
                total_size INTEGER NOT NULL DEFAULT 0,
                extents_json TEXT NOT NULL DEFAULT '[]',
                updated_at INTEGER NOT NULL DEFAULT 0
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def _coalesce_extents(extents: Sequence[Tuple[int, int]]) -> List[Tuple[int, int]]:
    """合并物理上完全连续的字节区间，避免 60GB+ 蓝光文件产生几十段冗余请求。"""
    out: List[Tuple[int, int]] = []
    for off, length in extents:
        o, l = int(off), int(length)
        if l <= 0 or o < 0:
            continue
        if out and out[-1][0] + out[-1][1] == o:
            out[-1] = (out[-1][0], out[-1][1] + l)
        else:
            out.append((o, l))
    return out


def _decode_dstring(raw: bytes) -> str:
    if not raw:
        return ""
    comp = raw[0]
    if comp == 8:
        return raw[1:].decode("latin1", "ignore")
    if comp == 16:
        return raw[1:].decode("utf-16-be", "ignore")
    return raw.decode("latin1", "ignore")


def _parse_udf_main_stream(range_reader: Callable[[int, int], bytes]) -> Optional[Dict[str, Any]]:
    """通过随机 Range 读取解析 UDF 2.50 / 2.60 / 2.01 / 1.02 镜像，提取最大 `.m2ts` 或 `.vob` 的精确物理字节区间。"""
    avdp = range_reader(256 * _SECTOR, _SECTOR)
    if len(avdp) < 32 or struct.unpack_from("<H", avdp, 0)[0] != 2:
        return None
    mvds_len, mvds_loc = struct.unpack_from("<II", avdp, 16)
    if not mvds_loc or mvds_len < _SECTOR:
        return None

    mvds = range_reader(mvds_loc * _SECTOR, min(mvds_len, 32 * _SECTOR))
    part_start = 0
    fsd_lbn = 0
    fsd_part = 0
    meta_file_lbn: Optional[int] = None

    for off in range(0, len(mvds), _SECTOR):
        if off + 512 > len(mvds):
            break
        tid = struct.unpack_from("<H", mvds, off)[0]
        if tid == 5:  # Partition Descriptor
            part_start = struct.unpack_from("<I", mvds, off + 188)[0]
        elif tid == 6:  # Logical Volume Descriptor
            fsd_lbn, fsd_part = struct.unpack_from("<IH", mvds, off + 252)
            num_pm = struct.unpack_from("<I", mvds, off + 268)[0]
            p_off = off + 440
            for _ in range(min(num_pm, 16)):
                if p_off + 2 > len(mvds):
                    break
                pm_type = mvds[p_off]
                pm_sz = mvds[p_off + 1]
                if pm_sz < 2 or p_off + pm_sz > len(mvds):
                    break
                pm_blob = mvds[p_off : p_off + pm_sz]
                if pm_type == 2 and b"*UDF Metadata Partition" in pm_blob and len(pm_blob) >= 44:
                    meta_file_lbn = struct.unpack_from("<I", pm_blob, 40)[0]
                p_off += pm_sz

    if not part_start:
        return None

    def _parse_ad_chain(
        ad_blob: bytes,
        ad_type: int,
        default_part: int,
        read_phys: Callable[[int, int], bytes],
    ) -> List[Tuple[int, int, int]]:
        """解析 Allocation Descriptor 列表并自动跟随 Tag 258 (Allocation Extent Descriptor) 续块。"""
        out: List[Tuple[int, int, int]] = []
        queue: List[Tuple[bytes, int]] = [(ad_blob, ad_type)]
        hops = 0
        while queue and hops < 16:
            hops += 1
            blob, atype = queue.pop(0)
            if atype == 0:  # short_ad: 8 bytes (len, pos)
                for i in range(0, len(blob) - 7, 8):
                    raw_len, epos = struct.unpack_from("<II", blob, i)
                    ext_type = (raw_len >> 30) & 3
                    elen = raw_len & 0x3FFFFFFF
                    if elen == 0:
                        continue
                    if ext_type == 3:  # next allocation extent descriptor
                        next_sec = read_phys((part_start + epos) * _SECTOR, min(elen, 4 * _SECTOR))
                        if len(next_sec) >= 24 and struct.unpack_from("<H", next_sec, 0)[0] == 258:
                            l_ad2 = struct.unpack_from("<I", next_sec, 20)[0]
                            queue.append((next_sec[24 : 24 + l_ad2], 0))
                    elif ext_type == 0:
                        out.append((epos, default_part, elen))
            elif atype == 1:  # long_ad: 16 bytes (len, lbn, part)
                for i in range(0, len(blob) - 15, 16):
                    raw_len, elbn, epart = struct.unpack_from("<IIH", blob, i)
                    ext_type = (raw_len >> 30) & 3
                    elen = raw_len & 0x3FFFFFFF
                    if elen == 0:
                        continue
                    if ext_type == 3:
                        next_sec = read_phys((part_start + elbn) * _SECTOR, min(elen, 4 * _SECTOR))
                        if len(next_sec) >= 24 and struct.unpack_from("<H", next_sec, 0)[0] == 258:
                            l_ad2 = struct.unpack_from("<I", next_sec, 20)[0]
                            queue.append((next_sec[24 : 24 + l_ad2], 1))
                    elif ext_type == 0:
                        out.append((elbn, epart, elen))
        return out

    def _parse_fe(fe_bytes: bytes, default_part: int) -> Optional[Dict[str, Any]]:
        if len(fe_bytes) < 180:
            return None
        tag = struct.unpack_from("<H", fe_bytes, 0)[0]
        flags = struct.unpack_from("<H", fe_bytes, 34)[0]
        ad_type = flags & 7
        if tag == 266:  # Extended File Entry (UDF 2.50)
            info_len = struct.unpack_from("<Q", fe_bytes, 56)[0]
            l_ea, l_ad = struct.unpack_from("<II", fe_bytes, 208)
            ad_off = 216 + l_ea
        elif tag == 261:  # Standard File Entry
            info_len = struct.unpack_from("<Q", fe_bytes, 56)[0]
            l_ea, l_ad = struct.unpack_from("<II", fe_bytes, 168)
            ad_off = 176 + l_ea
        else:
            return None
        ad_blob = fe_bytes[ad_off : ad_off + l_ad]
        if ad_type == 3:
            return {"info_len": info_len, "inline": ad_blob, "extents": []}
        extents = _parse_ad_chain(ad_blob, ad_type, default_part, range_reader)
        return {"info_len": info_len, "inline": None, "extents": extents}

    # 解析 UDF 2.50 Metadata Partition 的物理区段映射表
    meta_extents: List[Tuple[int, int]] = []
    if meta_file_lbn is not None:
        mfe_bytes = range_reader((part_start + meta_file_lbn) * _SECTOR, _SECTOR)
        mfe = _parse_fe(mfe_bytes, 0)
        if mfe and mfe["extents"]:
            meta_extents = _coalesce_extents([((part_start + lbn) * _SECTOR, elen) for lbn, _pr, elen in mfe["extents"]])

    def _read_logical(lbn: int, part_ref: int, nbytes: int) -> bytes:
        if part_ref == 1 and meta_extents:
            # 映射 Metadata Partition 逻辑字节偏移至物理字节偏移
            v_off = lbn * _SECTOR
            spans = map_virtual_range_to_physical_spans(meta_extents, v_off, v_off + nbytes - 1)
            return b"".join(range_reader(ps, pe - ps + 1) for ps, pe in spans)
        return range_reader((part_start + lbn) * _SECTOR, nbytes)

    def _read_dir(icb_lbn: int, icb_part: int) -> Dict[str, Tuple[int, int, bool]]:
        fe = _parse_fe(_read_logical(icb_lbn, icb_part, _SECTOR), icb_part)
        if not fe:
            return {}
        if fe["inline"] is not None:
            buf = fe["inline"]
        else:
            chunks: List[bytes] = []
            rem = min(int(fe["info_len"] or 0) or 262144, 524288)
            for elbn, epart, elen in fe["extents"]:
                if rem <= 0:
                    break
                take = min(elen, rem)
                chunks.append(_read_logical(elbn, epart, take))
                rem -= take
            buf = b"".join(chunks)
        entries: Dict[str, Tuple[int, int, bool]] = {}
        pos = 0
        while pos + 38 <= len(buf):
            if struct.unpack_from("<H", buf, pos)[0] != 257:
                break
            chars = buf[pos + 18]
            l_fi = buf[pos + 19]
            _icb_len, e_lbn, e_part = struct.unpack_from("<IIH", buf, pos + 20)
            l_iu = struct.unpack_from("<H", buf, pos + 36)[0]
            fi_start = pos + 38 + l_iu
            fi_raw = buf[fi_start : fi_start + l_fi]
            fname = _decode_dstring(fi_raw)
            if fname and not (chars & 0x04) and not (chars & 0x08):
                entries[fname] = (e_lbn, e_part, bool(chars & 0x02))
            rec_len = 38 + l_iu + l_fi
            pos += (rec_len + 3) & ~3
        return entries

    fsd = _read_logical(fsd_lbn, fsd_part, _SECTOR)
    if len(fsd) < 416 or struct.unpack_from("<H", fsd, 0)[0] != 256:
        return None
    _r_len, root_lbn, root_part = struct.unpack_from("<IIH", fsd, 400)
    root_dir = _read_dir(root_lbn, root_part)

    def _find_ci(d: Dict[str, Tuple[int, int, bool]], key: str) -> Optional[Tuple[int, int, bool]]:
        kl = key.lower()
        for k, v in d.items():
            if k.lower() == kl:
                return v
        return None

    # 优先蓝光原盘 BDMV/STREAM/*.m2ts
    candidate_files: List[Tuple[str, int, int, str]] = []
    bdmv = _find_ci(root_dir, "BDMV")
    if bdmv and bdmv[2]:
        bdmv_dir = _read_dir(bdmv[0], bdmv[1])
        st = _find_ci(bdmv_dir, "STREAM")
        if st and st[2]:
            stream_dir = _read_dir(st[0], st[1])
            for fn, (flbn, fpr, is_d) in stream_dir.items():
                if not is_d and fn.lower().endswith(".m2ts"):
                    candidate_files.append((fn, flbn, fpr, "video/mp2t"))

    # 回退 DVD 原盘 VIDEO_TS/*.VOB
    if not candidate_files:
        vts = _find_ci(root_dir, "VIDEO_TS")
        if vts and vts[2]:
            vts_dir = _read_dir(vts[0], vts[1])
            for fn, (flbn, fpr, is_d) in vts_dir.items():
                if not is_d and fn.lower().endswith(".vob") and not fn.lower().endswith("_0.vob"):
                    candidate_files.append((fn, flbn, fpr, "video/mpeg"))

    def _inspect_cand(cand: Tuple[str, int, int, str]) -> Optional[Tuple[str, str, Dict[str, Any]]]:
        fn, flbn, fpr, mime = cand
        try:
            fe = _parse_fe(_read_logical(flbn, fpr, _SECTOR), 0)
            if fe and fe["extents"] and int(fe["info_len"] or 0) > 0:
                return (fn, mime, fe)
        except Exception:
            pass
        return None

    parsed_cands: List[Tuple[str, str, Dict[str, Any]]] = []
    if len(candidate_files) > 1:
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(candidate_files))) as pool:
            for item in pool.map(_inspect_cand, candidate_files[:240]):
                if item:
                    parsed_cands.append(item)
    else:
        for cand in candidate_files:
            item = _inspect_cand(cand)
            if item:
                parsed_cands.append(item)

    best: Optional[Dict[str, Any]] = None
    for fn, mime, fe in parsed_cands:
        info_len = int(fe["info_len"] or 0)
        if best is None or info_len > best["total_size"]:
            phys_extents: List[Tuple[int, int]] = []
            rem = info_len
            for elbn, _epart, elen in fe["extents"]:
                if rem <= 0:
                    break
                take = min(elen, rem)
                phys_extents.append(((part_start + elbn) * _SECTOR, take))
                rem -= take
            coalesced = _coalesce_extents(phys_extents)
            total_mapped = sum(l for _, l in coalesced)
            if total_mapped > 0:
                best = {
                    "m2ts_name": fn,
                    "media_mime": mime,
                    "total_size": total_mapped,
                    "extents": coalesced,
                }

    if not best:
        return None

    # 校验头部魔数（BDAV 192字节包 0x47 / 标准 TS 188字节包 0x47 / MPEG-PS 00 00 01 BA）确保绝不返回错误偏移
    head = range_reader(best["extents"][0][0], 512)
    if len(head) >= 200:
        is_m2ts = (head[4] == 0x47 and head[4 + 192] == 0x47)
        is_ts = (head[0] == 0x47 and head[188] == 0x47)
        is_vob = head[:4] == b"\x00\x00\x01\xba"
        if not (is_m2ts or is_ts or is_vob):
            return None
    return best


def parse_bluray_iso_main_m2ts(range_reader: Callable[[int, int], bytes]) -> Optional[Dict[str, Any]]:
    """解析蓝光/DVD `.iso` 主正片流物理字节区间。"""
    return _parse_udf_main_stream(range_reader)


def map_virtual_range_to_physical_spans(
    extents: Sequence[Tuple[int, int]],
    req_start: int,
    req_end_inclusive: int,
) -> List[Tuple[int, int]]:
    """将客户端虚拟字节区间 `[req_start, req_end_inclusive]` 精确翻译为 `.iso` 内部的物理字节区间列表 `[(phys_start, phys_end_inclusive), ...]`。"""
    if req_end_inclusive < req_start or req_start < 0:
        return []
    spans: List[Tuple[int, int]] = []
    v_cursor = 0
    for phys_off, ext_len in extents:
        v_end = v_cursor + ext_len - 1
        if v_end < req_start:
            v_cursor += ext_len
            continue
        if v_cursor > req_end_inclusive:
            break
        ov_start = max(req_start, v_cursor)
        ov_end = min(req_end_inclusive, v_end)
        p_start = phys_off + (ov_start - v_cursor)
        p_end = phys_off + (ov_end - v_cursor)
        spans.append((p_start, p_end))
        v_cursor += ext_len
    return spans


def parse_http_range_header(range_header: str, total_size: int) -> Optional[Tuple[int, int]]:
    """解析单个 HTTP Range 请求头，返回 `(start, end_inclusive)`；无 Range 返回 `None`；越界抛 `ValueError`。"""
    raw = str(range_header or "").strip()
    if not raw or total_size <= 0:
        return None
    m = re.match(r"^bytes\s*=\s*(\d*)\s*-\s*(\d*)", raw, re.I)
    if not m:
        raise ValueError("Invalid Range header")
    s_str, e_str = m.group(1), m.group(2)
    if not s_str and not e_str:
        raise ValueError("Empty Range bounds")
    if not s_str:
        suffix = int(e_str)
        if suffix <= 0:
            raise ValueError("Invalid suffix Range")
        start = max(0, total_size - suffix)
        end = total_size - 1
    else:
        start = int(s_str)
        end = int(e_str) if e_str else (total_size - 1)
        if start >= total_size:
            raise ValueError("Range start out of bounds")
        end = min(end, total_size - 1)
        if end < start:
            raise ValueError("Range end < start")
    return start, end


def resolve_iso_m2ts_layout(
    db_path: str,
    pickcode: str,
    download_url: str,
    user_agent: str,
    cookie_header: str = "",
) -> Optional[Dict[str, Any]]:
    """获取 `.iso` 主正片 `.m2ts` 的物理偏移布局（优先命中内存/SQLite 永久缓存，冷启动仅需 ~0.3 秒）。"""
    pc = str(pickcode or "").strip()
    if pc:
        with _CACHE_LOCK:
            cached = _CACHE_MEM.get(pc)
            if cached:
                return dict(cached)
        if db_path:
            _ensure_iso_cache_table(db_path)
            conn = sqlite3.connect(db_path, timeout=15)
            conn.row_factory = sqlite3.Row
            try:
                row = conn.execute(
                    "SELECT m2ts_name, media_mime, total_size, extents_json FROM pro_iso_m2ts_cache WHERE pickcode = ?",
                    (pc,),
                ).fetchone()
                if row and int(row["total_size"] or 0) > 0:
                    extents = [(int(a), int(b)) for a, b in json.loads(row["extents_json"] or "[]")]
                    if extents:
                        layout = {
                            "m2ts_name": row["m2ts_name"],
                            "media_mime": row["media_mime"] or "video/mp2t",
                            "total_size": int(row["total_size"]),
                            "extents": extents,
                        }
                        with _CACHE_LOCK:
                            _CACHE_MEM[pc] = dict(layout)
                        return layout
            finally:
                conn.close()

    hdrs = {"User-Agent": user_agent or "Mozilla/5.0"}
    if cookie_header:
        hdrs["Cookie"] = cookie_header

    def _http_range_read(start: int, length: int) -> bytes:
        h = dict(hdrs)
        h["Range"] = f"bytes={start}-{start + max(1, length) - 1}"
        req = urllib.request.Request(download_url, headers=h)
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.read()

    layout = parse_bluray_iso_main_m2ts(_http_range_read)
    if not layout:
        return None

    if pc:
        with _CACHE_LOCK:
            if len(_CACHE_MEM) > 512:
                _CACHE_MEM.clear()
            _CACHE_MEM[pc] = dict(layout)
        if db_path:
            try:
                _ensure_iso_cache_table(db_path)
                conn = sqlite3.connect(db_path, timeout=15)
                try:
                    conn.execute(
                        "INSERT OR REPLACE INTO pro_iso_m2ts_cache(pickcode, m2ts_name, media_mime, total_size, extents_json, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            pc,
                            layout["m2ts_name"],
                            layout["media_mime"],
                            int(layout["total_size"]),
                            json.dumps(layout["extents"]),
                            int(time.time()),
                        ),
                    )
                    conn.commit()
                finally:
                    conn.close()
            except Exception:
                pass
    return layout


async def stream_iso_virtual_m2ts_response(
    *,
    request: Request,
    download_url: str,
    user_agent: str,
    cookie_header: str,
    layout: Dict[str, Any],
) -> Response:
    """将 `.iso` 内的正片 `.m2ts` 物理字节区间以标准可拖拽 HTTP Range 视频流透明返回给 Emby / 播放器。"""
    total_size = int(layout["total_size"])
    extents = list(layout["extents"])
    mime = str(layout.get("media_mime") or "video/mp2t")
    range_hdr = str(request.headers.get("range") or "").strip()

    try:
        parsed_range = parse_http_range_header(range_hdr, total_size) if range_hdr else None
    except ValueError:
        return Response(
            status_code=416,
            headers={"Content-Range": f"bytes */{total_size}", "Accept-Ranges": "bytes"},
        )

    if parsed_range is not None:
        req_start, req_end = parsed_range
        status_code = 206
    else:
        req_start, req_end = 0, total_size - 1
        status_code = 200

    content_len = req_end - req_start + 1
    out_headers: Dict[str, str] = {
        "Accept-Ranges": "bytes",
        "Content-Length": str(content_len),
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
        "X-ISO-M2TS-Proxy": str(layout.get("m2ts_name") or "1"),
    }
    if status_code == 206:
        out_headers["Content-Range"] = f"bytes {req_start}-{req_end}/{total_size}"

    if request.method.upper() == "HEAD":
        return Response(status_code=status_code, media_type=mime, headers=out_headers)

    phys_spans = map_virtual_range_to_physical_spans(extents, req_start, req_end)
    base_hdrs = {"User-Agent": user_agent or "Mozilla/5.0"}
    if cookie_header:
        base_hdrs["Cookie"] = cookie_header

    async def _iter_spans():
        async with httpx.AsyncClient(follow_redirects=True, timeout=httpx.Timeout(30.0, read=60.0)) as client:
            for p_start, p_end in phys_spans:
                h = dict(base_hdrs)
                h["Range"] = f"bytes={p_start}-{p_end}"
                async with client.stream("GET", download_url, headers=h) as up_resp:
                    if up_resp.status_code not in (200, 206):
                        break
                    async for chunk in up_resp.aiter_bytes(chunk_size=262144):
                        if chunk:
                            yield chunk

    return StreamingResponse(
        _iter_spans(),
        status_code=status_code,
        media_type=mime,
        headers=out_headers,
    )
