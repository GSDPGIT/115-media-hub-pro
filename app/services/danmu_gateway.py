"""Emby 反代内置「全网追剧弹幕」聚合与外置播放器唤起网关 (Danmaku Aggregator & External Player Injector — 对标 MediaWarp + dd-danmaku).

核心能力：
1. 全网弹幕聚合 (`fetch_dandanplay_danmaku`)：对接弹弹Play 开放平台 v2 接口（开启 `withRelated=true` 自动聚合 B站 / 腾讯 / 爱奇艺 / 优酷 / 巴哈姆特多源弹幕并简繁归一），支持输出前端 JSON 流与标准 Bilibili `.xml` 弹幕文件；
2. 无感 Web 注入 (`inject_emby_web_enhancements`)：当用户通过 `/emby302/` 访问 Emby 网页端时，自动在页面底部注入轻量 Canvas 实时滚动弹幕层与 PotPlayer / IINA / Infuse / VLC 一键外置播放器唤起栏。
"""

from __future__ import annotations

import base64
import hashlib
import html
import json
import os
import re
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional

import httpx


def convert_dandan_comments_to_bilibili_xml(comments: List[Dict[str, Any]]) -> str:
    """将弹弹Play `comments` 数组转换为 Emby Danmu 插件与本地播放器通用的 Bilibili 标准 `.xml` 格式。"""
    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        "<i>",
        "  <chatserver>chat.bilibili.com</chatserver>",
        "  <mission>0</mission>",
    ]
    for c in comments:
        # DandanPlay p format: "time,mode,color,uid" -> Bilibili p format: "time,mode,fontsize,color,timestamp,pool,uid,dmid"
        p_raw = str(c.get("p") or "0,1,16777215,0").split(",")
        sec = p_raw[0] if len(p_raw) > 0 else "0"
        mode_in = int(p_raw[1]) if len(p_raw) > 1 and p_raw[1].isdigit() else 1
        # Dandan mode: 1=scroll, 4=bottom, 5=top (same as Bilibili!)
        color = p_raw[2] if len(p_raw) > 2 else "16777215"
        text = html.escape(str(c.get("m") or "").replace("\x00", "").strip())
        if not text:
            continue
        cid = int(c.get("cid") or 0)
        lines.append(f'  <d p="{sec},{mode_in},25,{color},0,0,0,{cid}">{text}</d>')
    lines.append("</i>")
    return "\n".join(lines) + "\n"


def _dedup_canvas_comments(items: List[Dict[str, Any]], window_sec: float = 6.0) -> List[Dict[str, Any]]:
    """过滤多平台聚合产生的同文重复弹幕（同一文本在 window_sec 秒内仅保留 1 条），杜绝重叠叠影。"""
    items.sort(key=lambda x: x["time"])
    last_seen: Dict[str, float] = {}
    deduped: List[Dict[str, Any]] = []
    for it in items:
        norm_key = re.sub(r"[\s\u200a\u200b\u3000,.!?，。！？~～]+", "", str(it.get("text") or "").lower())
        if not norm_key:
            continue
        t = float(it.get("time") or 0.0)
        prev_t = last_seen.get(norm_key)
        if prev_t is not None and (t - prev_t) < window_sec:
            continue
        last_seen[norm_key] = t
        deduped.append(it)
    return deduped


def parse_dandan_comments_for_canvas(comments: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """转换为前端 HTML5 Canvas 弹幕引擎直接渲染的精简结构 `[{time, mode, color_hex, text}]`。"""
    out: List[Dict[str, Any]] = []
    for c in comments:
        p_raw = str(c.get("p") or "0,1,16777215").split(",")
        try:
            t_sec = round(float(p_raw[0]), 2)
        except (ValueError, IndexError):
            t_sec = 0.0
        mode = int(p_raw[1]) if len(p_raw) > 1 and p_raw[1].isdigit() else 1
        try:
            rgb_int = int(p_raw[2]) if len(p_raw) > 2 else 16777215
        except ValueError:
            rgb_int = 16777215
        hex_col = f"#{(rgb_int & 0xFFFFFF):06x}"
        txt = str(c.get("m") or "").strip()
        if txt:
            out.append({"time": t_sec, "mode": mode, "color": hex_col, "text": txt[:100]})
    return _dedup_canvas_comments(out)


def parse_bilibili_xml_for_canvas(xml_text: str) -> List[Dict[str, Any]]:
    """将标准 Bilibili `.xml` 弹幕解析为前端 Canvas 实时滚动弹幕结构。"""
    out: List[Dict[str, Any]] = []
    for m in re.finditer(r'<d\s+p="([^"]+)"[^>]*>([^<]+)</d>', str(xml_text or "")):
        p_parts = m.group(1).split(",")
        try:
            t_sec = round(float(p_parts[0]), 2)
        except (ValueError, IndexError):
            t_sec = 0.0
        mode = int(p_parts[1]) if len(p_parts) > 1 and p_parts[1].isdigit() else 1
        try:
            rgb_int = int(p_parts[3]) if len(p_parts) > 3 else 16777215
        except ValueError:
            rgb_int = 16777215
        txt = html.unescape(m.group(2)).strip()
        if txt:
            out.append({"time": t_sec, "mode": mode, "color": f"#{(rgb_int & 0xFFFFFF):06x}", "text": txt[:100]})
    return _dedup_canvas_comments(out)


def _fetch_bilibili_danmaku_fallback(
    keyword: str,
    episode: int = 1,
    save_xml_path: str = "",
    timeout: int = 12,
) -> Dict[str, Any]:
    """零配置免密钥弹幕直拉引擎：自动检索 Bilibili 影视 (`media_ft`) / 番剧 (`media_bangumi`) / 长视频 (`video`) 对应集数弹幕池。"""
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Referer": "https://www.bilibili.com/",
    }
    ep_idx = max(1, int(episode or 1)) - 1
    matched_title = ""
    ep_title = ""
    cid = 0

    with httpx.Client(headers=headers, follow_redirects=True, timeout=timeout) as client:
        client.get("https://www.bilibili.com/")
        # 1. 优先匹配官方正版电影/电视剧/番剧国创分集池
        for stype in ("media_ft", "media_bangumi"):
            sr = client.get(
                "https://api.bilibili.com/x/web-interface/search/type",
                params={"search_type": stype, "keyword": keyword},
            ).json()
            results = (sr.get("data") or {}).get("result") or []
            if results:
                top = results[0]
                matched_title = re.sub(r"<[^>]+>", "", str(top.get("title") or keyword)).strip()
                season_id = top.get("season_id")
                if season_id:
                    s_detail = client.get(
                        "https://api.bilibili.com/pgc/view/web/season",
                        params={"season_id": season_id},
                    ).json()
                    ep_list = ((s_detail.get("result") or {}).get("episodes")) or []
                    if ep_list:
                        chosen = ep_list[ep_idx] if ep_idx < len(ep_list) else ep_list[0]
                        cid = int(chosen.get("cid") or 0)
                        ep_title = str(chosen.get("long_title") or chosen.get("title") or f"第{ep_idx + 1}集")
                        if cid > 0:
                            break

        # 2. 若未在正版片库命中，回退检索全站高弹幕剧集/电影投稿分 P
        if cid <= 0:
            vr = client.get(
                "https://api.bilibili.com/x/web-interface/search/type",
                params={"search_type": "video", "keyword": f"{keyword} 第{ep_idx + 1}集" if ep_idx > 0 else keyword},
            ).json()
            v_results = (vr.get("data") or {}).get("result") or []
            for v in v_results[:5]:
                bvid = str(v.get("bvid") or "").strip()
                if not bvid:
                    continue
                plist = (client.get("https://api.bilibili.com/x/player/pagelist", params={"bvid": bvid}).json().get("data")) or []
                if plist:
                    chosen_p = plist[ep_idx] if ep_idx < len(plist) else plist[0]
                    cid = int(chosen_p.get("cid") or 0)
                    matched_title = re.sub(r"<[^>]+>", "", str(v.get("title") or keyword)).strip()
                    ep_title = str(chosen_p.get("part") or f"P{ep_idx + 1}")
                    if cid > 0:
                        break

        if cid <= 0:
            return {"ok": True, "matched": False, "count": 0, "comments": [], "msg": "未匹配到对应剧集弹幕库"}

        dm_resp = client.get(f"https://api.bilibili.com/x/v1/dm/list.so?oid={cid}")
        xml_str = dm_resp.content.decode("utf-8", "ignore")

    canvas_list = parse_bilibili_xml_for_canvas(xml_str)
    xml_written = ""
    if save_xml_path and canvas_list:
        os.makedirs(os.path.dirname(save_xml_path), exist_ok=True)
        with open(save_xml_path, "w", encoding="utf-8") as xf:
            xf.write(xml_str)
        xml_written = save_xml_path

    return {
        "ok": True,
        "matched": bool(canvas_list),
        "source": "bilibili_direct",
        "anime_title": matched_title or keyword,
        "episode_title": ep_title,
        "episode_id": cid,
        "count": len(canvas_list),
        "xml_saved": xml_written,
        "comments": canvas_list[:3000],
    }


def _format_ass_time(seconds: float) -> str:
    sec = max(0.0, float(seconds or 0.0))
    h = int(sec // 3600)
    m = int((sec % 3600) // 60)
    s = int(sec % 60)
    cs = int(round((sec - int(sec)) * 100))
    if cs >= 100:
        cs = 99
    return f"{h}:{m:02d}:{s:02d}.{cs:02d}"


def _hex_rgb_to_ass_bgr(color: str) -> str:
    c = str(color or "#ffffff").strip().lstrip("#")
    if len(c) != 6 or not re.fullmatch(r"[0-9a-fA-F]{6}", c):
        return "&H00FFFFFF"
    r, g, b = c[0:2], c[2:4], c[4:6]
    return f"&H00{b.upper()}{g.upper()}{r.upper()}"


def convert_canvas_comments_to_ass(
    comments: Sequence[Dict[str, Any]],
    width: int = 1920,
    height: int = 1080,
    max_tracks: int = 10,
    font_size: int = 44,
    duration: float = 9.0,
) -> str:
    """将全网弹幕转换为标准防重叠滚动 ASS 字幕，供 Infuse / VidHub / SenPlayer / Hills / Emby 官方 / PotPlayer / IINA 原生一键开关。"""
    header = (
        "[Script Info]\n"
        "Title: 115 Media Hub Pro Danmaku\n"
        "ScriptType: v4.00+\n"
        f"PlayResX: {width}\n"
        f"PlayResY: {height}\n"
        "WrapStyle: 2\n"
        "ScaledBorderAndShadow: yes\n\n"
        "[V4+ Styles]\n"
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n"
        f"Style: Danmu,PingFang SC,{font_size},&H38FFFFFF,&H000000FF,&H48000000,&H00000000,1,0,0,0,100,100,0,0,1,2,1,7,0,0,0,1\n\n"
        "[Events]\n"
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
    )
    ordered = sorted(comments, key=lambda x: float(x.get("time") or 0.0))[:2500]
    track_free_at = [0.0] * max(1, int(max_tracks))
    lines = [header]
    row_h = max(46, int(font_size * 1.25))

    for item in ordered:
        t0 = max(0.0, float(item.get("time") or 0.0))
        txt = re.sub(r"[\r\n{}]+", " ", str(item.get("text") or "")).strip()
        if not txt:
            continue
        est_w = max(120, min(1100, int(len(txt) * font_size * 0.92)))
        # 挑最早空闲的防重叠轨道
        chosen_track = 0
        best_free = track_free_at[0]
        for idx_tr, free_t in enumerate(track_free_at):
            if free_t <= t0:
                chosen_track = idx_tr
                break
            if free_t < best_free:
                best_free = free_t
                chosen_track = idx_tr
        # 按文本宽度预留轨道占用时间（约 35% 屏幕通行时间后即可安全跟进下一条）
        track_free_at[chosen_track] = t0 + max(1.8, (est_w / float(width + est_w)) * duration + 0.6)
        y_pos = 34 + chosen_track * row_h
        x_start = width + 20
        x_end = -est_w - 40
        bgr = _hex_rgb_to_ass_bgr(str(item.get("color") or "#ffffff"))
        color_tag = f"\\c{bgr}" if bgr != "&H00FFFFFF" else ""
        lines.append(
            f"Dialogue: 0,{_format_ass_time(t0)},{_format_ass_time(t0 + duration)},Danmu,,0,0,0,,"
            f"{{\\move({x_start},{y_pos},{x_end},{y_pos}){color_tag}}}{txt}\n"
        )
    return "".join(lines)


def write_danmu_ass_file(comments: Sequence[Dict[str, Any]], ass_path: str) -> str:
    if not (comments and ass_path):
        return ""
    os.makedirs(os.path.dirname(ass_path), exist_ok=True)
    tmp_p = ass_path + ".tmp"
    with open(tmp_p, "w", encoding="utf-8-sig") as f:
        f.write(convert_canvas_comments_to_ass(comments))
    os.replace(tmp_p, ass_path)
    return ass_path


def resolve_emby_item_for_danmu(emby_url: str, emby_api_key: str, item_id: str, timeout: int = 8) -> Dict[str, Any]:
    """根据 Emby ItemId 查询真实剧名、季号与集号，实现 Emby Web 开播零点击自动拉弹幕。"""
    base = str(emby_url or "").strip().rstrip("/")
    key = str(emby_api_key or "").strip()
    iid = re.sub(r"[^A-Za-z0-9_-]", "", str(item_id or "").strip())
    if not (base and key and iid):
        return {}
    url = f"{base}/emby/Items?Ids={urllib.parse.quote(iid)}&Fields=SeriesName,ProductionYear,Path"
    req = urllib.request.Request(url, headers={"X-Emby-Token": key, "Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        data = json.loads(r.read().decode("utf-8", "ignore"))
    items = data.get("Items") or []
    if not items:
        return {}
    it = items[0]
    itype = str(it.get("Type") or "")
    series_name = str(it.get("SeriesName") or "").strip()
    name = str(it.get("Name") or "").strip()
    title = series_name if (itype == "Episode" and series_name) else name
    ep_num = int(it.get("IndexNumber") or 1) if itype == "Episode" else 1
    season_num = int(it.get("ParentIndexNumber") or 1) if itype == "Episode" else 0
    # 剥离标题末尾年份括号以便全网弹幕平台更精准匹配
    clean_title = re.sub(r"\s*[\(（](?:19|20)\d{2}[\)）]\s*$", "", title).strip() or title
    return {
        "item_id": iid,
        "type": itype,
        "title": clean_title,
        "episode": max(1, ep_num),
        "season": season_num,
    }


def fetch_dandanplay_danmaku(
    anime_title: str,
    episode: Optional[int] = None,
    save_xml_path: str = "",
    danmu_api_base: str = "",
    dandan_app_id: str = "",
    dandan_app_secret: str = "",
    timeout: int = 12,
) -> Dict[str, Any]:
    """按剧名与集号检索并拉取全网聚合弹幕（支持自建 danmu_api 全网五站聚合 / 弹弹Play 签名接口 + B站零配置原生免密钥直拉双引擎）。"""
    kw = str(anime_title or "").strip()
    if not kw:
        raise ValueError("剧名/片名不能为空")
    ep_num = max(1, int(episode or 1))

    # 引擎 A：若配置了自建多源弹幕网关 (如 logvar/danmu-api) 或弹弹Play 开放平台 AppId/Secret，优先调用全网聚合
    api_root = str(danmu_api_base or "https://api.dandanplay.net").rstrip("/")
    if danmu_api_base or (dandan_app_id and dandan_app_secret):
        try:
            params: Dict[str, Any] = {"anime": kw, "episode": str(ep_num)}
            path_part = "/api/v2/search/episodes"
            headers = {"Accept": "application/json", "User-Agent": "Mozilla/5.0 Chrome/124.0.0.0"}
            if dandan_app_id and dandan_app_secret:
                ts = str(int(time.time()))
                raw_sig = f"{dandan_app_id}{ts}{path_part}{dandan_app_secret}".encode("utf-8")
                headers["X-AppId"] = dandan_app_id
                headers["X-Timestamp"] = ts
                headers["X-Signature"] = base64.b64encode(hashlib.sha256(raw_sig).digest()).decode("ascii")

            search_url = f"{api_root}{path_part}?{urllib.parse.urlencode(params)}"
            with urllib.request.urlopen(urllib.request.Request(search_url, headers=headers), timeout=timeout) as resp:
                sdata = json.loads(resp.read().decode("utf-8", "ignore"))

            animes = sdata.get("animes") or []
            if animes:
                # 优先选择包含目标集号的剧集条目
                matched_anime = animes[0]
                ep_obj = None
                for cand in animes[:5]:
                    eps = cand.get("episodes") or []
                    if not eps:
                        continue
                    for e in eps:
                        ep_t = str(e.get("episodeTitle") or "")
                        if re.search(rf"(?:^|[^\d])0*{ep_num}(?:[^\d]|$)", ep_t):
                            matched_anime = cand
                            ep_obj = e
                            break
                    if ep_obj:
                        break
                    if len(eps) >= ep_num:
                        matched_anime = cand
                        ep_obj = eps[ep_num - 1]
                        break
                if ep_obj is None and (animes[0].get("episodes") or []):
                    ep_obj = animes[0]["episodes"][0]

                if ep_obj:
                    ep_id = ep_obj.get("episodeId")
                    c_path = f"/api/v2/comment/{ep_id}"
                    c_headers = dict(headers)
                    if dandan_app_id and dandan_app_secret:
                        ts2 = str(int(time.time()))
                        raw_sig2 = f"{dandan_app_id}{ts2}{c_path}{dandan_app_secret}".encode("utf-8")
                        c_headers["X-Timestamp"] = ts2
                        c_headers["X-Signature"] = base64.b64encode(hashlib.sha256(raw_sig2).digest()).decode("ascii")
                    comment_url = f"{api_root}{c_path}?withRelated=true&chConvert=1&format=json"
                    with urllib.request.urlopen(urllib.request.Request(comment_url, headers=c_headers), timeout=timeout) as cresp:
                        cdata = json.loads(cresp.read().decode("utf-8", "ignore"))
                    raw_comments = cdata.get("comments") or []
                    canvas_list = parse_dandan_comments_for_canvas(raw_comments)
                    if canvas_list:
                        xml_written = ""
                        if save_xml_path:
                            os.makedirs(os.path.dirname(save_xml_path), exist_ok=True)
                            with open(save_xml_path, "w", encoding="utf-8") as xf:
                                xf.write(convert_dandan_comments_to_bilibili_xml(raw_comments))
                            xml_written = save_xml_path
                        return {
                            "ok": True,
                            "matched": True,
                            "source": "dandanplay_multi",
                            "anime_title": matched_anime.get("animeTitle", kw),
                            "episode_title": ep_obj.get("episodeTitle", ""),
                            "episode_id": ep_id,
                            "count": len(canvas_list),
                            "xml_saved": xml_written,
                            "comments": canvas_list[:3000],
                        }
        except Exception:
            pass

    # 引擎 B：零配置免密钥直拉 Bilibili 正版影视/番剧/长视频弹幕池
    return _fetch_bilibili_danmaku_fallback(kw, ep_num, save_xml_path=save_xml_path, timeout=timeout)


EMBY_WEB_INJECT_SNIPPET = """
<!-- 115-Media-Hub-Pro: Bilibili-Grade Zero-Overlap Auto Danmaku & External Player Launcher -->
<script>
(function(){
  if (window.__MH_PRO_INJECTED__) return;
  window.__MH_PRO_INJECTED__ = true;

  const clamp = (v, lo, hi, fb) => { const n = Number(v); return Number.isFinite(n) ? Math.min(hi, Math.max(lo, n)) : fb; };
  let dmEnabled = (localStorage.getItem('mh_dm_enabled') !== '0');
  let dmFontSize = clamp(localStorage.getItem('mh_dm_fontsize'), 12, 56, 24);
  let dmOpacityPct = clamp(localStorage.getItem('mh_dm_opacity_pct'), 10, 100, 85);
  let dmDuration = clamp(localStorage.getItem('mh_dm_duration'), 5, 16, 10);
  let dmAreaPct = clamp(localStorage.getItem('mh_dm_area_pct'), 25, 100, 55);
  let dmNoOverlap = (localStorage.getItem('mh_dm_no_overlap') !== '0');

  let dmComments = [], dmCursor = 0, lastAutoKey = '', lastAutoAt = 0;
  let lastPlayedItemId = '', lastEmbyToken = '', lastVideoTime = -1;
  let tracks = [];
  const recentTexts = new Map();
  const measureCtx = document.createElement('canvas').getContext('2d');

  function measureDanmuWidth(text) {
    try {
      measureCtx.font = '700 ' + dmFontSize + 'px "PingFang SC","Microsoft YaHei",system-ui,sans-serif';
      return Math.ceil(measureCtx.measureText(String(text || '')).width) + 12;
    } catch (e) {
      return Math.ceil(String(text || '').length * dmFontSize * 1.05);
    }
  }

  function captureFromUrl(u) {
    try {
      const s = String(u || '');
      const mi = s.match(/\\/Items\\/([A-Za-z0-9_-]+)\\/PlaybackInfo/i) || s.match(/\\/(?:Videos|videos)\\/([A-Za-z0-9_-]+)\\//);
      if (mi) lastPlayedItemId = mi[1];
      const mt = s.match(/[?&](?:api_key|X-Emby-Token)=([^&#]+)/i);
      if (mt) lastEmbyToken = decodeURIComponent(mt[1]);
    } catch (e) {}
  }

  try {
    const _origFetch = window.fetch;
    if (typeof _origFetch === 'function') {
      window.fetch = function(input, init) {
        captureFromUrl(typeof input === 'string' ? input : (input && input.url));
        return _origFetch.apply(this, arguments);
      };
    }
    const _origOpen = XMLHttpRequest.prototype.open;
    XMLHttpRequest.prototype.open = function(method, url) {
      captureFromUrl(url);
      return _origOpen.apply(this, arguments);
    };
  } catch (e) {}

  function getEmbyToken(v) {
    if (lastEmbyToken) return lastEmbyToken;
    try {
      if (v && v.currentSrc) {
        const u = new URL(v.currentSrc, window.location.href);
        const qk = u.searchParams.get('api_key') || u.searchParams.get('X-Emby-Token');
        if (qk) return qk;
      }
    } catch (e) {}
    try {
      if (window.ApiClient && typeof window.ApiClient.accessToken === 'function') {
        const tk = window.ApiClient.accessToken();
        if (tk) return tk;
      }
    } catch (e) {}
    try {
      const creds = JSON.parse(localStorage.getItem('servercredentials3') || '{}');
      const srvs = creds.Servers || [];
      for (const s of srvs) { if (s && s.AccessToken) return s.AccessToken; }
    } catch (e) {}
    return '';
  }

  function extractPlayingItemId(v) {
    const src = (v && (v.currentSrc || v.src)) || '';
    const m1 = src.match(/\\/(?:Videos|Items)\\/([A-Za-z0-9_-]+)\\//i);
    if (m1) return m1[1];
    const m2 = src.match(/[?&]MediaSourceId=(?:mediasource_)?([A-Za-z0-9_-]+)/i);
    if (m2) return m2[1];
    if (lastPlayedItemId) return lastPlayedItemId;
    const h = window.location.hash || '';
    const m3 = h.match(/[?&]id=([A-Za-z0-9_-]+)/i);
    return m3 ? m3[1] : '';
  }

  function clearActiveDanmu() {
    document.querySelectorAll('.mh-dm-item').forEach(el => el.remove());
    tracks = [];
    recentTexts.clear();
  }

  function applyLiveStyles() {
    const op = (dmOpacityPct / 100).toFixed(2);
    document.querySelectorAll('.mh-dm-item').forEach(el => {
      el.style.fontSize = dmFontSize + 'px';
      el.style.opacity = op;
    });
  }

  function saveSettings() {
    localStorage.setItem('mh_dm_enabled', dmEnabled ? '1' : '0');
    localStorage.setItem('mh_dm_fontsize', String(dmFontSize));
    localStorage.setItem('mh_dm_opacity_pct', String(dmOpacityPct));
    localStorage.setItem('mh_dm_duration', String(dmDuration));
    localStorage.setItem('mh_dm_area_pct', String(dmAreaPct));
    localStorage.setItem('mh_dm_no_overlap', dmNoOverlap ? '1' : '0');
    applyLiveStyles();
  }

  function updateToggleUI() {
    const btn = document.getElementById('mh-dm-toggle');
    if (!btn) return;
    const cnt = dmComments.length ? (' (' + dmComments.length + ')') : '';
    btn.textContent = dmEnabled ? ('💬 弹幕: 开' + cnt) : '💬 弹幕: 关';
    btn.style.background = dmEnabled ? '#0284c7' : '#475569';
  }

  function syncPanelInputs() {
    const setV = (id, val) => { const el = document.getElementById(id); if (el) el.value = String(val); };
    setV('mh-dm-size-range', dmFontSize);
    setV('mh-dm-size-num', dmFontSize);
    setV('mh-dm-op-range', dmOpacityPct);
    setV('mh-dm-op-num', dmOpacityPct);
    setV('mh-dm-dur-range', dmDuration);
    setV('mh-dm-dur-num', dmDuration);
    const noOv = document.getElementById('mh-dm-no-overlap');
    if (noOv) noOv.checked = dmNoOverlap;
    document.querySelectorAll('.mh-dm-area-btn').forEach(b => {
      const active = Number(b.dataset.area) === dmAreaPct;
      b.style.background = active ? '#0284c7' : '#1e293b';
      b.style.borderColor = active ? '#38bdf8' : '#475569';
    });
  }

  function allocateTrack(textWidth, wallMs) {
    const screenW = Math.max(360, window.innerWidth || 1280);
    const screenH = Math.max(300, window.innerHeight || 720);
    const topMargin = 54;
    const usableH = Math.max(120, Math.floor((screenH - topMargin - 72) * (dmAreaPct / 100)));
    const rowH = Math.ceil(dmFontSize * 1.45);
    const maxTracks = Math.max(3, Math.floor(usableH / rowH));
    const speedNew = (screenW + textWidth + 60) / dmDuration; // px/sec
    const minGapPx = Math.max(48, Math.round(dmFontSize * 2.0));

    for (let i = 0; i < maxTracks; i++) {
      const prev = tracks[i];
      if (!prev) {
        tracks[i] = { startWall: wallMs, width: textWidth, speed: speedNew, duration: dmDuration };
        return { track: i, topPx: topMargin + i * rowH, totalDist: screenW + textWidth + 60 };
      }
      const elapsedSec = (wallMs - prev.startWall) / 1000;
      if (elapsedSec >= prev.duration) {
        tracks[i] = { startWall: wallMs, width: textWidth, speed: speedNew, duration: dmDuration };
        return { track: i, topPx: topMargin + i * rowH, totalDist: screenW + textWidth + 60 };
      }
      const prevTravel = prev.speed * elapsedSec;
      // 1) 前一条弹幕尾部必须已完全进入屏幕且留出安全间距
      if (prevTravel < prev.width + minGapPx) continue;
      // 2) 若新弹幕更快，确保在前一条离开左边缘前绝对不会追尾相撞
      if (speedNew > prev.speed) {
        const remainSec = Math.max(0, prev.duration - elapsedSec);
        const catchupDist = speedNew * remainSec;
        if (catchupDist > screenW - 36) continue;
      }
      tracks[i] = { startWall: wallMs, width: textWidth, speed: speedNew, duration: dmDuration };
      return { track: i, topPx: topMargin + i * rowH, totalDist: screenW + textWidth + 60 };
    }
    if (!dmNoOverlap) {
      let best = 0;
      for (let i = 1; i < maxTracks; i++) {
        if ((tracks[i]?.startWall || 0) < (tracks[best]?.startWall || 0)) best = i;
      }
      tracks[best] = { startWall: wallMs, width: textWidth, speed: speedNew, duration: dmDuration };
      return { track: best, topPx: topMargin + best * rowH, totalDist: screenW + textWidth + 60 };
    }
    return null; // 严格防重叠模式下，瞬间爆屏溢出的多余弹幕优雅丢弃，绝不重叠糊成一团
  }

  async function autoFetchDanmu(v) {
    const itemId = extractPlayingItemId(v);
    const tk = getEmbyToken(v);
    const docTitle = (document.title || '').replace(/\\s*-\\s*Emby.*$/i, '').trim();
    const key = itemId || docTitle;
    const now = Date.now();
    if (!key || (key === lastAutoKey && now - lastAutoAt < 15000)) return;
    lastAutoKey = key;
    lastAutoAt = now;
    try {
      let url = '';
      if (itemId) {
        url = '/api/pro/danmu/auto-by-emby-item?item_id=' + encodeURIComponent(itemId) + (tk ? ('&api_key=' + encodeURIComponent(tk)) : '');
      } else if (docTitle) {
        url = '/api/pro/danmu/public-fetch?title=' + encodeURIComponent(docTitle) + '&episode=1' + (tk ? ('&api_key=' + encodeURIComponent(tk)) : '');
      }
      if (!url) return;
      const r = await fetch(url).then(x => x.json());
      if (r && r.ok && Array.isArray(r.comments) && r.comments.length) {
        dmComments = r.comments;
        dmCursor = 0;
        clearActiveDanmu();
        updateToggleUI();
      }
    } catch (e) {}
  }

  function createToolbar() {
    if (document.getElementById('mh-pro-extbar')) return;

    const panel = document.createElement('div');
    panel.id = 'mh-dm-panel';
    panel.style.cssText = 'position:fixed;right:18px;bottom:124px;z-index:100000;display:none;width:300px;background:rgba(15,23,42,.95);backdrop-filter:blur(12px);padding:14px 16px;border-radius:16px;border:1px solid rgba(56,189,248,.4);font:12px system-ui;color:#f1f5f9;box-shadow:0 16px 40px rgba(0,0,0,.65)';
    panel.innerHTML = `
      <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:10px;font-weight:700;font-size:13px;color:#38bdf8">
        <span>⚙️ 弹幕显示设置（B站同款）</span>
        <button id="mh-dm-reset" style="background:#334155;border:0;color:#cbd5e1;padding:2px 8px;border-radius:8px;cursor:pointer;font-size:11px">恢复默认</button>
      </div>
      <div style="display:grid;gap:10px">
        <div>
          <div style="display:flex;justify-content:space-between;margin-bottom:4px"><span>弹幕字号 (12~56 px)</span></div>
          <div style="display:flex;gap:8px;align-items:center">
            <input id="mh-dm-size-range" type="range" min="12" max="56" step="1" style="flex:1;accent-color:#38bdf8;cursor:pointer">
            <input id="mh-dm-size-num" type="number" min="12" max="56" style="width:54px;background:#0f172a;border:1px solid #475569;color:#fff;border-radius:6px;padding:3px 6px;text-align:center">
          </div>
        </div>
        <div>
          <div style="display:flex;justify-content:space-between;margin-bottom:4px"><span>不透明度 (10~100 %)</span></div>
          <div style="display:flex;gap:8px;align-items:center">
            <input id="mh-dm-op-range" type="range" min="10" max="100" step="1" style="flex:1;accent-color:#38bdf8;cursor:pointer">
            <input id="mh-dm-op-num" type="number" min="10" max="100" style="width:54px;background:#0f172a;border:1px solid #475569;color:#fff;border-radius:6px;padding:3px 6px;text-align:center">
          </div>
        </div>
        <div>
          <div style="display:flex;justify-content:space-between;margin-bottom:4px"><span>滚动时长 (5快 ~ 16慢 秒)</span></div>
          <div style="display:flex;gap:8px;align-items:center">
            <input id="mh-dm-dur-range" type="range" min="5" max="16" step="1" style="flex:1;accent-color:#38bdf8;cursor:pointer">
            <input id="mh-dm-dur-num" type="number" min="5" max="16" style="width:54px;background:#0f172a;border:1px solid #475569;color:#fff;border-radius:6px;padding:3px 6px;text-align:center">
          </div>
        </div>
        <div>
          <div style="margin-bottom:5px">显示区域（避开底部字幕）</div>
          <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:6px">
            <button type="button" class="mh-dm-area-btn" data-area="25" style="padding:4px 0;border-radius:8px;border:1px solid #475569;color:#fff;cursor:pointer">1/4屏</button>
            <button type="button" class="mh-dm-area-btn" data-area="55" style="padding:4px 0;border-radius:8px;border:1px solid #475569;color:#fff;cursor:pointer">半屏</button>
            <button type="button" class="mh-dm-area-btn" data-area="75" style="padding:4px 0;border-radius:8px;border:1px solid #475569;color:#fff;cursor:pointer">3/4屏</button>
            <button type="button" class="mh-dm-area-btn" data-area="100" style="padding:4px 0;border-radius:8px;border:1px solid #475569;color:#fff;cursor:pointer">全屏</button>
          </div>
        </div>
        <label style="display:flex;align-items:center;justify-content:space-between;cursor:pointer;padding-top:2px;border-top:1px solid #334155">
          <span>🛡️ 严格防重叠（杜绝文字堆叠）</span>
          <input id="mh-dm-no-overlap" type="checkbox" style="width:16px;height:16px;accent-color:#38bdf8;cursor:pointer">
        </label>
      </div>
    `;
    document.body.appendChild(panel);

    const bindPair = (rangeId, numId, lo, hi, setter) => {
      const rEl = document.getElementById(rangeId);
      const nEl = document.getElementById(numId);
      rEl.oninput = () => { const v = clamp(rEl.value, lo, hi, lo); nEl.value = String(v); setter(v); saveSettings(); };
      nEl.oninput = () => { if (nEl.value === '') return; const v = clamp(nEl.value, lo, hi, lo); rEl.value = String(v); setter(v); saveSettings(); };
      nEl.onblur = () => { const v = clamp(nEl.value, lo, hi, lo); nEl.value = String(v); rEl.value = String(v); setter(v); saveSettings(); };
    };
    bindPair('mh-dm-size-range', 'mh-dm-size-num', 12, 56, v => { dmFontSize = v; });
    bindPair('mh-dm-op-range', 'mh-dm-op-num', 10, 100, v => { dmOpacityPct = v; });
    bindPair('mh-dm-dur-range', 'mh-dm-dur-num', 5, 16, v => { dmDuration = v; });

    panel.querySelectorAll('.mh-dm-area-btn').forEach(btn => {
      btn.onclick = () => { dmAreaPct = Number(btn.dataset.area || 55); syncPanelInputs(); saveSettings(); };
    });
    document.getElementById('mh-dm-no-overlap').onchange = function() { dmNoOverlap = !!this.checked; saveSettings(); };
    document.getElementById('mh-dm-reset').onclick = () => {
      dmFontSize = 24; dmOpacityPct = 85; dmDuration = 10; dmAreaPct = 55; dmNoOverlap = true;
      syncPanelInputs(); saveSettings();
    };
    syncPanelInputs();

    const bar = document.createElement('div');
    bar.id = 'mh-pro-extbar';
    bar.style.cssText = 'position:fixed;right:18px;bottom:76px;z-index:99999;display:flex;gap:6px;align-items:center;background:rgba(15,23,42,.84);backdrop-filter:blur(8px);padding:6px 10px;border-radius:999px;border:1px solid rgba(56,189,248,.35);font:12px system-ui;color:#f8fafc;box-shadow:0 8px 24px rgba(0,0,0,.45);opacity:.45;transition:opacity .25s';
    bar.onmouseenter = () => { bar.style.opacity = '1'; };
    bar.onmouseleave = () => { if (panel.style.display === 'none') bar.style.opacity = '.45'; };
    bar.innerHTML = `
      <button id="mh-dm-toggle" style="background:#0284c7;border:0;color:#fff;padding:4px 10px;border-radius:99px;cursor:pointer;font-weight:700">💬 弹幕: 开</button>
      <button id="mh-dm-cfg" style="background:#334155;border:0;color:#e2e8f0;padding:4px 9px;border-radius:99px;cursor:pointer">⚙️ 设置</button>
      <button id="mh-dm-load" style="background:#334155;border:0;color:#fff;padding:4px 9px;border-radius:99px;cursor:pointer">换源</button>
      <button data-scheme="potplayer://" class="mh-ext-play" style="background:#1e293b;border:1px solid #475569;color:#e2e8f0;padding:4px 8px;border-radius:99px;cursor:pointer">PotPlayer</button>
      <button data-scheme="iina://weblink?url=" class="mh-ext-play" style="background:#1e293b;border:1px solid #475569;color:#e2e8f0;padding:4px 8px;border-radius:99px;cursor:pointer">IINA</button>
      <button data-scheme="infuse://x-callback-url/play?url=" class="mh-ext-play" style="background:#1e293b;border:1px solid #475569;color:#e2e8f0;padding:4px 8px;border-radius:99px;cursor:pointer">Infuse</button>
    `;
    document.body.appendChild(bar);
    updateToggleUI();

    document.getElementById('mh-dm-toggle').onclick = function() {
      dmEnabled = !dmEnabled;
      if (!dmEnabled) clearActiveDanmu();
      saveSettings();
      updateToggleUI();
    };
    document.getElementById('mh-dm-cfg').onclick = function() {
      const show = panel.style.display === 'none';
      panel.style.display = show ? 'block' : 'none';
      bar.style.opacity = show ? '1' : '.45';
      if (show) syncPanelInputs();
    };
    document.getElementById('mh-dm-load').onclick = async function() {
      const v = document.querySelector('video');
      const tk = getEmbyToken(v);
      const kw = prompt('输入剧名与集号匹配全网弹幕（格式：剧名 集号，如 庆余年 1）：', document.title.replace(/ - Emby.*$/i, ''));
      if (!kw) return;
      const parts = kw.trim().split(/\\s+/);
      const ep = /^\\d+$/.test(parts[parts.length - 1]) ? parts.pop() : '1';
      const title = parts.join(' ') || kw;
      const r = await fetch('/api/pro/danmu/public-fetch?title=' + encodeURIComponent(title) + '&episode=' + encodeURIComponent(ep) + (tk ? ('&api_key=' + encodeURIComponent(tk)) : '')).then(x => x.json());
      if (r.ok && r.comments) { dmComments = r.comments; dmCursor = 0; clearActiveDanmu(); updateToggleUI(); }
    };
    bar.querySelectorAll('.mh-ext-play').forEach(btn => {
      btn.onclick = function() {
        const v = document.querySelector('video');
        if (!v || !v.currentSrc) { alert('请先点开视频进入播放界面再唤起外置播放器'); return; }
        const sc = this.getAttribute('data-scheme');
        window.location.href = sc.includes('?url=') ? (sc + encodeURIComponent(v.currentSrc)) : (sc + v.currentSrc);
      };
    });
  }

  setInterval(() => {
    const v = document.querySelector('video');
    const bar = document.getElementById('mh-pro-extbar');
    const panel = document.getElementById('mh-dm-panel');
    if (v) {
      createToolbar();
      if (v.currentSrc || v.src) autoFetchDanmu(v);
    } else {
      lastAutoKey = '';
      lastVideoTime = -1;
      dmComments = [];
      clearActiveDanmu();
      if (panel) panel.style.display = 'none';
    }
    if (bar) bar.style.display = v ? 'flex' : 'none';
    if (!v || !dmEnabled || !dmComments.length || v.paused) return;

    const now = v.currentTime;
    const wall = Date.now();
    // 拖拽进度条跳播时立即清屏并重定位游标
    if (lastVideoTime >= 0 && Math.abs(now - lastVideoTime) > 3.0) {
      clearActiveDanmu();
      dmCursor = 0;
    }
    lastVideoTime = now;
    if (dmCursor > 0 && dmComments[dmCursor - 1] && now < dmComments[dmCursor - 1].time - 2.0) dmCursor = 0;
    while (dmCursor < dmComments.length && dmComments[dmCursor].time < now - 1.2) dmCursor++;

    while (dmCursor < dmComments.length && dmComments[dmCursor].time <= now + 0.25) {
      const c = dmComments[dmCursor++];
      const txt = String(c.text || '').trim();
      if (!txt) continue;
      const dedupKey = txt.replace(/[\\s\\u200a\\u200b,.!?，。！？~～]+/g, '').toLowerCase();
      const prevSeen = recentTexts.get(dedupKey);
      if (prevSeen && (wall - prevSeen) < 6000) continue;
      recentTexts.set(dedupKey, wall);
      if (recentTexts.size > 400) {
        const cutoff = wall - 8000;
        for (const [k, ts] of recentTexts.entries()) { if (ts < cutoff) recentTexts.delete(k); }
      }

      const textW = measureDanmuWidth(txt);
      const slot = allocateTrack(textW, wall);
      if (!slot) continue;

      const el = document.createElement('div');
      el.className = 'mh-dm-item';
      el.textContent = txt;
      const op = (dmOpacityPct / 100).toFixed(2);
      el.style.cssText = 'position:fixed;left:100vw;top:' + slot.topPx + 'px;z-index:99998;pointer-events:none;white-space:nowrap;font-weight:700;font-family:"PingFang SC","Microsoft YaHei",system-ui,sans-serif;font-size:' + dmFontSize + 'px;line-height:1.25;opacity:' + op + ';color:' + (c.color || '#ffffff') + ';text-shadow:1px 1px 2px rgba(0,0,0,.92),0 0 4px rgba(0,0,0,.75);will-change:transform;transition:transform ' + dmDuration + 's linear';
      document.body.appendChild(el);
      requestAnimationFrame(() => { el.style.transform = 'translateX(-' + slot.totalDist + 'px)'; });
      setTimeout(() => el.remove(), dmDuration * 1000 + 300);
    }
  }, 220);
})();
</script>
"""


def inject_emby_web_enhancements(html_content: str) -> str:
    """向 Emby Web `index.html` 注入弹幕图层与外部播放器唤起悬浮条。"""
    raw = str(html_content or "")
    if "__MH_PRO_INJECTED__" in raw:
        return raw
    if "</body>" in raw:
        return raw.replace("</body>", EMBY_WEB_INJECT_SNIPPET + "\n</body>", 1)
    return raw + EMBY_WEB_INJECT_SNIPPET
