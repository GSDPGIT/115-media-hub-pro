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
    out.sort(key=lambda x: x["time"])
    return out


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
    out.sort(key=lambda x: x["time"])
    return out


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


def fetch_dandanplay_danmaku(
    anime_title: str,
    episode: Optional[int] = None,
    save_xml_path: str = "",
    danmu_api_base: str = "",
    dandan_app_id: str = "",
    dandan_app_secret: str = "",
    timeout: int = 12,
) -> Dict[str, Any]:
    """按剧名与集号检索并拉取全网聚合弹幕（支持自定义 Danmu API / 弹弹Play 签名接口 + B站零配置原生免密钥直拉双引擎）。"""
    kw = str(anime_title or "").strip()
    if not kw:
        raise ValueError("剧名/片名不能为空")
    ep_num = max(1, int(episode or 1))

    # 引擎 A：若配置了自建多源弹幕网关 (如 logvar/danmu_api) 或弹弹Play 开放平台 AppId/Secret，优先调用全网五站聚合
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
            if animes and (animes[0].get("episodes") or []):
                matched_anime = animes[0]
                ep_obj = matched_anime["episodes"][0]
                ep_id = ep_obj.get("episodeId")
                c_path = f"/api/v2/comment/{ep_id}"
                c_headers = dict(headers)
                if dandan_app_id and dandan_app_secret:
                    ts2 = str(int(time.time()))
                    raw_sig2 = f"{dandan_app_id}{ts2}{c_path}{dandan_app_secret}".encode("utf-8")
                    c_headers["X-Timestamp"] = ts2
                    c_headers["X-Signature"] = base64.b64encode(hashlib.sha256(raw_sig2).digest()).decode("ascii")
                comment_url = f"{api_root}{c_path}?withRelated=true&chConvert=1"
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
<!-- 115-Media-Hub-Pro: Danmaku & External Player Launcher -->
<script>
(function(){
  if (window.__MH_PRO_INJECTED__) return;
  window.__MH_PRO_INJECTED__ = true;
  let dmEnabled = true, dmComments = [], dmCursor = 0;

  function createToolbar() {
    if (document.getElementById('mh-pro-extbar')) return;
    const bar = document.createElement('div');
    bar.id = 'mh-pro-extbar';
    bar.style.cssText = 'position:fixed;right:18px;bottom:76px;z-index:99999;display:flex;gap:8px;background:rgba(15,23,42,.86);backdrop-filter:blur(8px);padding:7px 12px;border-radius:999px;border:1px solid rgba(56,189,248,.35);font:12px system-ui;color:#f8fafc;box-shadow:0 8px 24px rgba(0,0,0,.45)';
    bar.innerHTML = `
      <button id="mh-dm-toggle" style="background:#0284c7;border:0;color:#fff;padding:4px 10px;border-radius:99px;cursor:pointer;font-weight:700">💬 弹幕: 开</button>
      <button id="mh-dm-load" style="background:#334155;border:0;color:#fff;padding:4px 10px;border-radius:99px;cursor:pointer">匹配弹幕</button>
      <button data-scheme="potplayer://" class="mh-ext-play" style="background:#1e293b;border:1px solid #475569;color:#e2e8f0;padding:4px 9px;border-radius:99px;cursor:pointer">PotPlayer</button>
      <button data-scheme="iina://weblink?url=" class="mh-ext-play" style="background:#1e293b;border:1px solid #475569;color:#e2e8f0;padding:4px 9px;border-radius:99px;cursor:pointer">IINA</button>
      <button data-scheme="infuse://x-callback-url/play?url=" class="mh-ext-play" style="background:#1e293b;border:1px solid #475569;color:#e2e8f0;padding:4px 9px;border-radius:99px;cursor:pointer">Infuse</button>
    `;
    document.body.appendChild(bar);
    document.getElementById('mh-dm-toggle').onclick = function() {
      dmEnabled = !dmEnabled;
      this.textContent = dmEnabled ? '💬 弹幕: 开' : '💬 弹幕: 关';
    };
    document.getElementById('mh-dm-load').onclick = async function() {
      const kw = prompt('输入剧名与集号匹配全网弹幕（格式：剧名 集号，如 庆余年 1）：', document.title.replace(/ - Emby.*$/i, ''));
      if (!kw) return;
      const parts = kw.trim().split(/\\s+/);
      const ep = /^\\d+$/.test(parts[parts.length - 1]) ? parts.pop() : '1';
      const title = parts.join(' ') || kw;
      const r = await fetch('/api/pro/danmu/public-fetch?title=' + encodeURIComponent(title) + '&episode=' + encodeURIComponent(ep)).then(x => x.json());
      if (r.ok && r.comments) { dmComments = r.comments; dmCursor = 0; alert('已加载 ' + r.count + ' 条全网弹幕！'); }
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
    if (v) createToolbar();
    const bar = document.getElementById('mh-pro-extbar');
    if (bar) bar.style.display = v ? 'flex' : 'none';
    if (!v || !dmEnabled || !dmComments.length || v.paused) return;
    const now = v.currentTime;
    if (dmCursor > 0 && dmComments[dmCursor - 1] && now < dmComments[dmCursor - 1].time - 2.0) dmCursor = 0;
    while (dmCursor < dmComments.length && dmComments[dmCursor].time < now - 1.5) dmCursor++;
    while (dmCursor < dmComments.length && dmComments[dmCursor].time <= now + 0.25) {
      const c = dmComments[dmCursor++];
      const el = document.createElement('div');
      el.textContent = c.text;
      el.style.cssText = 'position:fixed;left:100vw;top:' + (8 + Math.random()*55) + 'vh;z-index:99998;pointer-events:none;white-space:nowrap;font:bold 22px system-ui;color:' + (c.color||'#fff') + ';text-shadow:1px 1px 3px #000;transition:transform 9s linear';
      document.body.appendChild(el);
      requestAnimationFrame(() => { el.style.transform = 'translateX(-140vw)'; });
      setTimeout(() => el.remove(), 9200);
    }
  }, 250);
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
