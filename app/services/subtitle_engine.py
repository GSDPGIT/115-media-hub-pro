"""全网中文字幕自动补齐、时间轴校准与 AI 大模型双语精翻引擎 (Subtitle Finder & LLM Translator — 对标 ChineseSubFinder / Subtrans).

核心功能：
1. 缺中字巡检 (`scan_missing_chinese_subtitles`)：扫描本地 `.strm` 目录，结合外挂 `.srt/.ass` 与 `pro_strm_mediainfo` 内封字幕记录找出缺中字影片；
2. 在线中文字幕检索下载 (`search_and_download_subtitle`)：对接伪射手网 (Assrt API) 检索简繁/双语字幕并自动重命名落地至 `.strm` 同目录；
3. AI 大模型双语精翻 (`translate_srt_with_llm`)：对仅有英文字幕的冷门生肉，调用 OpenAI 兼容大模型按上下文分块精翻为「上中下英」双语 `.srt` / `.ass`；
4. 毫秒级时间轴偏移校准 (`shift_srt_timestamps`)：一键修复外挂字幕快慢不同步问题。
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple


_SRT_TIME_RE = re.compile(
    r"(\d{2}):(\d{2}):(\d{2})[,.](\d{3})\s*-->\s*(\d{2}):(\d{2}):(\d{2})[,.](\d{3})"
)
_SUB_EXTS = (".srt", ".ass", ".ssa", ".vtt", ".sup")
_CN_SUB_NAME_RE = re.compile(r"(?:\.(?:zh|chs|cht|sc|tc|cn|zh-cn|zh-hans|zh-tw|bilingual|中字|简|繁))(?:[._-]|$)", re.I)
_NON_CN_SUB_NAME_RE = re.compile(
    r"(?:\.(?:en|eng|english|ja|jp|jpn|ko|kor|fr|fra|de|deu|es|spa|ru|rus|ar|pt|it|vi|th))(?:[._-]|$)",
    re.I,
)
_CJK_CHAR_RE = re.compile(r"[\u4e00-\u9fff]")


def _is_chinese_sidecar_subtitle(sub_full_path: str, sub_filename_lower: str) -> bool:
    """精确判定同目录外挂字幕是否为中文字幕，杜绝 `.en.srt`/纯英文字幕误判 (P2-08)。"""
    if _CN_SUB_NAME_RE.search(sub_filename_lower):
        return True
    if _NON_CN_SUB_NAME_RE.search(sub_filename_lower):
        return False
    # 无语言标记的裸 `.srt/.ass/.vtt`：抽样读取前 4KB 文本，仅当实际包含中文字符才判定为中文字幕
    if sub_filename_lower.endswith((".srt", ".ass", ".ssa", ".vtt")):
        try:
            with open(sub_full_path, "rb") as sf:
                sample = sf.read(4096)
            for enc in ("utf-8", "utf-16", "gb18030"):
                try:
                    txt = sample.decode(enc)
                    if _CJK_CHAR_RE.search(txt):
                        return True
                    break
                except UnicodeDecodeError:
                    continue
        except OSError:
            return False
    return False


def _ts_to_ms(h: int, m: int, s: int, ms: int) -> int:
    return ((h * 3600 + m * 60 + s) * 1000) + ms


def _ms_to_ts(total_ms: int) -> str:
    clamped = max(0, int(total_ms))
    ms = clamped % 1000
    sec_all = clamped // 1000
    s = sec_all % 60
    min_all = sec_all // 60
    m = min_all % 60
    h = min_all // 60
    return f"{h:02d}:{m:02d}:{s:02d},{ms:03d}"


def shift_srt_timestamps(srt_text: str, offset_ms: int) -> str:
    """将标准 `.srt` 字幕的全部起止时间轴整体平移 `offset_ms` 毫秒（正数延后，负数提前）。"""
    delta = int(offset_ms or 0)
    if delta == 0:
        return srt_text

    def _repl(match: re.Match[str]) -> str:
        vals = [int(g) for g in match.groups()]
        t1 = _ts_to_ms(vals[0], vals[1], vals[2], vals[3]) + delta
        t2 = _ts_to_ms(vals[4], vals[5], vals[6], vals[7]) + delta
        if t2 < t1:
            t2 = t1 + 500
        return f"{_ms_to_ts(t1)} --> {_ms_to_ts(t2)}"

    return _SRT_TIME_RE.sub(_repl, str(srt_text or ""))


def parse_srt_blocks(srt_text: str) -> List[Dict[str, str]]:
    blocks: List[Dict[str, str]] = []
    raw_chunks = re.split(r"\r?\n\r?\n+", str(srt_text or "").strip())
    for chunk in raw_chunks:
        lines = [ln.strip("\r") for ln in chunk.splitlines() if ln.strip()]
        if len(lines) < 2:
            continue
        time_idx = 1 if _SRT_TIME_RE.search(lines[1]) else (0 if _SRT_TIME_RE.search(lines[0]) else -1)
        if time_idx < 0:
            continue
        idx_str = lines[0] if time_idx == 1 else str(len(blocks) + 1)
        time_line = lines[time_idx]
        dialogue = "\n".join(lines[time_idx + 1:]).strip()
        if dialogue:
            blocks.append({"index": idx_str, "timeline": time_line, "text": dialogue})
    return blocks


def scan_missing_chinese_subtitles(strm_root: str, db_path: str = "", limit: int = 100) -> Dict[str, Any]:
    """巡检本地 `.strm` 库中既无同目录外挂中文字幕、亦无已知内封中文字幕的条目。"""
    if not os.path.isdir(strm_root):
        return {"ok": False, "msg": f"目录不存在: {strm_root}", "missing_count": 0, "items": []}

    embedded_cn_set = set()
    if db_path and os.path.isfile(db_path):
        try:
            conn = sqlite3.connect(db_path, timeout=10)
            try:
                rows = conn.execute("SELECT strm_rel_path FROM pro_strm_mediainfo WHERE has_chinese_sub = 1").fetchall()
                embedded_cn_set = {r[0] for r in rows}
            finally:
                conn.close()
        except Exception:
            pass

    missing: List[Dict[str, str]] = []
    scanned = 0
    for root, _dirs, files in os.walk(strm_root):
        sub_files = [(f, f.lower()) for f in files if f.lower().endswith(_SUB_EXTS)]
        for fn in files:
            if not fn.lower().endswith(".strm"):
                continue
            scanned += 1
            stem = os.path.splitext(fn)[0]
            stem_low = stem.lower()
            full_p = os.path.join(root, fn)
            rel_p = os.path.relpath(full_p, strm_root).replace("\\", "/")
            if rel_p in embedded_cn_set:
                continue
            # 文件名已显式标明中字/国配
            if re.search(r"(?:中字|简繁|双语|特效字幕|国粤|国配)", fn, re.I):
                continue
            has_sidecar = any(
                sf_low.startswith(stem_low)
                and (len(sf_low) == len(stem_low) + 4 or sf_low[len(stem_low) : len(stem_low) + 1] in (".", "_", "-", " "))
                and _is_chinese_sidecar_subtitle(os.path.join(root, sf_raw), sf_low)
                for sf_raw, sf_low in sub_files
            )
            if not has_sidecar:
                if len(missing) < max(1, min(500, int(limit))):
                    missing.append({"rel_path": rel_p, "name": stem, "dir": root})

    return {
        "ok": True,
        "scanned_strm_count": scanned,
        "missing_count": len(missing),
        "items": missing,
    }


def search_assrt_subtitles(keyword: str, assrt_token: str, count: int = 10, timeout: int = 12) -> List[Dict[str, Any]]:
    """通过伪射手网 (Assrt) 官方开放 API 搜索中文字幕列表。"""
    token = str(assrt_token or "").strip()
    kw = str(keyword or "").strip()
    if not token or not kw:
        return []
    qs = urllib.parse.urlencode({"token": token, "q": kw, "cnt": max(1, min(15, int(count))), "no_muxer": 1})
    req = urllib.request.Request(f"https://api.assrt.net/v1/sub/search?{qs}", headers={"User-Agent": "115-Media-Hub-Pro/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8", "ignore"))
    subs = ((data.get("sub") or {}).get("subs")) or []
    out: List[Dict[str, Any]] = []
    for s in subs:
        out.append({
            "id": s.get("id"),
            "native_name": str(s.get("native_name") or s.get("videoname") or ""),
            "subtype": str(s.get("subtype") or ""),
            "lang": ((s.get("lang") or {}).get("desc")) or "简繁中字",
            "vote_score": s.get("vote_score", 0),
        })
    return out


def translate_srt_with_llm(
    srt_text: str,
    api_base: str,
    api_key: str,
    model: str,
    bilingual: bool = True,
    batch_size: int = 20,
    timeout: int = 45,
) -> Dict[str, Any]:
    """调用 OpenAI 兼容接口将外语 `.srt` 字幕批量上下文精翻为中文或简英双语字幕。"""
    base = str(api_base or "").strip().rstrip("/")
    key = str(api_key or "").strip()
    mdl = str(model or "").strip()
    if not (base and key and mdl):
        raise ValueError("请先在「参数配置 → 元数据与识别」或请求中配置 AI 大模型 Base URL、API Key 与模型名")

    blocks = parse_srt_blocks(srt_text)
    if not blocks:
        raise ValueError("未解析到有效的 SRT 字幕时间轴块")

    endpoint = base if base.endswith("/chat/completions") else f"{base}/chat/completions"
    translated_lines: Dict[int, str] = {}
    step = max(5, min(40, int(batch_size)))

    for start in range(0, len(blocks), step):
        chunk = blocks[start:start + step]
        src_payload = [{"id": start + idx, "en": re.sub(r"<[^>]+>", "", b["text"]).replace("\n", " ")} for idx, b in enumerate(chunk)]
        prompt = (
            "你是一位资深影视字幕组精翻译员。请将以下 JSON 数组中的台词翻译为地道、自然、贴合语境的简体中文，"
            "严格返回同等长度的 JSON 数组 `[{\"id\": 数字, \"zh\": \"中文译文\"}]`，不要输出任何多余解释或 Markdown 代码块：\n"
            + json.dumps(src_payload, ensure_ascii=False)
        )
        req_body = json.dumps({
            "model": mdl,
            "temperature": 0.2,
            "messages": [
                {"role": "system", "content": "只输出合法 JSON 数组。"},
                {"role": "user", "content": prompt},
            ],
        }).encode("utf-8")
        req = urllib.request.Request(
            endpoint,
            data=req_body,
            method="POST",
            headers={
                "Authorization": f"Bearer {key}",
                "Content-Type": "application/json",
                "User-Agent": "115-Media-Hub-Pro/1.0",
            },
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            res_json = json.loads(resp.read().decode("utf-8", "ignore"))
        content = (((res_json.get("choices") or [{}])[0].get("message") or {}).get("content") or "").strip()
        content = re.sub(r"^```(?:json)?\s*|\s*```$", "", content.strip(), flags=re.I)
        arr_m = re.search(r"\[.*\]", content, re.S)
        parsed_arr = json.loads(arr_m.group(0) if arr_m else content)
        if isinstance(parsed_arr, list):
            for entry in parsed_arr:
                if isinstance(entry, dict) and "id" in entry and "zh" in entry:
                    translated_lines[int(entry["id"])] = str(entry["zh"]).strip()

    out_parts: List[str] = []
    for idx, b in enumerate(blocks):
        zh = translated_lines.get(idx, "")
        orig = b["text"]
        final_text = f"{zh}\n{orig}" if (bilingual and zh) else (zh or orig)
        out_parts.append(f"{idx + 1}\n{b['timeline']}\n{final_text}")

    return {
        "ok": True,
        "cue_count": len(blocks),
        "translated_count": len(translated_lines),
        "bilingual": bilingual,
        "srt": "\n\n".join(out_parts) + "\n",
    }


def _ass_time_to_srt(ts: str) -> str:
    m = re.match(r"(\d+):(\d{2}):(\d{2})\.(\d{1,3})", str(ts or "").strip())
    if not m:
        return "00:00:00,000"
    h, mi, s, frac = int(m.group(1)), int(m.group(2)), int(m.group(3)), m.group(4)
    ms = int(frac.ljust(3, "0")[:3])
    return f"{h:02d}:{mi:02d}:{s:02d},{ms:03d}"


def convert_ass_to_srt(ass_text: str) -> str:
    """将常见 .ass/.ssa 外挂字幕提取为标准 .srt 格式，方便喂给 DeepSeek 双语精翻。"""
    cues: List[str] = []
    idx = 0
    for line in str(ass_text or "").splitlines():
        if not line.startswith("Dialogue:"):
            continue
        parts = line[9:].split(",", 9)
        if len(parts) < 10:
            continue
        t1 = _ass_time_to_srt(parts[1])
        t2 = _ass_time_to_srt(parts[2])
        raw_txt = re.sub(r"\{[^}]*\}", "", parts[9])
        raw_txt = raw_txt.replace("\\N", "\n").replace("\\n", "\n").replace("\\h", " ").strip()
        if not raw_txt:
            continue
        idx += 1
        cues.append(f"{idx}\n{t1} --> {t2}\n{raw_txt}")
    return "\n\n".join(cues) + ("\n" if cues else "")


def _read_text_auto_encoding(filepath: str) -> str:
    with open(filepath, "rb") as f:
        raw = f.read()
    for enc in ("utf-8-sig", "utf-8", "utf-16", "gb18030", "latin-1"):
        try:
            return raw.decode(enc)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", "ignore")


def list_translatable_local_subtitles(strm_root: str, limit: int = 100) -> Dict[str, Any]:
    """扫描受管 STRM 目录中已存在外挂外语字幕（.srt/.ass/.vtt）但尚未生成 .zh.srt 的影片。"""
    if not os.path.isdir(strm_root):
        return {"ok": False, "msg": f"目录不存在: {strm_root}", "count": 0, "items": []}
    found: List[Dict[str, Any]] = []
    max_items = max(1, min(300, int(limit or 100)))
    for root, _dirs, files in os.walk(strm_root):
        files_low = {f.lower() for f in files}
        for fn in sorted(files):
            low = fn.lower()
            if not low.endswith((".srt", ".ass", ".ssa", ".vtt")):
                continue
            full_p = os.path.join(root, fn)
            if _is_chinese_sidecar_subtitle(full_p, low):
                continue
            stem_base = re.sub(r"\.(?:en|eng|english|ja|jp|jpn|ko|kor|fr|de|es|ru)$", "", os.path.splitext(fn)[0], flags=re.I)
            if f"{stem_base.lower()}.zh.srt" in files_low:
                continue
            rel_p = os.path.relpath(full_p, strm_root).replace("\\", "/")
            found.append({
                "rel_path": rel_p,
                "filename": fn,
                "size_kb": round(os.path.getsize(full_p) / 1024, 1),
            })
            if len(found) >= max_items:
                return {"ok": True, "count": len(found), "items": found}
    return {"ok": True, "count": len(found), "items": found}


def translate_local_subtitle_file(
    *,
    strm_root: str,
    rel_sub_path: str,
    api_base: str,
    api_key: str,
    model: str,
    bilingual: bool = True,
    emby_url: str = "",
    emby_api_key: str = "",
    max_cues: int = 1200,
) -> Dict[str, Any]:
    """安全翻译受管 STRM 目录内的单个外挂外语字幕并生成同目录 `.zh.srt`（自动触发 Emby 刷新）。"""
    root_real = os.path.realpath(strm_root)
    rel_clean = str(rel_sub_path or "").strip().lstrip("/\\")
    if not rel_clean:
        raise ValueError("请指定需要翻译的外挂字幕相对路径")
    target_real = os.path.realpath(os.path.join(root_real, rel_clean))
    if os.path.commonpath([root_real, target_real]) != root_real or not os.path.isfile(target_real):
        raise ValueError("安全边界拦截：字幕路径不存在或超出受管 STRM 目录")

    raw_text = _read_text_auto_encoding(target_real)
    low = target_real.lower()
    if low.endswith((".ass", ".ssa")):
        srt_input = convert_ass_to_srt(raw_text)
    elif low.endswith(".vtt"):
        srt_input = re.sub(r"^WEBVTT[^\n]*\n+", "", raw_text, flags=re.I)
        srt_input = re.sub(r"(\d{2}:\d{2}:\d{2})\.(\d{3})", r"\1,\2", srt_input)
    else:
        srt_input = raw_text

    blocks = parse_srt_blocks(srt_input)
    if not blocks:
        raise ValueError("未能从该字幕文件中解析出有效时间轴台词")
    if len(blocks) > max_cues:
        raise ValueError(f"单文件字幕条数过多 ({len(blocks)} > {max_cues})，请拆分后翻译")

    res = translate_srt_with_llm(srt_input, api_base, api_key, model, bilingual=bilingual, batch_size=25, timeout=60)
    dir_p = os.path.dirname(target_real)
    fn = os.path.basename(target_real)
    stem_base = re.sub(r"\.(?:en|eng|english|ja|jp|jpn|ko|kor|fr|de|es|ru)$", "", os.path.splitext(fn)[0], flags=re.I)
    out_path = os.path.join(dir_p, f"{stem_base}.zh.srt")
    tmp_path = os.path.join(dir_p, ".zh_sub_translate.tmp")
    with open(tmp_path, "w", encoding="utf-8") as wf:
        wf.write(res["srt"])
    os.replace(tmp_path, out_path)

    emby_refreshed = False
    if emby_url and emby_api_key:
        try:
            from .pan115_intel_hub import trigger_emby_library_refresh

            emby_refreshed = trigger_emby_library_refresh(emby_url, emby_api_key)
        except Exception:
            pass

    return {
        "ok": True,
        "source_rel_path": os.path.relpath(target_real, root_real).replace("\\", "/"),
        "output_rel_path": os.path.relpath(out_path, root_real).replace("\\", "/"),
        "cue_count": res["cue_count"],
        "translated_count": res["translated_count"],
        "bilingual": bilingual,
        "emby_refreshed": emby_refreshed,
    }


def translate_live_utterance_with_llm(
    text: str,
    api_base: str,
    api_key: str,
    model: str,
    target_lang: str = "简体中文",
    timeout: int = 20,
) -> Dict[str, Any]:
    """低延迟实时台词/语音转写文本翻译（供浏览器实时音频同声传译与语音配音使用）。"""
    src = str(text or "").strip()
    if not src:
        raise ValueError("待翻译文本为空")
    base = str(api_base or "").strip().rstrip("/")
    key = str(api_key or "").strip()
    mdl = str(model or "").strip() or "deepseek-chat"
    if not (base and key):
        raise ValueError("请先配置 DeepSeek / OpenAI 兼容 API Base URL 与 API Key")

    endpoint = base if base.endswith("/chat/completions") else f"{base}/chat/completions"
    req_body = json.dumps({
        "model": mdl,
        "temperature": 0.2,
        "max_tokens": 512,
        "messages": [
            {
                "role": "system",
                "content": f"你是影视同声传译员。把用户发来的外语口语/台词直接意译为自然流畅、简短上口的{target_lang}，只输出译文本身，不要加引号或解释。",
            },
            {"role": "user", "content": src[:1500]},
        ],
    }).encode("utf-8")
    req = urllib.request.Request(
        endpoint,
        data=req_body,
        method="POST",
        headers={
            "Authorization": f"Bearer {key}",
            "Content-Type": "application/json",
            "User-Agent": "115-Media-Hub-Pro/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        res_json = json.loads(resp.read().decode("utf-8", "ignore"))
    zh = (((res_json.get("choices") or [{}])[0].get("message") or {}).get("content") or "").strip()
    return {"ok": True, "source": src, "translated": zh, "model": mdl}


def transcribe_audio_and_translate_to_srt(
    *,
    audio_bytes: bytes,
    filename: str,
    asr_api_base: str,
    asr_api_key: str,
    asr_model: str,
    llm_api_base: str,
    llm_api_key: str,
    llm_model: str,
    bilingual: bool = True,
    timeout: int = 120,
) -> Dict[str, Any]:
    """无 GPU 软路由专用云端 AI 音频翻译流水线：OpenAI 兼容 Whisper/SenseVoice ASR 转写 SRT → DeepSeek 精翻双语中文字幕。"""
    if not audio_bytes:
        raise ValueError("音频数据为空")
    a_base = str(asr_api_base or "").strip().rstrip("/")
    a_key = str(asr_api_key or "").strip()
    a_mdl = str(asr_model or "").strip() or "whisper-large-v3-turbo"
    if not (a_base and a_key):
        raise ValueError("请先配置云端语音识别 ASR 接口（支持 Groq Whisper / 硅基流动 SenseVoice / OpenAI Whisper）")

    asr_url = a_base if a_base.endswith("/audio/transcriptions") else f"{a_base}/audio/transcriptions"
    boundary = "----115MediaHubAudioASRBoundary9921"
    safe_fn = re.sub(r'[^A-Za-z0-9._-]', "_", os.path.basename(filename or "audio.mp3")) or "audio.mp3"
    parts: List[bytes] = [
        f'--{boundary}\r\nContent-Disposition: form-data; name="model"\r\n\r\n{a_mdl}\r\n'.encode("utf-8"),
        f'--{boundary}\r\nContent-Disposition: form-data; name="response_format"\r\n\r\nsrt\r\n'.encode("utf-8"),
        f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="{safe_fn}"\r\nContent-Type: application/octet-stream\r\n\r\n'.encode("utf-8"),
        audio_bytes,
        f"\r\n--{boundary}--\r\n".encode("utf-8"),
    ]
    req = urllib.request.Request(
        asr_url,
        data=b"".join(parts),
        method="POST",
        headers={
            "Authorization": f"Bearer {a_key}",
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "User-Agent": "115-Media-Hub-Pro/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw_srt = resp.read().decode("utf-8", "ignore")

    if not parse_srt_blocks(raw_srt):
        # 某些 ASR 端点返回 JSON {"text": "..."}，兜底封装为单条 SRT 仍可由 DeepSeek 翻译
        try:
            j = json.loads(raw_srt)
            txt_only = str(j.get("text") or "").strip()
            if txt_only:
                raw_srt = f"1\n00:00:00,000 --> 00:00:10,000\n{txt_only}\n"
        except Exception:
            pass

    tr = translate_srt_with_llm(raw_srt, llm_api_base, llm_api_key, llm_model, bilingual=bilingual, batch_size=25, timeout=60)
    tr["asr_model"] = a_mdl
    return tr
