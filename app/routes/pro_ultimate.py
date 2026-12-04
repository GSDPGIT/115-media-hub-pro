"""全网对标 11 大进阶王牌功能统一路由层 (Pro Ultimate Suite Router — 安全强化生产版).

安全与可靠性加固清单：
- P1-10: 所有写接口采用严格类型化 JSON 对象解析（空体、截断、数组/非对象均返回 400）；智能合集同步、多版本合并与死链自愈默认 `dry_run=True`，正式写入强制校验 `confirm_plan_id` 并返回逐项执行回执；
- P1-11: 死链自愈执行接入幂等计划确认 + 已签名本地 STRM 构建器 + `local_files` 索引原子更新；
- P2-01: 大模型字幕翻译等出网接口强制绑定已保存密钥与配置实例同源，杜绝覆盖 `api_base` 外带服务端密钥；异常消息统一脱敏；
- P2-03: 公开网页弹幕读取接口强制要求活跃管理会话或有效 Emby 播放令牌，并施加标题长度上限、单 IP 速率限制、并发信号量与 15 分钟结果缓存。
"""

from __future__ import annotations

import asyncio
import os
import threading
import time
import urllib.parse
import urllib.request
from collections import OrderedDict
from typing import Any, Dict, List, Tuple

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

from ..core import DB_PATH, STRM_ROOT, build_strm_play_url, get_config, is_valid_admin_session
from ..providers.pan115_downurl import resolve_115_downurl_payload
from ..services.cloud_healer import (
    analyze_cold_media_candidates,
    execute_heal_plan,
    list_heal_logs,
    patrol_and_heal_dead_links,
    search_five_clouds_matrix,
)
from ..services.danmu_gateway import (
    fetch_dandanplay_danmaku,
    resolve_emby_item_for_danmu,
    write_danmu_ass_file,
)
from ..services.emby_302_proxy import (
    GLOBAL_302_CACHE,
    extract_emby_caller_token,
    extract_pickcode_from_strm_content,
    resolve_emby_server_config,
)
from ..services.emby_enhancer import (
    GLOBAL_TRAFFIC_GUARD,
    auto_merge_emby_movie_versions,
    build_analytics_dashboard,
    query_intro_timestamps,
)
from ..services.pan115_intel_hub import (
    delete_intel_channel,
    get_intel_stats,
    harvest_channels_backfill,
    harvest_channels_incremental,
    list_intel_channels,
    save_115_share_and_sync_emby,
    save_115_share_to_drive,
    search_115_intel,
    upsert_intel_channel,
    verify_115_links_batch,
)
from ..services.poster_overlay import (
    PRESET_COLLECTION_RULES,
    batch_badge_emby_items,
    restore_emby_item_posters,
    sync_smart_collections_to_emby,
)
from ..services.strm_mediainfo import (
    batch_probe_strm_directory,
    prewarm_emby_item_mediainfo,
)
from ..services.subtitle_engine import (
    list_translatable_local_subtitles,
    scan_missing_chinese_subtitles,
    search_assrt_subtitles,
    shift_srt_timestamps,
    transcribe_audio_and_translate_to_srt,
    translate_live_utterance_with_llm,
    translate_local_subtitle_file,
    translate_srt_with_llm,
)
from .pro_features import (
    ProBadJsonError,
    bind_secret_to_configured_origin,
    parse_strict_json_object,
    redact_secrets_in_text,
)

router = APIRouter(prefix="/api/pro", tags=["pro-ultimate"])
public_ultimate_router = APIRouter(tags=["pro-ultimate-public"])

# 公开弹幕拉取预算：并发信号量 + IP 限频 + 令牌短缓存 + 弹幕结果缓存 (P2-03)
_DANMU_PUBLIC_SEM = asyncio.Semaphore(3)
_DANMU_LOCK = threading.Lock()
_DANMU_IP_HITS: Dict[str, List[float]] = {}
_DANMU_TOKEN_CACHE: "OrderedDict[str, float]" = OrderedDict()
_DANMU_RESULT_CACHE: "OrderedDict[Tuple[str, int], Tuple[float, Dict[str, Any]]]" = OrderedDict()


def _config_dir() -> str:
    return os.path.dirname(os.path.abspath(DB_PATH))


def _strm_root_dir() -> str:
    return os.environ.get("STRM_DIR") or STRM_ROOT


def _get_pro_cfg(cfg: Dict[str, Any]) -> Dict[str, Any]:
    pro = cfg.get("pro_suite")
    return dict(pro) if isinstance(pro, dict) else {}


def _get_115_cookie(cfg: Dict[str, Any]) -> str:
    return str(cfg.get("cookie_115") or cfg.get("cookie") or "").strip()


def _get_tg_proxy_url(cfg: Dict[str, Any]) -> str:
    if not cfg.get("tg_proxy_enabled"):
        return ""
    host = str(cfg.get("tg_proxy_host") or "").strip()
    port = str(cfg.get("tg_proxy_port") or "").strip()
    proto = str(cfg.get("tg_proxy_protocol") or "http").strip()
    return f"{proto}://{host}:{port}" if (host and port) else ""


def _resolve_115_direct_url(pickcode: str, user_agent: str, cookie: str) -> str:
    download_url, _dl_cookie, _meta = resolve_115_downurl_payload(
        cookie=cookie,
        pick_code=pickcode,
        user_agent=user_agent,
    )
    if not download_url:
        raise RuntimeError(f"未能从 115 获取直链 (pickcode={pickcode})")
    return download_url


def _verify_emby_user_token_light(emby_url: str, token: str) -> bool:
    if not emby_url or not token:
        return False
    now = time.time()
    with _DANMU_LOCK:
        exp = _DANMU_TOKEN_CACHE.get(token)
        if exp and now < exp:
            return True
    try:
        req = urllib.request.Request(
            f"{emby_url.rstrip('/')}/emby/Users/Me",
            headers={"Accept": "application/json", "X-Emby-Token": token},
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            ok = resp.status == 200
    except Exception:
        ok = False
    if ok:
        with _DANMU_LOCK:
            _DANMU_TOKEN_CACHE[token] = now + 300.0
            while len(_DANMU_TOKEN_CACHE) > 256:
                _DANMU_TOKEN_CACHE.popitem(last=False)
    return ok


# ============================================================
# 11. 无感云端 115 频道情报库 & 实时搜验引擎
# ============================================================

@router.get("/intel/stats")
async def api_intel_stats() -> Dict[str, Any]:
    stats = await asyncio.to_thread(get_intel_stats, DB_PATH)
    channels = await asyncio.to_thread(list_intel_channels, DB_PATH)
    return {"ok": True, "stats": stats, "channels": channels}


@router.post("/intel/channels")
async def api_intel_upsert_channel(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cid = str(data.get("channel_id") or "").strip()
    name = str(data.get("channel_name") or "").strip()
    enabled = bool(data.get("enabled", True))
    try:
        res = await asyncio.to_thread(upsert_intel_channel, DB_PATH, cid, name, enabled)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(exc)})


@router.delete("/intel/channels/{channel_id}")
async def api_intel_delete_channel(channel_id: str) -> Dict[str, Any]:
    ok = await asyncio.to_thread(delete_intel_channel, DB_PATH, channel_id)
    return {"ok": ok, "channel_id": channel_id}


@router.post("/intel/harvest")
async def api_intel_harvest(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=True)
    cfg = get_config()
    mode = str(data.get("mode") or "incremental").strip().lower()
    if mode == "backfill":
        try:
            pages = max(1, min(120, int(data.get("pages_per_channel") or 30)))
        except (TypeError, ValueError):
            raise ProBadJsonError("pages_per_channel 必须为整数", status_code=400)
        continue_from_oldest = bool(data.get("continue_from_oldest", True))
        return await asyncio.to_thread(
            harvest_channels_backfill,
            db_path=DB_PATH,
            proxy_url=_get_tg_proxy_url(cfg),
            pages_per_channel=pages,
            continue_from_oldest=continue_from_oldest,
        )
    try:
        pages = max(1, min(6, int(data.get("pages_per_channel") or 2)))
    except (TypeError, ValueError):
        raise ProBadJsonError("pages_per_channel 必须为整数", status_code=400)
    return await asyncio.to_thread(
        harvest_channels_incremental,
        db_path=DB_PATH,
        proxy_url=_get_tg_proxy_url(cfg),
        pages_per_channel=pages,
    )


@router.post("/intel/search")
async def api_intel_search(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    kw = str(data.get("keyword") or "").strip()
    live_remote = bool(data.get("live_remote", True))
    only_valid = bool(data.get("only_valid", False))
    res_filter = str(data.get("resolution") or "").strip()
    try:
        auto_verify = max(0, min(20, int(data.get("auto_verify_top", 8))))
    except (TypeError, ValueError):
        raise ProBadJsonError("auto_verify_top 必须为整数", status_code=400)
    pansou_url = str(cfg.get("pansou_base_url") or pro.get("pansou_url") or "https://so.252035.xyz").strip()
    return await asyncio.to_thread(
        search_115_intel,
        db_path=DB_PATH,
        keyword=kw,
        live_remote=live_remote,
        auto_verify_top=auto_verify,
        only_valid=only_valid,
        resolution_filter=res_filter,
        cookie=_get_115_cookie(cfg),
        pansou_url=pansou_url,
        proxy_url=_get_tg_proxy_url(cfg),
        prefer_direct_play=bool(pro.get("prefer_direct_play_format", True)),
    )


@router.post("/intel/verify")
async def api_intel_verify_links(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    links = data.get("links")
    if not isinstance(links, list):
        raise ProBadJsonError("links 必须为数组", status_code=400)
    results = await asyncio.to_thread(verify_115_links_batch, DB_PATH, links, _get_115_cookie(cfg))
    return {"ok": True, "count": len(results), "results": results}


@router.post("/intel/save")
async def api_intel_save_to_115(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    sc = str(data.get("share_code") or "").strip()
    pw = str(data.get("receive_code") or "").strip()
    target_cid = str(data.get("target_cid") or pro.get("default_save_cid") or "0").strip()
    auto_sync_emby = bool(data.get("auto_sync_emby", True))
    title_hint = str(data.get("title") or "").strip()
    try:
        if auto_sync_emby:
            emby_url, emby_key = resolve_emby_server_config(pro, cfg)
            res = await asyncio.to_thread(
                save_115_share_and_sync_emby,
                cookie=_get_115_cookie(cfg),
                share_code=sc,
                receive_code=pw,
                target_cid=target_cid,
                strm_root=_strm_root_dir(),
                strm_proxy_base_url=str(cfg.get("strm_proxy_base_url") or ""),
                strm_play_secret=str(cfg.get("strm_play_secret") or ""),
                emby_url=emby_url,
                emby_api_key=emby_key,
                db_path=DB_PATH,
                title_hint=title_hint,
                tmdb_api_key=str(cfg.get("tmdb_api_key") or ""),
                proxy_url=_get_tg_proxy_url(cfg),
                danmu_api_base=str(pro.get("danmu_api_base") or ""),
            )
        else:
            res = await asyncio.to_thread(save_115_share_to_drive, _get_115_cookie(cfg), sc, pw, target_cid)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(exc)})


# ============================================================
# 1. STRM 256KB 头媒体信息极速预提取 & 起播预热
# ============================================================

@router.post("/mediainfo/probe-batch")
async def api_mediainfo_probe_batch(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=True)
    if "strm_root" in data and os.path.abspath(str(data["strm_root"])) != os.path.abspath(_strm_root_dir()):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "安全边界限制：仅允许探测服务端受管 STRM 根目录"})
    cfg = get_config()
    try:
        limit = max(1, min(60, int(data.get("limit") or 15)))
    except (TypeError, ValueError):
        raise ProBadJsonError("limit 必须为整数", status_code=400)
    res = await asyncio.to_thread(
        batch_probe_strm_directory,
        db_path=DB_PATH,
        strm_root=_strm_root_dir(),
        cookie=_get_115_cookie(cfg),
        downurl_resolver=_resolve_115_direct_url,
        extract_pickcode_fn=extract_pickcode_from_strm_content,
        limit=limit,
    )
    return JSONResponse(content=res)


@router.post("/mediainfo/prewarm-emby")
async def api_mediainfo_prewarm_emby(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    item_id = str(data.get("item_id") or "").strip()
    if not (e_url and e_key and item_id):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "缺少 Emby 配置或条目 ID"})
    try:
        res = await asyncio.to_thread(prewarm_emby_item_mediainfo, e_url, e_key, item_id)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [e_key])})


# ============================================================
# 2. 中文字幕缺口扫描、Assrt 检索、AI 精翻（同源密钥绑定）与时间轴平移
# ============================================================

@router.get("/subtitles/scan-missing")
async def api_subtitles_scan_missing(limit: int = 80) -> Dict[str, Any]:
    safe_lim = max(1, min(300, int(limit or 80)))
    return await asyncio.to_thread(scan_missing_chinese_subtitles, _strm_root_dir(), DB_PATH, safe_lim)


@router.get("/subtitles/search-assrt")
async def api_subtitles_search_assrt(kw: str = "", token: str = "") -> Response:
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    saved_tk = str(pro.get("assrt_token") or "").strip()
    tk = (token if token and token != "********" else saved_tk).strip()
    if not tk:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置伪射手网 (Assrt) API Token"})
    try:
        items = await asyncio.to_thread(search_assrt_subtitles, kw, tk)
        return JSONResponse(content={"ok": True, "count": len(items), "items": items})
    except Exception as exc:
        return JSONResponse(
            status_code=502,
            content={"ok": False, "msg": f"检索字幕失败: {redact_secrets_in_text(str(exc), [tk, saved_tk])}"},
        )


@router.post("/subtitles/translate-llm")
async def api_subtitles_translate_llm(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    srt_text = str(data.get("srt_text") or "")
    bilingual = bool(data.get("bilingual", True))
    cfg_base = str(cfg.get("ai_match_base_url") or "").strip()
    cfg_key = str(cfg.get("ai_match_api_key") or "").strip()
    api_base, api_key = bind_secret_to_configured_origin(
        str(data.get("api_base") or ""), cfg_base, data.get("api_key"), cfg_key, "LLM API"
    )
    model = str(data.get("model") or cfg.get("ai_match_model") or "").strip()
    try:
        res = await asyncio.to_thread(translate_srt_with_llm, srt_text, api_base, api_key, model, bilingual)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": redact_secrets_in_text(str(exc), [api_key, cfg_key])},
        )


@router.post("/subtitles/shift")
async def api_subtitles_shift(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    srt_text = str(data.get("srt_text") or "")
    try:
        offset_ms = int(data.get("offset_ms") or 0)
    except (TypeError, ValueError):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "偏移毫秒数必须为整数"})
    shifted = shift_srt_timestamps(srt_text, offset_ms)
    return JSONResponse(content={"ok": True, "offset_ms": offset_ms, "srt": shifted})


@router.get("/subtitles/local-foreign")
async def api_subtitles_list_local_foreign(limit: int = 80) -> Dict[str, Any]:
    safe_lim = max(1, min(300, int(limit or 80)))
    return await asyncio.to_thread(list_translatable_local_subtitles, _strm_root_dir(), safe_lim)


@router.post("/subtitles/translate-local")
async def api_subtitles_translate_local(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    rel_path = str(data.get("rel_path") or "").strip()
    bilingual = bool(data.get("bilingual", True))
    cfg_base = str(cfg.get("ai_match_base_url") or "").strip()
    cfg_key = str(cfg.get("ai_match_api_key") or "").strip()
    api_base, api_key = bind_secret_to_configured_origin(
        str(data.get("api_base") or ""), cfg_base, data.get("api_key"), cfg_key, "LLM API"
    )
    model = str(data.get("model") or cfg.get("ai_match_model") or "deepseek-chat").strip()
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    try:
        res = await asyncio.to_thread(
            translate_local_subtitle_file,
            strm_root=_strm_root_dir(),
            rel_sub_path=rel_path,
            api_base=api_base,
            api_key=api_key,
            model=model,
            bilingual=bilingual,
            emby_url=e_url,
            emby_api_key=e_key,
        )
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": redact_secrets_in_text(str(exc), [api_key, cfg_key, e_key])},
        )


@router.post("/subtitles/translate-live")
async def api_subtitles_translate_live(request: Request) -> Response:
    """低延迟实时台词/语音转写片段翻译（供实时同声传译 & AI 语音配音台使用）。"""
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    text = str(data.get("text") or "").strip()
    target_lang = str(data.get("target_lang") or "简体中文").strip()[:32]
    cfg_base = str(cfg.get("ai_match_base_url") or "").strip()
    cfg_key = str(cfg.get("ai_match_api_key") or "").strip()
    api_base, api_key = bind_secret_to_configured_origin(
        str(data.get("api_base") or ""), cfg_base, data.get("api_key"), cfg_key, "LLM API"
    )
    model = str(data.get("model") or cfg.get("ai_match_model") or "deepseek-chat").strip()
    try:
        res = await asyncio.to_thread(translate_live_utterance_with_llm, text, api_base, api_key, model, target_lang)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": redact_secrets_in_text(str(exc), [api_key, cfg_key])},
        )


@router.post("/subtitles/transcribe-audio")
async def api_subtitles_transcribe_audio(request: Request) -> Response:
    """无 GPU 云端音频转写 + DeepSeek 双语精翻（支持 base64 音频片段上传）。"""
    import base64

    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    raw_b64 = str(data.get("audio_base64") or "").strip()
    if not raw_b64:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请上传音频文件或提供 audio_base64"})
    if len(raw_b64) > 20 * 1024 * 1024:
        return JSONResponse(status_code=413, content={"ok": False, "msg": "单次音频大小超过 15MB 限制"})
    try:
        audio_bytes = base64.b64decode(raw_b64.split(",", 1)[-1])
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "audio_base64 格式无效"})
    filename = str(data.get("filename") or "clip.mp3").strip()
    bilingual = bool(data.get("bilingual", True))

    asr_base, asr_key = bind_secret_to_configured_origin(
        str(data.get("asr_api_base") or ""),
        str(pro.get("asr_api_base") or ""),
        data.get("asr_api_key"),
        str(pro.get("asr_api_key") or ""),
        "ASR API",
    )
    asr_model = str(data.get("asr_model") or pro.get("asr_model") or "whisper-large-v3-turbo").strip()
    llm_base = str(cfg.get("ai_match_base_url") or "").strip()
    llm_key = str(cfg.get("ai_match_api_key") or "").strip()
    llm_model = str(cfg.get("ai_match_model") or "deepseek-chat").strip()
    try:
        res = await asyncio.to_thread(
            transcribe_audio_and_translate_to_srt,
            audio_bytes=audio_bytes,
            filename=filename,
            asr_api_base=asr_base,
            asr_api_key=asr_key,
            asr_model=asr_model,
            llm_api_base=llm_base,
            llm_api_key=llm_key,
            llm_model=llm_model,
            bilingual=bilingual,
        )
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": redact_secrets_in_text(str(exc), [asr_key, llm_key])},
        )


@router.post("/tg-bot/sync-commands")
async def api_tg_bot_sync_commands() -> Response:
    """手动触发清理 TG Bot 旧失效菜单并重新注册最新有效菜单。"""
    from ..services.tg_poster_bot import sync_telegram_bot_commands

    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    tk = str(pro.get("tg_bot_token") or "").strip()
    if not tk:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置 Telegram Bot Token"})
    try:
        res = await asyncio.to_thread(sync_telegram_bot_commands, tk, _get_tg_proxy_url(cfg))
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [tk])})


# ============================================================
# 3. 全网追剧弹幕聚合 (带鉴权、速率预算与缓存)
# ============================================================

@router.post("/danmu/fetch")
async def api_danmu_fetch(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    title = str(data.get("title") or "").strip()
    if len(title) > 120:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "剧名长度超出限制"})
    try:
        ep = max(1, min(2000, int(data.get("episode") or 1)))
    except (TypeError, ValueError):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "集数必须为整数"})
    save_rel = str(data.get("save_rel_xml") or "").strip().lstrip("/\\")
    save_xml = ""
    if save_rel:
        root_abs = os.path.realpath(_strm_root_dir())
        try:
            cand_abs = os.path.realpath(os.path.join(root_abs, save_rel))
            if os.path.commonpath([root_abs, cand_abs]) != root_abs or not cand_abs.lower().endswith(".xml"):
                return JSONResponse(status_code=400, content={"ok": False, "msg": "弹幕保存路径必须在 STRM 根目录内且以 .xml 结尾"})
            save_xml = cand_abs
        except ValueError:
            return JSONResponse(status_code=400, content={"ok": False, "msg": "弹幕保存路径跨盘符非法"})
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    sec = str(pro.get("dandan_app_secret") or "")
    try:
        res = await asyncio.to_thread(
            fetch_dandanplay_danmaku,
            title,
            ep,
            save_xml,
            str(pro.get("danmu_api_base") or ""),
            str(pro.get("dandan_app_id") or ""),
            sec,
        )
        if save_xml and res.get("ok") and res.get("comments"):
            ass_abs = os.path.splitext(save_xml)[0] + ".danmu.zh.ass"
            res["ass_saved"] = await asyncio.to_thread(write_danmu_ass_file, res["comments"], ass_abs)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [sec])})


@public_ultimate_router.get("/api/pro/danmu/public-fetch")
async def public_danmu_fetch_for_web_player(request: Request, title: str = "", episode: int = 1) -> Response:
    """P2-03：仅对已登录会话或持有有效 Emby 播放令牌的播放器开放，限制长度、频率、并发并缓存结果。"""
    clean_title = str(title or "").strip()
    if not clean_title or len(clean_title) > 80:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "剧名不能为空且长度不超过 80 字符"})
    ep = max(1, min(2000, int(episode or 1)))

    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    has_admin_session = is_valid_admin_session(request, cfg)
    if not has_admin_session:
        emby_url, _ = resolve_emby_server_config(pro, cfg)
        caller_tk = extract_emby_caller_token(dict(request.query_params), dict(request.headers))
        valid_emby = await asyncio.to_thread(_verify_emby_user_token_light, emby_url, caller_tk)
        if not valid_emby:
            return JSONResponse(status_code=401, content={"ok": False, "msg": "公开弹幕接口需要有效的播放器会话或 Emby 访问令牌"})

    client_ip = request.client.host if request.client else "unknown"
    now = time.time()
    cache_key = (clean_title.lower(), ep)
    with _DANMU_LOCK:
        hits = [t for t in _DANMU_IP_HITS.get(client_ip, []) if now - t < 60.0]
        if len(hits) >= 20:
            return JSONResponse(status_code=429, content={"ok": False, "msg": "弹幕请求频率过高，请稍后重试"})
        hits.append(now)
        _DANMU_IP_HITS[client_ip] = hits

        cached = _DANMU_RESULT_CACHE.get(cache_key)
        if cached and now < cached[0]:
            _DANMU_RESULT_CACHE.move_to_end(cache_key)
            return JSONResponse(content=cached[1])

    sec = str(pro.get("dandan_app_secret") or "")
    async with _DANMU_PUBLIC_SEM:
        try:
            res = await asyncio.to_thread(
                fetch_dandanplay_danmaku,
                clean_title,
                ep,
                "",
                str(pro.get("danmu_api_base") or ""),
                str(pro.get("dandan_app_id") or ""),
                sec,
            )
            with _DANMU_LOCK:
                _DANMU_RESULT_CACHE[cache_key] = (time.time() + 900.0, res)
                while len(_DANMU_RESULT_CACHE) > 256:
                    _DANMU_RESULT_CACHE.popitem(last=False)
            return JSONResponse(content=res)
        except Exception as exc:
            return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [sec])})


@public_ultimate_router.get("/api/pro/danmu/auto-by-emby-item")
async def public_danmu_auto_by_emby_item(request: Request, item_id: str = "") -> Response:
    """Emby Web `/emby302` 开播零点击自动拉取全网弹幕：根据 ItemId 反查剧名与集号并匹配弹幕（严格受 Emby 令牌/会话保护）。"""
    iid = str(item_id or "").strip()
    if not iid or len(iid) > 64:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "缺少合法 Emby item_id"})

    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    emby_url, emby_key = resolve_emby_server_config(pro, cfg)
    has_admin_session = is_valid_admin_session(request, cfg)
    if not has_admin_session:
        caller_tk = extract_emby_caller_token(dict(request.query_params), dict(request.headers))
        valid_emby = await asyncio.to_thread(_verify_emby_user_token_light, emby_url, caller_tk)
        if not valid_emby:
            return JSONResponse(status_code=401, content={"ok": False, "msg": "需要有效的 Emby 播放令牌或登录会话"})

    if not (emby_url and emby_key):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "尚未配置 Emby 地址或 API Key"})

    client_ip = request.client.host if request.client else "unknown"
    now = time.time()
    cache_key = (f"emby_item:{iid}", 0)
    with _DANMU_LOCK:
        hits = [t for t in _DANMU_IP_HITS.get(client_ip, []) if now - t < 60.0]
        if len(hits) >= 30:
            return JSONResponse(status_code=429, content={"ok": False, "msg": "弹幕请求频率过高，请稍后重试"})
        hits.append(now)
        _DANMU_IP_HITS[client_ip] = hits

        cached = _DANMU_RESULT_CACHE.get(cache_key)
        if cached and now < cached[0]:
            _DANMU_RESULT_CACHE.move_to_end(cache_key)
            return JSONResponse(content=cached[1])

    sec = str(pro.get("dandan_app_secret") or "")
    async with _DANMU_PUBLIC_SEM:
        try:
            meta = await asyncio.to_thread(resolve_emby_item_for_danmu, emby_url, emby_key, iid)
            title = str(meta.get("title") or "").strip()
            ep = max(1, int(meta.get("episode") or 1))
            if not title:
                return JSONResponse(content={"ok": True, "matched": False, "count": 0, "comments": [], "msg": "未查到 Emby 条目片名"})
            res = await asyncio.to_thread(
                fetch_dandanplay_danmaku,
                title,
                ep,
                "",
                str(pro.get("danmu_api_base") or ""),
                str(pro.get("dandan_app_id") or ""),
                sec,
            )
            res["resolved_title"] = title
            res["resolved_episode"] = ep
            with _DANMU_LOCK:
                _DANMU_RESULT_CACHE[cache_key] = (time.time() + 900.0, res)
                while len(_DANMU_RESULT_CACHE) > 256:
                    _DANMU_RESULT_CACHE.popitem(last=False)
            return JSONResponse(content=res)
        except Exception as exc:
            return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [sec, emby_key])})


# ============================================================
# 4 & 8. 单片海报角标贴纸 & 智能合集 BoxSet（两阶段计划确认）
# ============================================================

@router.post("/poster-overlay/apply")
async def api_poster_overlay_apply(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    lib_id = str(data.get("library_id") or "").strip()
    try:
        limit = max(1, min(120, int(data.get("limit") or 30)))
    except (TypeError, ValueError):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "limit 必须为整数"})
    if not (e_url and e_key and lib_id):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置 Emby 并选择目标媒体库"})
    backup_dir = os.path.join(_config_dir(), "poster_backups")
    try:
        res = await asyncio.to_thread(batch_badge_emby_items, e_url, e_key, lib_id, backup_dir, limit)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [e_key])})


@router.post("/poster-overlay/restore")
async def api_poster_overlay_restore(request: Request) -> Response:
    await parse_strict_json_object(request, allow_empty=True)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    if not (e_url and e_key):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置 Emby 地址与 API Key"})
    backup_dir = os.path.join(_config_dir(), "poster_backups")
    res = await asyncio.to_thread(restore_emby_item_posters, e_url, e_key, backup_dir)
    return JSONResponse(content=res)


@router.get("/collections/presets")
async def api_collections_presets() -> Dict[str, Any]:
    return {"ok": True, "presets": PRESET_COLLECTION_RULES}


@router.post("/collections/sync")
async def api_collections_sync(request: Request) -> Response:
    """P1-10：要求非空类型化 JSON 请求，默认 `dry_run=True`；正式写入必须携带已生成的 `confirm_plan_id`。"""
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    if not (e_url and e_key):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置 Emby 地址与 API Key"})

    raw_dry = data.get("dry_run", True)
    if not isinstance(raw_dry, bool):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "dry_run 必须为布尔值"})
    dry_run = raw_dry
    confirm_plan_id = str(data.get("confirm_plan_id") or "").strip()
    if not dry_run and not confirm_plan_id:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": "批量修改 Emby 合集前必须先执行 dry_run=true 生成计划，再提交 confirm_plan_id 确认执行"},
        )

    custom_rules = None
    if "rules" in data and data["rules"] is not None:
        if not isinstance(data["rules"], list):
            return JSONResponse(status_code=400, content={"ok": False, "msg": "rules 必须为数组"})
        custom_rules = data["rules"]

    try:
        res = await asyncio.to_thread(
            sync_smart_collections_to_emby,
            e_url,
            e_key,
            custom_rules,
            dry_run,
            25,
            DB_PATH,
            confirm_plan_id,
        )
        return JSONResponse(content=res)
    except ValueError as ve:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(ve)})
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [e_key])})


# ============================================================
# 5 & 6. 同片多版本合并（两阶段计划确认）、片头跳过时间戳与并发流控状态
# ============================================================

@router.post("/emby/merge-versions")
async def api_emby_merge_versions(request: Request) -> Response:
    """P1-10：要求非空类型化 JSON 请求，默认 `dry_run=True`；正式合并必须携带 `confirm_plan_id`。"""
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    if not (e_url and e_key):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置 Emby 地址与 API Key"})

    raw_dry = data.get("dry_run", True)
    if not isinstance(raw_dry, bool):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "dry_run 必须为布尔值"})
    dry_run = raw_dry
    confirm_plan_id = str(data.get("confirm_plan_id") or "").strip()
    if not dry_run and not confirm_plan_id:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": "批量合并影片版本前必须先执行 dry_run=true 生成计划，再提交 confirm_plan_id 确认执行"},
        )

    try:
        res = await asyncio.to_thread(
            auto_merge_emby_movie_versions,
            e_url,
            e_key,
            dry_run,
            25,
            DB_PATH,
            confirm_plan_id,
        )
        return JSONResponse(content=res)
    except ValueError as ve:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(ve)})
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [e_key])})


@router.get("/emby/intro-skip")
async def api_emby_intro_skip(tmdb_id: str = "", season: int = 1, episode: int = 1) -> Response:
    try:
        res = await asyncio.to_thread(query_intro_timestamps, tmdb_id, season, episode)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(exc)})


@router.get("/traffic-guard/status")
async def api_traffic_guard_status() -> Dict[str, Any]:
    return {"ok": True, **GLOBAL_TRAFFIC_GUARD.stats()}


# ============================================================
# 7, 9 & 10. 五盘搜源矩阵、冷片诊断、死链自愈（两阶段确认+STRM重写）与观影大屏
# ============================================================

@router.get("/clouds/matrix-search")
async def api_five_clouds_search(kw: str = "") -> Response:
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    pansou_url = str(cfg.get("pansou_base_url") or pro.get("pansou_url") or "https://so.252035.xyz").strip()
    try:
        res = await asyncio.to_thread(search_five_clouds_matrix, kw, pansou_url)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": str(exc)})


@router.get("/clouds/cold-media")
async def api_cold_media_candidates(days: int = 180) -> Response:
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    e_url, e_key = resolve_emby_server_config(pro, cfg)
    if not (e_url and e_key):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先配置 Emby 地址与 API Key"})
    try:
        res = await asyncio.to_thread(analyze_cold_media_candidates, e_url, e_key, max(1, int(days or 180)))
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [e_key])})


@router.post("/healer/patrol")
async def api_healer_patrol(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    auto_transfer = bool(data.get("auto_transfer", False))
    confirm_plan_id = str(data.get("confirm_plan_id") or "").strip()
    if auto_transfer and not confirm_plan_id:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": "自动转存补档必须先运行只读巡检获取 plan_id，再传入 confirm_plan_id 确认执行"},
        )
    target_cid = str(data.get("target_cid") or pro.get("default_save_cid") or "0").strip()
    verify_urls = bool(data.get("verify_urls", False))

    def _build_signed_strm(remote_path: str, fid: str, pickcode: str) -> str:
        if cfg.get("strm_proxy_base_url") or cfg.get("strm_play_secret"):
            return build_strm_play_url(remote_path, cfg, file_id=fid, pick_code=pickcode)
        return pickcode

    try:
        if auto_transfer and confirm_plan_id:
            res = await asyncio.to_thread(
                execute_heal_plan,
                db_path=DB_PATH,
                strm_root=_strm_root_dir(),
                heal_plan_id=confirm_plan_id,
                cookie=_get_115_cookie(cfg),
                target_save_cid=target_cid,
                strm_url_builder=_build_signed_strm,
            )
        else:
            res = await asyncio.to_thread(
                patrol_and_heal_dead_links,
                db_path=DB_PATH,
                strm_root=_strm_root_dir(),
                cookie=_get_115_cookie(cfg),
                auto_transfer=False,
                target_save_cid=target_cid,
                verify_urls=verify_urls,
            )
        return JSONResponse(content=res)
    except ValueError as ve:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(ve)})


@router.get("/healer/logs")
async def api_healer_logs() -> Dict[str, Any]:
    logs = await asyncio.to_thread(list_heal_logs, DB_PATH, 30)
    return {"ok": True, "count": len(logs), "logs": logs}


@router.get("/analytics/dashboard")
async def api_analytics_dashboard() -> Dict[str, Any]:
    return await asyncio.to_thread(
        build_analytics_dashboard,
        db_path=DB_PATH,
        strm_root=_strm_root_dir(),
        cache_stats=GLOBAL_302_CACHE.stats(),
    )
