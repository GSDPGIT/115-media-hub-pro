"""旗舰增强工坊路由 (Pro Suite Router — 安全强化生产版).

安全与可靠性加固清单：
- P0-01: `/emby302` 播放路由在读取 `.strm`、访问缓存或请求 115 前强制向 Emby 校验调用方身份及条目/MediaSource 播放权限；源文件 ID 仅从已授权媒体解析；`HEAD` 请求保持纯只读；
- P1-01 / P2-02: `/api/pro/config` 输出深度脱敏（含嵌套 `emby_servers[].api_key`），写入采用显式字段白名单；2FA 绑定会话设置上下文与 10 分钟有效期，已启用状态下轮换需验证旧动态码并递增 `auth_session_version` 吊销其他会话；
- P1-02: `/api/pro/webhook/emby` 强制独立密钥或 HMAC 签名鉴权、时戳窗口、LRU 防重放去重、载荷字节上限与并发预算；
- P1-03: 分享 STRM 播放每次先校验短期单文件范围且可撤销的 HMAC 授权令牌，再访问授权隔离缓存，提取码永不出服务端，重定向强制 `Cache-Control: no-store`；
- P1-06 / P1-07 / P1-10 / P1-12 / P1-13 / P2-01: 严格 JSON 请求解析、防误删世代核验执行、临播分享撤销重试、透明网关请求/响应头最小白名单（剥离后台 Cookie 与上游 Set-Cookie，阻断管理同源执行上游 HTML/JS，流式转发）、洗版基于服务端根目录与持久化计划隔离执行、密钥与配置上游同源绑定。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import json
import os
import re
import threading
import time
import urllib.parse
import urllib.request
from collections import OrderedDict
from typing import Any, Dict, List, Sequence, Tuple

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, RedirectResponse, Response, StreamingResponse

from ..core import DB_PATH, STRM_ROOT, get_config, save_config
from ..providers.pan115 import resolve_file_id_by_pick_code
from ..providers.pan115_downurl import resolve_115_downurl_payload
from ..services.category_policy import (
    classify_media_metadata,
    detect_media_kind,
    parse_simple_category_yaml,
)
from ..services.emby_302_proxy import (
    EmbyPlaybackAuthError,
    GLOBAL_302_CACHE,
    GLOBAL_TEMP_PLAY,
    authorize_emby_item_playback,
    delete_115_temp_records_to_recycle,
    extract_emby_caller_token,
    extract_pickcode_from_strm_content,
    is_blocked_security_uri,
    patch_emby_subtitle_cors_js,
    read_strm_raw_line,
    resolve_302_play_url,
    resolve_emby_server_config,
    retry_pending_share_revocations,
)
from ..services.poster_master import (
    STYLE_NAMES,
    fetch_emby_libraries,
    generate_and_push_emby_library_cover,
)
from ..services.pro_toolbox import (
    batch_replace_strm_prefix,
    build_totp_uri,
    generate_totp_secret,
    poll_115_life_events,
    run_hdhive_checkin,
    verify_totp_code,
)
from ..services.share_strm import (
    ShareGrantError,
    generate_strm_from_share,
    resolve_share_file_downurl,
    revoke_share_grants,
    verify_and_load_share_grant,
)
from ..services.strm_files import delete_managed_strm_file
from ..services.sync_guard import SyncRemoveGuard, get_global_sync_guard
from ..services.tg_poster_bot import (
    fetch_emby_item_backdrop,
    format_safe_html_caption,
    omni_search_resources,
    parse_emby_webhook_event,
    render_notification_card,
    send_telegram_photo_or_text,
)
from ..services.weighted_washing import (
    DEFAULT_WASH_POLICIES,
    MediaCandidate,
    create_local_wash_plan,
    execute_local_wash_plan,
    find_empty_folders_bottom_up,
    plan_weighted_wash,
    restore_wash_quarantine,
    score_media_item,
    validate_wash_policy_id,
)

router = APIRouter(prefix="/api/pro", tags=["pro-suite"])
public_pro_router = APIRouter(tags=["pro-public"])

MASK_TOKEN = "********"
SENSITIVE_PRO_KEYS = (
    "emby_api_key",
    "emby_webhook_secret",
    "sub_cookie_115",
    "tg_bot_token",
    "prowlarr_api_key",
    "nullbr_api_key",
    "hdhive_credential",
    "assrt_token",
    "dandan_app_secret",
    "asr_api_key",
)

ALLOWED_PRO_CONFIG_KEYS = frozenset(
    set(SENSITIVE_PRO_KEYS)
    | {
        "emby_url",
        "emby_servers",
        "path_mappings",
        "enable_copy_play",
        "temp_play_cid",
        "ua_whitelist",
        "max_concurrent_streams",
        "enable_web_danmu",
        "emby_gateway_dedicated_host",
        "allow_insecure_http_emby",
        "poster_style",
        "tg_chat_id",
        "tg_bot_commands_enabled",
        "tg_bot_allow_save",
        "tg_allowed_user_ids",
        "default_save_cid",
        "prowlarr_url",
        "nullbr_app_id",
        "pansou_url",
        "danmu_api_base",
        "dandan_app_id",
        "asr_api_base",
        "asr_model",
        "intel_auto_harvest",
        "intel_harvest_hours",
        "prefer_direct_play_format",
        "sync_guard_enabled",
        "sync_guard_max_ratio",
        "sync_guard_min_count",
        "enable_category_routing",
    }
)

_GATEWAY_REQ_HEADER_WHITELIST = frozenset({
    "accept",
    "accept-language",
    "content-type",
    "range",
    "if-none-match",
    "if-modified-since",
    "user-agent",
    "x-emby-token",
    "x-emby-authorization",
    "x-mediabrowser-token",
    "x-emby-client",
    "x-emby-device-name",
    "x-emby-device-id",
    "x-emby-client-version",
})

_GATEWAY_RESP_HEADER_WHITELIST = frozenset({
    "content-type",
    "content-range",
    "accept-ranges",
    "etag",
    "last-modified",
    "cache-control",
    "x-emby-mediabrowser-version",
})

DEFAULT_CATEGORY_YAML_TEXT = """# 二级智能分类策略 (兼容 category.yaml 语法)
movie:
  漫威电影:
    keywords: 'marvel,marvel studios,漫威,复仇者联盟,蜘蛛侠,钢铁侠,美国队长,雷神,死侍,毒液,x战警,金刚狼'
  港台华语电影:
    origin_country: 'HK,TW,MO,!US,!GB'
  内地华语电影:
    origin_country: 'CN'
  内地华语电影:
    original_language: 'zh,cn,bo,za'
  国外高分电影:

tv:
  华语剧集:
    origin_country: 'CN,HK,TW,MO'
  华语剧集:
    original_language: 'zh,cn,yue'
  国外高分剧集:
"""


class ProBadJsonError(Exception):
    """请求载荷格式错误或不符合对象约束时抛出，统一映射为 4xx JSON 响应。"""

    def __init__(self, msg: str, status_code: int = 400) -> None:
        super().__init__(msg)
        self.msg = msg
        self.status_code = status_code


async def parse_strict_json_object(
    request: Request,
    allow_empty: bool = False,
    max_bytes: int = 262144,
) -> Dict[str, Any]:
    raw = await request.body()
    if len(raw) > max_bytes:
        raise ProBadJsonError(f"请求体超过大小限制 ({max_bytes} bytes)", status_code=413)
    if not raw or not raw.strip():
        if allow_empty:
            return {}
        raise ProBadJsonError("请求体不能为空，必须提供合法的 JSON 对象", status_code=400)
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except Exception:
        raise ProBadJsonError("JSON 语法格式错误", status_code=400)
    if not isinstance(parsed, dict):
        raise ProBadJsonError("JSON 顶层结构必须为对象 (object)", status_code=400)
    return parsed


def redact_secrets_in_text(text: str, secrets_list: Sequence[str]) -> str:
    out = str(text or "")
    for sec in secrets_list:
        s = str(sec or "").strip()
        if len(s) >= 4:
            out = out.replace(s, "***")
    out = re.sub(r"(api_key=)[^&\s]+", r"\1***", out, flags=re.I)
    return out


def bind_secret_to_configured_origin(
    submitted_url: str,
    configured_url: str,
    submitted_secret: Any,
    saved_secret: str,
    service_label: str = "上游服务",
) -> Tuple[str, str]:
    """防止调用方覆盖上游 URL 的同时借用服务端已保存密钥外发 (P2-01 SSRF/密钥外带防护)。"""
    sub_u = str(submitted_url or "").strip()
    cfg_u = str(configured_url or "").strip()
    target_url = sub_u or cfg_u
    if not target_url:
        return "", ""

    parsed_target = urllib.parse.urlparse(target_url)
    if parsed_target.scheme.lower() not in ("http", "https") or not parsed_target.netloc:
        raise ProBadJsonError(f"{service_label} URL 协议或主机名不合法", status_code=400)

    raw_sec = str(submitted_secret or "").strip()
    explicit_new_secret = raw_sec if (raw_sec and raw_sec != MASK_TOKEN) else ""

    if sub_u and cfg_u:
        parsed_cfg = urllib.parse.urlparse(cfg_u)
        same_origin = (
            parsed_target.scheme.lower() == parsed_cfg.scheme.lower()
            and parsed_target.netloc.lower() == parsed_cfg.netloc.lower()
        )
        if not same_origin and not explicit_new_secret:
            raise ProBadJsonError(
                f"自定义 {service_label} 地址与已保存配置不同源，禁止复用服务端已保存密钥，请显式传入对应密钥",
                status_code=400,
            )

    final_secret = explicit_new_secret or str(saved_secret or "").strip()
    return target_url, final_secret


def _config_dir() -> str:
    return os.path.dirname(os.path.abspath(DB_PATH))


def _strm_root_dir() -> str:
    return os.environ.get("STRM_DIR") or STRM_ROOT


def _wash_quarantine_dir() -> str:
    return os.path.join(_config_dir(), "wash_quarantine")


def _sync_guard() -> SyncRemoveGuard:
    return get_global_sync_guard(os.path.join(_config_dir(), "sync_remove_guard.json"))


def _category_yaml_path() -> str:
    return os.path.join(_config_dir(), "category.yaml")


def _ensure_temp_play_bound() -> None:
    GLOBAL_TEMP_PLAY.bind_state_file(os.path.join(_config_dir(), "temp_play_records.json"))


def _get_pro_cfg(cfg: Dict[str, Any]) -> Dict[str, Any]:
    pro = cfg.get("pro_suite")
    return dict(pro) if isinstance(pro, dict) else {}


def _get_115_cookie(cfg: Dict[str, Any]) -> str:
    return str(cfg.get("cookie_115") or cfg.get("cookie") or "").strip()


def _get_share_token_secret(cfg: Dict[str, Any]) -> str:
    return str(cfg.get("strm_play_secret") or cfg.get("secret_key") or "mh_pro_share_grant_key").strip()


def _resolve_secret_input(submitted: Any, existing: Any) -> str:
    val = str(submitted or "").strip()
    if val == MASK_TOKEN:
        return str(existing or "").strip()
    return val


_SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")

# Webhook 防重放缓存 + 频率限制 + 并发信号量
_WEBHOOK_LOCK = threading.Lock()
_WEBHOOK_REPLAY_SEEN: "OrderedDict[str, float]" = OrderedDict()
_WEBHOOK_IP_HITS: Dict[str, List[float]] = {}
_WEBHOOK_SEMAPHORE = asyncio.Semaphore(4)


def _resolve_115_direct_url(pickcode: str, user_agent: str, cookie: str) -> str:
    download_url, _dl_cookie, _meta = resolve_115_downurl_payload(
        cookie=cookie,
        pick_code=pickcode,
        user_agent=user_agent,
    )
    if not download_url:
        raise RuntimeError(f"未能从 115 获取直链 (pickcode={pickcode})")
    return download_url


def _is_loopback_host(hostname: str) -> bool:
    h = str(hostname or "").strip().lower()
    if h in ("localhost", "127.0.0.1", "::1"):
        return True
    try:
        return ipaddress.ip_address(h).is_loopback
    except ValueError:
        return False


# ============================================================
# 0. 全局 Pro 配置读写（深度脱敏输出模型 + 写入字段白名单）
# ============================================================

@router.get("/config")
async def get_pro_suite_config() -> Dict[str, Any]:
    _ensure_temp_play_bound()
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    safe_pro: Dict[str, Any] = {}
    configured_secrets: Dict[str, bool] = {}

    for k, v in pro.items():
        if k == "totp_secret" or k not in ALLOWED_PRO_CONFIG_KEYS:
            continue
        if k in SENSITIVE_PRO_KEYS:
            has_val = bool(str(v or "").strip())
            configured_secrets[k] = has_val
            safe_pro[k] = MASK_TOKEN if has_val else ""
        elif k == "emby_servers" and isinstance(v, list):
            masked_servers: List[Dict[str, Any]] = []
            for srv in v:
                if not isinstance(srv, dict):
                    continue
                has_sk = bool(str(srv.get("api_key") or "").strip())
                masked_servers.append({
                    "id": str(srv.get("id") or ""),
                    "name": str(srv.get("name") or ""),
                    "url": str(srv.get("url") or ""),
                    "api_key": MASK_TOKEN if has_sk else "",
                    "has_api_key": has_sk,
                })
            safe_pro["emby_servers"] = masked_servers
        else:
            safe_pro[k] = v

    for sk in SENSITIVE_PRO_KEYS:
        configured_secrets.setdefault(sk, False)
    safe_pro["totp_enabled"] = bool(pro.get("totp_enabled") and str(pro.get("totp_secret") or "").strip())

    guard = _sync_guard()
    return {
        "ok": True,
        "pro_suite": safe_pro,
        "configured_secrets": configured_secrets,
        "cookie_115_ready": bool(_get_115_cookie(cfg)),
        "styles": list(STYLE_NAMES),
        "wash_policies": list(DEFAULT_WASH_POLICIES.values()),
        "cache_302": GLOBAL_302_CACHE.stats(),
        "temp_play_active": len(GLOBAL_TEMP_PLAY.active_records()),
        "sync_guard_pending": len([e for e in guard.list_events() if e.get("status") == "pending_confirm"]),
    }


@router.post("/config")
async def update_pro_suite_config(request: Request) -> Response:
    body = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    cur_pro = _get_pro_cfg(cfg)

    old_srv_keys: Dict[str, str] = {}
    for srv in (cur_pro.get("emby_servers") or []):
        if isinstance(srv, dict) and srv.get("id"):
            old_srv_keys[str(srv["id"])] = str(srv.get("api_key") or "")

    for k, v in body.items():
        if k in ("totp_secret", "totp_enabled"):
            continue
        if k not in ALLOWED_PRO_CONFIG_KEYS:
            return JSONResponse(status_code=400, content={"ok": False, "msg": f"不允许的配置字段: {k}"})
        if k in SENSITIVE_PRO_KEYS:
            cur_pro[k] = _resolve_secret_input(v, cur_pro.get(k))
        elif k == "emby_servers":
            if not isinstance(v, list):
                return JSONResponse(status_code=400, content={"ok": False, "msg": "emby_servers 必须为数组"})
            clean_srvs: List[Dict[str, Any]] = []
            for srv in v[:20]:
                if not isinstance(srv, dict):
                    continue
                sid = str(srv.get("id") or "").strip()
                if not sid:
                    continue
                clean_srvs.append({
                    "id": sid,
                    "name": str(srv.get("name") or sid).strip(),
                    "url": str(srv.get("url") or "").strip(),
                    "api_key": _resolve_secret_input(srv.get("api_key"), old_srv_keys.get(sid, "")),
                })
            cur_pro["emby_servers"] = clean_srvs
        else:
            cur_pro[k] = v

    cfg["pro_suite"] = cur_pro
    save_config(cfg)
    return JSONResponse(content={"ok": True})


# ============================================================
# 1. 封面大师 (Poster Master — 密钥与配置实例同源绑定)
# ============================================================

@router.get("/poster/libraries")
@router.post("/poster/libraries")
async def api_poster_libraries(request: Request, emby_url: str = "", api_key: str = "") -> Response:
    req_url = emby_url
    req_key = api_key or request.headers.get("X-Emby-Token", "")
    if request.method == "POST":
        body = await parse_strict_json_object(request, allow_empty=True)
        req_url = str(body.get("emby_url") or req_url or "").strip()
        req_key = str(body.get("api_key") or body.get("emby_api_key") or req_key or "").strip()
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    def_url, def_key = resolve_emby_server_config(pro, cfg)
    e_url, e_key = bind_secret_to_configured_origin(req_url, def_url, req_key, def_key, "Emby")
    if not e_url or not e_key:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请先填写 Emby 地址与 API Key"})
    try:
        libs = await asyncio.to_thread(fetch_emby_libraries, e_url, e_key)
        return JSONResponse(content={"ok": True, "libraries": libs})
    except Exception as exc:
        return JSONResponse(
            status_code=502,
            content={"ok": False, "msg": f"连接 Emby 失败: {redact_secrets_in_text(str(exc), [e_key, def_key])}"},
        )


@router.post("/poster/generate")
async def api_poster_generate(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    def_url, def_key = resolve_emby_server_config(pro, cfg)
    e_url, e_key = bind_secret_to_configured_origin(
        str(data.get("emby_url") or ""), def_url, data.get("emby_api_key"), def_key, "Emby"
    )
    lib_id = str(data.get("library_id") or "").strip()
    title_cn = str(data.get("title_cn") or "精选媒体库").strip()
    title_en = str(data.get("title_en") or "FEATURED LIBRARY").strip()
    style = str(data.get("style") or pro.get("poster_style") or "single_2").strip()
    gradient = str(data.get("gradient") or "auto").strip()
    badge_style = str(data.get("badge_style") or "badge").strip()
    show_badge = bool(data.get("show_badge", True))
    push_to_emby = bool(data.get("push_to_emby", True))

    if not (e_url and e_key and lib_id):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "缺少 Emby 地址、API Key 或媒体库 ID"})
    try:
        res = await asyncio.to_thread(
            generate_and_push_emby_library_cover,
            emby_url=e_url,
            api_key=e_key,
            library_id=lib_id,
            title_cn=title_cn,
            title_en=title_en,
            style=style,
            gradient=gradient,
            show_badge=show_badge,
            badge_style=badge_style,
            push_to_emby=push_to_emby,
        )
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(
            status_code=500,
            content={"ok": False, "msg": f"生成封面失败: {redact_secrets_in_text(str(exc), [e_key, def_key])}"},
        )


# ============================================================
# 2. 多 Emby 安全 302 直链反代（条目级播放授权 + 隐私隔离网关）
# ============================================================

@router.get("/emby302/status")
async def api_emby302_status() -> Dict[str, Any]:
    _ensure_temp_play_bound()
    return {
        "ok": True,
        "cache": GLOBAL_302_CACHE.stats(),
        "active_temp_copies": GLOBAL_TEMP_PLAY.active_records(),
    }


@router.post("/emby302/cleanup-temp")
async def api_emby302_cleanup_temp() -> Dict[str, Any]:
    _ensure_temp_play_bound()
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    main_ck = _get_115_cookie(cfg)
    sub_ck = str(pro.get("sub_cookie_115") or "").strip()
    expired = GLOBAL_TEMP_PLAY.collect_expired(now=1e18)
    deleted = 0
    if (main_ck or sub_ck) and expired:
        deleted, failed = await asyncio.to_thread(delete_115_temp_records_to_recycle, main_ck, expired, sub_ck)
        if failed:
            GLOBAL_TEMP_PLAY.restore_failed_records(failed)
    elif expired:
        GLOBAL_TEMP_PLAY.restore_failed_records(expired)
    revoked_shares = 0
    if main_ck:
        revoked_shares = await asyncio.to_thread(retry_pending_share_revocations, main_ck)
    return {
        "ok": True,
        "expired_count": len(expired),
        "deleted_to_recycle_bin": deleted,
        "revoked_temp_shares": revoked_shares,
    }


def _is_direct_video_stream_tail(stream_tail: str) -> bool:
    """仅拦截真正的视频直连流 (stream / stream.mkv / original / original.mp4)，放行字幕、HLS(m3u8/ts)与缩略图等子路径。"""
    tail = str(stream_tail or "").strip().lstrip("/").lower()
    if "/" in tail:
        return False
    if tail.endswith((".m3u8", ".ts", ".m4s", ".mpd", ".vtt", ".srt", ".ass", ".ssa", ".jpg", ".png", ".webp", ".bif")):
        return False
    return tail in ("stream", "original") or tail.startswith(("stream.", "original."))


async def _handle_emby_302_stream(server_id: str, item_id: str, stream_tail: str, request: Request) -> Response:
    if is_blocked_security_uri(request.url.path):
        return Response(status_code=403, content="Forbidden by Security Shield")
    if not _is_direct_video_stream_tail(stream_tail):
        rel_upstream = f"emby/Videos/{item_id}/{stream_tail.lstrip('/')}"
        if server_id:
            rel_upstream = f"s/{server_id}/{rel_upstream}"
        return await public_emby_security_gateway(rel_upstream, request)
    if not _SAFE_ID_RE.match(str(item_id or "")):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "非法的条目 ID"})

    _ensure_temp_play_bound()
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    emby_url, cfg_emby_key = resolve_emby_server_config(pro, cfg, server_id=server_id)
    if not emby_url:
        return JSONResponse(status_code=503, content={"ok": False, "msg": "302 反代尚未配置 Emby 上游地址"})

    ua = request.headers.get("user-agent") or "Mozilla/5.0"
    client_ip = request.client.host if request.client else "unknown"
    is_head = request.method.upper() == "HEAD"
    range_hdr = str(request.headers.get("range") or "").strip().lower()
    is_byte_probe = is_head or range_hdr in ("bytes=0-0", "bytes=0-1")

    # 1. 客户端机型白名单、爬虫拦截与并发流控网关保护
    from ..services.emby_enhancer import GLOBAL_TRAFFIC_GUARD, record_playback_event

    raw_wl = str(pro.get("ua_whitelist") or "").strip()
    wl_tokens = [x.strip() for x in raw_wl.split(",") if x.strip()] if raw_wl else []
    try:
        max_streams = max(0, int(pro.get("max_concurrent_streams") or 0))
    except (TypeError, ValueError):
        max_streams = 0
    perm = GLOBAL_TRAFFIC_GUARD.check_play_permission(
        client_ip=client_ip,
        user_agent=ua,
        item_id=item_id,
        ua_whitelist=wl_tokens,
        max_concurrent_streams=max_streams,
        is_probe=is_byte_probe,
    )
    if not perm.get("allowed"):
        return JSONResponse(status_code=int(perm.get("code") or 403), content={"ok": False, "msg": perm.get("reason")})

    # 2. P0-01 强制播放用户身份与条目/媒体源访问权验证（先于任何 STRM 读取、缓存访问或 115 调用！）
    caller_token = extract_emby_caller_token(dict(request.query_params), dict(request.headers))
    media_source_id = str(request.query_params.get("MediaSourceId") or "").strip()
    try:
        auth_ctx = await asyncio.to_thread(
            authorize_emby_item_playback,
            emby_url,
            caller_token,
            cfg_emby_key,
            item_id,
            media_source_id,
        )
    except EmbyPlaybackAuthError as auth_err:
        return JSONResponse(status_code=auth_err.status_code, content={"ok": False, "msg": str(auth_err)})

    item_path = str(auth_ctx.get("media_path") or auth_ctx.get("path") or "")
    verified_ms_id = str(auth_ctx.get("media_source_id") or media_source_id or item_id)
    verified_user = str(auth_ctx.get("user_name") or auth_ctx.get("user_id") or "Emby用户")

    sroot = _strm_root_dir()
    mappings = pro.get("path_mappings") or [
        {"emby_prefix": "/movie_strm", "local_prefix": sroot},
        {"emby_prefix": "/app/strm", "local_prefix": sroot},
    ]

    try:
        raw_strm_line = await asyncio.to_thread(read_strm_raw_line, item_path, mappings, [sroot])
        pickcode = extract_pickcode_from_strm_content(raw_strm_line)
        if not pickcode:
            if raw_strm_line.lower().startswith(("http://", "https://")):
                parsed_p = urllib.parse.urlparse(raw_strm_line)
                p_host = (parsed_p.hostname or "").strip().lower()
                is_meta_or_link_local = False
                try:
                    p_ip = ipaddress.ip_address(p_host)
                    is_meta_or_link_local = p_ip.is_link_local or p_ip.is_unspecified or str(p_ip) == "169.254.169.254"
                except ValueError:
                    pass
                if not p_host or is_meta_or_link_local:
                    return JSONResponse(status_code=403, content={"ok": False, "msg": "已拦截不安全的 STRM 外部跳转目标"})
                return RedirectResponse(
                    url=raw_strm_line,
                    status_code=302,
                    headers={
                        "Referrer-Policy": "no-referrer",
                        "Cache-Control": "no-store",
                        "X-302-Mode": "strm_url_passthrough",
                    },
                )
            # 非 STRM 本地媒体或无法解析 pickcode：直接透传回源 Emby 流式代理（绝不 307 自重定向造成死循环）
            rel_upstream = f"emby/Videos/{item_id}/{stream_tail}"
            if server_id:
                rel_upstream = f"s/{server_id}/{rel_upstream}"
            return await public_emby_security_gateway(rel_upstream, request)

        cookie = _get_115_cookie(cfg)
        if not cookie:
            return JSONResponse(status_code=503, content={"ok": False, "msg": "尚未配置 115 Cookie，无法解析 pickcode 直链"})

        # P0-01 & P1-07：严禁采信调用方提交的 fid，源文件 ID 仅从已授权媒体源的 pickcode 解析，且 HEAD 请求绝对只读
        copy_play_on = bool(pro.get("enable_copy_play", False)) and (not is_head)
        temp_cid = str(pro.get("temp_play_cid") or "").strip()
        src_fid = ""
        if copy_play_on and temp_cid:
            try:
                src_fid = await asyncio.to_thread(resolve_file_id_by_pick_code, cookie, pickcode)
            except Exception:
                src_fid = ""

        resolved = await asyncio.to_thread(
            resolve_302_play_url,
            pickcode=pickcode,
            user_agent=ua,
            cookie=cookie,
            downurl_resolver=_resolve_115_direct_url,
            sub_cookie=str(pro.get("sub_cookie_115") or ""),
            source_fid=src_fid,
            temp_dir_cid=temp_cid,
            enable_copy_play=copy_play_on,
            expected_name=os.path.basename(item_path or ""),
            cache_scope=f"{server_id}:{item_id}:{verified_ms_id}",
            read_only=is_head,
        )
        if not is_byte_probe:
            await asyncio.to_thread(
                record_playback_event,
                DB_PATH,
                str(auth_ctx.get("item_name") or os.path.splitext(os.path.basename(item_path or item_id))[0]),
                "play_302",
                item_id,
                "video",
                verified_user,
                ua[:48],
            )
        return RedirectResponse(
            url=resolved["url"],
            status_code=302,
            headers={
                "Referrer-Policy": "no-referrer",
                "Cache-Control": "no-store",
                "X-302-Mode": str(resolved.get("mode") or "direct_302"),
            },
        )
    except Exception as exc:
        return JSONResponse(
            status_code=502,
            content={"ok": False, "msg": f"302 直链解析失败: {redact_secrets_in_text(str(exc), [cfg_emby_key, caller_token])}"},
        )


@public_pro_router.api_route("/emby302/Videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
@public_pro_router.api_route("/emby302/videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
@public_pro_router.api_route("/emby302/emby/Videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
@public_pro_router.api_route("/emby302/emby/videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
async def public_emby_302_stream(item_id: str, stream_tail: str, request: Request) -> Response:
    return await _handle_emby_302_stream("", item_id, stream_tail, request)


@public_pro_router.api_route("/emby302/s/{server_id}/Videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
@public_pro_router.api_route("/emby302/s/{server_id}/videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
@public_pro_router.api_route("/emby302/s/{server_id}/emby/Videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
@public_pro_router.api_route("/emby302/s/{server_id}/emby/videos/{item_id}/{stream_tail:path}", methods=["GET", "HEAD"])
async def public_multi_emby_302_stream(server_id: str, item_id: str, stream_tail: str, request: Request) -> Response:
    return await _handle_emby_302_stream(server_id, item_id, stream_tail, request)


@public_pro_router.api_route("/emby302", methods=["GET", "HEAD"])
async def public_emby_security_gateway_root() -> Response:
    return JSONResponse(
        status_code=200,
        content={"ok": True, "service": "115-Media-Hub-Pro-Emby302-Gateway", "note": "Use dedicated Emby client or dedicated player host"},
    )


def _filter_gateway_request_headers(request: Request) -> Dict[str, str]:
    """P1-12 最小请求头白名单：严禁向 Emby 转发管理后台会话 Cookie 或非 MediaBrowser Authorization。"""
    fwd: Dict[str, str] = {}
    for hk, hv in request.headers.items():
        hkl = hk.lower()
        if hkl in _GATEWAY_REQ_HEADER_WHITELIST:
            fwd[hk] = hv
        elif hkl == "authorization" and str(hv or "").lstrip().lower().startswith("mediabrowser"):
            fwd[hk] = hv
    fwd.setdefault("User-Agent", "Mozilla/5.0")
    return fwd


def _filter_gateway_response_headers(up_headers: Any, emby_url: str, mount_prefix: str) -> Dict[str, str]:
    """P1-12 最小响应头白名单：严禁把上游 Set-Cookie 带回当前域名。"""
    out: Dict[str, str] = {
        "Referrer-Policy": "no-referrer",
        "X-Content-Type-Options": "nosniff",
    }
    for rk, rv in up_headers.items():
        rkl = rk.lower()
        if rkl in _GATEWAY_RESP_HEADER_WHITELIST:
            out[rk] = rv
        elif rkl == "location":
            rewritten_loc = rv
            if rewritten_loc.startswith(emby_url):
                rewritten_loc = mount_prefix + rewritten_loc[len(emby_url):]
            elif rewritten_loc.startswith("/"):
                rewritten_loc = mount_prefix + rewritten_loc
            out["Location"] = rewritten_loc
    return out


_GATEWAY_ADMIN_WRITE_PREFIXES = (
    "/system/",
    "/plugins",
    "/scheduledtasks",
    "/library/virtualfolders",
    "/library/mediafolders",
    "/users/new",
    "/configuration",
    "/packages",
    "/auth/keys",
)


def _is_blocked_gateway_admin_write(method: str, rel_path: str) -> bool:
    """P2-01/P1-12：透明播放网关禁止转发高危 Emby 管理写操作（关机、改密、建用户、删条目等）。"""
    m = str(method or "GET").upper()
    if m in ("GET", "HEAD", "OPTIONS"):
        return False
    norm = "/" + str(rel_path or "").lstrip("/").lower()
    if norm.startswith("/emby/"):
        norm = norm[5:]
    if any(norm.startswith(p) for p in _GATEWAY_ADMIN_WRITE_PREFIXES):
        return True
    if any(seg in norm for seg in ("/password", "/policy", "/configuration")):
        return True
    if m == "DELETE" and norm.startswith("/items"):
        return True
    return False


@public_pro_router.api_route("/emby302/{full_path:path}", methods=["GET", "POST", "DELETE", "HEAD", "OPTIONS"])
async def public_emby_security_gateway(full_path: str, request: Request) -> Response:
    """隔离式透明反向代理：剥离后台 Cookie / 上游 Set-Cookie，拦截高危管理写路径，强制非本地上游 TLS，阻断管理同源执行上游 HTML/JS，流式转发。"""
    if is_blocked_security_uri("/" + full_path):
        return Response(status_code=403, content="Blocked Connect/Exchange Security Policy")
    cfg = get_config()
    pro = _get_pro_cfg(cfg)

    server_id = ""
    rel_path = full_path
    if full_path.startswith("s/") and "/" in full_path[2:]:
        server_id, rel_path = full_path[2:].split("/", 1)
    elif full_path.startswith("s/") and "/" not in full_path[2:]:
        server_id = full_path[2:]
        rel_path = "System/Info/Public"

    if is_blocked_security_uri("/" + rel_path):
        return Response(status_code=403, content="Blocked Connect/Exchange Security Policy")
    if _is_blocked_gateway_admin_write(request.method, rel_path):
        return JSONResponse(status_code=403, content={"ok": False, "msg": "透明播放网关已拦截高危 Emby 管理写操作"})

    emby_url, _ = resolve_emby_server_config(pro, cfg, server_id=server_id)
    emby_url = emby_url.rstrip("/")
    if not emby_url or not emby_url.lower().startswith(("http://", "https://")):
        return Response(status_code=503, content="Emby upstream not configured")

    parsed_up = urllib.parse.urlparse(emby_url)
    if parsed_up.scheme.lower() != "https" and not _is_loopback_host(parsed_up.hostname or ""):
        if not bool(pro.get("allow_insecure_http_emby", False)):
            return JSONResponse(
                status_code=502,
                content={"ok": False, "msg": "安全策略要求远端 Emby 上游启用 HTTPS（内网明文调试需显式开启 allow_insecure_http_emby）"},
            )

    dedicated_host = str(pro.get("emby_gateway_dedicated_host") or "").strip().lower()
    req_host_full = str(request.headers.get("host") or "").strip().lower()
    req_host_name = req_host_full.split(":")[0].strip()
    if dedicated_host and ":" in dedicated_host:
        is_dedicated_player_origin = req_host_full == dedicated_host
    else:
        is_dedicated_player_origin = bool(dedicated_host and req_host_name == dedicated_host)

    rel_low = rel_path.lower()
    if not is_dedicated_player_origin and (
        rel_low.startswith("web/") or rel_low.endswith((".html", ".htm", ".js", ".mjs"))
    ):
        return JSONResponse(
            status_code=403,
            content={"ok": False, "msg": "禁止在管理后台同源域名提供上游 HTML/脚本，请为播放器配置独立域名 emby_gateway_dedicated_host"},
        )

    mount_prefix = f"/emby302/s/{server_id}" if server_id else "/emby302"
    qs = f"?{request.url.query}" if request.url.query else ""
    upstream = f"{emby_url}/{rel_path.lstrip('/')}{qs}"
    fwd_headers = _filter_gateway_request_headers(request)

    req_body = b""
    if request.method in ("POST",):
        req_body = await request.body()
        if len(req_body) > 4 * 1024 * 1024:
            return JSONResponse(status_code=413, content={"ok": False, "msg": "网关请求体超过 4MB 预算上限"})

    needs_body_rewrite = (
        "/playbackinfo" in rel_low
        or (is_dedicated_player_origin and ("htmlvideoplayer/plugin.js" in rel_low or rel_low.endswith("web/index.html")))
    )

    if needs_body_rewrite or request.method == "HEAD":
        try:
            async with httpx.AsyncClient(follow_redirects=False, timeout=25.0) as client:
                up_resp = await client.request(
                    method=request.method,
                    url=upstream,
                    headers=fwd_headers,
                    content=req_body if req_body else None,
                )
        except Exception:
            return JSONResponse(status_code=502, content={"ok": False, "msg": "连接上游 Emby 失败"})

        out_headers = _filter_gateway_response_headers(up_resp.headers, emby_url, mount_prefix)
        if request.method == "HEAD":
            return Response(status_code=up_resp.status_code, headers=out_headers)

        content_type = up_resp.headers.get("content-type", "")
        ct_low = content_type.lower()
        if not is_dedicated_player_origin and ("html" in ct_low or "javascript" in ct_low):
            return JSONResponse(status_code=403, content={"ok": False, "msg": "已拦截管理同源下的上游可执行网页响应"})

        if is_dedicated_player_origin and "htmlvideoplayer/plugin.js" in rel_low:
            patched_js = patch_emby_subtitle_cors_js(up_resp.content.decode("utf-8", "ignore"))
            out_headers["X-JS-Modified"] = "115-Media-Hub-Pro-CORS-Fix"
            return Response(content=patched_js, status_code=up_resp.status_code, media_type="application/javascript; charset=utf-8", headers=out_headers)

        if is_dedicated_player_origin and rel_low.endswith("web/index.html") and pro.get("enable_web_danmu", True):
            from ..services.danmu_gateway import inject_emby_web_enhancements

            injected_html = inject_emby_web_enhancements(up_resp.content.decode("utf-8", "ignore"))
            out_headers["X-HTML-Modified"] = "115-Media-Hub-Pro-Danmu-ExtPlayer"
            return Response(content=injected_html, status_code=up_resp.status_code, media_type="text/html; charset=utf-8", headers=out_headers)

        if "/playbackinfo" in rel_low and "json" in ct_low:
            try:
                pb_obj = json.loads(up_resp.content.decode("utf-8", "ignore"))
                m_id_match = re.search(r"/items/([^/?]+)/playbackinfo", "/" + rel_path, re.I)
                pb_item_id = m_id_match.group(1) if m_id_match else ""
                x_client = str(
                    request.query_params.get("X-Emby-Client")
                    or request.headers.get("x-emby-client")
                    or ""
                ).lower()
                ua_low = str(request.headers.get("user-agent") or "").lower()
                is_web_browser = (
                    "emby web" in x_client
                    or (
                        not x_client
                        and "mozilla/" in ua_low
                        and not any(k in ua_low for k in ("infuse", "vidhub", "senplayer", "hills", "potplayer", "mpv", "iina", "vlc", "kodi"))
                    )
                )
                # 仅当客户端本身在 query 中携带了令牌时透传（兼容 api_key 与 X-Emby-Token）
                raw_q_key = str(
                    request.query_params.get("api_key")
                    or request.query_params.get("X-Emby-Token")
                    or ""
                ).strip()
                if isinstance(pb_obj, dict) and isinstance(pb_obj.get("MediaSources"), list):
                    for ms in pb_obj["MediaSources"]:
                        if not isinstance(ms, dict):
                            continue
                        if is_web_browser:
                            # 网页端浏览器无法原生解码 DTS/TrueHD/Atmos/部分 HEVC MKV：保留 Emby 原生转码与直连协商，绝不强关转码或破坏 DirectStreamUrl！
                            continue
                        ms_id = str(ms.get("Id") or "")
                        target_item = pb_item_id or str(ms.get("ItemId") or ms_id.replace("mediasource_", ""))
                        raw_c = str(ms.get("Container") or "").strip().lstrip(".").lower()
                        container = "mkv" if (not raw_c or raw_c == "strm") else raw_c
                        ak_part = f"&api_key={urllib.parse.quote(raw_q_key)}" if raw_q_key else ""
                        # Emby 客户端会自动在相对 DirectStreamUrl 前拼接 serverAddress (/emby302/emby)，切勿重复拼 mount_prefix！
                        stream_u = f"/Videos/{target_item}/stream.{container}?MediaSourceId={urllib.parse.quote(ms_id)}&Static=true{ak_part}"
                        ms["IsRemote"] = False
                        ms["Protocol"] = "File"
                        ms["SupportsDirectPlay"] = False
                        ms["SupportsDirectStream"] = True
                        ms["SupportsTranscoding"] = False
                        ms["DirectStreamUrl"] = stream_u
                        ms["Path"] = f"/emby302_virtual/{target_item}.{container}"
                return JSONResponse(status_code=up_resp.status_code, content=pb_obj, headers=out_headers)
            except Exception:
                return Response(content=up_resp.content, status_code=up_resp.status_code, media_type=content_type, headers=out_headers)

        return Response(content=up_resp.content, status_code=up_resp.status_code, headers=out_headers)

    # P2-01：非重写型上游响应采用带 64MB 字节预算的流式转发，杜绝全量内存缓冲
    client = httpx.AsyncClient(follow_redirects=False, timeout=30.0)
    try:
        up_req = client.build_request(
            method=request.method,
            url=upstream,
            headers=fwd_headers,
            content=req_body if req_body else None,
        )
        up_stream = await client.send(up_req, stream=True)
    except Exception:
        await client.aclose()
        return JSONResponse(status_code=502, content={"ok": False, "msg": "连接上游 Emby 失败"})

    ct_low = str(up_stream.headers.get("content-type") or "").lower()
    if not is_dedicated_player_origin and ("html" in ct_low or "javascript" in ct_low):
        await up_stream.aclose()
        await client.aclose()
        return JSONResponse(status_code=403, content={"ok": False, "msg": "已拦截管理同源下的上游可执行网页响应"})

    out_headers = _filter_gateway_response_headers(up_stream.headers, emby_url, mount_prefix)
    max_stream_bytes = 64 * 1024 * 1024

    async def _iter_upstream():
        sent = 0
        try:
            async for chunk in up_stream.aiter_bytes(chunk_size=65536):
                sent += len(chunk)
                if sent > max_stream_bytes:
                    break
                yield chunk
        finally:
            await up_stream.aclose()
            await client.aclose()

    return StreamingResponse(
        _iter_upstream(),
        status_code=up_stream.status_code,
        headers=out_headers,
    )


# ============================================================
# 3. 权重洗版引擎（服务端固定根目录 + 限时计划 + 隔离恢复 + 索引同步）
# ============================================================

@router.post("/wash/score-test")
async def api_wash_score_test(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=False)
    title = str(data.get("title") or "").strip()
    try:
        size_gb = max(0.0, float(data.get("size_gb") or 0))
    except (TypeError, ValueError):
        raise ProBadJsonError("size_gb 必须为数字", status_code=400)
    try:
        policy_id = validate_wash_policy_id(str(data.get("policy_id") or "4k_quality_first"))
    except ValueError as ve:
        raise ProBadJsonError(str(ve), status_code=400)
    custom_rules = data.get("custom_rules") or []
    score, tags = score_media_item(title, size_bytes=int(size_gb * (1024 ** 3)), policy_id=policy_id, custom_rules=custom_rules)
    return {"ok": True, "title": title, "score": score, "tags": tags, "policy_id": policy_id}


@router.post("/wash/preview")
async def api_wash_preview(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=False)
    raw_items = data.get("items") or []
    if not isinstance(raw_items, list):
        raise ProBadJsonError("items 必须为数组", status_code=400)
    try:
        policy_id = validate_wash_policy_id(str(data.get("policy_id") or "4k_quality_first"))
    except ValueError as ve:
        raise ProBadJsonError(str(ve), status_code=400)
    custom_rules = data.get("custom_rules") or []
    candidates = [
        MediaCandidate(
            fid=str(x.get("fid") or ""),
            parent_id=str(x.get("parent_id") or ""),
            name=str(x.get("name") or ""),
            path=str(x.get("path") or ""),
            size=int(x.get("size") or 0),
            sha1=str(x.get("sha1") or ""),
            tmdb_id=str(x.get("tmdb_id") or ""),
            category=str(x.get("category") or ""),
            is_dir=bool(x.get("is_dir", False)),
        )
        for x in raw_items
        if isinstance(x, dict) and x.get("fid")
    ]
    return plan_weighted_wash(candidates, policy_id=policy_id, custom_rules=custom_rules)


@router.post("/wash/scan-local")
async def api_wash_scan_local(request: Request) -> Response:
    """扫描服务端受管 STRM 根目录（忽略客户端传入的任意路径），生成带指纹和有效期的持久化洗版计划。"""
    data = await parse_strict_json_object(request, allow_empty=True)
    if "strm_root" in data and os.path.abspath(str(data["strm_root"])) != os.path.abspath(_strm_root_dir()):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "安全边界限制：扫描根目录仅由服务端媒体库配置决定，禁止指定外部目录"})
    try:
        policy_id = validate_wash_policy_id(str(data.get("policy_id") or "4k_quality_first"))
        plan = await asyncio.to_thread(create_local_wash_plan, DB_PATH, _strm_root_dir(), policy_id)
        return JSONResponse(content=plan)
    except ValueError as ve:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(ve)})


@router.post("/wash/execute-local")
async def api_wash_execute_local(request: Request) -> Response:
    """仅执行已确认且未过期的持久化 `plan_id`：校验受管状态与文件指纹后移入隔离区，并同步清理本地索引。"""
    data = await parse_strict_json_object(request, allow_empty=False)
    if "strm_root" in data and os.path.abspath(str(data["strm_root"])) != os.path.abspath(_strm_root_dir()):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "安全边界限制：禁止在请求中覆盖服务端 STRM 根目录"})
    plan_id = str(data.get("plan_id") or "").strip()
    if not plan_id:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "执行洗版必须先扫描生成计划并提交已确认的 plan_id"})
    try:
        res = await asyncio.to_thread(
            execute_local_wash_plan,
            DB_PATH,
            _strm_root_dir(),
            plan_id,
            _wash_quarantine_dir(),
        )
        return JSONResponse(content=res)
    except ValueError as ve:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(ve)})


@router.post("/wash/restore")
async def api_wash_restore_local(request: Request) -> Response:
    """一键从隔离区无损恢复指定 `plan_id` 清理的 STRM 文件。"""
    data = await parse_strict_json_object(request, allow_empty=False)
    plan_id = str(data.get("plan_id") or "").strip()
    if not plan_id:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请提供需恢复的洗版 plan_id"})
    try:
        res = await asyncio.to_thread(
            restore_wash_quarantine,
            DB_PATH,
            _strm_root_dir(),
            plan_id,
            _wash_quarantine_dir(),
        )
        return JSONResponse(content=res)
    except ValueError as ve:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(ve)})


@router.post("/wash/empty-folders")
async def api_find_empty_folders(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=False)
    nodes = data.get("nodes") or []
    protected_ids = data.get("protected_ids") or []
    video_only = bool(data.get("video_only", False))
    empty = find_empty_folders_bottom_up(nodes, protected_ids=protected_ids, video_only=video_only)
    return {"ok": True, "empty_count": len(empty), "empty_folders": empty}


# ============================================================
# 4. 目录树同步「防误删熔断保护」（带世代核验与逐条事务审计）
# ============================================================

@router.get("/sync-guard/events")
async def api_sync_guard_events() -> Dict[str, Any]:
    events = _sync_guard().list_events()
    return {"ok": True, "count": len(events), "events": events}


@router.post("/sync-guard/approve")
async def api_sync_guard_approve(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    eid = str(data.get("event_id") or "").strip()
    if not eid:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "缺少 event_id"})
    guard = _sync_guard()
    res = await asyncio.to_thread(
        guard.execute_approved_event,
        eid,
        DB_PATH,
        delete_managed_strm_file,
        _strm_root_dir(),
    )
    status_code = 200 if res.get("ok") else 409
    return JSONResponse(status_code=status_code, content=res)


@router.post("/sync-guard/cancel")
async def api_sync_guard_cancel(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    eid = str(data.get("event_id") or "").strip()
    if not eid:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "缺少 event_id"})
    ok = _sync_guard().cancel_event(eid)
    return JSONResponse(status_code=200 if ok else 409, content={"ok": ok, "event_id": eid})


# ============================================================
# 5. 115 分享免转存秒生 STRM & 短期单文件签名令牌 302 播放
# ============================================================

@router.post("/share-strm/generate")
async def api_share_strm_generate(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    share_url = str(data.get("share_url") or "").strip()
    receive_code = str(data.get("receive_code") or "").strip()
    subfolder = str(data.get("subfolder") or "").strip()

    sroot_real = os.path.realpath(_strm_root_dir())
    req_out = str(data.get("output_root") or os.path.join(sroot_real, "分享秒播")).strip()
    out_real = os.path.realpath(req_out)
    try:
        if os.path.commonpath([sroot_real, out_real]) != sroot_real:
            return JSONResponse(status_code=400, content={"ok": False, "msg": "输出目录必须位于受管 STRM 根目录之内"})
    except ValueError:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "输出目录跨盘符不合法"})

    ext_base = str(
        data.get("external_base_url")
        or cfg.get("strm_proxy_base_url")
        or str(request.base_url).rstrip("/")
    ).strip()
    cookie = _get_115_cookie(cfg)
    token_secret = _get_share_token_secret(cfg)

    if not share_url:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请填写 115 分享链接"})
    try:
        res = await asyncio.to_thread(
            generate_strm_from_share,
            share_input=share_url,
            output_root=out_real,
            external_base_url=ext_base,
            receive_code=receive_code,
            cookie=cookie,
            subfolder_name=subfolder,
            db_path=DB_PATH,
            token_secret=token_secret,
        )
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=500, content={"ok": False, "msg": f"分享秒生 STRM 失败: {exc}"})


@router.post("/share-strm/revoke")
async def api_share_strm_revoke(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    grant_id = str(data.get("grant_id") or "").strip()
    share_code = str(data.get("share_code") or "").strip()
    if not (grant_id or share_code):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "请指定需撤销的 grant_id 或 share_code"})
    revoked = await asyncio.to_thread(revoke_share_grants, DB_PATH, share_code, grant_id)
    if grant_id:
        GLOBAL_302_CACHE.invalidate_pickcodes([f"share:{grant_id}"])
    return JSONResponse(content={"ok": True, "revoked_count": revoked})


@public_pro_router.api_route("/api/pro/share-strm/play/{grant_id}/{fid}/{filename:path}", methods=["GET", "HEAD"])
async def public_share_strm_play_signed(grant_id: str, fid: str, filename: str, request: Request) -> Response:
    """P1-03：每次播放（含热缓存命中前）强制校验短期单文件范围 HMAC 令牌与数据库撤销状态，提取码仅存服务端。"""
    if not (_SAFE_ID_RE.match(grant_id) and _SAFE_ID_RE.match(fid)):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "msg": "分享播放参数不合法"},
            headers={"Cache-Control": "no-store"},
        )
    try:
        exp = int(request.query_params.get("exp") or 0)
    except (TypeError, ValueError):
        exp = 0
    sig = str(request.query_params.get("sig") or "").strip()

    cfg = get_config()
    token_secret = _get_share_token_secret(cfg)
    try:
        grant = await asyncio.to_thread(
            verify_and_load_share_grant,
            DB_PATH,
            token_secret,
            grant_id,
            fid,
            exp,
            sig,
        )
    except ShareGrantError as ge:
        return JSONResponse(
            status_code=403,
            content={"ok": False, "msg": str(ge)},
            headers={"Cache-Control": "no-store"},
        )

    cookie = _get_115_cookie(cfg)
    if not cookie:
        return JSONResponse(
            status_code=503,
            content={"ok": False, "msg": "未配置 115 Cookie，无法解析分享直链"},
            headers={"Cache-Control": "no-store"},
        )

    ua = request.headers.get("user-agent") or "Mozilla/5.0"
    cache_key = f"share:{grant_id}:{fid}"
    no_store_headers = {
        "Referrer-Policy": "no-referrer",
        "Cache-Control": "no-store, no-cache, must-revalidate, private",
        "Pragma": "no-cache",
    }

    cached = GLOBAL_302_CACHE.get(cache_key, ua)
    if cached:
        return RedirectResponse(url=cached, status_code=302, headers=no_store_headers)

    try:
        url = await asyncio.to_thread(
            resolve_share_file_downurl,
            str(grant["share_code"]),
            str(grant["receive_code"]),
            fid,
            cookie,
            ua,
        )
        GLOBAL_302_CACHE.set(cache_key, ua, url, ttl=1800, pickcode_tag=f"share:{grant_id}")
        return RedirectResponse(url=url, status_code=302, headers=no_store_headers)
    except Exception as exc:
        return JSONResponse(
            status_code=502,
            content={"ok": False, "msg": redact_secrets_in_text(str(exc), [str(grant.get("receive_code") or "")])},
            headers={"Cache-Control": "no-store"},
        )


@public_pro_router.api_route("/api/pro/share-strm/play/{share_code}/{receive_code}/{fid}/{filename:path}", methods=["GET", "HEAD"])
async def public_share_strm_play_legacy_disabled(share_code: str, receive_code: str, fid: str, filename: str) -> Response:
    return JSONResponse(
        status_code=410,
        content={"ok": False, "msg": "旧版含提取码分享链接已下线，请重新生成无密码签名分享 STRM"},
        headers={"Cache-Control": "no-store"},
    )


# ============================================================
# 6. 二级分类策略 (category.yaml)
# ============================================================

@router.get("/category-policy")
async def api_get_category_policy() -> Dict[str, Any]:
    text = DEFAULT_CATEGORY_YAML_TEXT
    cpath = _category_yaml_path()
    if os.path.isfile(cpath):
        try:
            with open(cpath, "r", encoding="utf-8") as f:
                text = f.read()
        except OSError:
            pass
    return {"ok": True, "yaml": text}


@router.post("/category-policy")
async def api_save_category_policy(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    yaml_text = str(data.get("yaml") or "")
    try:
        parsed = parse_simple_category_yaml(yaml_text)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": f"YAML 校验失败: {exc}"})

    cpath = _category_yaml_path()
    os.makedirs(os.path.dirname(cpath), exist_ok=True)
    tmp_cpath = f"{cpath}.tmp"
    with open(tmp_cpath, "w", encoding="utf-8") as f:
        f.write(yaml_text)
    os.replace(tmp_cpath, cpath)

    test_meta = data.get("test_meta")
    test_result = None
    if isinstance(test_meta, dict):
        kind = detect_media_kind([str(test_meta.get("filename") or test_meta.get("title") or "")])
        if test_meta.get("media_kind") in ("movie", "tv", "music"):
            kind = test_meta["media_kind"]
        test_result = {"media_kind": kind, "category": classify_media_metadata(kind, test_meta, policy=parsed or None)}

    return JSONResponse(content={"ok": True, "rule_groups": {k: len(v) for k, v in parsed.items()}, "test_result": test_result})


# ============================================================
# 7. Emby 高颜值海报通知 Webhook（强制独立鉴权 + 防重放 + 预算）
# ============================================================

def _verify_emby_webhook_auth_and_replay(request: Request, raw_body: bytes, secret: str) -> Tuple[bool, int, str, str]:
    """校验 Emby Webhook 独立密钥或 HMAC-SHA256 签名、时戳及单 IP 限频。"""
    client_ip = request.client.host if request.client else "unknown"
    now = time.time()
    with _WEBHOOK_LOCK:
        hits = [t for t in _WEBHOOK_IP_HITS.get(client_ip, []) if now - t < 60.0]
        if len(hits) >= 30:
            return False, 429, "Webhook 请求频率超出预算上限", ""
        hits.append(now)
        _WEBHOOK_IP_HITS[client_ip] = hits

    ts_hdr = str(request.headers.get("X-Webhook-Timestamp") or request.query_params.get("ts") or "").strip()
    if ts_hdr:
        try:
            ts_val = int(ts_hdr)
        except ValueError:
            return False, 401, "Webhook 时间戳格式非法", ""
        if abs(int(now) - ts_val) > 300:
            return False, 401, "Webhook 时间戳已超出 300 秒防重放窗口", ""

    sig_hdr = str(request.headers.get("X-Webhook-Signature") or "").strip()
    if sig_hdr:
        if not ts_hdr:
            return False, 401, "使用 HMAC 签名时必须提供 X-Webhook-Timestamp", ""
        sig_clean = sig_hdr[7:] if sig_hdr.lower().startswith("sha256=") else sig_hdr
        expected = hmac.new(
            secret.encode("utf-8"),
            ts_hdr.encode("utf-8") + b"." + raw_body,
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(sig_clean.lower(), expected.lower()):
            return False, 401, "Webhook HMAC 签名验证失败", ""
    else:
        token = str(
            request.headers.get("X-Emby-Webhook-Token")
            or request.headers.get("X-Webhook-Token")
            or request.query_params.get("token")
            or ""
        ).strip()
        if not token or not hmac.compare_digest(token, secret):
            return False, 401, "Webhook 认证密钥无效或缺失", ""

    event_id = str(request.headers.get("X-Webhook-Event-Id") or "").strip()
    if not event_id:
        event_id = hashlib.sha256(raw_body).hexdigest()

    with _WEBHOOK_LOCK:
        for k, exp in list(_WEBHOOK_REPLAY_SEEN.items()):
            if now >= exp:
                _WEBHOOK_REPLAY_SEEN.pop(k, None)
        if event_id in _WEBHOOK_REPLAY_SEEN:
            return True, 200, "duplicate", event_id
        _WEBHOOK_REPLAY_SEEN[event_id] = now + 600.0
        while len(_WEBHOOK_REPLAY_SEEN) > 1024:
            _WEBHOOK_REPLAY_SEEN.popitem(last=False)

    return True, 200, "ok", event_id


@public_pro_router.post("/api/pro/webhook/emby")
async def public_emby_poster_webhook(request: Request) -> Response:
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    webhook_secret = str(pro.get("emby_webhook_secret") or "").strip()
    if not webhook_secret:
        return JSONResponse(
            status_code=403,
            content={"ok": False, "msg": "尚未配置独立 emby_webhook_secret，已拒绝未受保护的公开 Webhook 调用"},
        )

    raw_body = await request.body()
    if len(raw_body) > 65536:
        return JSONResponse(status_code=413, content={"ok": False, "msg": "Webhook 载荷超出 64KB 上限"})

    ok_auth, st_code, reason, _ev_id = _verify_emby_webhook_auth_and_replay(request, raw_body, webhook_secret)
    if not ok_auth:
        return JSONResponse(status_code=st_code, content={"ok": False, "msg": reason})
    if reason == "duplicate":
        return JSONResponse(status_code=200, content={"ok": True, "duplicate": True, "pushed_telegram": False})

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except Exception:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "Webhook JSON 格式非法"})
    if not isinstance(payload, dict):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "Webhook 载荷必须为 JSON 对象"})

    async with _WEBHOOK_SEMAPHORE:
        parsed = parse_emby_webhook_event(payload)
        ev_low = str(parsed.get("event") or "").lower()
        from ..services.emby_enhancer import GLOBAL_TRAFFIC_GUARD, record_playback_event

        user_obj = payload.get("User") or {}
        sess_obj = payload.get("Session") or {}
        u_name = str(user_obj.get("Name") or "家庭成员")
        i_id = str(parsed.get("item_id") or "")
        if ev_low == "playback.start":
            GLOBAL_TRAFFIC_GUARD.notify_playback_session(u_name, i_id, stopped=False)
            await asyncio.to_thread(
                record_playback_event,
                DB_PATH,
                str(parsed.get("title") or ""),
                "playback.start",
                i_id,
                str(parsed.get("media_type") or "movie"),
                u_name,
                str(sess_obj.get("Client") or "Emby"),
            )
        elif ev_low == "playback.stop":
            GLOBAL_TRAFFIC_GUARD.notify_playback_session(u_name, i_id, stopped=True)

        bot_token = str(pro.get("tg_bot_token") or "").strip()
        chat_id = str(pro.get("tg_chat_id") or "").strip()
        emby_url, emby_key = resolve_emby_server_config(pro, cfg)

        backdrop_bytes = None
        if emby_url and emby_key and (parsed.get("item_id") or parsed.get("series_id")):
            backdrop_bytes = await asyncio.to_thread(
                fetch_emby_item_backdrop,
                emby_url,
                emby_key,
                str(parsed.get("item_id") or ""),
                str(parsed.get("series_id") or ""),
            )

        card_bytes = await asyncio.to_thread(
            render_notification_card,
            title=parsed["title"],
            subtitle=parsed["subtitle"],
            overview=parsed["overview"],
            badge_text=parsed["badge"],
            backdrop_bytes=backdrop_bytes,
        )
        pushed = False
        if bot_token and chat_id:
            caption = format_safe_html_caption(parsed["badge"], parsed["title"], parsed["subtitle"], parsed["overview"])
            tg_px = f"{cfg.get('tg_proxy_protocol', 'http')}://{cfg.get('tg_proxy_host')}:{cfg.get('tg_proxy_port')}" if (cfg.get("tg_proxy_enabled") and cfg.get("tg_proxy_host") and cfg.get("tg_proxy_port")) else ""
            await asyncio.to_thread(send_telegram_photo_or_text, bot_token, chat_id, caption, card_bytes, 15, tg_px)
            pushed = True
        return JSONResponse(content={"ok": True, "parsed": parsed, "pushed_telegram": pushed})


@router.post("/notify/test")
async def api_test_poster_notify(request: Request) -> Dict[str, Any]:
    data = await parse_strict_json_object(request, allow_empty=True)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    bot_token = _resolve_secret_input(data.get("tg_bot_token"), pro.get("tg_bot_token")) or str(pro.get("tg_bot_token") or "").strip()
    chat_id = str(data.get("tg_chat_id") or pro.get("tg_chat_id") or "").strip()
    card_bytes = await asyncio.to_thread(
        render_notification_card,
        title="115 Media Hub Pro · 海报通知测试",
        subtitle="多 Emby 302 反代 · 封面大师 · 权重洗版 已就绪",
        overview="当 Emby 触发开始播放、播放结束或新片入库事件时，系统将自动拉取剧照合成高颜值海报卡片推送至您的 Telegram。",
        badge_text="✨ 系统测试通知",
    )
    if not (bot_token and chat_id):
        return {"ok": True, "pushed": False, "msg": "卡片渲染成功（填写 TG Bot Token 与 Chat ID 后可实发推送）", "card_bytes": len(card_bytes or b"")}
    tg_px = f"{cfg.get('tg_proxy_protocol', 'http')}://{cfg.get('tg_proxy_host')}:{cfg.get('tg_proxy_port')}" if (cfg.get("tg_proxy_enabled") and cfg.get("tg_proxy_host") and cfg.get("tg_proxy_port")) else ""
    res = await asyncio.to_thread(
        send_telegram_photo_or_text,
        bot_token,
        chat_id,
        "<b>✨ 115 Media Hub Pro 高颜值海报通知测试成功！</b>",
        card_bytes,
        15,
        tg_px,
    )
    return {"ok": True, "pushed": True, "telegram_response": res}


@router.get("/omni-search")
async def api_omni_search(kw: str = "") -> Dict[str, Any]:
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    pansou_url = str(cfg.get("pansou_base_url") or pro.get("pansou_url") or "https://so.252035.xyz").strip()
    return await asyncio.to_thread(
        omni_search_resources,
        keyword=kw,
        pansou_url=pansou_url,
        prowlarr_url=str(pro.get("prowlarr_url") or ""),
        prowlarr_api_key=str(pro.get("prowlarr_api_key") or ""),
        nullbr_app_id=str(pro.get("nullbr_app_id") or ""),
        nullbr_api_key=str(pro.get("nullbr_api_key") or ""),
    )


# ============================================================
# 8. 实用增强工具箱：115 生活事件、STRM 前缀替换、HDHive 签到、会话绑定 2FA
# ============================================================

@router.get("/life-events")
async def api_poll_115_life_events(seconds: int = 600) -> Response:
    cfg = get_config()
    cookie = _get_115_cookie(cfg)
    if not cookie:
        return JSONResponse(status_code=400, content={"ok": False, "msg": "尚未配置 115 Cookie（请在参数配置页填写）"})
    now_ts = int(time.time())
    window = max(60, min(86400, int(seconds or 600)))
    try:
        res = await asyncio.to_thread(poll_115_life_events, cookie, now_ts - window, now_ts)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=502, content={"ok": False, "msg": f"拉取 115 生活事件失败: {exc}"})


@router.post("/strm-replace")
async def api_strm_batch_replace(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    old_prefix = str(data.get("old_prefix") or "").strip()
    new_prefix = str(data.get("new_prefix") or "").strip()
    dry_run = bool(data.get("dry_run", True))
    if "strm_root" in data and os.path.abspath(str(data["strm_root"])) != os.path.abspath(_strm_root_dir()):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "安全边界限制：仅允许在服务端受管 STRM 根目录内执行前缀替换"})
    if not dry_run and not bool(data.get("confirm", False)):
        return JSONResponse(status_code=400, content={"ok": False, "msg": "正式改写 STRM 前必须先预览并显式提交 confirm=true"})
    try:
        res = await asyncio.to_thread(batch_replace_strm_prefix, _strm_root_dir(), old_prefix, new_prefix, dry_run)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": str(exc)})


@router.post("/hdhive/checkin")
async def api_hdhive_checkin(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=True)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    cred = _resolve_secret_input(data.get("credential"), pro.get("hdhive_credential")) or str(pro.get("hdhive_credential") or "").strip()
    try:
        res = await asyncio.to_thread(run_hdhive_checkin, cred)
        return JSONResponse(content=res)
    except Exception as exc:
        return JSONResponse(status_code=400, content={"ok": False, "msg": redact_secrets_in_text(str(exc), [cred])})


@router.post("/2fa/setup")
async def api_2fa_setup(request: Request) -> Dict[str, Any]:
    cfg = get_config()
    secret = generate_totp_secret()
    uri = build_totp_uri(secret, account_name=str(cfg.get("username") or "admin"))
    request.session["pending_totp_setup"] = {
        "secret": secret,
        "expires_at": int(time.time()) + 600,
    }
    return {"ok": True, "secret": secret, "otpauth_uri": uri, "expires_in": 600}


@router.post("/2fa/verify")
async def api_2fa_verify(request: Request) -> Response:
    """P1-01 & P2-02：启用/轮换 TOTP 必须绑定当前会话内未过期的 setup 种子；已启用状态下轮换需先校验旧动态码，完成后吊销其他旧会话。"""
    data = await parse_strict_json_object(request, allow_empty=False)
    code = str(data.get("code") or "").strip()
    want_enable = bool(data.get("enable", False))
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    existing_secret = str(pro.get("totp_secret") or "").strip()
    already_enabled = bool(pro.get("totp_enabled") and existing_secret)

    if want_enable:
        pending = request.session.get("pending_totp_setup")
        if not isinstance(pending, dict) or not pending.get("secret"):
            return JSONResponse(status_code=400, content={"ok": False, "enabled": already_enabled, "msg": "请先调用 /api/pro/2fa/setup 发起绑定会话的 2FA 初始化流程"})
        if int(time.time()) > int(pending.get("expires_at") or 0):
            request.session.pop("pending_totp_setup", None)
            return JSONResponse(status_code=400, content={"ok": False, "enabled": already_enabled, "msg": "2FA 初始化会话已过期（10 分钟），请重新生成密钥"})
        target_secret = str(pending["secret"]).strip()
        sub_secret = str(data.get("secret") or "").strip()
        if sub_secret and not hmac.compare_digest(sub_secret, target_secret):
            return JSONResponse(status_code=400, content={"ok": False, "enabled": already_enabled, "msg": "提交的种子与当前会话初始化上下文不匹配"})

        if already_enabled:
            current_code = str(data.get("current_code") or "").strip()
            if not verify_totp_code(existing_secret, current_code):
                return JSONResponse(
                    status_code=403,
                    content={"ok": False, "enabled": True, "msg": "已开启双因素认证，轮换新密钥前必须提供当前生效的旧 6 位动态口令 (current_code)"},
                )

        if not verify_totp_code(target_secret, code):
            return JSONResponse(status_code=400, content={"ok": False, "enabled": already_enabled, "msg": "新密钥的 6 位动态口令校验未通过"})

        pro["totp_secret"] = target_secret
        pro["totp_enabled"] = True
        cfg["pro_suite"] = pro
        new_ver = int(cfg.get("auth_session_version") or 1) + 1
        cfg["auth_session_version"] = new_ver
        save_config(cfg)
        request.session.pop("pending_totp_setup", None)
        request.session["auth_ver"] = new_ver
        return JSONResponse(content={"ok": True, "enabled": True, "session_version": new_ver})

    # 仅校验当前已启用的 TOTP，不修改种子
    if not existing_secret:
        return JSONResponse(status_code=400, content={"ok": False, "enabled": False, "msg": "当前尚未绑定双因素认证密钥"})
    if not verify_totp_code(existing_secret, code):
        return JSONResponse(status_code=400, content={"ok": False, "enabled": already_enabled, "msg": "6 位动态口令校验未通过"})
    return JSONResponse(content={"ok": True, "enabled": already_enabled})


@router.post("/2fa/disable")
async def api_2fa_disable(request: Request) -> Response:
    data = await parse_strict_json_object(request, allow_empty=False)
    cfg = get_config()
    pro = _get_pro_cfg(cfg)
    cur_secret = str(pro.get("totp_secret") or "").strip()
    code = str(data.get("code") or "").strip()
    if cur_secret and pro.get("totp_enabled"):
        if not verify_totp_code(cur_secret, code):
            return JSONResponse(status_code=400, content={"ok": False, "msg": "关闭双因素认证需输入当前有效的 6 位动态口令"})
    pro["totp_enabled"] = False
    pro.pop("totp_secret", None)
    cfg["pro_suite"] = pro
    new_ver = int(cfg.get("auth_session_version") or 1) + 1
    cfg["auth_session_version"] = new_ver
    save_config(cfg)
    request.session.pop("pending_totp_setup", None)
    request.session["auth_ver"] = new_ver
    return JSONResponse(content={"ok": True, "enabled": False, "session_version": new_ver})
