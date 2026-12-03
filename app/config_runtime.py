import copy
from typing import Any, Dict, FrozenSet, Iterable, List, Tuple


# 非 provider 相关的顶层敏感 key
_STATIC_SENSITIVE_KEYS: Tuple[str, ...] = (
    "password",
    "notify_wecom_webhook",
    "notify_wecom_app_secret",
    "tmdb_api_key",
    "ai_match_api_key",
    "pansou_password",
    "pansou_token",
    "webhook_secret",
    "servarr_api_key",
    "emby_bridge_password",
    "strm_play_secret",
)

# pro_suite 嵌套敏感凭据（绝不从 /get_settings 导出明文）
PRO_SUITE_SENSITIVE_KEYS: Tuple[str, ...] = (
    "emby_api_key",
    "sub_cookie_115",
    "tg_bot_token",
    "prowlarr_api_key",
    "nullbr_api_key",
    "hdhive_credential",
    "assrt_token",
    "dandan_app_secret",
    "emby_webhook_secret",
)

# 彻底禁止出现在任何对外 JSON 载荷中的内部安全状态键
_INTERNAL_NEVER_EXPORT_TOP_KEYS: FrozenSet[str] = frozenset({
    "auth_session_version",
})
_PRO_NEVER_EXPORT_KEYS: FrozenSet[str] = frozenset({
    "totp_secret",
})

# 禁止通过通用 /save_settings 覆盖的受保护顶层键（2FA 与 Pro 配置必须走专用鉴权接口）
_PROTECTED_FROM_GENERIC_SAVE: FrozenSet[str] = frozenset({
    "pro_suite",
    "auth_session_version",
    "must_change_password",
    "sensitive_configured",
    "pro_suite_sensitive_configured",
    "cookie_health",
})

# 通用 /save_settings 允许写入的顶层补充字段白名单（其余允许项来自 default_config() 的已知 schema 键）
_EXTRA_ALLOWED_SAVE_KEYS: FrozenSet[str] = frozenset({
    "allow_unsigned_legacy_strm",
    "allow_client_strm_mode_override",
    "strm_proxy_mode",
    "cross_copy_temp_dir",
    "cross_copy_staging_retention_days",
    "cross_copy_delete_source_after",
    "monitor_run_retention",
    "emby_bridge_enabled",
    "emby_bridge_upstream",
    "emby_bridge_username",
    "emby_bridge_password",
    "notify_wecom_app_api_base",
})


def _build_sensitive_setting_keys() -> List[str]:
    keys: List[str] = list(_STATIC_SENSITIVE_KEYS)
    try:
        from .providers.registry import list_all as _list_all_providers
        for p in _list_all_providers():
            for ck in p.config_keys:
                if ck and ck not in keys:
                    keys.append(ck)
    except Exception:
        keys.extend(["cookie_115", "cookie_quark"])
    return keys


def _get_sensitive_keys() -> List[str]:
    return _build_sensitive_setting_keys()


def _is_blank_secret_value(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return str(value).strip() == ""
    return False


def scrub_pro_suite_payload(raw_pro: Any) -> Tuple[Dict[str, Any], Dict[str, bool]]:
    """深度清洗嵌套 `pro_suite` 字典：剥离 `totp_secret`，清空所有密钥（含 `emby_servers[].api_key`），仅返回配置布尔状态。"""
    if not isinstance(raw_pro, dict):
        return {}, {k: False for k in PRO_SUITE_SENSITIVE_KEYS}

    pro_copy = copy.deepcopy(raw_pro)
    configured: Dict[str, bool] = {}

    for drop_k in _PRO_NEVER_EXPORT_KEYS:
        pro_copy.pop(drop_k, None)

    for sk in PRO_SUITE_SENSITIVE_KEYS:
        has_val = bool(str(pro_copy.get(sk, "") or "").strip())
        configured[sk] = has_val
        if sk in pro_copy:
            pro_copy[sk] = ""

    if isinstance(pro_copy.get("emby_servers"), list):
        safe_servers: List[Dict[str, Any]] = []
        for srv in pro_copy["emby_servers"]:
            if not isinstance(srv, dict):
                continue
            srv_c = copy.deepcopy(srv)
            has_srv_key = bool(str(srv_c.get("api_key", "") or "").strip())
            srv_c["api_key"] = ""
            srv_c["api_key_configured"] = has_srv_key
            safe_servers.append(srv_c)
        pro_copy["emby_servers"] = safe_servers

    pro_copy["totp_enabled"] = bool(raw_pro.get("totp_enabled") and str(raw_pro.get("totp_secret", "") or "").strip())
    return pro_copy, configured


def merge_settings_preserve_sensitive(
    existing: Dict[str, Any],
    incoming: Dict[str, Any],
    sensitive_keys: Iterable[str] = None,
) -> Dict[str, Any]:
    if sensitive_keys is None:
        sensitive_keys = _get_sensitive_keys()
    current = copy.deepcopy(existing) if isinstance(existing, dict) else {}
    payload = incoming if isinstance(incoming, dict) else {}
    sensitive_key_set = set(sensitive_keys)

    try:
        from .core import default_config
        known_schema_keys = set(default_config().keys()) | sensitive_key_set | _EXTRA_ALLOWED_SAVE_KEYS
    except Exception:
        known_schema_keys = set(current.keys()) | sensitive_key_set | _EXTRA_ALLOWED_SAVE_KEYS

    allowed_keys = (set(current.keys()) | known_schema_keys) - _PROTECTED_FROM_GENERIC_SAVE
    merged = copy.deepcopy(current)
    password_changed = False

    for key, value in payload.items():
        if key in _PROTECTED_FROM_GENERIC_SAVE or key not in allowed_keys:
            continue
        if key in sensitive_key_set and _is_blank_secret_value(value):
            continue
        if key == "password" and not _is_blank_secret_value(value):
            if str(value).strip() != str(current.get("password", "") or "").strip():
                password_changed = True
        merged[key] = copy.deepcopy(value)

    # 强制保留原有的 pro_suite 与会话代数；若本次修改了管理员密码，则自增会话版本吊销旧会话并解除强制改密标记
    merged["pro_suite"] = copy.deepcopy(current.get("pro_suite", {})) if isinstance(current.get("pro_suite"), dict) else {}
    cur_ver = int(current.get("auth_session_version", 1) or 1)
    if password_changed:
        merged["auth_session_version"] = cur_ver + 1
        merged["must_change_password"] = False
    else:
        merged["auth_session_version"] = cur_ver

    return merged


def build_public_settings_payload(
    cfg: Dict[str, Any],
    sensitive_keys: Iterable[str] = None,
) -> Dict[str, Any]:
    if sensitive_keys is None:
        sensitive_keys = _get_sensitive_keys()
    from .core import build_cookie_health_payload

    source = copy.deepcopy(cfg) if isinstance(cfg, dict) else {}
    safe_payload = copy.deepcopy(source)
    meta: Dict[str, bool] = {}

    for drop_top in _INTERNAL_NEVER_EXPORT_TOP_KEYS:
        safe_payload.pop(drop_top, None)

    for key in sensitive_keys:
        value = str(source.get(key, "") or "").strip()
        meta[key] = bool(value)
        if key in safe_payload:
            safe_payload[key] = ""

    safe_pro, pro_meta = scrub_pro_suite_payload(source.get("pro_suite"))
    safe_payload["pro_suite"] = safe_pro
    safe_payload["pro_suite_sensitive_configured"] = pro_meta
    safe_payload["sensitive_configured"] = meta
    safe_payload["cookie_health"] = build_cookie_health_payload(source)
    return safe_payload
