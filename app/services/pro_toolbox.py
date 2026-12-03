"""实用增强工具箱：115 生活事件流监听、STRM 前缀批量替换器、HDHive 自动签到与 TOTP 2FA 认证.

补齐商业版全部周边工具：
1. `poll_115_life_events`: 监听 115 账号文件变更事件流（上传/新增/移动/重命名/删除），秒级定位受影响目录触发局部增量同步；
2. `batch_replace_strm_prefix`: 迁移域名/IP/端口时，毫秒级预览并批量替换全库 `.strm` 内容前缀；
3. `run_hdhive_checkin`: HDHive 社区 Cookie / Token 自动每日签到；
4. `generate_totp_secret` / `verify_totp_code`: 标准 RFC 6238 双因素动态口令校验，保护公网管理后台。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import struct
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple


# ============================================================
# 1. 115 生活事件流监听 (115 Life Event Stream)
# ============================================================

# 严格对齐 docs/superpowers/specs/2026-08-16-115-life-events-knowledge.md 实测代码表 (P2-10)
LIFE_EVENT_TYPE_NAMES: Dict[int, str] = {
    2: "upload_file",
    3: "star_file",
    4: "star_folder",
    5: "move_image_file",
    6: "move_file",
    14: "receive_file",
    17: "create_folder",
    18: "copy_folder",
    20: "folder_rename",
    22: "delete_item",
    23: "copy_file",
    24: "file_rename",
}
_LIFE_NOISE_TYPES = frozenset({10})  # type=10 为浏览文档噪音，直接过滤


def poll_115_life_events(
    cookie: str,
    start_time: int = 0,
    end_time: int = 0,
    timeout: int = 15,
) -> Dict[str, Any]:
    """合并拉取实测验证的 115 `life/recent_operations`（复制/改名/移动）与 `webapi/behavior/detail`（删除/上传）事件流。"""
    now_ts = int(time.time())
    st = int(start_time) if start_time > 0 else (now_ts - 600)
    et = int(end_time) if end_time > 0 else now_ts
    common_headers = {
        "Cookie": cookie,
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Referer": "https://life.115.com/",
    }

    def _fetch_json(url: str) -> Dict[str, Any]:
        req = urllib.request.Request(url, headers=common_headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8", "ignore"))

    events: List[Dict[str, Any]] = []
    affected_parent_ids = set()
    seen_keys = set()
    any_ok = False

    # 1) life/recent_operations（分组返回复制 18、改名 20/24、移动 5/6）
    try:
        p1 = _fetch_json("https://life.115.com/api/1.0/web/1.0/life/recent_operations?limit=100")
        if p1.get("state", True):
            any_ok = True
        for grp in ((p1.get("data") or {}).get("list")) or []:
            grp_type = int(grp.get("behavior_type") or grp.get("type") or 0)
            for item in grp.get("items") or [grp]:
                etype = int(item.get("type") or grp_type or 0)
                if etype in _LIFE_NOISE_TYPES:
                    continue
                uts = int(item.get("update_time") or item.get("create_time") or grp.get("update_time") or now_ts)
                if uts < st or uts > et:
                    continue
                fid = str(item.get("file_id") or item.get("id") or "")
                pid = str(item.get("parent_id") or item.get("cid") or "")
                dedup = (fid, etype, uts)
                if dedup in seen_keys:
                    continue
                seen_keys.add(dedup)
                if pid:
                    affected_parent_ids.add(pid)
                events.append({
                    "source": "recent_operations",
                    "event_type": etype,
                    "event_label": LIFE_EVENT_TYPE_NAMES.get(etype, f"type_{etype}"),
                    "file_id": fid,
                    "parent_id": pid,
                    "parent_name": str(item.get("parent_name") or ""),
                    "name": str(item.get("file_name") or item.get("name") or ""),
                    "update_time": uts,
                })
    except Exception:
        pass

    # 2) webapi.115.com/behavior/detail（扁平流水，含删除 22 与上传 2；偶发空返回重试一次）
    for _attempt in range(2):
        try:
            p2 = _fetch_json("https://webapi.115.com/behavior/detail?limit=200")
            raw2 = ((p2.get("data") or {}).get("list")) or []
            if not raw2 and _attempt == 0:
                continue
            if p2.get("state", True):
                any_ok = True
            for item in raw2:
                etype = int(item.get("type") or item.get("behavior_type") or 0)
                if etype in _LIFE_NOISE_TYPES:
                    continue
                uts = int(item.get("update_time") or item.get("create_time") or now_ts)
                if uts < st or uts > et:
                    continue
                fid = str(item.get("file_id") or item.get("id") or "")
                pid = str(item.get("parent_id") or item.get("cid") or "")
                dedup = (fid, etype, uts)
                if dedup in seen_keys:
                    continue
                seen_keys.add(dedup)
                if pid:
                    affected_parent_ids.add(pid)
                events.append({
                    "source": "behavior_detail",
                    "event_type": etype,
                    "event_label": LIFE_EVENT_TYPE_NAMES.get(etype, f"type_{etype}"),
                    "file_id": fid,
                    "parent_id": pid,
                    "parent_name": str(item.get("parent_name") or ""),
                    "name": str(item.get("file_name") or item.get("name") or ""),
                    "update_time": uts,
                })
            break
        except Exception:
            break

    events.sort(key=lambda x: x["update_time"], reverse=True)
    return {
        "ok": any_ok,
        "start_time": st,
        "end_time": et,
        "event_count": len(events),
        "affected_parent_cids": sorted(affected_parent_ids),
        "events": events,
    }


# ============================================================
# 2. STRM 前缀批量替换器 (STRM URL Prefix Batch Replacer)
# ============================================================

def batch_replace_strm_prefix(
    strm_root: str,
    old_prefix: str,
    new_prefix: str,
    dry_run: bool = True,
) -> Dict[str, Any]:
    """扫描 `strm_root` 下全部 `.strm` 文件，将 `old_prefix` 批量替换为 `new_prefix`。"""
    if not strm_root or not os.path.isdir(strm_root):
        raise ValueError(f"STRM 根目录不存在: {strm_root}")
    if not old_prefix:
        raise ValueError("旧前缀 (old_prefix) 不能为空")

    scanned = 0
    matched = 0
    modified = 0
    samples: List[Dict[str, str]] = []

    for root, _, files in os.walk(strm_root):
        for fn in files:
            if not fn.lower().endswith(".strm"):
                continue
            scanned += 1
            fp = os.path.join(root, fn)
            try:
                with open(fp, "r", encoding="utf-8", errors="ignore") as f:
                    content = f.read()
            except OSError:
                continue
            if old_prefix not in content:
                continue
            matched += 1
            updated = content.replace(old_prefix, new_prefix, 1)
            if len(samples) < 15:
                samples.append({
                    "file": fp,
                    "before": content.strip()[:160],
                    "after": updated.strip()[:160],
                })
            if not dry_run and updated != content:
                with open(fp, "w", encoding="utf-8") as f:
                    f.write(updated)
                modified += 1

    return {
        "ok": True,
        "dry_run": dry_run,
        "scanned_files": scanned,
        "matched_files": matched,
        "modified_files": modified,
        "samples": samples,
    }


# ============================================================
# 3. HDHive 每日自动签到 (HDHive Daily Check-in)
# ============================================================

def run_hdhive_checkin(auth_token_or_cookie: str, base_url: str = "https://hdhive.online", timeout: int = 15) -> Dict[str, Any]:
    """使用 Bearer Token 或 Cookie 调用 HDHive 每日签到接口。"""
    cred = auth_token_or_cookie.strip()
    if not cred:
        raise ValueError("未配置 HDHive 凭据（Bearer Token 或 Cookie）")

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
        "Accept": "application/json",
    }
    if cred.lower().startswith("bearer ") or ("=" not in cred and len(cred) > 24):
        headers["Authorization"] = cred if cred.lower().startswith("bearer ") else f"Bearer {cred}"
    else:
        headers["Cookie"] = cred

    url = f"{base_url.rstrip('/')}/api/customer/user/checkin"
    req = urllib.request.Request(url, data=b"{}", method="POST", headers={**headers, "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8", "ignore"))
    return {"ok": True, "response": data, "checked_at": int(time.time())}


# ============================================================
# 4. 标准 RFC 6238 TOTP 双因素认证 (2FA Security)
# ============================================================

def generate_totp_secret(length: int = 20) -> str:
    raw = os.urandom(max(10, int(length)))
    return base64.b32encode(raw).decode("ascii").rstrip("=")


def build_totp_uri(secret: str, account_name: str = "admin", issuer: str = "115-Media-Hub-Pro") -> str:
    label = urllib.parse.quote(f"{issuer}:{account_name}")
    qs = urllib.parse.urlencode({"secret": secret, "issuer": issuer, "algorithm": "SHA1", "digits": 6, "period": 30})
    return f"otpauth://totp/{label}?{qs}"


def compute_totp_token(secret: str, for_time: Optional[int] = None, period: int = 30) -> str:
    clean = secret.strip().replace(" ", "").upper()
    pad = (8 - len(clean) % 8) % 8
    key = base64.b32decode(clean + "=" * pad, casefold=True)
    counter = int((for_time if for_time is not None else time.time()) // period)
    msg = struct.pack(">Q", counter)
    digest = hmac.new(key, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code = (struct.unpack(">I", digest[offset:offset + 4])[0] & 0x7FFFFFFF) % 1_000_000
    return f"{code:06d}"


def verify_totp_code(secret: str, code: str, window: int = 1, now_ts: Optional[int] = None) -> bool:
    candidate = str(code or "").strip()
    if not (len(candidate) == 6 and candidate.isdigit() and secret):
        return False
    ts = int(now_ts if now_ts is not None else time.time())
    for step in range(-abs(window), abs(window) + 1):
        if hmac.compare_digest(compute_totp_token(secret, for_time=ts + step * 30), candidate):
            return True
    return False
