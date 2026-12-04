"""多 Emby 安全 302 直链反代与副号转存秒播引擎 (Multi-Emby Security 302 Proxy & Sub-Account Copy-Play).

安全与数据一致性设计：
1. 条目级播放鉴权 (`authorize_emby_item_playback`)：
   - 强制提取调用方自身的 Emby 会话/访问令牌（绝不默认用服务端管理员 Key 代验）；
   - 先向 Emby 验证调用方用户身份及其对指定 `item_id` + `MediaSourceId` 的 `PlayAccess == Full` 权限，未授权请求零取链、零缓存读取、零副号写入；
   - `HEAD` 请求严格保持只读，不触发副号复制或播放记账；`source_fid` 仅从已授权媒体源服务端反查，忽略客户端传入的 `fid`。
2. 路径安全边界 (`read_strm_raw_line`)：
   - 本地文件仅允许读取真实路径（`realpath`）位于受管根目录内且以 `.strm` 结尾的文件，拒绝未映射宿主路径与符号链接逃逸。
3. 可靠临播账本 (`TempCopyPlayManager`)：
   - 基于 SQLite 持久化记录副本 `temp_fid`、源 `source_fid`、不可变归属账号 `account_uid`、隔离目录 `temp_dir_cid` 与跨号临时分享撤销状态；
   - 复制前后对比目录快照 `pre_existing_fids`（及体积/SHA1 核验），绝不误认目录内既有文件；
   - 回收时先核对账号 UID 与父目录归属，网盘确认回收成功后才销账并立即失效对应 `GLOBAL_302_CACHE` 缓存。
"""

from __future__ import annotations

import hmac
import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import OrderedDict
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple


_PICKCODE_IN_STRM_RE = re.compile(
    r"(?:pickcode=|pick_code=|/d/|/115/|/)([a-z0-9]{15,22})(?:\.[A-Za-z0-9]{2,5})?(?:$|[?&/\s])",
    re.I,
)
_BARE_PICKCODE_RE = re.compile(r"^[a-z0-9]{15,22}$", re.I)
_CONNECT_EXCHANGE_RE = re.compile(r"/(?:embydirect/)?(?:emby/)?Connect/Exchange(?:[/.;?]|$)", re.I)
_AUTH_TOKEN_KV_RE = re.compile(r'(?:Token|AccessToken)\s*=\s*"?([^",\s]+)"?', re.I)
_DEFAULT_115_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)


class EmbyPlaybackAuthError(PermissionError):
    """Emby 播放调用方未认证或无权访问目标条目/媒体源。"""

    def __init__(self, message: str, status_code: int = 403) -> None:
        super().__init__(message)
        self.status_code = int(status_code)


def _115_api_headers(cookie: str, form: bool = False) -> Dict[str, str]:
    h = {
        "Cookie": cookie,
        "User-Agent": _DEFAULT_115_UA,
        "Referer": "https://115.com/",
    }
    if form:
        h["Content-Type"] = "application/x-www-form-urlencoded"
    return h


def _extract_uid_from_cookie(cookie: str) -> str:
    m = re.search(r"(?:^|;\s*)UID=([^;_]+)", str(cookie or ""))
    return m.group(1).strip() if m else ""


class DirectLinkLRUCache:
    """按 (scope_or_pickcode, user_agent) 缓存 115 CDN 302 直链，支持按 pickcode 精确驱逐失效。"""

    def __init__(self, max_entries: int = 2048, default_ttl: int = 3000) -> None:
        self.max_entries = max(64, int(max_entries))
        self.default_ttl = max(60, int(default_ttl))
        self._lock = threading.Lock()
        self._store: "OrderedDict[Tuple[str, str], Tuple[float, str, str]]" = OrderedDict()
        self.hits = 0
        self.misses = 0

    def get(self, cache_key: str, user_agent: str) -> Optional[str]:
        key = (cache_key.strip().lower(), user_agent.strip())
        now = time.time()
        with self._lock:
            entry = self._store.get(key)
            if not entry:
                self.misses += 1
                return None
            exp, url, _tag = entry
            if now >= exp:
                self._store.pop(key, None)
                self.misses += 1
                return None
            self._store.move_to_end(key)
            self.hits += 1
            return url

    def set(self, cache_key: str, user_agent: str, url: str, ttl: Optional[int] = None, pickcode_tag: str = "") -> None:
        norm_key = cache_key.strip().lower()
        key = (norm_key, user_agent.strip())
        exp = time.time() + float(ttl or self.default_ttl)
        tag = (pickcode_tag or norm_key).strip().lower()
        with self._lock:
            self._store[key] = (exp, url, tag)
            self._store.move_to_end(key)
            while len(self._store) > self.max_entries:
                self._store.popitem(last=False)

    def invalidate_pickcodes(self, pickcodes: Iterable[str]) -> int:
        targets = {str(p or "").strip().lower() for p in pickcodes if str(p or "").strip()}
        if not targets:
            return 0
        removed = 0
        with self._lock:
            for k, (_exp, _url, tag) in list(self._store.items()):
                k_id = k[0]
                if tag in targets or k_id in targets or any(k_id.endswith(":" + t) for t in targets):
                    self._store.pop(k, None)
                    removed += 1
        return removed

    def prune_expired(self) -> int:
        now = time.time()
        removed = 0
        with self._lock:
            for k, (exp, _u, _tag) in list(self._store.items()):
                if now >= exp:
                    self._store.pop(k, None)
                    removed += 1
        return removed

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "size": len(self._store),
                "max_entries": self.max_entries,
                "hits": self.hits,
                "misses": self.misses,
            }


class TempCopyPlayManager:
    """基于 SQLite 的临播副本与跨号临时分享持久化账本（先确认回收、后销账，严防误删与丢单）。"""

    def __init__(self, state_file: str = "") -> None:
        self._lock = threading.Lock()
        self.state_file = ""
        self._mem_records: Dict[str, Dict[str, Any]] = {}
        self._mem_shares: Dict[str, Dict[str, Any]] = {}
        if state_file:
            self.bind_state_file(state_file)

    def _db_file(self) -> str:
        if not self.state_file:
            return ""
        return self.state_file if self.state_file.endswith(".db") else (self.state_file + ".sqlite")

    def bind_state_file(self, state_file: str) -> None:
        with self._lock:
            if state_file and self.state_file != state_file:
                self.state_file = state_file
                self._init_db_unlocked()

    def _connect_unlocked(self) -> Optional[sqlite3.Connection]:
        dbf = self._db_file()
        if not dbf:
            return None
        parent = os.path.dirname(dbf)
        if parent:
            os.makedirs(parent, exist_ok=True)
        conn = sqlite3.connect(dbf, timeout=20)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db_unlocked(self) -> None:
        conn = self._connect_unlocked()
        if conn is None:
            return
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pro_temp_play_ledger (
                    temp_fid TEXT PRIMARY KEY,
                    temp_pickcode TEXT NOT NULL DEFAULT '',
                    source_fid TEXT NOT NULL DEFAULT '',
                    source_pickcode TEXT NOT NULL DEFAULT '',
                    account_uid TEXT NOT NULL DEFAULT '',
                    temp_dir_cid TEXT NOT NULL DEFAULT '',
                    used_sub INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'active',
                    last_error TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL,
                    cleanup_after REAL NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pro_temp_share_revocations (
                    share_code TEXT PRIMARY KEY,
                    owner_uid TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL,
                    last_error TEXT NOT NULL DEFAULT ''
                )
                """
            )
            conn.commit()
        finally:
            conn.close()

    def register_temp_copy(
        self,
        temp_fid: str,
        temp_pickcode: str,
        source_pickcode: str,
        ttl_seconds: int = 21600,
        used_sub: bool = False,
        source_fid: str = "",
        account_uid: str = "",
        temp_dir_cid: str = "",
    ) -> None:
        now = time.time()
        rec = {
            "temp_fid": str(temp_fid),
            "temp_pickcode": str(temp_pickcode),
            "source_fid": str(source_fid or ""),
            "source_pickcode": str(source_pickcode),
            "account_uid": str(account_uid or ""),
            "temp_dir_cid": str(temp_dir_cid or ""),
            "used_sub": bool(used_sub),
            "status": "active",
            "last_error": "",
            "created_at": now,
            "cleanup_after": now + max(300, int(ttl_seconds)),
        }
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                self._mem_records[rec["temp_fid"]] = rec
                return
            try:
                conn.execute(
                    """
                    INSERT OR REPLACE INTO pro_temp_play_ledger (
                        temp_fid, temp_pickcode, source_fid, source_pickcode,
                        account_uid, temp_dir_cid, used_sub, status, last_error, created_at, cleanup_after
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', '', ?, ?)
                    """,
                    (
                        rec["temp_fid"],
                        rec["temp_pickcode"],
                        rec["source_fid"],
                        rec["source_pickcode"],
                        rec["account_uid"],
                        rec["temp_dir_cid"],
                        1 if rec["used_sub"] else 0,
                        rec["created_at"],
                        rec["cleanup_after"],
                    ),
                )
                conn.commit()
            finally:
                conn.close()

    def register_pending_share_revocation(self, share_code: str, owner_uid: str, error: str = "") -> None:
        sc = str(share_code or "").strip()
        if not sc:
            return
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                self._mem_shares[sc] = {"share_code": sc, "owner_uid": str(owner_uid or ""), "created_at": time.time(), "last_error": str(error or "")}
                return
            try:
                conn.execute(
                    "INSERT OR REPLACE INTO pro_temp_share_revocations(share_code, owner_uid, created_at, last_error) VALUES (?, ?, ?, ?)",
                    (sc, str(owner_uid or ""), time.time(), str(error or "")[:200]),
                )
                conn.commit()
            finally:
                conn.close()

    def list_pending_share_revocations(self) -> List[Dict[str, Any]]:
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                return list(self._mem_shares.values())
            try:
                rows = conn.execute("SELECT * FROM pro_temp_share_revocations").fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def mark_share_revoked(self, share_code: str) -> None:
        sc = str(share_code or "").strip()
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                self._mem_shares.pop(sc, None)
                return
            try:
                conn.execute("DELETE FROM pro_temp_share_revocations WHERE share_code = ?", (sc,))
                conn.commit()
            finally:
                conn.close()

    def collect_expired(self, now: Optional[float] = None) -> List[Dict[str, Any]]:
        """读取到期但尚未完成回收的账本项（注意：此处绝不提前删除记录，必须由 mark_recycled 在网盘确认后销账）。"""
        ts = float(now if now is not None else time.time())
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                return [dict(r) for r in self._mem_records.values() if r.get("status") == "active" and ts >= float(r.get("cleanup_after") or 0)]
            try:
                rows = conn.execute(
                    "SELECT * FROM pro_temp_play_ledger WHERE status = 'active' AND cleanup_after <= ?",
                    (ts,),
                ).fetchall()
                out = []
                for r in rows:
                    d = dict(r)
                    d["used_sub"] = bool(d.get("used_sub"))
                    out.append(d)
                return out
            finally:
                conn.close()

    def mark_recycled(self, temp_fids: Iterable[str]) -> None:
        ids = [str(x).strip() for x in temp_fids if str(x).strip()]
        if not ids:
            return
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                for fid in ids:
                    self._mem_records.pop(fid, None)
                return
            try:
                self._init_db_unlocked()
                conn.executemany("DELETE FROM pro_temp_play_ledger WHERE temp_fid = ?", [(fid,) for fid in ids])
                conn.commit()
            finally:
                conn.close()

    def restore_failed_records(self, failed_records: List[Dict[str, Any]], error_msg: str = "") -> None:
        if not failed_records:
            return
        with self._lock:
            self._init_db_unlocked()
            conn = self._connect_unlocked()
            if conn is None:
                for rec in failed_records:
                    fid = str(rec.get("temp_fid") or "")
                    if fid:
                        rec_copy = dict(rec)
                        rec_copy["status"] = "active"
                        self._mem_records[fid] = rec_copy
                return
            try:
                for rec in failed_records:
                    fid = str(rec.get("temp_fid") or "")
                    if not fid:
                        continue
                    conn.execute(
                        """
                        INSERT INTO pro_temp_play_ledger (
                            temp_fid, temp_pickcode, source_fid, source_pickcode,
                            account_uid, temp_dir_cid, used_sub, status, last_error, created_at, cleanup_after
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?)
                        ON CONFLICT(temp_fid) DO UPDATE SET
                            status = 'active',
                            last_error = excluded.last_error
                        """,
                        (
                            fid,
                            str(rec.get("temp_pickcode") or ""),
                            str(rec.get("source_fid") or ""),
                            str(rec.get("source_pickcode") or ""),
                            str(rec.get("account_uid") or ""),
                            str(rec.get("temp_dir_cid") or ""),
                            1 if rec.get("used_sub") else 0,
                            str(error_msg or rec.get("last_error") or "")[:200],
                            float(rec.get("created_at") or time.time()),
                            float(rec.get("cleanup_after") or time.time()),
                        ),
                    )
                conn.commit()
            finally:
                conn.close()

    def active_records(self) -> List[Dict[str, Any]]:
        with self._lock:
            conn = self._connect_unlocked()
            if conn is None:
                return [dict(r) for r in self._mem_records.values() if r.get("status") == "active"]
            try:
                rows = conn.execute("SELECT * FROM pro_temp_play_ledger WHERE status = 'active'").fetchall()
                out = []
                for r in rows:
                    d = dict(r)
                    d["used_sub"] = bool(d.get("used_sub"))
                    out.append(d)
                return out
            finally:
                conn.close()


GLOBAL_302_CACHE = DirectLinkLRUCache()
GLOBAL_TEMP_PLAY = TempCopyPlayManager()


def is_blocked_security_uri(uri_path: str) -> bool:
    """检测是否为高危越权路径（如 Emby Connect/Exchange）。"""
    return bool(_CONNECT_EXCHANGE_RE.search(str(uri_path or "")))


def patch_emby_subtitle_cors_js(js_content: str) -> str:
    """移除 Emby Web htmlvideoplayer 中强制将字幕设为 crossOrigin 的逻辑，防止 302 跨域导致外挂字幕报错。"""
    return str(js_content or "").replace("&&(elem.crossOrigin=initialSubtitleStream)", "")


def extract_emby_caller_token(query_params: Any, headers: Any) -> str:
    """仅从客户端请求中提取调用方自身的 Emby 访问令牌，绝不回退读取服务端管理员 API Key。
    注意：Starlette `dict(request.headers)` 会将请求头键名规范为全小写，因此此处统一大小写无关查找。
    """
    norm_headers = {str(k).lower(): v for k, v in (headers.items() if hasattr(headers, "items") else [])}
    norm_query = {str(k).lower(): v for k, v in (query_params.items() if hasattr(query_params, "items") else [])}
    for h_name in ("x-emby-token", "x-mediabrowser-token"):
        val = str(norm_headers.get(h_name) or "").strip()
        if val:
            return val
    for q_name in ("api_key", "x-emby-token"):
        val = str(norm_query.get(q_name) or "").strip()
        if val:
            return val
    for auth_h in ("x-emby-authorization", "authorization"):
        raw = str(norm_headers.get(auth_h) or "").strip()
        if raw:
            m = _AUTH_TOKEN_KV_RE.search(raw)
            if m and m.group(1).strip():
                return m.group(1).strip()
    return ""


def authorize_emby_item_playback(
    emby_url: str,
    caller_token: str,
    server_api_key: str,
    item_id: str,
    media_source_id: str = "",
    timeout: int = 10,
) -> Dict[str, Any]:
    """由上游 Emby 验证当前调用者令牌身份及其对目标 `item_id` 与 `MediaSourceId` 的播放授权。"""
    token = str(caller_token or "").strip()
    if not token:
        raise EmbyPlaybackAuthError("未提供有效的 Emby 播放认证令牌", status_code=401)

    base = str(emby_url or "").strip().rstrip("/")
    if not base:
        raise EmbyPlaybackAuthError("Emby 上游未配置", status_code=503)

    safe_item = urllib.parse.quote(str(item_id or "").strip())
    caller_headers = {"Accept": "application/json", "X-Emby-Token": token, "User-Agent": "115-Media-Hub-Pro/1.0"}

    # 1. 验证调用方令牌对应用户身份（若是服务端显式持有的 API Key 则走受控核验，否则必须通过 /Users/Me）
    user_id = ""
    user_name = "EmbyUser"
    is_exact_server_key = bool(server_api_key and hmac.compare_digest(token, str(server_api_key).strip()))

    if not is_exact_server_key:
        me_req = urllib.request.Request(f"{base}/emby/Users/Me", headers=caller_headers)
        emby_v4_no_me_endpoint = False
        try:
            with urllib.request.urlopen(me_req, timeout=timeout) as me_resp:
                me_data = json.loads(me_resp.read().decode("utf-8", "ignore"))
            user_id = str(me_data.get("Id") or "").strip()
            user_name = str(me_data.get("Name") or "EmbyUser").strip()
            policy = me_data.get("Policy") or {}
            if policy.get("IsDisabled") or policy.get("EnableMediaPlayback") is False:
                raise EmbyPlaybackAuthError("该 Emby 账号已被禁用或禁止媒体播放", status_code=403)
        except EmbyPlaybackAuthError:
            raise
        except urllib.error.HTTPError as he:
            # Emby 4.x 将 /emby/Users/Me 中的 "Me" 按 GUID 解析并返回 400/404/500（而非 401/403 令牌拒绝）
            if he.code in (400, 404, 500):
                emby_v4_no_me_endpoint = True
            else:
                code = 401 if he.code == 401 else 403
                raise EmbyPlaybackAuthError("Emby 播放令牌无效或已过期", status_code=code) from he
        except Exception as exc:
            raise EmbyPlaybackAuthError(f"Emby 用户鉴权失败: {exc}", status_code=502) from exc
        if not user_id and not emby_v4_no_me_endpoint:
            raise EmbyPlaybackAuthError("无法确认 Emby 播放用户身份", status_code=401)

    # 2. 使用调用方自身令牌校验该条目与媒体源的访问权限
    if user_id:
        item_url = f"{base}/emby/Users/{urllib.parse.quote(user_id)}/Items/{safe_item}?Fields=Path,MediaSources,PlayAccess"
    else:
        item_url = f"{base}/emby/Items?Ids={safe_item}&Fields=Path,MediaSources,PlayAccess"

    try:
        with urllib.request.urlopen(urllib.request.Request(item_url, headers=caller_headers), timeout=timeout) as ir:
            raw_item_payload = json.loads(ir.read().decode("utf-8", "ignore"))
    except urllib.error.HTTPError as he:
        code = 401 if he.code == 401 else 403
        raise EmbyPlaybackAuthError("当前账号无权访问该影视条目", status_code=code) from he
    except Exception as exc:
        raise EmbyPlaybackAuthError(f"校验条目播放权限失败: {exc}", status_code=502) from exc

    if user_id:
        item_obj = raw_item_payload if isinstance(raw_item_payload, dict) else {}
    else:
        items_arr = (raw_item_payload.get("Items") or []) if isinstance(raw_item_payload, dict) else []
        item_obj = items_arr[0] if items_arr else {}

    if not item_obj or str(item_obj.get("Id") or "") != str(item_id):
        raise EmbyPlaybackAuthError("目标影视条目不存在或无权访问", status_code=403)

    play_access = str(item_obj.get("PlayAccess") or "Full").strip().lower()
    if play_access != "full":
        raise EmbyPlaybackAuthError("当前账号对该条目无播放权限", status_code=403)

    sources = item_obj.get("MediaSources") or []
    req_ms_id = str(media_source_id or "").strip()
    chosen_ms: Dict[str, Any] = {}
    if req_ms_id:
        for ms in sources:
            if isinstance(ms, dict) and str(ms.get("Id") or "") == req_ms_id:
                chosen_ms = ms
                break
        if not chosen_ms:
            raise EmbyPlaybackAuthError("请求的 MediaSourceId 不属于当前已授权条目", status_code=403)
    elif sources and isinstance(sources[0], dict):
        chosen_ms = sources[0]

    resolved_ms_id = str(chosen_ms.get("Id") or req_ms_id or "")
    media_path = str(chosen_ms.get("Path") or item_obj.get("Path") or "").strip()

    # 3. 仅在已通过调用方权限核验的前提下，若普通用户响应被 Emby 隐藏了底层 Path，才用服务端 Key 补读该已授权媒体源路径
    if not media_path and server_api_key:
        media_path = fetch_emby_item_media_path(base, server_api_key, str(item_id), resolved_ms_id, timeout=timeout)

    if not media_path:
        raise EmbyPlaybackAuthError("无法定位已授权媒体源的底层文件路径", status_code=404)

    return {
        "authorized": True,
        "user_id": user_id or "server_key",
        "user_name": user_name,
        "item_id": str(item_id),
        "media_source_id": resolved_ms_id,
        "path": media_path,
        "media_path": media_path,
        "title": str(item_obj.get("Name") or item_id),
        "item_name": str(item_obj.get("Name") or item_id),
    }


def extract_pickcode_from_strm_content(raw_text: str) -> str:
    """兼容纯 pickcode 模式（如 `cqvhxonmicrq3ddbk`）与完整 URL `.strm` 模式提取 115 pickcode。"""
    txt = str(raw_text or "").strip().splitlines()[0].strip() if raw_text else ""
    if not txt:
        return ""
    if _BARE_PICKCODE_RE.match(txt):
        return txt.lower()
    if "://" in txt:
        parsed = urllib.parse.urlsplit(txt)
        qs = urllib.parse.parse_qs(parsed.query)
        for key in ("pickcode", "pick_code", "pc"):
            vals = qs.get(key)
            if vals and _BARE_PICKCODE_RE.match(vals[0].strip()):
                return vals[0].strip().lower()
    m = _PICKCODE_IN_STRM_RE.search(txt)
    if m:
        return m.group(1).lower()
    return ""


def read_strm_raw_line(
    strm_path: str,
    path_mappings: Optional[List[Dict[str, str]]] = None,
    allowed_roots: Optional[Sequence[str]] = None,
) -> str:
    """映射路径并安全读取受管 `.strm` 首行内容。

    安全约束：
    - 若是 Emby `IsRemote` 返回的远程 HTTP URL 或纯 pickcode，直接返回字符串而不触碰文件系统；
    - 若是本地文件路径，必须以 `.strm` 结尾，且 `os.path.realpath` 必须严格落在 `path_mappings.local_prefix` 或 `allowed_roots` 允许的受管根目录内，绝不回退打开任意宿主路径。
    """
    raw = str(strm_path or "").strip()
    if not raw:
        return ""
    if raw.lower().startswith(("http://", "https://")) or _BARE_PICKCODE_RE.match(raw):
        return raw

    permitted_roots: List[str] = []
    for r in allowed_roots or []:
        if str(r or "").strip():
            permitted_roots.append(os.path.realpath(str(r).strip()))

    mapped = ""
    for mp in path_mappings or []:
        emby_prefix = str(mp.get("emby_prefix") or "").rstrip("/\\")
        local_prefix = str(mp.get("local_prefix") or "").rstrip("/\\")
        if local_prefix:
            real_lp = os.path.realpath(local_prefix)
            if real_lp not in permitted_roots:
                permitted_roots.append(real_lp)
        if emby_prefix and local_prefix and (raw == emby_prefix or raw.startswith(emby_prefix + "/") or raw.startswith(emby_prefix + "\\")):
            tail = raw[len(emby_prefix):].lstrip("/\\")
            mapped = os.path.join(local_prefix, tail)
            break

    target_candidate = mapped or raw
    if not target_candidate.lower().endswith(".strm"):
        return ""
    if not permitted_roots:
        return ""

    try:
        real_target = os.path.realpath(target_candidate)
    except (OSError, ValueError):
        return ""

    in_allowed_root = False
    for root_real in permitted_roots:
        try:
            if os.path.commonpath([root_real, real_target]) == root_real:
                in_allowed_root = True
                break
        except ValueError:
            continue

    if not in_allowed_root or not os.path.isfile(real_target):
        return ""

    try:
        with open(real_target, "r", encoding="utf-8", errors="ignore") as f:
            lines = f.read(4096).strip().splitlines()
            return lines[0].strip() if lines else ""
    except OSError:
        return ""


def extract_pickcode_from_strm_file(
    strm_path: str,
    path_mappings: Optional[List[Dict[str, str]]] = None,
    allowed_roots: Optional[Sequence[str]] = None,
) -> str:
    """将 Emby 侧媒体路径映射到本地受管目录并读取 `.strm` 内的 pickcode。"""
    return extract_pickcode_from_strm_content(read_strm_raw_line(strm_path, path_mappings, allowed_roots))


def resolve_emby_server_config(pro_cfg: Dict[str, Any], root_cfg: Dict[str, Any], server_id: str = "") -> Tuple[str, str]:
    """解析目标 Emby 实例 `(emby_url, emby_api_key)`，支持多 Emby 节点配置 `emby_servers`。"""
    sid = str(server_id or "").strip()
    servers = pro_cfg.get("emby_servers")
    if sid and isinstance(servers, list):
        for srv in servers:
            if isinstance(srv, dict) and str(srv.get("id") or "").strip() == sid:
                return str(srv.get("url") or "").strip(), str(srv.get("api_key") or "").strip()
    url = str(pro_cfg.get("emby_url") or root_cfg.get("emby_bridge_upstream") or "").strip()
    key = str(pro_cfg.get("emby_api_key") or "").strip()
    return url, key


def fetch_emby_item_media_path(emby_url: str, api_key: str, item_id: str, media_source_id: str = "", timeout: int = 10) -> str:
    """通过 Emby API 查询播放条目的底层文件路径（`.strm` 路径）。"""
    base = emby_url.rstrip("/")
    url = f"{base}/emby/Items?Ids={urllib.parse.quote(str(item_id))}&Fields=Path,MediaSources"
    req = urllib.request.Request(url, headers={"Accept": "application/json", "X-Emby-Token": str(api_key or "").strip()})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8", "ignore"))
    items = data.get("Items") or []
    if not items:
        return ""
    it = items[0]
    if media_source_id:
        for ms in it.get("MediaSources") or []:
            if str(ms.get("Id") or "") == str(media_source_id) and ms.get("Path"):
                return str(ms["Path"])
    return str(it.get("Path") or "")


def _list_115_dir_snapshot(cookie: str, dir_cid: str, limit: int = 40, timeout: int = 12) -> List[Dict[str, Any]]:
    list_url = (
        f"https://webapi.115.com/files?aid=1&cid={urllib.parse.quote(str(dir_cid))}"
        f"&o=user_ptime&asc=0&offset=0&show_dir=0&limit={int(limit)}&format=json"
    )
    req = urllib.request.Request(list_url, headers=_115_api_headers(cookie, form=False))
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        ldata = json.loads(resp.read().decode("utf-8", "ignore"))
    items = ldata.get("data")
    return [x for x in items if isinstance(x, dict)] if isinstance(items, list) else []


def _get_115_source_meta(cookie: str, source_fid: str, timeout: int = 10) -> Dict[str, Any]:
    url = f"https://webapi.115.com/files/get_info?file_id={urllib.parse.quote(str(source_fid))}"
    try:
        req = urllib.request.Request(url, headers=_115_api_headers(cookie, form=False))
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", "ignore"))
        data = payload.get("data")
        entry = data[0] if isinstance(data, list) and data else (data if isinstance(data, dict) else {})
        if isinstance(entry, dict):
            return {
                "name": str(entry.get("file_name") or entry.get("n") or "").strip(),
                "size": int(entry.get("size") or entry.get("s") or 0),
                "sha1": str(entry.get("sha1") or entry.get("sha") or "").strip().upper(),
                "parent_id": str(entry.get("cid") or entry.get("pid") or "").strip(),
            }
    except Exception:
        pass
    return {}


def _confirm_new_copied_entry(
    after_items: List[Dict[str, Any]],
    pre_existing_fids: set,
    source_meta: Dict[str, Any],
    expected_name: str = "",
) -> Optional[Tuple[str, str]]:
    """严格只认本次复制新产生的 `fid`（排除目录内所有既有文件），并优先核对源 SHA1/大小/完整文件名。"""
    new_candidates = [
        it for it in after_items
        if str(it.get("fid") or "").strip() and str(it.get("pc") or "").strip() and str(it.get("fid")).strip() not in pre_existing_fids
    ]
    if not new_candidates:
        return None

    src_sha = str(source_meta.get("sha1") or "").strip().upper()
    src_size = int(source_meta.get("size") or 0)
    src_name = str(source_meta.get("name") or expected_name or "").strip()

    for it in new_candidates:
        it_sha = str(it.get("sha") or "").strip().upper()
        it_size = int(it.get("s") or 0)
        if src_sha and it_sha and it_sha != src_sha:
            continue
        if src_size > 0 and it_size > 0 and it_size != src_size:
            continue
        if src_name and str(it.get("n") or "").strip() == src_name:
            return str(it["fid"]).strip(), str(it["pc"]).strip()

    # 若无精确文件名或发生同名自动重命名，仅允许在 SHA1/大小吻合的新增项中选取
    for it in new_candidates:
        it_sha = str(it.get("sha") or "").strip().upper()
        it_size = int(it.get("s") or 0)
        if src_sha and it_sha and it_sha != src_sha:
            continue
        if src_size > 0 and it_size > 0 and it_size != src_size:
            continue
        return str(it["fid"]).strip(), str(it["pc"]).strip()

    return None


def _cancel_115_share_verified(cookie: str, share_code: str, timeout: int = 8) -> bool:
    cancel_body = urllib.parse.urlencode({"share_code": share_code, "action": "cancel"}).encode("utf-8")
    creq = urllib.request.Request(
        "https://webapi.115.com/share/updateshare",
        data=cancel_body,
        headers=_115_api_headers(cookie, form=True),
    )
    with urllib.request.urlopen(creq, timeout=timeout) as cresp:
        cdata = json.loads(cresp.read().decode("utf-8", "ignore"))
    return bool(cdata.get("state"))


def retry_pending_share_revocations(main_cookie: str, manager: Optional[TempCopyPlayManager] = None) -> int:
    mgr = manager or GLOBAL_TEMP_PLAY
    ck = str(main_cookie or "").strip()
    if not ck:
        return 0
    cur_uid = _extract_uid_from_cookie(ck)
    revoked = 0
    for item in mgr.list_pending_share_revocations():
        sc = str(item.get("share_code") or "").strip()
        owner_uid = str(item.get("owner_uid") or "").strip()
        if not sc or (owner_uid and cur_uid and owner_uid != cur_uid):
            continue
        try:
            if _cancel_115_share_verified(ck, sc):
                mgr.mark_share_revoked(sc)
                revoked += 1
        except Exception as exc:
            mgr.register_pending_share_revocation(sc, owner_uid, str(exc))
    return revoked


def copy_115_file_to_temp_dir(
    cookie: str,
    source_fid: str,
    temp_dir_cid: str,
    sub_cookie: str = "",
    expected_name: str = "",
    timeout: int = 12,
    ledger: Optional[TempCopyPlayManager] = None,
) -> Optional[Tuple[str, str, bool, str]]:
    """将 115 文件秒复制到临时目录 `/temp_play`，返回 `(temp_fid, temp_pickcode, used_sub_account, account_uid)`。"""
    main_ck = str(cookie or "").strip()
    sub_ck = str(sub_cookie or "").strip()
    mgr = ledger or GLOBAL_TEMP_PLAY
    main_uid = _extract_uid_from_cookie(main_ck)
    sub_uid = _extract_uid_from_cookie(sub_ck)
    is_cross_account = bool(main_ck and sub_ck and sub_ck != main_ck and (main_uid != sub_uid or not main_uid))

    target_ck = sub_ck if is_cross_account else main_ck
    target_uid = sub_uid if is_cross_account else main_uid
    source_meta = _get_115_source_meta(main_ck, source_fid, timeout=timeout)
    try:
        before_items = _list_115_dir_snapshot(target_ck, temp_dir_cid, limit=50, timeout=timeout)
    except Exception:
        before_items = []
    pre_existing_fids = {str(it.get("fid")).strip() for it in before_items if it.get("fid")}

    if is_cross_account:
        share_code = ""
        try:
            send_body = urllib.parse.urlencode({
                "user_id": main_uid,
                "file_ids": str(source_fid),
                "ignore_warn": "1",
                "is_asc": "0",
                "order": "user_ptime",
            }).encode("utf-8")
            sreq = urllib.request.Request(
                "https://webapi.115.com/share/send",
                data=send_body,
                headers=_115_api_headers(main_ck, form=True),
            )
            with urllib.request.urlopen(sreq, timeout=timeout) as sresp:
                sdata = json.loads(sresp.read().decode("utf-8", "ignore"))
            if not sdata.get("state"):
                return None
            sinfo = sdata.get("data") or {}
            share_code = str(sinfo.get("share_code") or "").strip()
            receive_code = str(sinfo.get("receive_code") or "").strip()
            if not share_code:
                return None

            # 显式将临时分享有效期收紧为 1 天，即使极端崩溃也有服务端自动过期兜底
            try:
                dur_body = urllib.parse.urlencode({"share_code": share_code, "share_duration": "1"}).encode("utf-8")
                dreq = urllib.request.Request(
                    "https://webapi.115.com/share/updateshare",
                    data=dur_body,
                    headers=_115_api_headers(main_ck, form=True),
                )
                with urllib.request.urlopen(dreq, timeout=8) as dresp:
                    dresp.read()
            except Exception:
                pass

            recv_body = urllib.parse.urlencode({
                "share_code": share_code,
                "receive_code": receive_code,
                "cid": str(temp_dir_cid),
            }).encode("utf-8")
            rreq = urllib.request.Request(
                "https://webapi.115.com/share/receive",
                data=recv_body,
                headers=_115_api_headers(sub_ck, form=True),
            )
            with urllib.request.urlopen(rreq, timeout=timeout) as rresp:
                rdata = json.loads(rresp.read().decode("utf-8", "ignore"))
            if not rdata.get("state"):
                return None
        finally:
            if share_code:
                try:
                    if not _cancel_115_share_verified(main_ck, share_code, timeout=8):
                        mgr.register_pending_share_revocation(share_code, main_uid, "updateshare_state_false")
                except Exception as exc:
                    mgr.register_pending_share_revocation(share_code, main_uid, str(exc))
        used_sub = True
    else:
        body = urllib.parse.urlencode({"pid": str(temp_dir_cid), "fid[0]": str(source_fid)}).encode("utf-8")
        req = urllib.request.Request("https://webapi.115.com/files/copy", data=body, headers=_115_api_headers(main_ck, form=True))
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            res = json.loads(resp.read().decode("utf-8", "ignore"))
        if not res.get("state"):
            return None
        used_sub = False

    after_items = _list_115_dir_snapshot(target_ck, temp_dir_cid, limit=25, timeout=timeout)
    picked = _confirm_new_copied_entry(after_items, pre_existing_fids, source_meta, expected_name=expected_name)
    return (picked[0], picked[1], used_sub, target_uid) if picked else None


def delete_115_temp_records_to_recycle(
    cookie: str,
    records: List[Dict[str, Any]],
    sub_cookie: str = "",
    timeout: int = 12,
    ledger: Optional[TempCopyPlayManager] = None,
    cache: Optional[DirectLinkLRUCache] = None,
) -> Tuple[int, List[Dict[str, Any]]]:
    """核验账号 UID 与临时夹归属后将到期副本移入回收站，成功后才销账并驱逐 302 缓存。"""
    main_ck = str(cookie or "").strip()
    sub_ck = str(sub_cookie or "").strip()
    mgr = ledger or GLOBAL_TEMP_PLAY
    lru = cache or GLOBAL_302_CACHE
    if not (main_ck or sub_ck) or not records:
        return 0, list(records)

    deleted_fids: List[str] = []
    evict_pcs: List[str] = []
    failed: List[Dict[str, Any]] = []

    for rec in records:
        fid = str(rec.get("temp_fid") or "").strip()
        if not fid:
            continue
        ck = (sub_ck or main_ck) if rec.get("used_sub") else (main_ck or sub_ck)
        if not ck:
            failed.append(rec)
            continue

        expected_uid = str(rec.get("account_uid") or "").strip()
        actual_uid = _extract_uid_from_cookie(ck)
        if expected_uid and actual_uid and expected_uid != actual_uid:
            # 账号已换绑：拒绝跨账号盲删，保留账本告警等待正确凭据
            failed.append(rec)
            continue

        expected_parent = str(rec.get("temp_dir_cid") or "").strip()
        if expected_parent:
            meta = _get_115_source_meta(ck, fid, timeout=timeout)
            cur_parent = str(meta.get("parent_id") or "").strip()
            if cur_parent and cur_parent != expected_parent:
                # 用户已手动将该文件移出临时目录保留，直接销账不再删除
                deleted_fids.append(fid)
                continue

        body = urllib.parse.urlencode({"fid[0]": fid, "ignore_warn": "1"}).encode("utf-8")
        req = urllib.request.Request(
            "https://webapi.115.com/rb/delete",
            data=body,
            headers=_115_api_headers(ck, form=True),
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                r = json.loads(resp.read().decode("utf-8", "ignore"))
            if r.get("state"):
                deleted_fids.append(fid)
                if rec.get("source_pickcode"):
                    evict_pcs.append(str(rec["source_pickcode"]))
                if rec.get("temp_pickcode"):
                    evict_pcs.append(str(rec["temp_pickcode"]))
            else:
                failed.append(rec)
        except Exception:
            failed.append(rec)

    if deleted_fids:
        mgr.mark_recycled(deleted_fids)
    if evict_pcs:
        lru.invalidate_pickcodes(evict_pcs)
    if failed:
        mgr.restore_failed_records(failed, error_msg="recycle_pending_or_account_mismatch")
    return len(deleted_fids), failed


def resolve_302_play_url(
    pickcode: str,
    user_agent: str,
    cookie: str,
    downurl_resolver: Callable[[str, str, str], str],
    sub_cookie: str = "",
    source_fid: str = "",
    temp_dir_cid: str = "",
    enable_copy_play: bool = False,
    expected_name: str = "",
    cache_scope: str = "",
    read_only: bool = False,
) -> Dict[str, Any]:
    """统一 302 直链决策入口（需在条目级播放授权通过后调用）。"""
    ua = (user_agent or "Mozilla/5.0").strip()
    pc = pickcode.strip().lower()
    cache_key = f"{cache_scope}:{pc}" if cache_scope else pc
    cached = GLOBAL_302_CACHE.get(cache_key, ua)
    if cached:
        return {"ok": True, "url": cached, "cached": True, "mode": "cache"}

    main_ck = cookie.strip()
    sub_ck = sub_cookie.strip()
    active_cookie = main_ck
    target_pc = pc
    mode = "direct_302"

    if (not read_only) and enable_copy_play and source_fid and temp_dir_cid:
        copied = copy_115_file_to_temp_dir(
            cookie=main_ck,
            source_fid=source_fid,
            temp_dir_cid=temp_dir_cid,
            sub_cookie=sub_ck,
            expected_name=expected_name,
        )
        if copied:
            temp_fid, temp_pc, used_sub, acct_uid = copied
            GLOBAL_TEMP_PLAY.register_temp_copy(
                temp_fid=temp_fid,
                temp_pickcode=temp_pc,
                source_pickcode=pc,
                used_sub=used_sub,
                source_fid=source_fid,
                account_uid=acct_uid,
                temp_dir_cid=temp_dir_cid,
            )
            target_pc = temp_pc
            active_cookie = sub_ck if (used_sub and sub_ck) else main_ck
            mode = "sub_copy_temp_play" if used_sub else "copy_temp_play"

    direct_url = downurl_resolver(target_pc, ua, active_cookie)
    GLOBAL_302_CACHE.set(cache_key, ua, direct_url, pickcode_tag=target_pc)
    return {"ok": True, "url": direct_url, "cached": False, "mode": mode, "pickcode": target_pc}
