"""115 分享链接「免转存秒生 STRM」与作用域令牌 302 播放引擎 (Scoped-Grant Zero-Storage Share-to-STRM).

安全与幂等特性（修复 P1-03 & P2-09）：
1. 提取码零落盘零入 URL：提取码 `receive_code` 仅加密/受控保存在服务端 SQLite `pro_share_strm_grants` 表，`.strm` 播放地址仅携带单文件绑定的短期可撤销令牌 `grant_id + exp + sig`，绝不向播放器历史或代理日志暴露提取码；
2. 缓存前强制鉴权：每次请求（含热缓存命中前）必须先校验令牌签名、有效期、单文件 `fid` 归属及未撤销状态，响应强制携带 `Cache-Control: no-store`；
3. 同名防覆盖与原子写入：同目录不同扩展名源文件（如 `a.mp4` 与 `a.mkv`）或既有非同源 `.strm` 自动追加文件指纹后缀消歧，经临时文件原子替换落盘。
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple


_SHARE_URL_RE = re.compile(
    r"(?:115cdn\.com|share\.115\.com|115\.com|anxia\.com)/s/([A-Za-z0-9]+)(?:[^\s]*?(?:password=|访问码[：:\s]*|提取码[：:\s]*)([A-Za-z0-9]{4}))?",
    re.I,
)
DEFAULT_VIDEO_SUFFIXES = (".mp4", ".mkv", ".iso", ".ts", ".m2ts", ".avi", ".mov", ".wmv", ".flv", ".rmvb")
_GRANT_LOCK = threading.Lock()


class ShareGrantError(PermissionError):
    """分享 STRM 播放令牌无效、已过期、跨文件越权或已被撤销。"""

    def __init__(self, message: str, status_code: int = 403) -> None:
        super().__init__(message)
        self.status_code = int(status_code)


def ensure_share_grant_table(db_path: str) -> None:
    if not db_path:
        return
    parent = os.path.dirname(db_path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    with _GRANT_LOCK:
        conn = sqlite3.connect(db_path, timeout=20)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pro_share_strm_grants (
                    grant_id TEXT PRIMARY KEY,
                    share_code TEXT NOT NULL,
                    receive_code TEXT NOT NULL DEFAULT '',
                    fid TEXT NOT NULL,
                    filename TEXT NOT NULL DEFAULT '',
                    strm_path TEXT NOT NULL DEFAULT '',
                    expires_at INTEGER NOT NULL,
                    revoked INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_share_grants_sc ON pro_share_strm_grants(share_code, fid)")
            conn.commit()
        finally:
            conn.close()


def sign_share_grant_token(secret: str, grant_id: str, fid: str, expires_at: int) -> str:
    key = (secret or "115-media-hub-share-grant-default").encode("utf-8")
    msg = f"share_grant_v1:{grant_id}:{fid}:{int(expires_at)}".encode("utf-8")
    return hmac.new(key, msg, hashlib.sha256).hexdigest()[:32]


def verify_and_load_share_grant(
    db_path: str,
    token_secret: str,
    grant_id: str,
    fid: str,
    expires_at: int,
    signature: str,
) -> Dict[str, Any]:
    """在查缓存或取链前强制校验单文件播放授权令牌、过期时间与撤销状态。"""
    gid = str(grant_id or "").strip()
    req_fid = str(fid or "").strip()
    sig = str(signature or "").strip()
    now_ts = int(time.time())
    if not (gid and req_fid and sig and int(expires_at or 0) > 0):
        raise ShareGrantError("缺少有效的分享播放授权令牌", status_code=401)
    if now_ts >= int(expires_at):
        raise ShareGrantError("分享播放授权令牌已过期", status_code=403)

    expected_sig = sign_share_grant_token(token_secret, gid, req_fid, int(expires_at))
    if not hmac.compare_digest(expected_sig, sig):
        raise ShareGrantError("分享播放授权签名校验失败", status_code=403)

    ensure_share_grant_table(db_path)
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    try:
        row = conn.execute("SELECT * FROM pro_share_strm_grants WHERE grant_id = ?", (gid,)).fetchone()
    finally:
        conn.close()

    if not row:
        raise ShareGrantError("分享播放授权不存在", status_code=403)
    if int(row["revoked"] or 0) != 0:
        raise ShareGrantError("该分享播放授权已被管理员撤销", status_code=403)
    if now_ts >= int(row["expires_at"] or 0):
        raise ShareGrantError("分享播放授权已到期", status_code=403)
    if str(row["fid"]) != req_fid:
        raise ShareGrantError("禁止跨文件混用分享播放授权令牌", status_code=403)

    return {
        "grant_id": gid,
        "share_code": str(row["share_code"]),
        "receive_code": str(row["receive_code"] or ""),
        "fid": str(row["fid"]),
    }


def revoke_share_grants(db_path: str, share_code: str = "", grant_id: str = "") -> int:
    """按 `share_code` 或单条 `grant_id` 立即吊销分享播放令牌。"""
    ensure_share_grant_table(db_path)
    sc = str(share_code or "").strip()
    gid = str(grant_id or "").strip()
    if not (sc or gid):
        return 0
    with _GRANT_LOCK:
        conn = sqlite3.connect(db_path, timeout=15)
        try:
            if gid:
                cur = conn.execute("UPDATE pro_share_strm_grants SET revoked = 1 WHERE grant_id = ?", (gid,))
            else:
                cur = conn.execute("UPDATE pro_share_strm_grants SET revoked = 1 WHERE share_code = ?", (sc,))
            conn.commit()
            return int(cur.rowcount or 0)
        finally:
            conn.close()


def parse_115_share_link(share_input: str, explicit_code: str = "") -> Tuple[str, str]:
    text = str(share_input or "").strip()
    m = _SHARE_URL_RE.search(text)
    if m:
        sc = m.group(1)
        pw = (explicit_code or m.group(2) or "").strip()
        return sc, pw
    if re.match(r"^[A-Za-z0-9]{8,20}$", text):
        return text, explicit_code.strip()
    raise ValueError("无法识别 115 分享链接，请传入标准 115.com/s/... 链接")


def fetch_share_snap_page(
    share_code: str,
    receive_code: str,
    cid: str = "0",
    offset: int = 0,
    limit: int = 100,
    cookie: str = "",
    timeout: int = 15,
) -> Dict[str, Any]:
    qs = urllib.parse.urlencode({
        "share_code": share_code,
        "receive_code": receive_code,
        "cid": str(cid),
        "offset": int(offset),
        "limit": int(limit),
    })
    url = f"https://webapi.115.com/share/snap?{qs}"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Referer": "https://115.com/",
        "Accept": "application/json, text/javascript, */*; q=0.01",
    }
    if cookie:
        headers["Cookie"] = cookie
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "ignore"))


def crawl_share_video_tree(
    share_code: str,
    receive_code: str,
    cookie: str = "",
    video_suffixes: Sequence[str] = DEFAULT_VIDEO_SUFFIXES,
    request_interval: float = 0.25,
    max_dirs: int = 500,
) -> Dict[str, Any]:
    """BFS 遍历 115 分享链接目录树，提取所有视频节点及其相对路径。"""
    norm_exts = tuple(s.lower() if s.startswith(".") else f".{s.lower()}" for s in video_suffixes)
    share_title = share_code
    videos: List[Dict[str, Any]] = []
    queue: List[Tuple[str, str]] = [("0", "")]
    visited_dirs = 0

    while queue and visited_dirs < max_dirs:
        cur_cid, rel_prefix = queue.pop(0)
        visited_dirs += 1
        offset = 0
        while True:
            snap = fetch_share_snap_page(share_code, receive_code, cid=cur_cid, offset=offset, limit=100, cookie=cookie)
            if not snap.get("state"):
                err = str(snap.get("error") or "读取分享快照失败")
                if visited_dirs == 1 and offset == 0:
                    raise RuntimeError(err)
                break
            data = snap.get("data") or {}
            sinfo = data.get("shareinfo") or {}
            if sinfo.get("share_title") and share_title == share_code:
                share_title = str(sinfo["share_title"]).strip()
            entries = data.get("list") or []
            for entry in entries:
                name = str(entry.get("n") or "").strip()
                if not name:
                    continue
                is_dir = ("cid" in entry and "fid" not in entry) or int(entry.get("fc", -1)) == 0
                if is_dir and "fid" not in entry:
                    sub_cid = str(entry.get("cid") or "")
                    if sub_cid:
                        next_rel = f"{rel_prefix}/{name}" if rel_prefix else name
                        queue.append((sub_cid, next_rel))
                else:
                    fid = str(entry.get("fid") or entry.get("cid") or "")
                    if fid and name.lower().endswith(norm_exts):
                        videos.append({
                            "fid": fid,
                            "name": name,
                            "rel_dir": rel_prefix,
                            "size": int(entry.get("s") or 0),
                            "sha1": str(entry.get("sha") or ""),
                        })
            total = int(data.get("count") or len(entries))
            offset += len(entries)
            if offset >= total or not entries:
                break
            if request_interval > 0:
                time.sleep(request_interval)
        if request_interval > 0 and queue:
            time.sleep(request_interval)

    return {
        "share_code": share_code,
        "receive_code": receive_code,
        "share_title": share_title,
        "visited_dirs": visited_dirs,
        "videos": videos,
    }


def _atomic_write_text(filepath: str, content: str) -> None:
    tmp_path = f"{filepath}.{os.getpid()}.{threading.get_ident()}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as tf:
        tf.write(content)
        tf.flush()
        os.fsync(tf.fileno())
    os.replace(tmp_path, filepath)


def generate_strm_from_share(
    share_input: str,
    output_root: str,
    external_base_url: str,
    receive_code: str = "",
    cookie: str = "",
    subfolder_name: str = "",
    db_path: str = "",
    token_secret: str = "",
    ttl_seconds: int = 30 * 86400,
) -> Dict[str, Any]:
    """一键从 115 分享链接免转存批量生成带单文件可撤销令牌的 `.strm`（同名异源自动消歧、不裸露提取码）。"""
    sc, pw = parse_115_share_link(share_input, explicit_code=receive_code)
    tree = crawl_share_video_tree(sc, pw, cookie=cookie)
    base_folder = re.sub(r'[\\/:*?"<>|]+', "_", subfolder_name.strip() or tree["share_title"] or sc).strip()
    base_folder = re.sub(r"^\.+|\.+$", "", base_folder).strip() or sc
    target_root = os.path.abspath(os.path.join(output_root, base_folder))
    os.makedirs(target_root, exist_ok=True)

    grant_db = db_path or os.path.join(os.path.abspath(output_root), ".share_strm_grants.db")
    ensure_share_grant_table(grant_db)

    now_ts = int(time.time())
    exp_ts = now_ts + max(300, int(ttl_seconds))
    ext_base = external_base_url.rstrip("/")

    written_files: List[str] = []
    created_count = 0
    updated_count = 0
    disambiguated_count = 0
    batch_claimed_paths: Set[str] = set()

    with _GRANT_LOCK:
        conn = sqlite3.connect(grant_db, timeout=20)
        conn.row_factory = sqlite3.Row
        try:
            for vid in tree["videos"]:
                fid = str(vid["fid"]).strip()
                rel_dir = vid["rel_dir"].strip("/")
                clean_segs = [
                    re.sub(r"^\.+|\.+$", "", re.sub(r'[\\/:*?"<>|]+', "_", seg)).strip()
                    for seg in rel_dir.split("/")
                    if seg
                ]
                clean_segs = [s for s in clean_segs if s]
                safe_rel = os.path.join(*clean_segs) if clean_segs else ""
                dest_dir = os.path.join(target_root, safe_rel) if safe_rel else target_root
                os.makedirs(dest_dir, exist_ok=True)

                safe_vname = re.sub(r'[\\/:*?"<>|]+', "_", vid["name"])
                stem, orig_ext = os.path.splitext(safe_vname)
                ext_tag = orig_ext.lstrip(".").lower() or "vid"

                # 查询是否已有同 (share_code, fid) 的历史令牌以便幂等更新同文件
                existing_grant = conn.execute(
                    "SELECT grant_id, strm_path FROM pro_share_strm_grants WHERE share_code = ? AND fid = ? AND revoked = 0 LIMIT 1",
                    (sc, fid),
                ).fetchone()
                grant_id = str(existing_grant["grant_id"]) if existing_grant else secrets.token_urlsafe(12)

                candidate_path = os.path.normcase(os.path.abspath(os.path.join(dest_dir, f"{stem}.strm")))
                real_strm_path = os.path.join(dest_dir, f"{stem}.strm")

                # 冲突检测：1) 同批次已有同名不同 fid 视频；2) 磁盘已存在不属于本 (sc, fid) 的其他 .strm 文件
                need_disambiguate = candidate_path in batch_claimed_paths
                if not need_disambiguate and os.path.exists(real_strm_path):
                    prev_grant_path = os.path.normcase(os.path.abspath(str(existing_grant["strm_path"]))) if (existing_grant and existing_grant["strm_path"]) else ""
                    if prev_grant_path != candidate_path:
                        try:
                            with open(real_strm_path, "r", encoding="utf-8", errors="ignore") as ef:
                                old_line = ef.readline().strip()
                            if f"/{grant_id}/{fid}/" not in old_line:
                                need_disambiguate = True
                        except OSError:
                            need_disambiguate = True

                if need_disambiguate:
                    disambiguated_count += 1
                    suffix = f"{ext_tag}_{fid[-6:]}"
                    real_strm_path = os.path.join(dest_dir, f"{stem} [{suffix}].strm")
                    candidate_path = os.path.normcase(os.path.abspath(real_strm_path))

                batch_claimed_paths.add(candidate_path)
                existed_before = os.path.isfile(real_strm_path)

                sig = sign_share_grant_token(token_secret, grant_id, fid, exp_ts)
                encoded_name = urllib.parse.quote(vid["name"])
                play_url = f"{ext_base}/api/pro/share-strm/play/{grant_id}/{fid}/{encoded_name}?exp={exp_ts}&sig={sig}"

                _atomic_write_text(real_strm_path, play_url + "\n")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO pro_share_strm_grants (
                        grant_id, share_code, receive_code, fid, filename, strm_path, expires_at, revoked, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)
                    """,
                    (grant_id, sc, pw, fid, vid["name"], real_strm_path, exp_ts, now_ts),
                )
                written_files.append(real_strm_path)
                if existed_before:
                    updated_count += 1
                else:
                    created_count += 1
            conn.commit()
        finally:
            conn.close()

    return {
        "ok": True,
        "share_code": sc,
        "share_title": tree["share_title"],
        "output_dir": target_root,
        "strm_count": len(written_files),
        "created_count": created_count,
        "updated_count": updated_count,
        "disambiguated_count": disambiguated_count,
        "sample_files": written_files[:10],
    }


def resolve_share_file_downurl(
    share_code: str,
    receive_code: str,
    file_id: str,
    cookie: str,
    user_agent: str = "Mozilla/5.0",
    timeout: int = 15,
) -> str:
    """实时解析分享单文件 302 播放直链（优先 WebAPI，超大 4K 原盘自动回退 ProAPI RSA+XXTEA 通道）。"""
    clean_pw = "" if receive_code == "_" else receive_code
    body = urllib.parse.urlencode({
        "share_code": share_code,
        "receive_code": clean_pw,
        "file_id": str(file_id),
    }).encode("utf-8")
    req = urllib.request.Request(
        "https://webapi.115.com/share/downurl",
        data=body,
        headers={
            "Cookie": cookie,
            "User-Agent": user_agent or "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36",
            "Referer": "https://115.com/",
            "Content-Type": "application/x-www-form-urlencoded",
        },
    )
    web_err = ""
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8", "ignore"))
        if payload.get("state"):
            url = (payload.get("data") or {}).get("url") or {}
            if isinstance(url, dict):
                url = url.get("url") or ""
            if url:
                return str(url)
        web_err = str(payload.get("error") or payload.get("msg") or "")
    except Exception as exc:
        web_err = str(exc)

    try:
        from ..providers.pan115_downurl import (
            _m115_decode_downurl_payload,
            _m115_encode_downurl_payload,
            collect_115_download_urls,
        )

        ts = int(time.time())
        enc_in = json.dumps(
            {"share_code": share_code, "receive_code": clean_pw, "file_id": str(file_id)},
            ensure_ascii=False,
            separators=(",", ":"),
        )
        enc_data, dec_key = _m115_encode_downurl_payload(enc_in, ts)
        pro_body = urllib.parse.urlencode({"data": enc_data}).encode("utf-8")
        pro_req = urllib.request.Request(
            f"https://proapi.115.com/app/share/downurl?t={ts}",
            data=pro_body,
            method="POST",
            headers={
                "Cookie": cookie,
                "User-Agent": user_agent or "Mozilla/5.0",
                "Referer": "https://115.com/",
                "Content-Type": "application/x-www-form-urlencoded",
            },
        )
        with urllib.request.urlopen(pro_req, timeout=timeout) as presp:
            pdata = json.loads(presp.read().decode("utf-8", "ignore"))
        if pdata.get("state") and pdata.get("data"):
            dec_txt = _m115_decode_downurl_payload(str(pdata["data"]), dec_key)
            urls = collect_115_download_urls(json.loads(dec_txt))
            if urls:
                return str(urls[0])
    except Exception:
        pass

    raise RuntimeError(web_err or "获取分享直链失败")
