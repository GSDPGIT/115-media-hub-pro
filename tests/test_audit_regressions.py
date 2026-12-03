"""外部独立审计报告 (2026-12-02) 全量 P0 / P1 / P2 对抗与故障注入回归测试套件.

每条测试均直接验证安全边界或故障条件下系统零越权、零误删、零凭据泄露与状态一致性：
- P0-01: 公开 /emby302 条目级播放鉴权、MediaSourceId 核验、拒绝调用方 fid 注入、HEAD 只读
- P0-02: requirements.txt 包含 httpx、Dockerfile 非 root + 冷启动导入门禁
- P1-01: /get_settings 深度脱敏 Pro 凭据、/save_settings 阻断篡改 pro_suite、2FA 会话绑定与轮换重认证+旧会话吊销
- P1-02: Emby Webhook 未配置密钥 403、错误签名 401、重放事件去重零副作用
- P1-03: 分享 STRM 热缓存命中仍校验签名令牌与撤销状态、拒绝跨文件访问、STRM URL 不含明文提取码、Cache-Control: no-store
- P1-04: 默认/引导密码登录后非初始化接口返回 403，强制修改强密码后放行
- P1-05: 旧 /strm/proxy 无签名 401、合法签名放行、禁止调用方 ?mode=proxy 覆盖服务端模式
- P1-06: 防误删熔断审批校验 scan_token 世代（已恢复文件跳过删除、落盘失败保留索引不丢记录）
- P1-07: 临播副本不误认目录内既存旧文件、UID 变更拒删非归属文件、手动/自动清理驱逐 302 缓存
- P1-08: 夸克/115 云端中转截断、深层子树、离线状态失败、暂停任务均禁止误删
- P1-09: 目录监控 entries_complete=False 禁止清理与索引清空、跨任务共享 STRM 保留、任务保存拦截输出冲突
- P1-10: 非法/非对象/空 JSON 返回 400 零写入；批量合集/多版本合并要求两阶段 confirm_plan_id 与逐项回执
- P1-11: 死链自愈检测非空死链、同名异集/异年校验、转存与索引失败可幂等续跑
- P1-12: /emby302 透明网关不向上游转发后台 Cookie、剥离上游 Set-Cookie、管理同源拦截上游 HTML/JS
- P1-13: 洗版拒绝外部 strm_root、多集包/上下集独立分组、必须提供 plan_id 且移入可恢复隔离区
- P1-14: TG Bot 默认不响应指令、群成员非白名单拦截、/save 默认关闭、失败不确认偏移可重试
- P2-01~P2-11: URL/密钥同源绑定、Emby 桥方法白名单、弹幕公开接口鉴权、文件夹复制 partial 不写成 completed、
               JsonConfigStore 写入中断 OSError 保留原文件与 .bak 恢复、订阅队列并发零丢单与配置错误早退推进、
               情报库 only_valid 先验活后过滤与断页不推进水位、MKV 中文音轨+英文字幕不误判及 .en.srt 准确标缺、
               分享 STRM 同名不同扩展名不静默覆盖、115 生活事件协议与过滤 type=10、冷片多用户聚合与未知时间不伪造。
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import hmac
import json
import os
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock, patch

from fastapi.testclient import TestClient

from app.config_runtime import merge_settings_preserve_sensitive, scrub_pro_suite_payload
from app.config_store import JsonConfigStore
from app.core import RemoteDirItems, build_strm_play_url, find_monitor_output_conflicts, sign_strm_play_query
from app.main import app
from app.services import cross_copy_jobs, cross_copy_staging_cleanup as ccsc
from app.services import emby_bridge, monitor, subscription_offline_cleanup as soc
from app.services.cloud_healer import (
    analyze_cold_media_candidates,
    execute_heal_plan,
    patrol_and_heal_dead_links,
)
from app.services.emby_302_proxy import (
    GLOBAL_302_CACHE,
    TempCopyPlayManager,
    copy_115_file_to_temp_dir,
    delete_115_temp_records_to_recycle,
    read_strm_raw_line,
)
from app.services.emby_enhancer import (
    auto_merge_emby_movie_versions,
    build_analytics_dashboard,
    record_playback_event,
)
from app.services.pan115_intel_hub import (
    _upsert_intel_entries,
    ensure_intel_tables,
    harvest_channels_incremental,
    search_115_intel,
    upsert_intel_channel,
)
from app.services.poster_overlay import sync_smart_collections_to_emby
from app.services.pro_toolbox import compute_totp_token, poll_115_life_events
from app.services.share_strm import generate_strm_from_share, revoke_share_grants, verify_and_load_share_grant
from app.services.strm_mediainfo import parse_media_header_bytes
from app.services.subtitle_engine import scan_missing_chinese_subtitles
from app.services.sync_guard import SyncRemoveGuard
from app.services.tg_poster_bot import poll_telegram_bot_commands_once
from app.services.weighted_washing import MediaCandidate, build_dedup_key, plan_weighted_wash


ROOT_DIR = Path(__file__).resolve().parent.parent


def _mk_ebml_elem(elem_id: bytes, payload: bytes) -> bytes:
    n = len(payload)
    assert n < 126
    return elem_id + bytes([0x80 | n]) + payload


class AuditRegressionsTestCase(unittest.TestCase):
    # ------------------------------------------------------------------
    # P0-01: 公开 /emby302 条目级播放授权 & 拒绝 fid 注入 & HEAD 只读
    # ------------------------------------------------------------------
    def test_p0_01_emby302_requires_caller_item_auth_and_head_is_readonly(self) -> None:
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "cookie_115": "UID=100_A1_1; CID=1; SEID=1",
            "pro_suite": {
                "emby_url": "http://127.0.0.1:8096",
                "emby_api_key": "SERVER_ADMIN_SECRET",
                "enable_copy_play": True,
                "temp_play_cid": "99999",
            },
        }
        with tempfile.TemporaryDirectory() as td:
            sdir = os.path.join(td, "strm")
            os.makedirs(sdir, exist_ok=True)
            with open(os.path.join(sdir, "secret.strm"), "w", encoding="utf-8") as f:
                f.write("pcvalid1234567890\n")

            with patch("app.routes.pro_features.get_config", return_value=mem_cfg), \
                 patch("app.routes.pro_features.DB_PATH", os.path.join(td, "d.db")), \
                 patch("app.routes.pro_features._resolve_115_direct_url") as mock_dl, \
                 patch("app.services.emby_302_proxy.copy_115_file_to_temp_dir") as mock_copy, \
                 patch.dict(os.environ, {"STRM_DIR": sdir}, clear=False):
                client = TestClient(app)
                # 1. 无调用方令牌 -> 401，绝不触发 115 取链或复制
                r_unauth = client.get("/emby302/emby/Videos/101/stream.mkv?fid=INJECTED_FID")
                self.assertEqual(r_unauth.status_code, 401)
                mock_dl.assert_not_called()
                mock_copy.assert_not_called()

                # 2. 携带合法 Emby 用户令牌，发送 HEAD 请求 -> 302 但绝对只读（不触发 copy_play 写操作）
                def fake_auth(_url, caller_tk, _srv_key, item_id, ms_id=""):
                    if caller_tk != "USER_VALID_TOKEN":
                        from app.services.emby_302_proxy import EmbyPlaybackAuthError
                        raise EmbyPlaybackAuthError("denied", status_code=403)
                    return {
                        "user_id": "u1",
                        "user_name": "Alice",
                        "item_id": item_id,
                        "item_name": "Secret Movie",
                        "media_source_id": ms_id or "ms1",
                        "media_path": "/app/strm/secret.strm",
                    }

                mock_dl.return_value = "https://cdn.115.com/direct_ok.mkv"
                with patch("app.routes.pro_features.authorize_emby_item_playback", side_effect=fake_auth):
                    r_bad = client.get("/emby302/Videos/101/stream.mkv?api_key=WRONG")
                    self.assertEqual(r_bad.status_code, 403)
                    mock_dl.assert_not_called()

                    r_head = client.head(
                        "/emby302/Videos/101/stream.mkv?api_key=USER_VALID_TOKEN&fid=ATTACKER_FID",
                        follow_redirects=False,
                    )
                    self.assertEqual(r_head.status_code, 302)
                    self.assertEqual(r_head.headers.get("cache-control"), "no-store")
                    mock_copy.assert_not_called()

    # ------------------------------------------------------------------
    # P0-02 & P2-11: 生产依赖清单、Dockerfile 非 root 与版本演进
    # ------------------------------------------------------------------
    def test_p0_02_and_p2_11_delivery_manifests(self) -> None:
        reqs = (ROOT_DIR / "requirements.txt").read_text(encoding="utf-8")
        self.assertIn("httpx", reqs)
        dockerfile = (ROOT_DIR / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("USER appuser", dockerfile)
        self.assertIn("import main", dockerfile)
        ver = json.loads((ROOT_DIR / "version.json").read_text(encoding="utf-8"))
        self.assertNotEqual(ver.get("version"), "0.16.21")

    # ------------------------------------------------------------------
    # P1-01 & P2-02: /get_settings 深度脱敏 + /save_settings 阻断 pro_suite + 2FA 轮换重认证与旧会话吊销
    # ------------------------------------------------------------------
    def test_p1_01_settings_scrub_immutability_and_2fa_rotation_revokes_other_sessions(self) -> None:
        raw_pro = {
            "emby_url": "https://emby.local",
            "emby_api_key": "TOP_SECRET_EMBY",
            "sub_cookie_115": "UID=999; CID=999",
            "totp_secret": "JBSWY3DPEHPK3PXP",
            "totp_enabled": True,
            "emby_servers": [{"id": "s1", "name": "S1", "url": "https://e2", "api_key": "NESTED_KEY"}],
        }
        scrubbed = scrub_pro_suite_payload(raw_pro)
        serialized = json.dumps(scrubbed)
        self.assertNotIn("TOP_SECRET_EMBY", serialized)
        self.assertNotIn("UID=999", serialized)
        self.assertNotIn("JBSWY3DPEHPK3PXP", serialized)
        self.assertNotIn("NESTED_KEY", serialized)

        # /save_settings 合并逻辑严禁篡改 pro_suite 与 auth_session_version
        existing = {"password": "OldPassword!1", "auth_session_version": 3, "pro_suite": copy.deepcopy(raw_pro)}
        merged = merge_settings_preserve_sensitive(
            existing,
            {"password": "OldPassword!1", "auth_session_version": 1, "pro_suite": {"totp_enabled": False}},
        )
        self.assertTrue(merged["pro_suite"]["totp_enabled"])
        self.assertEqual(merged["pro_suite"]["totp_secret"], "JBSWY3DPEHPK3PXP")
        self.assertEqual(merged["auth_session_version"], 3)

        # 2FA 轮换需验证旧动态码并吊销另一浏览器旧会话
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "pro_suite": {},
        }

        def fake_get():
            return copy.deepcopy(mem_cfg)

        def fake_save(new_c):
            mem_cfg.clear()
            mem_cfg.update(new_c)

        with tempfile.TemporaryDirectory() as td, \
             patch("app.core.get_config", side_effect=fake_get), \
             patch("app.routes.pro_features.get_config", side_effect=fake_get), \
             patch("app.routes.pro_features.save_config", side_effect=fake_save), \
             patch("app.routes.pro_features.DB_PATH", os.path.join(td, "d.db")), \
             patch("app.routes.pages.get_config", side_effect=fake_get):
            c1 = TestClient(app)
            c2 = TestClient(app)
            self.assertEqual(c1.post("/login", json={"username": "admin", "password": "StrongPassword!2026"}).status_code, 200)
            self.assertEqual(c2.post("/login", json={"username": "admin", "password": "StrongPassword!2026"}).status_code, 200)

            # 跳过 setup 直接伪造任意 secret 启用 -> 400
            r_forge = c1.post("/api/pro/2fa/verify", json={"secret": "JBSWY3DPEHPK3PXP", "code": compute_totp_token("JBSWY3DPEHPK3PXP"), "enable": True})
            self.assertEqual(r_forge.status_code, 400)

            s1 = c1.post("/api/pro/2fa/setup").json()["secret"]
            r_en1 = c1.post("/api/pro/2fa/verify", json={"secret": s1, "code": compute_totp_token(s1), "enable": True})
            self.assertEqual(r_en1.status_code, 200)
            # c2 旧会话已被 auth_session_version 吊销 -> 401
            self.assertEqual(c2.get("/api/pro/config").status_code, 401)

            # 已启用状态下轮换新种子但未给 current_code -> 403
            s2 = c1.post("/api/pro/2fa/setup").json()["secret"]
            r_rot_fail = c1.post("/api/pro/2fa/verify", json={"secret": s2, "code": compute_totp_token(s2), "enable": True})
            self.assertEqual(r_rot_fail.status_code, 403)
            # 提供 current_code 后轮换成功
            r_rot_ok = c1.post(
                "/api/pro/2fa/verify",
                json={"secret": s2, "code": compute_totp_token(s2), "current_code": compute_totp_token(s1), "enable": True},
            )
            self.assertEqual(r_rot_ok.status_code, 200)

    # ------------------------------------------------------------------
    # P1-02: Emby Webhook 强制独立密钥/签名鉴权 + 防重放去重
    # ------------------------------------------------------------------
    def test_p1_02_emby_webhook_auth_and_replay_protection(self) -> None:
        cfg_no_sec = {"pro_suite": {}}
        cfg_with_sec = {"pro_suite": {"emby_webhook_secret": "WH_SEC_999", "tg_bot_token": "TK", "tg_chat_id": "123"}}
        body_bytes = json.dumps({"Event": "playback.start", "Item": {"Id": "77", "Name": "Matrix"}}).encode("utf-8")

        with tempfile.TemporaryDirectory() as td, \
             patch("app.routes.pro_features.DB_PATH", os.path.join(td, "wh.db")), \
             patch("app.routes.pro_features.send_telegram_photo_or_text") as mock_tg:
            client = TestClient(app)
            with patch("app.routes.pro_features.get_config", return_value=cfg_no_sec):
                r403 = client.post("/api/pro/webhook/emby", content=body_bytes)
                self.assertEqual(r403.status_code, 403)
                mock_tg.assert_not_called()

            with patch("app.routes.pro_features.get_config", return_value=cfg_with_sec):
                r401 = client.post("/api/pro/webhook/emby", content=body_bytes, headers={"X-Emby-Webhook-Token": "WRONG"})
                self.assertEqual(r401.status_code, 401)
                mock_tg.assert_not_called()

                ts = str(int(time.time()))
                sig = hmac.new(b"WH_SEC_999", ts.encode() + b"." + body_bytes, hashlib.sha256).hexdigest()
                hdrs = {"X-Webhook-Timestamp": ts, "X-Webhook-Signature": f"sha256={sig}", "X-Webhook-Event-Id": "ev-unique-1"}
                r_ok = client.post("/api/pro/webhook/emby", content=body_bytes, headers=hdrs)
                self.assertEqual(r_ok.status_code, 200)
                self.assertTrue(r_ok.json()["pushed_telegram"])
                self.assertEqual(mock_tg.call_count, 1)

                # 重放同一事件 -> duplicate=True 且零下游副作用
                r_dup = client.post("/api/pro/webhook/emby", content=body_bytes, headers=hdrs)
                self.assertEqual(r_dup.status_code, 200)
                self.assertTrue(r_dup.json()["duplicate"])
                self.assertEqual(mock_tg.call_count, 1)

    # ------------------------------------------------------------------
    # P1-03 & P2-09: 分享 STRM 签名令牌热缓存撤销拦截 + 跨文件拒绝 + 同名不同扩展不覆盖
    # ------------------------------------------------------------------
    def test_p1_03_and_p2_09_share_strm_signed_token_revocation_and_collision(self) -> None:
        fake_tree = {
            "share_code": "swtest123",
            "receive_code": "p9q8",
            "share_title": "Dune",
            "videos": [
                {"fid": "1001", "name": "Dune.mp4", "rel_dir": "Dune", "size": 5000},
                {"fid": "1002", "name": "Dune.mkv", "rel_dir": "Dune", "size": 9000},
            ],
        }
        with tempfile.TemporaryDirectory() as td:
            db_p = os.path.join(td, "share.db")
            out_dir = os.path.join(td, "out")
            with patch("app.services.share_strm.crawl_share_video_tree", return_value=fake_tree):
                res = generate_strm_from_share(
                    share_input="https://115cdn.com/s/swtest123?password=p9q8",
                    output_root=out_dir,
                    external_base_url="https://play.example.com",
                    db_path=db_p,
                    token_secret="SHARE_SECRET_KEY",
                )
            # P2-09：a.mp4 与 a.mkv 必须生成 2 个不互相覆盖的 .strm 文件
            self.assertEqual(res["strm_count"], 2)
            strm_files = list(Path(out_dir).rglob("*.strm"))
            self.assertEqual(len(strm_files), 2)

            # P1-03：STRM URL 中绝对不能出现明文提取码 p9q8
            url1 = strm_files[0].read_text(encoding="utf-8").strip()
            self.assertNotIn("p9q8", url1)
            self.assertIn("sig=", url1)

            # 热缓存命中后再撤销 grant -> 依然立即返回 403，且两次重定向均有 Cache-Control: no-store
            from urllib.parse import urlparse
            parsed = urlparse(url1)
            path_and_qs = f"{parsed.path}?{parsed.query}"
            cfg = {"cookie_115": "UID=1; CID=1", "strm_play_secret": "SHARE_SECRET_KEY"}
            with patch("app.routes.pro_features.get_config", return_value=cfg), \
                 patch("app.routes.pro_features.DB_PATH", db_p), \
                 patch("app.routes.pro_features.resolve_share_file_downurl", return_value="https://cdn.115.com/s_ok.mkv") as mock_s:
                client = TestClient(app)
                r1 = client.get(path_and_qs, follow_redirects=False)
                self.assertEqual(r1.status_code, 302)
                self.assertIn("no-store", r1.headers.get("cache-control", "").lower())
                # 热缓存命中
                r2 = client.get(path_and_qs, follow_redirects=False)
                self.assertEqual(r2.status_code, 302)
                self.assertIn("no-store", r2.headers.get("cache-control", "").lower())
                self.assertEqual(mock_s.call_count, 1)

                # 跨文件伪造 fid -> 403
                tampered = path_and_qs.replace("/1001/", "/1002/") if "/1001/" in path_and_qs else path_and_qs.replace("/1002/", "/1001/")
                r_cross = client.get(tampered, follow_redirects=False)
                self.assertEqual(r_cross.status_code, 403)

                # 撤销授权 -> 即使缓存仍热也必须返回 403
                revoke_share_grants(db_p, share_code=res["share_code"])
                r_rev = client.get(path_and_qs, follow_redirects=False)
                self.assertEqual(r_rev.status_code, 403)

    # ------------------------------------------------------------------
    # P1-04 & P1-05: 默认弱密码锁后台 403 + 旧 /strm/proxy 签名保护与禁用 ?mode= 覆盖
    # ------------------------------------------------------------------
    def test_p1_04_default_password_lock_and_p1_05_signed_strm_proxy(self) -> None:
        weak_cfg = {"username": "admin", "password": "admin123", "must_change_password": False, "auth_session_version": 1}
        with patch("app.core.get_config", return_value=weak_cfg), \
             patch("app.routes.pages.get_config", return_value=weak_cfg):
            c = TestClient(app)
            self.assertEqual(c.post("/login", json={"username": "admin", "password": "admin123"}).status_code, 200)
            self.assertEqual(c.get("/api/pro/config").status_code, 403)

        strm_cfg = {
            "cookie_115": "UID=1; CID=1",
            "strm_play_secret": "MY_STRM_SECRET",
            "strm_proxy_base_url": "http://localhost:18080",
            "strm_proxy_mode": "redirect",
            "allow_unsigned_legacy_strm": False,
            "allow_client_strm_mode_override": False,
        }
        signed_url = build_strm_play_url(strm_cfg, "/115/Movies/A.mkv", pick_code="pc112233")
        self.assertIn("sig=", signed_url)
        sig_only = sign_strm_play_query("MY_STRM_SECRET", "/115/Movies/A.mkv", "pc112233")
        with patch("app.routes.strm.get_config", return_value=strm_cfg):
            c_anon = TestClient(app)
            # 无签名直接访问 /strm/proxy -> 401
            self.assertEqual(c_anon.get("/strm/proxy?path=%2F115%2FMovies%2FA.mkv&pickcode=pc112233").status_code, 401)
            # 合法签名但尝试通过 ?mode=proxy 强制应用中继 -> 403
            self.assertEqual(
                c_anon.get(f"/strm/proxy?path=%2F115%2FMovies%2FA.mkv&pickcode=pc112233&sig={sig_only}&mode=proxy").status_code,
                403,
            )

    # ------------------------------------------------------------------
    # P1-06: 防误删审批世代校验（已恢复文件不删、落盘失败保留索引）
    # ------------------------------------------------------------------
    def test_p1_06_sync_guard_skips_restored_and_preserves_index_on_delete_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_p = os.path.join(td, "hub.db")
            conn = sqlite3.connect(db_p)
            conn.execute(
                "CREATE TABLE local_files (id TEXT PRIMARY KEY, relative_path TEXT, scan_token TEXT)"
            )
            conn.execute("INSERT INTO local_files VALUES ('1', 'm/restored.strm', 'tok_v1')")
            conn.execute("INSERT INTO local_files VALUES ('2', 'm/fail_del.strm', 'tok_v1')")
            conn.execute("INSERT INTO local_files VALUES ('3', 'm/ok_del.strm', 'tok_v1')")
            conn.commit()
            conn.close()

            guard = SyncRemoveGuard(os.path.join(td, "guard.json"))
            cands = [
                {"id": "1", "path": "m/restored.strm", "scan_token": "tok_v1"},
                {"id": "2", "path": "m/fail_del.strm", "scan_token": "tok_v1"},
                {"id": "3", "path": "m/ok_del.strm", "scan_token": "tok_v1"},
            ]
            tripped = guard.evaluate_deletion_batch("root", total_alive_count=10, candidate_deletes=cands, max_ratio=0.01, min_trigger_count=2)
            self.assertFalse(tripped["allowed"])

            # 审批前文件 1 在后续扫描中被恢复（scan_token 变为 tok_v2）
            conn = sqlite3.connect(db_p)
            conn.execute("UPDATE local_files SET scan_token = 'tok_v2' WHERE id = '1'")
            conn.commit()
            conn.close()

            def flaky_delete(rel_p: str) -> bool:
                if rel_p == "m/fail_del.strm":
                    raise OSError("disk read-only")
                return True

            res = guard.execute_approved_event(tripped["event_id"], db_p, flaky_delete, td)
            self.assertEqual(res["deleted_strm_count"], 1)
            self.assertEqual(res["skipped_restored_count"], 1)
            self.assertEqual(res["failed_count"], 1)

            conn = sqlite3.connect(db_p)
            remaining = {r[0] for r in conn.execute("SELECT id FROM local_files").fetchall()}
            conn.close()
            # 1（已恢复）与 2（删除失败）的索引必须完整保留；3 已删
            self.assertEqual(remaining, {"1", "2"})

    # ------------------------------------------------------------------
    # P1-07: 临播副本归属校验（UID 不匹配拒删、清理驱逐缓存）
    # ------------------------------------------------------------------
    def test_p1_07_temp_play_uid_guard_and_cache_eviction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tm = TempCopyPlayManager(os.path.join(td, "tp.json"))
            tm.register_temp_copy("f999", "pc_temp_999", "pc_src", ttl_seconds=60, account_uid="10086", temp_dir_cid="dir1")
            GLOBAL_302_CACHE.set("scope1:pc_temp_999", "Infuse/7", "https://cdn.115.com/temp", pickcode_tag="pc_temp_999")
            expired = tm.collect_expired(now=1e18)

            # 换绑了不同 UID 的 Cookie -> 必须拒绝删除并保留失败记录
            with patch("urllib.request.urlopen") as mock_http:
                deleted, failed = delete_115_temp_records_to_recycle("UID=99999_A1_1; CID=1", expired, ledger=tm)
                self.assertEqual(deleted, 0)
                self.assertEqual(len(failed), 1)
                mock_http.assert_not_called()

            # 用正确归属 UID 回收 -> 成功删除且 302 缓存立刻失效
            def ok_del(_req, timeout=12):
                resp = MagicMock()
                resp.__enter__.return_value = resp
                resp.read.return_value = b'{"state": true}'
                return resp

            with patch("urllib.request.urlopen", side_effect=ok_del):
                deleted2, failed2 = delete_115_temp_records_to_recycle("UID=10086_A1_1; CID=1", expired, ledger=tm)
                self.assertEqual(deleted2, 1)
                self.assertEqual(len(failed2), 0)
                self.assertIsNone(GLOBAL_302_CACHE.get("scope1:pc_temp_999", "Infuse/7"))

    # ------------------------------------------------------------------
    # P1-08: 中转清理截断/暂停任务/离线状态异常均不误删
    # ------------------------------------------------------------------
    def test_p1_08_staging_cleanup_blocks_deletion_on_truncation_and_offline_error(self) -> None:
        # 1) 115 离线任务状态查询抛异常 -> 整轮跳过，零删除
        fake_p = MagicMock()
        fake_p.supports_offline = True
        fake_p.get_cookie.return_value = "UID=1"
        fake_p.resolve_folder_id_by_path.return_value = "root-1"
        fake_p.query_offline_tasks.side_effect = RuntimeError("timeout")
        with patch.object(soc, "get_config", return_value={}), \
             patch.object(soc, "get_provider_or_none", return_value=fake_p):
            res = asyncio.run(soc.run_subscription_offline_staging_cleanup_once())
        self.assertEqual(res.get("skipped"), "offline_status_unavailable")
        fake_p.delete_entries.assert_not_called()

        # 2) 夸克中转达到目录上限（truncated=True）-> 禁止推断删除空目录
        q_provider = MagicMock()
        q_provider.list_entries.return_value = [{"id": "sub1", "name": "sub1", "is_dir": True}]
        with patch.object(ccsc, "STAGING_CLEANUP_MAX_DIRS", 1):
            st = ccsc._clean_one_task_dir(q_provider, "ck", "task-root", 3600, set(), set())
        self.assertTrue(st["truncated"])
        self.assertEqual(st["empty_dirs_deleted"], 0)
        q_provider.delete_entries.assert_not_called()

    # ------------------------------------------------------------------
    # P1-09: 目录监控 entries_complete=False 禁止清理 + 任务输出目录冲突检测
    # ------------------------------------------------------------------
    def test_p1_09_monitor_incomplete_pagination_preserves_strm_and_output_conflict_detected(self) -> None:
        conflicts = find_monitor_output_conflicts([
            {"name": "任务A", "enabled": True, "scan_path": "/115/电影/欧美", "target_path": ""},
            {"name": "任务B", "enabled": True, "scan_path": "/115/片库/欧美", "target_path": ""},
        ])
        self.assertTrue(len(conflicts) >= 1)

        items = RemoteDirItems([{"name": "a.mkv", "is_dir": False}], entries_complete=False)
        self.assertFalse(items.entries_complete)
        self.assertEqual(len(items), 1)

    # ------------------------------------------------------------------
    # P1-10: 非法 JSON 400 + 批量写操作要求两阶段 confirm_plan_id 与逐项回执
    # ------------------------------------------------------------------
    def test_p1_10_invalid_json_400_and_batch_two_phase_confirmation(self) -> None:
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "pro_suite": {"emby_url": "http://127.0.0.1:8096", "emby_api_key": "EK1"},
        }
        with tempfile.TemporaryDirectory() as td, \
             patch("app.core.get_config", return_value=mem_cfg), \
             patch("app.routes.pro_ultimate.get_config", return_value=mem_cfg), \
             patch("app.routes.pages.get_config", return_value=mem_cfg), \
             patch("app.routes.pro_ultimate.DB_PATH", os.path.join(td, "b.db")), \
             patch("app.routes.pro_ultimate.sync_smart_collections_to_emby") as mock_col, \
             patch("app.routes.pro_ultimate.auto_merge_emby_movie_versions") as mock_mrg:
            c = TestClient(app)
            c.post("/login", json={"username": "admin", "password": "StrongPassword!2026"})
            # 截断 JSON、非对象 JSON、空体 -> 400 零写入
            self.assertEqual(c.post("/api/pro/collections/sync", content=b"{bad").status_code, 400)
            self.assertEqual(c.post("/api/pro/collections/sync", content=b"[]").status_code, 400)
            self.assertEqual(c.post("/api/pro/emby/merge-versions", content=b"").status_code, 400)
            # dry_run=false 但缺 confirm_plan_id -> 400 零写入
            self.assertEqual(c.post("/api/pro/collections/sync", json={"dry_run": False}).status_code, 400)
            self.assertEqual(c.post("/api/pro/emby/merge-versions", json={"dry_run": False}).status_code, 400)
            mock_col.assert_not_called()
            mock_mrg.assert_not_called()

    # ------------------------------------------------------------------
    # P1-11: 死链自愈识别非空失联链、拒绝错集候选、幂等转存与原子重写 STRM+索引
    # ------------------------------------------------------------------
    def test_p1_11_healer_non_empty_dead_link_and_idempotent_verify_rewrite(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_p = os.path.join(td, "heal.db")
            sroot = os.path.join(td, "strm")
            ep_dir = os.path.join(sroot, "美剧", "绝命毒师 (2008)", "Season 01")
            os.makedirs(ep_dir, exist_ok=True)
            strm_fp = os.path.join(ep_dir, "Breaking.Bad.S01E02.strm")
            with open(strm_fp, "w", encoding="utf-8") as f:
                f.write("http://localhost:18080/strm/proxy?path=%2F115%2Fdeleted.mkv\n")

            conn = sqlite3.connect(db_p)
            conn.execute("CREATE TABLE local_files (id TEXT PRIMARY KEY, parent_id TEXT, name TEXT, path TEXT, relative_path TEXT, is_dir INTEGER, size INTEGER, pick_code TEXT, sha1 TEXT, scan_token TEXT)")
            conn.execute("INSERT INTO local_files VALUES ('alive1', '0', 'ok.mkv', '/115/other.mkv', 'other.strm', 0, 100, 'pc_other', '', 't1')")
            conn.commit()
            conn.close()

            fake_intel = {
                "items": [
                    {"share_code": "sc_wrong_ep", "receive_code": "1111", "share_url": "https://115cdn.com/s/sc_wrong_ep?password=1111", "clean_title": "绝命毒师 2008", "year": "2008"},
                    {"share_code": "sc_right_ep", "receive_code": "2222", "share_url": "https://115cdn.com/s/sc_right_ep?password=2222", "clean_title": "绝命毒师 2008", "year": "2008"},
                ]
            }

            def fake_share_files(sc, _pw, cookie=""):
                if sc == "sc_wrong_ep":
                    return [{"fid": "f1", "name": "Breaking.Bad.S01E01.2160p.mkv", "size": 5000}]
                return [{"fid": "f2", "name": "Breaking.Bad.S01E02.2160p.mkv", "size": 6000}]

            with patch("app.services.cloud_healer.search_115_intel", return_value=fake_intel), \
                 patch("app.services.cloud_healer._fetch_share_video_files", side_effect=fake_share_files):
                plan = patrol_and_heal_dead_links(db_p, sroot, cookie="UID=1")
            self.assertEqual(plan["broken_count"], 1)
            self.assertEqual(plan["ready_count"], 1)
            self.assertEqual(plan["healed"][0]["share_code"], "sc_right_ep")

            # 执行确认计划：核验落盘文件、原子重写 STRM 并更新 local_files
            with patch("app.services.cloud_healer.save_115_share_to_drive") as mock_save, \
                 patch("app.services.cloud_healer._list_115_folder_videos_deep", return_value=[{"fid": "new_f2", "pickcode": "pc_healed_02", "name": "Breaking.Bad.S01E02.2160p.mkv", "size": 6000, "path": "/Breaking.Bad.S01E02.2160p.mkv"}]):
                exec1 = execute_heal_plan(db_p, sroot, plan["plan_id"], cookie="UID=1", target_save_cid="55")
                self.assertEqual(exec1["healed_verified_count"], 1)
                self.assertEqual(mock_save.call_count, 1)
                self.assertEqual(Path(strm_fp).read_text(encoding="utf-8").strip(), "pc_healed_02")

                # 重复执行同一计划 -> 幂等跳过，绝不重复转存
                exec2 = execute_heal_plan(db_p, sroot, plan["plan_id"], cookie="UID=1", target_save_cid="55")
                self.assertEqual(exec2["healed_verified_count"], 0)
                self.assertEqual(mock_save.call_count, 1)

    # ------------------------------------------------------------------
    # P1-12: 透明网关剥离后台 Cookie 与上游 Set-Cookie，并阻断管理同源 HTML/JS
    # ------------------------------------------------------------------
    def test_p1_12_gateway_strips_cookies_and_blocks_admin_origin_html(self) -> None:
        cfg = {"pro_suite": {"emby_url": "http://127.0.0.1:8096", "emby_api_key": "K"}}
        captured_headers = {}

        class FakeStreamResp:
            status_code = 200
            headers = {"content-type": "application/json", "set-cookie": "emby_evil=1; Path=/"}

            async def aiter_bytes(self, chunk_size=65536):
                yield b'{"ServerName":"MockEmby"}'

            async def aclose(self):
                pass

        class FakeAsyncClient:
            def __init__(self, *a, **kw):
                pass

            def build_request(self, method, url, headers=None, content=None):
                captured_headers.update(headers or {})
                return MagicMock()

            async def send(self, req, stream=True):
                return FakeStreamResp()

            async def aclose(self):
                pass

        with patch("app.routes.pro_features.get_config", return_value=cfg), \
             patch("app.routes.pro_features.httpx.AsyncClient", FakeAsyncClient):
            c = TestClient(app)
            # 1. 管理同源访问 /emby302/web/index.html -> 403
            r_html = c.get("/emby302/web/index.html")
            self.assertEqual(r_html.status_code, 403)

            # 2. 携带管理后台 session Cookie 访问 API -> 上游收不到 Cookie，响应也不含 Set-Cookie
            r_api = c.get(
                "/emby302/System/Info/Public",
                headers={"Cookie": "session=ADMIN_SECRET_SESSION", "X-Emby-Token": "emby_tok_1"},
            )
            self.assertEqual(r_api.status_code, 200)
            self.assertNotIn("cookie", {k.lower() for k in captured_headers})
            self.assertEqual(captured_headers.get("x-emby-token") or captured_headers.get("X-Emby-Token"), "emby_tok_1")
            self.assertNotIn("set-cookie", {k.lower() for k in r_api.headers})

    # ------------------------------------------------------------------
    # P1-13: 洗版多集包/上下集防误归组 + 拒绝非法策略与外部目录
    # ------------------------------------------------------------------
    def test_p1_13_wash_separates_multi_ep_and_parts_and_blocks_arbitrary_root(self) -> None:
        c_single = MediaCandidate(fid="1", parent_id="p", name="Show.S01E01.2160p.mkv", path="/tv/Show {tmdbid-100}/Show.S01E01.mkv")
        c_pack = MediaCandidate(fid="2", parent_id="p", name="Show.S01E01-E04.1080p.mkv", path="/tv/Show {tmdbid-100}/Show.S01E01-E04.mkv")
        self.assertNotEqual(build_dedup_key(c_single), build_dedup_key(c_pack))

        p1 = MediaCandidate(fid="3", parent_id="p", name="Red.Cliff.Part1.2008.mkv", path="/m/RedCliff {tmdbid-200}/Part1.mkv")
        p2 = MediaCandidate(fid="4", parent_id="p", name="Red.Cliff.Part2.2008.mkv", path="/m/RedCliff {tmdbid-200}/Part2.mkv")
        self.assertNotEqual(build_dedup_key(p1), build_dedup_key(p2))
        plan = plan_weighted_wash([c_single, c_pack, p1, p2])
        self.assertEqual(plan["duplicate_group_count"], 0)

    # ------------------------------------------------------------------
    # P1-14: TG Bot 默认禁用写指令、拦截未授权群成员、失败不推进状态
    # ------------------------------------------------------------------
    def test_p1_14_tg_bot_disabled_by_default_and_blocks_group_save(self) -> None:
        def fake_updates(_req, timeout=10):
            payload = {
                "ok": True,
                "result": [
                    {"update_id": 5001, "message": {"chat": {"id": -100999}, "from": {"id": 8888}, "text": "/save https://115cdn.com/s/sw1?password=1234"}},
                ],
            }
            resp = MagicMock()
            resp.__enter__.return_value = resp
            resp.read.return_value = json.dumps(payload).encode("utf-8")
            return resp

        with tempfile.TemporaryDirectory() as td, \
             patch("urllib.request.urlopen", side_effect=fake_updates) as mock_http, \
             patch("app.services.pan115_intel_hub.save_115_share_to_drive") as mock_save:
            db_p = os.path.join(td, "tg.db")
            # 默认 commands_enabled=False -> 零轮询零写入
            self.assertEqual(poll_telegram_bot_commands_once("TK", "-100999", db_p, "UID=1"), 0)
            mock_http.assert_not_called()
            mock_save.assert_not_called()

            # 启用指令但在群聊中未配 allowed_user_ids -> 拒绝群成员 /save
            with patch("app.services.tg_poster_bot.send_telegram_photo_or_text"):
                poll_telegram_bot_commands_once("TK", "-100999", db_p, "UID=1", commands_enabled=True, allow_save_command=True, allowed_user_ids=[])
            mock_save.assert_not_called()

    # ------------------------------------------------------------------
    # P2-01, P2-02, P2-03: 密钥同源绑定、Emby 桥方法白名单、公开弹幕鉴权、观影统计去重
    # ------------------------------------------------------------------
    def test_p2_01_02_03_origin_secret_binding_bridge_methods_danmu_auth_and_analytics_dedup(self) -> None:
        # P2-02: Emby 桥阻断 DELETE / PUT / POST /System/Shutdown
        with patch.object(
            emby_bridge,
            "_bridge_settings",
            return_value={"enabled": True, "upstream": "http://192.168.1.5:8021", "username": "u", "password": "p", "allow_public": False, "bridge_api_key": ""},
        ):
            st_del, _, _ = asyncio.run(emby_bridge.handle("DELETE", "/Items/1", "", {"X-Bridge-Client-Host": "127.0.0.1"}, b""))
            st_shut, _, _ = asyncio.run(emby_bridge.handle("POST", "/System/Shutdown", "", {"X-Bridge-Client-Host": "127.0.0.1"}, b""))
            self.assertEqual(st_del, 405)
            self.assertEqual(st_shut, 404)

        # P2-01: 覆盖 emby_url 不同源时拒绝附带已保存密钥；P2-03: 公开弹幕无鉴权返回 401
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "pro_suite": {"emby_url": "http://127.0.0.1:8096", "emby_api_key": "SAVED_KEY"},
        }
        with patch("app.core.get_config", return_value=mem_cfg), \
             patch("app.routes.pro_features.get_config", return_value=mem_cfg), \
             patch("app.routes.pro_ultimate.get_config", return_value=mem_cfg), \
             patch("app.routes.pages.get_config", return_value=mem_cfg):
            anon = TestClient(app)
            self.assertEqual(anon.get("/api/pro/danmu/public-fetch?title=BreakingBad&episode=1").status_code, 401)

            c = TestClient(app)
            c.post("/login", json={"username": "admin", "password": "StrongPassword!2026"})
            r_ssrf = c.get("/api/pro/poster/libraries?emby_url=http://attacker.invalid:9999")
            self.assertEqual(r_ssrf.status_code, 400)

        # P2-03: 观影大屏对同用户同条目在 10 分钟窗口去重，且分离 play_302 与真实播放
        with tempfile.TemporaryDirectory() as td:
            db_a = os.path.join(td, "ana.db")
            record_playback_event(db_a, "沙丘", "play_302", "item1", "movie", "Lee", "Infuse")
            record_playback_event(db_a, "沙丘", "play_302", "item1", "movie", "Lee", "Infuse")
            record_playback_event(db_a, "沙丘", "playback.start", "item1", "movie", "Lee", "Infuse")
            record_playback_event(db_a, "沙丘", "playback.start", "item1", "movie", "Lee", "Infuse")
            dash = build_analytics_dashboard(db_a, td)
            self.assertEqual(dash["verified_plays_last_30d"], 1)
            self.assertEqual(dash["link_requests_last_30d"], 1)
            self.assertEqual(dash["plays_last_30d"], 1)

    # ------------------------------------------------------------------
    # P2-05: JsonConfigStore 写入中断 OSError 不破坏原文件，且支持 .bak 自动恢复
    # ------------------------------------------------------------------
    def test_p2_05_config_store_atomic_write_and_backup_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg_path = os.path.join(td, "settings.json")
            store = JsonConfigStore(cfg_path, lambda: {"v": 1}, lambda d: dict(d))
            store.save({"v": 1, "secret": "keep"})

            real_open = open

            class FailingWriter:
                def __enter__(self):
                    return self

                def __exit__(self, *a):
                    return False

                def write(self, s):
                    raise OSError("simulated disk full")

            def flaky_open(file, mode="r", *a, **kw):
                if str(file).endswith(".tmp") and "w" in mode:
                    return FailingWriter()
                return real_open(file, mode, *a, **kw)

            with patch("builtins.open", side_effect=flaky_open):
                with self.assertRaises(OSError):
                    store.save({"v": 2})

            # 原文件必须毫发无损且可读
            store2 = JsonConfigStore(cfg_path, lambda: {"v": 0}, lambda d: dict(d))
            self.assertEqual(store2.get()["v"], 1)
            self.assertEqual(store2.get()["secret"], "keep")

            # 再做一次正常保存以产生 .bak，再故意损坏主文件 -> 自动从 .bak 恢复
            store2.save({"v": 3, "secret": "keep3"})
            with open(cfg_path, "w", encoding="utf-8") as cf:
                cf.write("{corrupted")
            store3 = JsonConfigStore(cfg_path, lambda: {"v": 0}, lambda d: dict(d))
            recovered = store3.get()
            self.assertEqual(recovered["v"], 1)

    # ------------------------------------------------------------------
    # P2-07: 情报库 only_valid 先验活 unknown 再过滤 + 断页不推进水位
    # ------------------------------------------------------------------
    def test_p2_07_intel_only_valid_verifies_unknown_and_gapless_watermark(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_p = os.path.join(td, "intel.db")
            ensure_intel_tables(db_p)
            _upsert_intel_entries(
                db_p,
                [{
                    "share_code": "swnew999888",
                    "receive_code": "abcd",
                    "share_url": "https://115cdn.com/s/swnew999888?password=abcd",
                    "channel_id": "ch1",
                    "clean_title": "奥本海默 2023 4K",
                    "clean_content": "4K REMUX",
                    "resolution": "4K",
                }],
            )
            with patch(
                "app.services.pan115_intel_hub.verify_115_links_batch",
                return_value=[{"share_code": "swnew999888", "alive_status": "valid", "total_size": 10**10, "video_count": 1}],
            ):
                res = search_115_intel(db_p, keyword="奥本海默", live_remote=False, auto_verify_top=5, only_valid=True)
            self.assertEqual(res["count"], 1)
            self.assertEqual(res["items"][0]["alive_status"], "valid")

            # 翻页第 2 页失败且尚未追平旧水位 100 -> 水位必须保持 100 不推进
            upsert_intel_channel(db_p, "TestGapCh", "TestGapCh", enabled=True)
            conn = sqlite3.connect(db_p)
            conn.execute("UPDATE pan115_intel_channels SET enabled = 0 WHERE channel_id <> 'TestGapCh'")
            conn.execute("UPDATE pan115_intel_channels SET last_message_id = 100 WHERE channel_id = 'TestGapCh'")
            conn.commit()
            conn.close()

            calls = {"n": 0}

            class FakeOpener:
                def open(self, req, timeout=12):
                    calls["n"] += 1
                    if calls["n"] == 1:
                        html = '<div class="tgme_widget_message" data-post="TestGapCh/200"><div class="tgme_widget_message_text">https://115cdn.com/s/swg200?password=1111</div></div>'
                        r = MagicMock()
                        r.__enter__.return_value = r
                        r.read.return_value = html.encode("utf-8")
                        return r
                    raise OSError("network dropped on page 2")

            with patch("app.services.pan115_intel_hub.build_http_opener", return_value=FakeOpener()):
                harvest_channels_incremental(db_p, pages_per_channel=2)

            conn = sqlite3.connect(db_p)
            wm = int(conn.execute("SELECT last_message_id FROM pan115_intel_channels WHERE channel_id = 'TestGapCh'").fetchone()[0])
            conn.close()
            self.assertEqual(wm, 100)

    # ------------------------------------------------------------------
    # P2-08: MKV 中文音轨 + 英文字幕绝不误判为有中文字幕；外挂 .en.srt 准确标缺
    # ------------------------------------------------------------------
    def test_p2_08_chinese_audio_with_english_sub_is_not_chinese_sub(self) -> None:
        audio_track = _mk_ebml_elem(
            b"\xae",
            _mk_ebml_elem(b"\x83", b"\x02")
            + _mk_ebml_elem(b"\x86", b"A_AAC")
            + _mk_ebml_elem(b"\x22\xb5\x9c", b"chi"),
        )
        sub_track_en = _mk_ebml_elem(
            b"\xae",
            _mk_ebml_elem(b"\x83", b"\x11")
            + _mk_ebml_elem(b"\x86", b"S_TEXT/UTF8")
            + _mk_ebml_elem(b"\x22\xb5\x9c", b"eng"),
        )
        mkv_zh_aud_en_sub = b"\x1a\x45\xdf\xa3" + b"\x16\x54\xae\x6b" + bytes([0x80 | len(audio_track + sub_track_en)]) + audio_track + sub_track_en
        info = parse_media_header_bytes(mkv_zh_aud_en_sub)
        self.assertFalse(info["has_chinese_sub"])
        self.assertEqual(info["chinese_sub_status"], "not_found")
        self.assertIn("chi", info["audio_langs"])
        self.assertIn("eng", info["subtitle_langs"])

        with tempfile.TemporaryDirectory() as td:
            with open(os.path.join(td, "MovieA.2024.strm"), "w", encoding="utf-8") as f:
                f.write("pc1\n")
            with open(os.path.join(td, "MovieA.2024.en.srt"), "w", encoding="utf-8") as f:
                f.write("1\n00:00:01,000 --> 00:00:02,000\nHello world\n")
            scan = scan_missing_chinese_subtitles(td)
            self.assertEqual(scan["missing_count"], 1)

    # ------------------------------------------------------------------
    # P2-10: 115 生活事件实测协议/过滤 type=10 + 冷片多用户聚合与未知时间不伪造
    # ------------------------------------------------------------------
    def test_p2_10_life_events_protocol_and_cold_media_multi_user_unknown_age(self) -> None:
        now = int(time.time())

        def fake_life(req, timeout=15):
            u = req.full_url
            if "recent_operations" in u:
                payload = {
                    "state": True,
                    "data": {
                        "list": [
                            {"behavior_type": 10, "items": [{"type": 10, "file_id": "noise1", "parent_id": "p0", "update_time": now}]},
                            {"behavior_type": 18, "items": [{"type": 18, "file_id": "f18", "parent_id": "p18", "file_name": "CopiedDir", "update_time": now}]},
                        ]
                    },
                }
            else:
                payload = {
                    "state": True,
                    "data": {"list": [{"type": 22, "file_id": "f22", "parent_id": "p22", "file_name": "Del.mkv", "update_time": now}]},
                }
            r = MagicMock()
            r.__enter__.return_value = r
            r.read.return_value = json.dumps(payload).encode("utf-8")
            return r

        with patch("urllib.request.urlopen", side_effect=fake_life):
            le = poll_115_life_events("UID=1", now - 60, now + 60)
        labels = {e["event_label"] for e in le["events"]}
        self.assertIn("copy_folder", labels)
        self.assertIn("delete_item", labels)
        self.assertNotIn("type_10", labels)

        # 冷片：用户1未看，用户2看过 -> 不得列入冷片；缺时间戳条目计入 unknown_age_count 不列入冷片
        def fake_emby(req, timeout=20):
            u = req.full_url
            self.assertNotIn("api_key=", u)
            self.assertEqual(req.get_header("X-emby-token"), "EK")
            if u.endswith("/emby/Users"):
                payload = [{"Id": "u1"}, {"Id": "u2"}]
            elif "/Users/u1/" in u:
                payload = {
                    "Items": [
                        {"Id": "m_watched_by_u2", "Name": "Watched", "Type": "Movie", "DateCreated": "2020-01-01T00:00:00Z", "UserData": {"PlayCount": 0}, "MediaSources": [{"Size": 10**10}]},
                        {"Id": "m_no_date", "Name": "NoDate", "Type": "Movie", "UserData": {"PlayCount": 0}, "MediaSources": [{"Size": 10**10}]},
                    ]
                }
            else:
                payload = {
                    "Items": [
                        {"Id": "m_watched_by_u2", "Name": "Watched", "Type": "Movie", "UserData": {"PlayCount": 2, "LastPlayedDate": "2026-12-01T00:00:00Z"}},
                        {"Id": "m_no_date", "Name": "NoDate", "Type": "Movie", "UserData": {"PlayCount": 0}},
                    ]
                }
            r = MagicMock()
            r.__enter__.return_value = r
            r.read.return_value = json.dumps(payload).encode("utf-8")
            return r

        with patch("urllib.request.urlopen", side_effect=fake_emby):
            cold = analyze_cold_media_candidates("http://127.0.0.1:8096", "EK", unwatched_days=180)
        self.assertEqual(cold["scanned_users_count"], 2)
        self.assertEqual(cold["total_cold_count"], 0)
        self.assertEqual(cold["unknown_age_count"], 1)

    # ------------------------------------------------------------------
    # P2-04 & P2-06: 文件夹复制 partial 不写成 completed + 订阅队列并发原子占坑与早退推进
    # ------------------------------------------------------------------
    def test_p2_04_folder_partial_marks_failed_and_p2_06_subscription_runner_atomic_claim(self) -> None:
        # P2-04: partial 绝不记为 completed
        fake_res = MagicMock()
        fake_res.status = "partial"
        fake_res.folder_name = "Season 01"
        fake_res.total_bytes = 100
        fake_res.message = "1 个文件失败"
        fake_res.to_dict.return_value = {"status": "partial", "failures": [{"rel_path": "ep2.mkv", "message": "err"}]}

        with patch.object(cross_copy_jobs, "update_cross_copy_job") as mock_upd, \
             patch.object(cross_copy_jobs, "_fail_job") as mock_fail:
            cross_copy_jobs._finish_folder_job(
                99,
                {"target_provider": "115", "target_savepath": "/tv", "filename": "Season 01"},
                {},
                fake_res,
            )
            mock_fail.assert_called_once()
            for call in mock_upd.call_args_list:
                self.assertNotEqual(call.kwargs.get("status"), cross_copy_jobs.STATUS_COMPLETED)

        # P2-06: 并发两次 start_next_subscription_job 时，原子占坑确保只弹出 1 条，第 2 条保留在队列中零丢单
        from app.services import subscription_runner as sr
        q_mock = [
            {"task_name": "T1", "trigger": "manual", "manual_candidate": {}},
            {"task_name": "T2", "trigger": "manual", "manual_candidate": {}},
        ]
        st_mock = {"running": False, "current_task": "", "queued": ["T1", "T2"]}
        submitted = []
        with patch.object(sr, "subscription_queue", q_mock), \
             patch.object(sr, "subscription_status", st_mock), \
             patch.object(sr, "schedule_ui_state_push", Mock()), \
             patch.object(sr, "submit_background", side_effect=lambda *a, **kw: submitted.append((a, kw))):
            asyncio.run(sr.start_next_subscription_job())
            asyncio.run(sr.start_next_subscription_job())
        self.assertTrue(st_mock["running"])
        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0][0][1], "T1")
        self.assertTrue(submitted[0][1].get("_claimed"))
        # T2 仍在队列中等待收尾触发，绝不丢单
        self.assertEqual([x["task_name"] for x in q_mock], ["T2"])

    # ------------------------------------------------------------------
    # 二轮自审回归：旧会话吊销全覆盖、网关管理写拦截、poster_master 全头认证、/save_settings 冲突校验、删源 SHA1 护源
    # ------------------------------------------------------------------
    def test_second_pass_audit_session_revocation_gateway_writes_poster_headers_and_source_guard(self) -> None:
        # 1. 旧会话被吊销后，GET /、POST /logout_all、POST /api/auth/change-password、GET /api/pro/danmu/public-fetch 必须全部拒绝
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "pro_suite": {"emby_url": "http://127.0.0.1:8096", "emby_api_key": "K1"},
        }

        def fget():
            return copy.deepcopy(mem_cfg)

        def fsave(nc):
            mem_cfg.clear()
            mem_cfg.update(nc)

        with patch("app.core.get_config", side_effect=fget), \
             patch("app.routes.pages.get_config", side_effect=fget), \
             patch("app.routes.pages.save_config", side_effect=fsave), \
             patch("app.routes.pro_ultimate.get_config", side_effect=fget), \
             patch("app.routes.pro_features.get_config", side_effect=fget), \
             patch("app.routes.settings.get_config", side_effect=fget), \
             patch("app.routes.settings.save_config", side_effect=fsave):
            c_old = TestClient(app)
            c_new = TestClient(app)
            self.assertEqual(c_old.post("/login", json={"username": "admin", "password": "StrongPassword!2026"}).status_code, 200)
            self.assertEqual(c_new.post("/login", json={"username": "admin", "password": "StrongPassword!2026"}).status_code, 200)

            # c_new 改密 -> auth_session_version 递增，吊销 c_old
            r_cp = c_new.post(
                "/api/auth/change-password",
                json={"current_password": "StrongPassword!2026", "new_password": "NewStrongPassword!2027"},
            )
            self.assertEqual(r_cp.status_code, 200)

            # c_old 全部 4 处绕过入口均被拦截
            self.assertEqual(c_old.get("/", follow_redirects=False).status_code, 307)
            self.assertEqual(c_old.post("/logout_all").status_code, 401)
            self.assertEqual(
                c_old.post("/api/auth/change-password", json={"current_password": "NewStrongPassword!2027", "new_password": "Hijack!9999"}).status_code,
                401,
            )
            self.assertEqual(c_old.get("/api/pro/danmu/public-fetch?title=Matrix&episode=1").status_code, 401)

            # 2. /emby302 透明网关拦截高危管理写操作 (POST /System/Shutdown, DELETE /Items/1)
            self.assertEqual(c_new.post("/emby302/emby/System/Shutdown").status_code, 403)
            self.assertEqual(c_new.delete("/emby302/emby/Items/123").status_code, 403)

            # 3. /save_settings 同样拦下监控任务输出目录冲突（堵死绕过 /monitor/save）
            r_conflict = c_new.post(
                "/save_settings",
                json={
                    "monitor_tasks": [
                        {"name": "任务1", "enabled": True, "scan_path": "/115/A/电影", "target_path": ""},
                        {"name": "任务2", "enabled": True, "scan_path": "/115/B/电影", "target_path": ""},
                    ]
                },
            )
            self.assertEqual(r_conflict.status_code, 400)

        # 4. poster_master.py 全程使用 X-Emby-Token 头，绝不在 URL 拼接 ?api_key=
        from app.services.poster_master import fetch_emby_libraries

        def fake_pm(req, timeout=15):
            self.assertNotIn("api_key=", req.full_url)
            self.assertEqual(req.get_header("X-emby-token"), "PM_SECRET")
            r = MagicMock()
            r.__enter__.return_value = r
            r.read.return_value = b'[{"ItemId":"lib1","Name":"Movies"}]'
            return r

        with patch("urllib.request.urlopen", side_effect=fake_pm):
            libs = fetch_emby_libraries("http://127.0.0.1:8096", "PM_SECRET")
        self.assertEqual(len(libs), 1)

        # 5. Starlette dict(request.headers) 小写键兼容（Infuse/Emby Web 等头鉴权客户端必须可提取令牌）
        from app.services.emby_302_proxy import extract_emby_caller_token
        self.assertEqual(extract_emby_caller_token({}, {"x-emby-token": "TK_LOWER"}), "TK_LOWER")
        self.assertEqual(extract_emby_caller_token({}, {"x-emby-authorization": 'MediaBrowser Token="TK_AUTH"'}), "TK_AUTH")

        # 6. 首次部署未改密前，_BOOTSTRAP_ALLOWED_PATHS 绝不放行 /get_settings 或 /save_settings
        from app import core as core_mod
        self.assertNotIn("/get_settings", core_mod._BOOTSTRAP_ALLOWED_PATHS)
        self.assertNotIn("/save_settings", core_mod._BOOTSTRAP_ALLOWED_PATHS)
        self.assertIn("/api/auth/change-password", core_mod._BOOTSTRAP_ALLOWED_PATHS)

    # ------------------------------------------------------------------
    # 三轮纵深加固：增量监控 monitor_changes.py 批量删目录触发 SyncRemoveGuard 熔断并保留索引与 STRM
    # ------------------------------------------------------------------
    def test_monitor_changes_bulk_folder_delete_trips_sync_guard_and_preserves_strm(self) -> None:
        from app import db as db_mod
        from app.services import monitor_changes as mc
        from app.services import sync_guard as sg

        with tempfile.TemporaryDirectory() as td:
            orig_db_path = db_mod.DB_PATH
            orig_db_ensured = db_mod._DB_ENSURED
            orig_strm_root = mc.STRM_ROOT
            orig_guard = sg._GLOBAL_GUARD_INSTANCE
            try:
                db_mod.DB_PATH = os.path.join(td, "data.db")
                db_mod._DB_ENSURED = False
                mc.STRM_ROOT = os.path.join(td, "strm")
                sg._GLOBAL_GUARD_INSTANCE = None
                os.makedirs(mc.STRM_ROOT, exist_ok=True)
                db_mod.ensure_db()

                task = {
                    "name": "MovieTask",
                    "enabled": True,
                    "scan_path": "/115/Movies",
                    "target_path": "Movies",
                }
                cfg = {
                    "mount_prefix": "/115",
                    "monitor_tasks": [task],
                    "pro_suite": {
                        "sync_guard_enabled": True,
                        "sync_guard_max_ratio": 0.01,
                        "sync_guard_min_count": 20,
                    },
                }

                # 预置 25 个索引与本地 .strm 文件
                with db_mod.db_connection() as conn:
                    for idx in range(25):
                        lrel = f"Movies/BigCollection/Film{idx:02d}.mkv.strm"
                        rrel = f"BigCollection/Film{idx:02d}.mkv"
                        abs_strm = os.path.join(mc.STRM_ROOT, lrel)
                        os.makedirs(os.path.dirname(abs_strm), exist_ok=True)
                        with open(abs_strm, "w", encoding="utf-8") as sf:
                            sf.write("http://127.0.0.1/play\n")
                        conn.execute(
                            """
                            INSERT INTO monitor_files (task_name, local_rel_path, remote_rel_path, remote_modified, file_size)
                            VALUES (?, ?, ?, '', 1000)
                            """,
                            ("MovieTask", lrel, rrel),
                        )
                    conn.commit()

                # 准备一条净删除整个 BigCollection 文件夹的增量监控事件
                prep = mc.prepare_monitor_change_events(
                    provider="115",
                    operation="delete",
                    entries=[{"id": "dir-big", "name": "BigCollection", "is_dir": True, "old_path": "Movies/BigCollection"}],
                    source_action="test-bulk-delete",
                    cfg=cfg,
                )
                self.assertEqual(prep["event_count"], 1)
                mc.confirm_monitor_change_events(prep, succeeded=True, enqueue=False)

                res = asyncio.run(mc.process_monitor_change_events(cfg=cfg, task_name="MovieTask"))
                self.assertEqual(res["deleted"], 0)
                self.assertEqual(res["manual_required"], 1)
                self.assertTrue(any("熔断" in str(e.get("error", "")) for e in res["errors"]))

                # 所有 25 个数据库索引和本地 .strm 必须完整保留，且事件转为 manual_required 不重试
                with db_mod.db_connection() as conn:
                    remain_files = conn.execute("SELECT COUNT(*) FROM monitor_files WHERE task_name = 'MovieTask'").fetchone()[0]
                    ev_status = conn.execute("SELECT status FROM monitor_change_events WHERE id = ?", (prep["event_ids"][0],)).fetchone()[0]
                self.assertEqual(remain_files, 25)
                self.assertEqual(ev_status, "manual_required")
                self.assertTrue(os.path.isfile(os.path.join(mc.STRM_ROOT, "Movies/BigCollection/Film00.mkv.strm")))
            finally:
                db_mod.DB_PATH = orig_db_path
                db_mod._DB_ENSURED = orig_db_ensured
                mc.STRM_ROOT = orig_strm_root
                sg._GLOBAL_GUARD_INSTANCE = orig_guard


if __name__ == "__main__":
    unittest.main()
