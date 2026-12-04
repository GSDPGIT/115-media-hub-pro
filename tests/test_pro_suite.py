"""Comprehensive automated unit & FastAPI integration test suite for 115-media-hub-pro."""

from __future__ import annotations

import io
import json
import os
import struct
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient
from PIL import Image

from app.main import app
from app.services.category_policy import (
    classify_media_metadata,
    detect_media_kind,
    parse_simple_category_yaml,
)
from app.services.cloud_healer import (
    _extract_clean_title_from_strm_path,
    patrol_and_heal_dead_links,
)
from app.services.danmu_gateway import (
    convert_dandan_comments_to_bilibili_xml,
    inject_emby_web_enhancements,
    parse_dandan_comments_for_canvas,
)
from app.services.emby_302_proxy import (
    TempCopyPlayManager,
    extract_pickcode_from_strm_content,
    is_blocked_security_uri,
    patch_emby_subtitle_cors_js,
    read_strm_raw_line,
    resolve_302_play_url,
    resolve_emby_server_config,
)
from app.services.emby_enhancer import (
    PlaybackTrafficGuard,
    build_analytics_dashboard,
    record_playback_event,
)
from app.services.pan115_intel_hub import (
    clean_tg_channel_post,
    delete_intel_channel,
    ensure_intel_tables,
    extract_115_entries_from_tg_page,
    search_115_intel,
    upsert_intel_channel,
    verify_115_links_batch,
    verify_single_115_share,
)
from app.services.poster_master import STYLE_NAMES, render_library_cover
from app.services.poster_overlay import (
    PRESET_COLLECTION_RULES,
    apply_badge_overlay_to_poster,
    extract_item_spec_badges,
    match_items_for_collection_rule,
)
from app.services.pro_toolbox import (
    batch_replace_strm_prefix,
    compute_totp_token,
    generate_totp_secret,
    verify_totp_code,
)
from app.services.share_strm import parse_115_share_link
from app.services.strm_mediainfo import (
    batch_probe_strm_directory,
    parse_media_header_bytes,
)
from app.services.subtitle_engine import (
    parse_srt_blocks,
    scan_missing_chinese_subtitles,
    shift_srt_timestamps,
    translate_srt_with_llm,
)
from app.services.sync_guard import SyncRemoveGuard
from app.services.tg_poster_bot import (
    format_safe_html_caption,
    parse_emby_webhook_event,
    render_notification_card,
)
from app.services.weighted_washing import (
    MediaCandidate,
    find_empty_folders_bottom_up,
    plan_weighted_wash,
    score_media_item,
)


class ProSuiteTestCase(unittest.TestCase):
    def test_poster_master_all_5_styles(self) -> None:
        sample_posters = [
            Image.new("RGB", (400, 600), color=(30 + i * 25, 60 + i * 15, 140))
            for i in range(5)
        ]
        for style in STYLE_NAMES:
            png = render_library_cover(
                posters=sample_posters,
                title_cn="国外高分剧集",
                title_en="GLOBAL TV SERIES",
                style=style,
                item_count=128,
                badge_style="ribbon" if style == "grid" else "badge",
            )
            self.assertTrue(png.startswith(b"\x89PNG"), f"Style {style} did not produce valid PNG")
            rendered = Image.open(io.BytesIO(png))
            self.assertEqual(rendered.size, (1920, 1080))

    def test_emby_302_security_cache_and_persistence(self) -> None:
        self.assertTrue(is_blocked_security_uri("/emby/Connect/Exchange"))
        self.assertTrue(is_blocked_security_uri("/embydirect/Connect/Exchange/foo"))
        self.assertTrue(is_blocked_security_uri("/s/emby2/emby/Connect/Exchange?api_key=1"))
        self.assertFalse(is_blocked_security_uri("/emby/Videos/12345/stream.mkv"))

        raw_js = "if(a&&(elem.crossOrigin=initialSubtitleStream)){loadSub();}"
        self.assertEqual(patch_emby_subtitle_cors_js(raw_js), "if(a){loadSub();}")

        self.assertEqual(extract_pickcode_from_strm_content("cqvhxonmicrq3ddbk\n"), "cqvhxonmicrq3ddbk")
        self.assertEqual(
            extract_pickcode_from_strm_content("http://192.168.1.100:18080/strm/proxy?pickcode=ek2nlmeqdn9kezzhi"),
            "ek2nlmeqdn9kezzhi",
        )
        self.assertEqual(
            extract_pickcode_from_strm_content("http://192.168.1.100:18080/d/ek2nlmeqdn9kezzhi.mkv"),
            "ek2nlmeqdn9kezzhi",
        )

        calls = []

        def fake_resolver(pc: str, ua: str, ck: str) -> str:
            calls.append((pc, ua))
            return f"https://cdn.115.com/{pc}?ua={len(ua)}"

        r1 = resolve_302_play_url("abc1234567890123", "Infuse/7.7", "UID=1", fake_resolver)
        r2 = resolve_302_play_url("abc1234567890123", "Infuse/7.7", "UID=1", fake_resolver)
        self.assertFalse(r1["cached"])
        self.assertTrue(r2["cached"])
        self.assertEqual(len(calls), 1)

        with tempfile.TemporaryDirectory() as td:
            sf = os.path.join(td, "temp_play.json")
            tm1 = TempCopyPlayManager(sf)
            tm1.register_temp_copy("999", "pc999", "pc001", ttl_seconds=300)
            tm2 = TempCopyPlayManager(sf)
            self.assertEqual(len(tm2.active_records()), 1)
            expired = tm2.collect_expired(now=1e15)
            self.assertEqual(len(expired), 1)
            tm2.restore_failed_records(expired)
            self.assertEqual(len(tm2.active_records()), 1)

            strm_file = os.path.join(td, "sub", "ep1.strm")
            os.makedirs(os.path.dirname(strm_file), exist_ok=True)
            with open(strm_file, "w", encoding="utf-8") as f:
                f.write("http://127.0.0.1:18080/strm/proxy?path=/115/movie.mkv\n")
            mapped_line = read_strm_raw_line("/movie_strm/sub/ep1.strm", [{"emby_prefix": "/movie_strm", "local_prefix": td}])
            self.assertEqual(mapped_line, "http://127.0.0.1:18080/strm/proxy?path=/115/movie.mkv")

        srv_url, srv_key = resolve_emby_server_config(
            {"emby_servers": [{"id": "nas2", "url": "http://10.0.0.2:8096", "api_key": "k2"}]},
            {},
            server_id="nas2",
        )
        self.assertEqual((srv_url, srv_key), ("http://10.0.0.2:8096", "k2"))

    def test_weighted_washing_malformed_regex_and_empty_cleaner(self) -> None:
        s_4k_remux, _ = score_media_item(
            "Parasite.2019.2160p.UHD.BluRay.REMUX.DV.TrueHD.Atmos.mkv",
            80 * 1024**3,
            custom_rules=[{"pattern": "[invalid_regex", "points": 50}, {"pattern": "Parasite", "points": 10, "name": "Hit"}],
        )
        s_1080_web, _ = score_media_item("Parasite.2019.1080p.WEB-DL.H264.AAC.mp4", 4 * 1024**3)
        self.assertGreater(s_4k_remux, s_1080_web + 300)

        plan = plan_weighted_wash([
            MediaCandidate(fid="101", parent_id="1", name="Deadpool.2024.1080p.mp4", path="/国外高分电影/Deadpool", size=4_000_000_000, tmdb_id="533535", category="国外高分电影"),
            MediaCandidate(fid="102", parent_id="2", name="Deadpool.2024.2160p.REMUX.DV.mkv", path="/漫威电影/Deadpool", size=65_000_000_000, tmdb_id="533535", category="漫威电影"),
        ])
        self.assertEqual(plan["duplicate_group_count"], 1)
        self.assertEqual(plan["groups"][0]["keep"]["fid"], "102")
        self.assertEqual(plan["remove_fids"], ["101"])

        empty = find_empty_folders_bottom_up(
            nodes=[
                {"id": "10", "parent_id": "0", "name": "国外高分电影", "is_dir": True},
                {"id": "11", "parent_id": "10", "name": "空目录A", "is_dir": True},
                {"id": "12", "parent_id": "11", "name": "空子目录B", "is_dir": True},
                {"id": "13", "parent_id": "10", "name": "正常电影", "is_dir": True},
                {"id": "14", "parent_id": "13", "name": "movie.mkv", "is_dir": False},
            ],
            protected_ids=["10"],
            video_only=True,
        )
        self.assertEqual([x["id"] for x in empty], ["11"])

    def test_sync_remove_guard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_p = os.path.join(td, "app.db")
            guard = SyncRemoveGuard(os.path.join(td, "guard.json"))
            deletes = [{"id": str(i), "path": f"m/{i}.strm"} for i in range(30)]
            tripped = guard.evaluate_deletion_batch("root", total_alive_count=1000, candidate_deletes=deletes, max_ratio=0.01, min_trigger_count=20)
            self.assertFalse(tripped["allowed"])
            eid = tripped["event_id"]
            ev = guard.get_event(eid)
            self.assertIsNotNone(ev)
            self.assertEqual(len(ev["held_paths"]), 30)
            deleted_seen = []
            res = guard.execute_approved_event(eid, db_p, lambda rel: (deleted_seen.append(rel) or True), td)
            self.assertTrue(res["ok"])
            self.assertEqual(res["deleted_strm_count"], 30)
            self.assertEqual(len(deleted_seen), 30)
            # 重复审批必须被拒绝（一次性不可重放）
            dup = guard.execute_approved_event(eid, db_p, lambda _rel: True, td)
            self.assertFalse(dup["ok"])

    def test_category_policy_never_puts_chinese_tv_into_foreign_movie(self) -> None:
        kind = detect_media_kind(["长安的荔枝 - S01E26 - 2160p - WEB-DL.mp4"])
        self.assertEqual(kind, "tv")
        cat = classify_media_metadata(kind, {"title": "长安的荔枝"})
        self.assertEqual(cat, "华语剧集")

        yaml_rules = parse_simple_category_yaml("""
movie:
  港台华语电影:
    origin_country: 'HK,TW,!US'
  内地华语电影:
    origin_country: 'CN'
  国外高分电影:
""")
        self.assertEqual(classify_media_metadata("movie", {"origin_country": ["HK"]}, policy=yaml_rules), "港台华语电影")
        self.assertEqual(classify_media_metadata("movie", {"origin_country": ["KR"]}, policy=yaml_rules), "国外高分电影")

    def test_share_link_notify_card_html_escape_strm_replace_and_2fa(self) -> None:
        sc, pw = parse_115_share_link("https://115cdn.com/s/sww72sm3zrk?password=e5e0")
        self.assertEqual((sc, pw), ("sww72sm3zrk", "e5e0"))

        ev = parse_emby_webhook_event({
            "Event": "playback.start",
            "Item": {"Id": "88", "SeriesId": "77", "SeriesName": "Fast & Furious <4K>", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "Ep1", "ProductionYear": 2025},
            "User": {"Name": "Lee"},
            "Session": {"Client": "Infuse"},
        })
        caption = format_safe_html_caption(ev["badge"], ev["title"], ev["subtitle"], "A < B & C > D")
        self.assertIn("Fast &amp; Furious &lt;4K&gt;", caption)
        self.assertIn("A &lt; B &amp; C &gt; D", caption)
        jpg = render_notification_card(ev["title"], ev["subtitle"], badge_text=ev["badge"])
        self.assertTrue(jpg and jpg.startswith(b"\xff\xd8"))

        with tempfile.TemporaryDirectory() as td:
            p = os.path.join(td, "a.strm")
            with open(p, "w", encoding="utf-8") as f:
                f.write("http://old:18080/d/abc\n")
            preview = batch_replace_strm_prefix(td, "http://old:18080", "https://new.example.com", dry_run=True)
            self.assertEqual(preview["matched_files"], 1)
            self.assertEqual(preview["modified_files"], 0)
            applied = batch_replace_strm_prefix(td, "http://old:18080", "https://new.example.com", dry_run=False)
            self.assertEqual(applied["modified_files"], 1)

        secret = generate_totp_secret()
        code = compute_totp_token(secret, for_time=1700000000)
        self.assertTrue(verify_totp_code(secret, code, now_ts=1700000005))
        self.assertFalse(verify_totp_code(secret, "000000", now_ts=1700000005))

    def test_fastapi_routes_secret_masking_and_2fa_login_flow(self) -> None:
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "cookie_115": "UID=123; CID=456; SEID=789",
            "pro_suite": {
                "emby_url": "http://192.168.1.100:8096",
                "emby_api_key": "REAL_EMBY_SECRET",
            },
        }

        def fake_get_cfg():
            import copy
            return copy.deepcopy(mem_cfg)

        def fake_save_cfg(new_c):
            mem_cfg.clear()
            mem_cfg.update(new_c)

        with tempfile.TemporaryDirectory() as td, \
             patch("app.core.get_config", side_effect=fake_get_cfg), \
             patch("app.routes.pro_features.get_config", side_effect=fake_get_cfg), \
             patch("app.routes.pro_features.save_config", side_effect=fake_save_cfg), \
             patch("app.routes.pro_features.DB_PATH", os.path.join(td, "data.db")), \
             patch("app.routes.pages.get_config", side_effect=fake_get_cfg):
            client = TestClient(app)

            # 1. Standard login before 2FA enabled
            r_login = client.post("/login", json={"username": "admin", "password": "StrongPassword!2026"})
            self.assertEqual(r_login.status_code, 200)

            # 2. Config endpoint masks emby_api_key & recognizes cookie_115
            r_cfg = client.get("/api/pro/config").json()
            self.assertTrue(r_cfg["ok"])
            self.assertTrue(r_cfg["cookie_115_ready"])
            self.assertEqual(r_cfg["pro_suite"]["emby_api_key"], "********")
            self.assertNotIn("totp_secret", r_cfg["pro_suite"])

            # 3. Saving masked placeholder preserves REAL_EMBY_SECRET
            r_save = client.post("/api/pro/config", json={"emby_api_key": "********", "tg_chat_id": "999"})
            self.assertEqual(r_save.status_code, 200)
            self.assertEqual(mem_cfg["pro_suite"]["emby_api_key"], "REAL_EMBY_SECRET")
            self.assertEqual(mem_cfg["pro_suite"]["tg_chat_id"], "999")

            # 4. Enable 2FA & verify login enforces TOTP
            setup_res = client.post("/api/pro/2fa/setup").json()
            secret = setup_res["secret"]
            valid_code = compute_totp_token(secret)
            r_en = client.post("/api/pro/2fa/verify", json={"secret": secret, "code": valid_code, "enable": True})
            self.assertEqual(r_en.status_code, 200)
            self.assertTrue(mem_cfg["pro_suite"]["totp_enabled"])

            anon = TestClient(app)
            r_no_otp = anon.post("/login", json={"username": "admin", "password": "StrongPassword!2026"})
            self.assertEqual(r_no_otp.status_code, 401)
            self.assertTrue(r_no_otp.json().get("require_2fa"))

            r_bad_otp = anon.post("/login", json={"username": "admin", "password": "StrongPassword!2026", "otp_code": "000000"})
            self.assertEqual(r_bad_otp.status_code, 401)

            r_ok_otp = anon.post("/login", json={"username": "admin", "password": "StrongPassword!2026", "otp_code": compute_totp_token(secret)})
            self.assertEqual(r_ok_otp.status_code, 200)

            # 5. Multi-Emby Connect/Exchange shield returns 403
            r_shield = anon.get("/emby302/s/nas1/emby/Connect/Exchange")
            self.assertEqual(r_shield.status_code, 403)

            # 6. Local STRM wash scan endpoint uses server-configured STRM_DIR
            sdir = os.path.join(td, "strm_lib")
            os.makedirs(os.path.join(sdir, "漫威电影"), exist_ok=True)
            os.makedirs(os.path.join(sdir, "国外高分电影"), exist_ok=True)
            with open(os.path.join(sdir, "漫威电影", "Deadpool {tmdbid-533535} 2160p REMUX.strm"), "w", encoding="utf-8") as f:
                f.write("pc1\n")
            with open(os.path.join(sdir, "国外高分电影", "Deadpool {tmdbid-533535} 1080p.strm"), "w", encoding="utf-8") as f:
                f.write("pc2\n")
            with patch.dict(os.environ, {"STRM_DIR": sdir}, clear=False):
                r_scan = client.post("/api/pro/wash/scan-local", json={}).json()
            self.assertEqual(r_scan["scanned_strm_count"], 2)
            self.assertEqual(r_scan["duplicate_group_count"], 1)
            self.assertTrue(r_scan.get("plan_id"))

            # 7. Disable 2FA requires valid code
            r_dis_bad = client.post("/api/pro/2fa/disable", json={"code": "000000"})
            self.assertEqual(r_dis_bad.status_code, 400)
            r_dis_ok = client.post("/api/pro/2fa/disable", json={"code": compute_totp_token(secret)})
            self.assertEqual(r_dis_ok.status_code, 200)
            self.assertFalse(mem_cfg["pro_suite"]["totp_enabled"])

    def test_pan115_intel_hub_ad_strip_multi_link_and_verification(self) -> None:
        raw_post = (
            '🔥【首发】<mark class="highlight">沙丘</mark>：预言 (2024) 2160p UHD BluRay REMUX Dolby Vision TrueHD Atmos 特效字幕<br/>'
            '评分：8.7 | 主演：艾米丽·沃森<br/>'
            '夸克备份：https://pan.quark.cn/s/abcdef123<br/>'
            '防失联备用交流群：https://t.me/some_spam_group @spam_bot<br/>'
            '高速机场VPN节点免费领红包福利<br/>'
            '115链接：https://115cdn.com/s/sw11112222ab?password=a1b2<br/>'
            '#电影 #4K #杜比视界<br/>'
            '12.5K 18:30'
        )
        cleaned = clean_tg_channel_post(raw_post)
        self.assertEqual(cleaned["clean_title"], "沙丘：预言 (2024) 2160p UHD BluRay REMUX Dolby Vision TrueHD Atmos 特效字幕")
        self.assertEqual(cleaned["year"], "2024")
        self.assertEqual(cleaned["resolution"], "4K")
        self.assertIn("杜比视界", cleaned["quality_tags"])
        self.assertIn("全景声", cleaned["quality_tags"])
        self.assertIn("特效中字", cleaned["quality_tags"])
        self.assertNotIn("quark", cleaned["clean_content"])
        self.assertNotIn("机场", cleaned["clean_content"])
        self.assertNotIn("@spam_bot", cleaned["clean_content"])
        self.assertNotIn("#电影", cleaned["clean_content"])

        # Multi-bubble & multi-hyperlink TG HTML isolation test
        tg_html = """
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message" data-post="QukanMovie/501">
            <div class="tgme_widget_message_text" dir="auto">
              🎬 破墓 (2024) 双版本合集<br/>
              4K版：<a href="https://115cdn.com/s/swaaaa1111bb">点击保存</a> 访问码：k9x1<br/>
              1080P版：<a href="https://share.115.com/s/swbbbb2222cc">点击保存</a> 提取码：m2p8
            </div>
            <time datetime="2026-12-02T01:00:00+00:00"></time>
          </div>
        </div>
        <div class="tgme_widget_message_wrap">
          <div class="tgme_widget_message" data-post="QukanMovie/502">
            <div class="tgme_widget_message_text" dir="auto">
              📺 黑暗荣耀 (2022) S01全 4K DV<br/>
              https://115.com/s/swcccc3333dd 访问码: z7q4
            </div>
          </div>
        </div>
        """
        entries, max_id = extract_115_entries_from_tg_page(tg_html, default_channel="QukanMovie")
        self.assertEqual(max_id, 502)
        self.assertEqual(len(entries), 3)
        by_sc = {e["share_code"]: e for e in entries}
        self.assertEqual(by_sc["swaaaa1111bb"]["receive_code"], "k9x1")
        self.assertEqual(by_sc["swbbbb2222cc"]["receive_code"], "m2p8")
        self.assertEqual(by_sc["swcccc3333dd"]["receive_code"], "z7q4")

        # Depth-2 nested folder penetration + batch verification + search ranking
        snap_responses = {
            "0": {"state": True, "data": {"shareinfo": {"share_title": "黑暗荣耀"}, "list": [{"cid": "100", "n": "黑暗荣耀 (2022)"}]}},
            "100": {"state": True, "data": {"list": [{"cid": "200", "n": "Season 01"}]}},
            "200": {"state": True, "data": {"list": [
                {"fid": "9001", "n": "The.Glory.S01E01.2160p.NF.WEB-DL.Atmos.DV.中字.mkv", "s": 5 * 1024**3},
                {"fid": "9002", "n": "The.Glory.S01E02.2160p.NF.WEB-DL.Atmos.DV.中字.mkv", "s": 5 * 1024**3},
            ]}},
        }

        def fake_urlopen(req, timeout=12):
            u = req.full_url if hasattr(req, "full_url") else str(req)
            if "swbbbb2222cc" in u:
                payload = {"state": False, "error": "该分享已取消或失效"}
            elif "swaaaa1111bb" in u:
                payload = {"state": False, "error": "请输入正确的访问码"}
            else:
                import urllib.parse as _up
                qs = _up.parse_qs(_up.urlparse(u).query)
                cid = (qs.get("cid") or ["0"])[0]
                payload = snap_responses.get(cid, {"state": True, "data": {"list": []}})
            resp = MagicMock()
            resp.__enter__.return_value = resp
            resp.read.return_value = json.dumps(payload).encode("utf-8")
            return resp

        with tempfile.TemporaryDirectory() as td, patch("urllib.request.urlopen", side_effect=fake_urlopen):
            db = os.path.join(td, "intel.db")
            ensure_intel_tables(db)
            ch_res = upsert_intel_channel(db, "https://t.me/s/Custom115Chan", "自定义频道")
            self.assertEqual(ch_res["channel_id"], "Custom115Chan")
            self.assertTrue(delete_intel_channel(db, "Custom115Chan"))

            v_single = verify_single_115_share("swcccc3333dd", "z7q4")
            self.assertEqual(v_single["alive_status"], "valid")
            self.assertEqual(v_single["video_count"], 2)
            self.assertAlmostEqual(v_single["total_gb"], 10.0, places=1)

            from app.services.pan115_intel_hub import _upsert_intel_entries
            _upsert_intel_entries(db, entries)
            batch_res = verify_115_links_batch(db, entries)
            st_map = {r["share_code"]: r["alive_status"] for r in batch_res}
            self.assertEqual(st_map["swcccc3333dd"], "valid")
            self.assertEqual(st_map["swbbbb2222cc"], "dead")
            self.assertEqual(st_map["swaaaa1111bb"], "bad_pwd")

            s_valid = search_115_intel(db, keyword="荣耀", live_remote=False, auto_verify_top=0, only_valid=True)
            self.assertEqual(s_valid["count"], 1)
            self.assertIn("全景声", s_valid["items"][0]["quality_tags"])

    def test_strm_mediainfo_256kb_mkv_and_mp4_header_parser(self) -> None:
        # Synthetic MKV header: EBML magic + HEVC + Dolby Vision + 3840x2160 + E-AC-3 + UTF8 Chinese sub
        mkv_bytes = (
            b"\x1a\x45\xdf\xa3" + b"\x00" * 32
            + b"V_MPEGH/ISO/HEVC" + b"dvcC"
            + b"\xb0\x82" + (3840).to_bytes(2, "big") + b"\xba\x82" + (2160).to_bytes(2, "big")
            + b"A_EAC3" + b"S_TEXT/UTF8" + b"\x22\xb5\x9c\x83chi" + b"\x22\xb5\x9c\x83eng"
        )
        info_mkv = parse_media_header_bytes(mkv_bytes)
        self.assertEqual(info_mkv["container"], "MATROSKA")
        self.assertEqual(info_mkv["video_codec"], "HEVC")
        self.assertEqual(info_mkv["hdr_format"], "Dolby Vision")
        self.assertEqual((info_mkv["width"], info_mkv["height"]), (3840, 2160))
        self.assertEqual(info_mkv["resolution"], "4K")
        self.assertIn("E-AC-3", info_mkv["audio_codecs"])
        self.assertTrue(info_mkv["has_chinese_sub"])

        # Synthetic MP4 header: ftyp + avc1 + mp4a + tkhd v0 (1920x1080 in 16.16 fixed point)
        tkhd_atom = b"tkhd" + b"\x00" + b"\x00" * 75 + struct.pack(">II", 1920 << 16, 1080 << 16)
        mp4_bytes = b"\x00\x00\x00\x18ftypisom" + b"\x00" * 16 + b"avc1mp4a" + tkhd_atom
        info_mp4 = parse_media_header_bytes(mp4_bytes)
        self.assertEqual(info_mp4["container"], "MP4")
        self.assertEqual(info_mp4["video_codec"], "H.264")
        self.assertEqual((info_mp4["width"], info_mp4["height"]), (1920, 1080))
        self.assertEqual(info_mp4["resolution"], "1080P")

        with tempfile.TemporaryDirectory() as td:
            db = os.path.join(td, "mi.db")
            sroot = os.path.join(td, "strm")
            os.makedirs(sroot, exist_ok=True)
            with open(os.path.join(sroot, "Breaking.Bad.S01E01.strm"), "w", encoding="utf-8") as f:
                f.write("cqvhxonmicrq3ddbk\n")

            def fake_urlopen(req, timeout=15):
                resp = MagicMock()
                resp.__enter__.return_value = resp
                resp.read.return_value = mkv_bytes
                return resp

            with patch("urllib.request.urlopen", side_effect=fake_urlopen):
                res = batch_probe_strm_directory(
                    db_path=db,
                    strm_root=sroot,
                    cookie="UID=1",
                    downurl_resolver=lambda pc, ua, ck: f"https://cdn.115.com/{pc}.mkv",
                    extract_pickcode_fn=extract_pickcode_from_strm_content,
                )
            self.assertEqual(res["probed_count"], 1)
            self.assertTrue(os.path.isfile(os.path.join(sroot, "Breaking.Bad.S01E01.mediainfo.json")))

    def test_subtitle_shift_scan_and_llm_bilingual_translator(self) -> None:
        raw_srt = "1\n00:00:01,200 --> 00:00:03,500\nSay my name.\n\n2\n00:00:04,000 --> 00:00:06,000\nYou're goddamn right.\n"
        shifted = shift_srt_timestamps(raw_srt, 1500)
        self.assertIn("00:00:02,700 --> 00:00:05,000", shifted)
        clamped = shift_srt_timestamps(raw_srt, -5000)
        self.assertIn("00:00:00,000 -->", clamped)
        self.assertEqual(len(parse_srt_blocks(raw_srt)), 2)

        def fake_llm_urlopen(req, timeout=45):
            payload = {
                "choices": [{
                    "message": {
                        "content": '```json\n[{"id": 0, "zh": "说出我的名字。"}, {"id": 1, "zh": "你说的太对了。"}]\n```'
                    }
                }]
            }
            resp = MagicMock()
            resp.__enter__.return_value = resp
            resp.read.return_value = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            return resp

        with patch("urllib.request.urlopen", side_effect=fake_llm_urlopen):
            tr = translate_srt_with_llm(raw_srt, "https://api.example.com/v1", "sk-test", "gpt-4o-mini", bilingual=True)
        self.assertEqual(tr["translated_count"], 2)
        self.assertIn("说出我的名字。\nSay my name.", tr["srt"])

        with tempfile.TemporaryDirectory() as td:
            os.makedirs(os.path.join(td, "m1"), exist_ok=True)
            os.makedirs(os.path.join(td, "m2"), exist_ok=True)
            with open(os.path.join(td, "m1", "NoSubMovie.2025.2160p.strm"), "w", encoding="utf-8") as f:
                f.write("pc1\n")
            with open(os.path.join(td, "m2", "HasSubMovie.2025.2160p.strm"), "w", encoding="utf-8") as f:
                f.write("pc2\n")
            with open(os.path.join(td, "m2", "HasSubMovie.2025.2160p.zh.srt"), "w", encoding="utf-8") as f:
                f.write(raw_srt)
            scan = scan_missing_chinese_subtitles(td)
            self.assertEqual(scan["scanned_strm_count"], 2)
            self.assertEqual(scan["missing_count"], 1)
            self.assertEqual(scan["items"][0]["name"], "NoSubMovie.2025.2160p")

    def test_danmu_xml_canvas_and_idempotent_web_injection(self) -> None:
        comments = [
            {"cid": 10, "p": "12.50,1,16711680,user1", "m": "前方高能 <预警> & 泪目"},
            {"cid": 11, "p": "3.20,5,65280,user2", "m": "第一排打卡"},
        ]
        xml = convert_dandan_comments_to_bilibili_xml(comments)
        self.assertIn("&lt;预警&gt; &amp; 泪目", xml)
        canvas = parse_dandan_comments_for_canvas(comments)
        self.assertEqual(canvas[0]["time"], 3.2)
        self.assertEqual(canvas[0]["color"], "#00ff00")
        self.assertEqual(canvas[1]["color"], "#ff0000")

        html_page = "<html><body><div id='app'></div></body></html>"
        inj1 = inject_emby_web_enhancements(html_page)
        inj2 = inject_emby_web_enhancements(inj1)
        self.assertIn("potplayer://", inj1)
        self.assertIn("infuse://x-callback-url/play?url=", inj1)
        self.assertEqual(inj1, inj2)

    def test_poster_badge_overlay_and_smart_collections(self) -> None:
        badges = extract_item_spec_badges("Dune.Part.Two.2024.2160p.UHD.BluRay.DV.TrueHD.Atmos.国粤双语.mkv")
        self.assertEqual(badges["top_right"], "4K · DV")
        self.assertEqual(badges["bottom_right"], "ATMOS · 国粤")

        buf = io.BytesIO()
        Image.new("RGB", (500, 750), color=(25, 45, 85)).save(buf, format="PNG")
        stamped = apply_badge_overlay_to_poster(buf.getvalue(), rating=9.2, top_right_tag="4K · DV", bottom_right_tag="ATMOS · 中字")
        self.assertTrue(stamped.startswith(b"\x89PNG"))
        self.assertEqual(Image.open(io.BytesIO(stamped)).size, (600, 900))

        movies = [
            {"Id": "1", "Name": "复仇者联盟4：终局之战", "CommunityRating": 8.6, "Path": "/m/Avengers.DV.mkv", "Genres": ["动作"]},
            {"Id": "2", "Name": "死侍与金刚狼", "CommunityRating": 7.9, "Path": "/m/Deadpool.DV.mkv", "Genres": ["动作"]},
            {"Id": "3", "Name": "星际穿越", "CommunityRating": 9.4, "Path": "/m/Interstellar.mkv", "People": [{"Name": "Christopher Nolan"}]},
        ]
        marvel_rule = next(r for r in PRESET_COLLECTION_RULES if r["id"] == "marvel_universe")
        top_rule = next(r for r in PRESET_COLLECTION_RULES if r["id"] == "top_masterpieces")
        self.assertEqual(match_items_for_collection_rule(movies, marvel_rule), ["1", "2"])
        self.assertEqual(match_items_for_collection_rule(movies, top_rule), ["1", "3"])

    def test_traffic_guard_healer_analytics_and_ultimate_fastapi_routes(self) -> None:
        guard = PlaybackTrafficGuard()
        # Scraper UA blocked immediately
        r_aria = guard.check_play_permission("1.2.3.4", "aria2/1.37.0", "item1")
        self.assertFalse(r_aria["allowed"])
        self.assertEqual(r_aria["code"], 403)

        # UA whitelist check
        r_wl_fail = guard.check_play_permission("1.2.3.4", "VLC/3.0", "item1", ua_whitelist=["infuse", "vidhub"])
        self.assertFalse(r_wl_fail["allowed"])
        r_wl_ok = guard.check_play_permission("1.2.3.4", "Infuse/7.8", "item1", ua_whitelist=["infuse", "vidhub"], max_concurrent_streams=1)
        self.assertTrue(r_wl_ok["allowed"])

        # Concurrent stream cap check
        r_cap = guard.check_play_permission("1.2.3.5", "Infuse/7.8", "item2", ua_whitelist=["infuse"], max_concurrent_streams=1)
        self.assertFalse(r_cap["allowed"])
        self.assertEqual(r_cap["code"], 429)

        self.assertEqual(
            _extract_clean_title_from_strm_path("国外高分剧集/绝命毒师 (2008) {tmdbid-1396}/Season 01/S01E01.strm"),
            "绝命毒师",
        )

        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "cookie_115": "UID=123; CID=456; SEID=789",
            "pro_suite": {"emby_url": "http://192.168.1.100:8096", "emby_api_key": "K1"},
        }

        with tempfile.TemporaryDirectory() as td:
            db_file = os.path.join(td, "hub.db")
            sroot = os.path.join(td, "strm")
            os.makedirs(os.path.join(sroot, "漫威电影"), exist_ok=True)
            with open(os.path.join(sroot, "漫威电影", "IronMan.2008.2160p.DV.strm"), "w", encoding="utf-8") as f:
                f.write("cqvhxonmicrq3ddbk\n")
            with open(os.path.join(sroot, "漫威电影", "BrokenEmpty.strm"), "w", encoding="utf-8") as f:
                f.write("")

            record_playback_event(db_file, "钢铁侠", "play", "101", "movie", "Lee", "Infuse", "4K")
            dash = build_analytics_dashboard(db_file, sroot, {"hits": 9, "misses": 1})
            self.assertEqual(dash["total_strm_files"], 2)
            self.assertEqual(dash["plays_last_30d"], 1)
            self.assertEqual(dash["cache_hit_rate_pct"], 90.0)

            with patch("app.core.get_config", return_value=mem_cfg), \
                 patch("app.routes.pro_features.get_config", return_value=mem_cfg), \
                 patch("app.routes.pro_ultimate.get_config", return_value=mem_cfg), \
                 patch("app.routes.pages.get_config", return_value=mem_cfg), \
                 patch("app.routes.pro_features.DB_PATH", db_file), \
                 patch("app.routes.pro_ultimate.DB_PATH", db_file), \
                 patch("app.routes.pro_ultimate.STRM_ROOT", sroot), \
                 patch.dict(os.environ, {"STRM_DIR": sroot}, clear=False):
                client = TestClient(app)
                client.post("/login", json={"username": "admin", "password": "StrongPassword!2026"})

                # Intel stats + channels + local search
                st = client.get("/api/pro/intel/stats").json()
                self.assertTrue(st["ok"])
                self.assertGreaterEqual(st["stats"]["enabled_channels"], 18)

                sr = client.post("/api/pro/intel/search", json={"keyword": "", "live_remote": False, "auto_verify_top": 0}).json()
                self.assertTrue(sr["ok"])

                # Subtitle shift route
                sh = client.post("/api/pro/subtitles/shift", json={"srt_text": "1\n00:00:01,000 --> 00:00:02,000\nHi\n", "offset_ms": 500}).json()
                self.assertIn("00:00:01,500", sh["srt"])

                # Danmu path traversal defense (must reject ../ and Windows drive paths)
                bad_dm = client.post("/api/pro/danmu/fetch", json={"title": "test", "save_rel_xml": "../escape.xml"})
                self.assertEqual(bad_dm.status_code, 400)

                # Presets, traffic guard, healer & analytics routes
                self.assertEqual(len(client.get("/api/pro/collections/presets").json()["presets"]), 6)
                self.assertTrue(client.get("/api/pro/traffic-guard/status").json()["ok"])

                with patch("app.services.cloud_healer.search_115_intel", return_value={"items": []}):
                    hl = client.post("/api/pro/healer/patrol", json={"auto_transfer": False}).json()
                self.assertEqual(hl["broken_count"], 1)
                self.assertEqual(client.get("/api/pro/healer/logs").json()["count"], 1)

                ana = client.get("/api/pro/analytics/dashboard").json()
                self.assertEqual(ana["total_strm_files"], 2)

                # Scraper UA blocked on /emby302 stream endpoint
                r_block = client.get("/emby302/emby/Videos/101/stream.mkv", headers={"User-Agent": "Thunder/11.0"})
                self.assertEqual(r_block.status_code, 403)

    def test_onestrm_ported_deep_audit_regressions(self) -> None:
        # 1. _resolve_115_direct_url must call resolve_115_downurl_payload(cookie=..., pick_code=..., user_agent=...)
        from app.routes.pro_features import _resolve_115_direct_url
        with patch(
            "app.routes.pro_features.resolve_115_downurl_payload",
            return_value=("https://cdn.115.com/direct.mkv", "acw_tc=1", {"file_name": "direct.mkv", "size": 100}),
        ) as mock_dl:
            u = _resolve_115_direct_url("ek26a1ghlsvrozzhi", "Infuse/7.8", "UID=1_A1_100")
            self.assertEqual(u, "https://cdn.115.com/direct.mkv")
            mock_dl.assert_called_once_with(cookie="UID=1_A1_100", pick_code="ek26a1ghlsvrozzhi", user_agent="Infuse/7.8")

        # 2. Cross-account copy-to-temp-play: pre-snapshot -> share/send (1 day) -> share/receive -> diff confirm -> share/updateshare cancel
        from app.services.emby_302_proxy import copy_115_file_to_temp_dir
        api_calls = []
        received_state = {"done": False}

        def fake_115_urlopen(req, timeout=12):
            url = req.full_url if hasattr(req, "full_url") else str(req)
            ck = req.get_header("Cookie") or ""
            api_calls.append((url, ck))
            if "files/get_info" in url:
                payload = {"state": True, "data": [{"file_name": "Movie.mkv", "size": 1024000, "sha1": "ABC123"}]}
            elif "share/send" in url:
                payload = {"state": True, "data": {"share_code": "swtemp999", "receive_code": "p9p9"}}
            elif "share/receive" in url:
                received_state["done"] = True
                payload = {"state": True}
            elif "share/updateshare" in url:
                payload = {"state": True}
            else:
                # 复制前目录里已有旧文件 111000；复制后才出现新副本 777888
                if received_state["done"]:
                    payload = {"state": True, "data": [
                        {"fid": "111000", "pc": "oldpc000000000000", "n": "OldUserFile.mkv", "s": 999},
                        {"fid": "777888", "pc": "subpickcode123456", "n": "Movie.mkv", "s": 1024000, "sha": "ABC123"},
                    ]}
                else:
                    payload = {"state": True, "data": [
                        {"fid": "111000", "pc": "oldpc000000000000", "n": "OldUserFile.mkv", "s": 999},
                    ]}
            resp = MagicMock()
            resp.__enter__.return_value = resp
            resp.read.return_value = json.dumps(payload).encode("utf-8")
            return resp

        with patch("urllib.request.urlopen", side_effect=fake_115_urlopen):
            copied = copy_115_file_to_temp_dir(
                cookie="UID=111_A1_1; CID=1; SEID=1",
                source_fid="555666",
                temp_dir_cid="999000",
                sub_cookie="UID=222_A1_2; CID=2; SEID=2",
                expected_name="Movie.mkv",
            )
        self.assertEqual(copied[:3], ("777888", "subpickcode123456", True))
        self.assertEqual(copied[3], "222")
        self.assertTrue(any("share/send" in u and "UID=111" in c for u, c in api_calls))
        self.assertTrue(any("share/receive" in u and "UID=222" in c for u, c in api_calls))
        self.assertTrue(any("share/updateshare" in u and "UID=111" in c for u, c in api_calls))

        # 3. Weighted washing TV episode anti-collision + /api/pro/wash/execute-local (two-phase plan + quarantine)
        from app.services.weighted_washing import build_dedup_key
        ep1 = MediaCandidate(fid="1", parent_id="p", name="第01集", path="/华语剧集/庆余年 {tmdbid-94522}/Season 01/第01集")
        ep2 = MediaCandidate(fid="2", parent_id="p", name="第02集", path="/华语剧集/庆余年 {tmdbid-94522}/Season 01/第02集")
        self.assertEqual(build_dedup_key(ep1), "tv:94522:S01E001")
        self.assertEqual(build_dedup_key(ep2), "tv:94522:S01E002")
        self.assertNotEqual(build_dedup_key(ep1), build_dedup_key(ep2))

        # 4. read_strm_raw_line supports HTTP URL directly (remote Emby IsRemote=True .strm)
        self.assertEqual(
            read_strm_raw_line("http://192.168.1.100:18003/?pickcode=ek26a1ghlsvrozzhi"),
            "http://192.168.1.100:18003/?pickcode=ek26a1ghlsvrozzhi",
        )

        # 5. /api/pro/wash/scan-local -> /execute-local quarantines loser .strm & removes empty dir, and /restore recovers it
        mem_cfg = {
            "username": "admin",
            "password": "StrongPassword!2026",
            "must_change_password": False,
            "auth_session_version": 1,
            "cookie_115": "UID=1",
        }
        with tempfile.TemporaryDirectory() as td:
            db_w = os.path.join(td, "wash.db")
            sdir = os.path.join(td, "strm_exec")
            os.makedirs(os.path.join(sdir, "漫威电影", "Deadpool"), exist_ok=True)
            os.makedirs(os.path.join(sdir, "国外高分电影", "DeadpoolLow"), exist_ok=True)
            keep_fp = os.path.join(sdir, "漫威电影", "Deadpool", "Deadpool {tmdbid-533535} 2160p REMUX DV.strm")
            drop_fp = os.path.join(sdir, "国外高分电影", "DeadpoolLow", "Deadpool {tmdbid-533535} 1080p.strm")
            with open(keep_fp, "w", encoding="utf-8") as f:
                f.write("pc_keep\n")
            with open(drop_fp, "w", encoding="utf-8") as f:
                f.write("pc_drop\n")

            with patch("app.core.get_config", return_value=mem_cfg), \
                 patch("app.routes.pro_features.get_config", return_value=mem_cfg), \
                 patch("app.routes.pro_features.DB_PATH", db_w), \
                 patch("app.routes.pages.get_config", return_value=mem_cfg), \
                 patch.dict(os.environ, {"STRM_DIR": sdir}, clear=False):
                client = TestClient(app)
                client.post("/login", json={"username": "admin", "password": "StrongPassword!2026"})
                scan_res = client.post("/api/pro/wash/scan-local", json={}).json()
                self.assertTrue(scan_res.get("plan_id"))
                exec_res = client.post("/api/pro/wash/execute-local", json={"plan_id": scan_res["plan_id"]}).json()
                self.assertTrue(exec_res["ok"])
                self.assertEqual(exec_res["deleted_strm_count"], 1)
                self.assertEqual(exec_res["removed_empty_dirs"], 1)
                self.assertTrue(os.path.isfile(keep_fp))
                self.assertFalse(os.path.exists(drop_fp))
                self.assertTrue(os.path.isdir(os.path.join(sdir, "国外高分电影")))

                # 一键从隔离区恢复
                rest_res = client.post("/api/pro/wash/restore", json={"plan_id": scan_res["plan_id"]}).json()
                self.assertTrue(rest_res["ok"])
                self.assertEqual(rest_res["restored_count"], 1)
                self.assertTrue(os.path.isfile(drop_fp))

        # 6. Two-way Telegram Bot requires explicit commands_enabled + sender allowlist
        from app.services.tg_poster_bot import poll_telegram_bot_commands_once
        sent_msgs = []

        def fake_tg_urlopen(req, timeout=10):
            payload = {
                "ok": True,
                "result": [
                    {"update_id": 9001, "message": {"chat": {"id": 999999}, "from": {"id": 777}, "text": "/status"}},
                    {"update_id": 9002, "message": {"chat": {"id": 123456}, "from": {"id": 123456}, "text": "/status"}},
                ],
            }
            resp = MagicMock()
            resp.__enter__.return_value = resp
            resp.read.return_value = json.dumps(payload).encode("utf-8")
            return resp

        with tempfile.TemporaryDirectory() as td, \
             patch("urllib.request.urlopen", side_effect=fake_tg_urlopen), \
             patch("app.services.tg_poster_bot.send_telegram_photo_or_text", side_effect=lambda tk, cid, txt, *a: sent_msgs.append((cid, txt))):
            handled = poll_telegram_bot_commands_once(
                "BOT_TK",
                "123456",
                os.path.join(td, "bot.db"),
                "UID=1",
                commands_enabled=True,
                allowed_user_ids=["123456"],
            )
        self.assertEqual(handled, 1)
        self.assertEqual(len(sent_msgs), 1)
        self.assertEqual(sent_msgs[0][0], "123456")

    def test_intel_save_and_sync_emby_plus_backfill_and_prune(self) -> None:
        from app.services.pan115_intel_hub import (
            ensure_intel_tables,
            harvest_channels_backfill,
            prune_stale_dead_intel_items,
            save_115_share_and_sync_emby,
        )

        with tempfile.TemporaryDirectory() as td:
            sroot = os.path.join(td, "strm")
            os.makedirs(os.path.join(sroot, "影视相关", "国外高分电影"), exist_ok=True)
            db_p = os.path.join(td, "data.db")
            ensure_intel_tables(db_p)

            calls = {"n": 0}

            def fake_list_115(cookie, cid):
                calls["n"] += 1
                if str(cid) == "999" and calls["n"] == 1:
                    return [{"id": "old1", "name": "Old", "is_dir": True}]
                if str(cid) == "999":
                    return [
                        {"id": "old1", "name": "Old", "is_dir": True},
                        {"id": "dir_new", "name": "Dune Part Two (2024)", "is_dir": True},
                    ]
                if str(cid) == "dir_new":
                    return [{"id": "vid1", "name": "Dune.Part.Two.2024.2160p.REMUX.mkv", "is_dir": False, "pick_code": "pc1234567890"}]
                return []

            emby_hits = []

            def fake_emby_refresh(req, timeout=8):
                self.assertEqual(req.get_header("X-emby-token"), "EMBY_KEY_TEST")
                self.assertNotIn("api_key=", req.full_url)
                emby_hits.append(req.full_url)
                r = MagicMock()
                r.status = 204
                r.__enter__.return_value = r
                return r

            with patch("app.providers.pan115.list_115_entries", side_effect=fake_list_115), \
                 patch("app.services.pan115_intel_hub.save_115_share_to_drive", return_value={"ok": True, "share_code": "swdune", "target_cid": "999"}), \
                 patch("urllib.request.urlopen", side_effect=fake_emby_refresh):
                res = save_115_share_and_sync_emby(
                    cookie="UID=1",
                    share_code="swdune",
                    receive_code="abcd",
                    target_cid="999",
                    strm_root=sroot,
                    strm_proxy_base_url="http://192.168.1.100:18080",
                    strm_play_secret="test_secret_123",
                    emby_url="http://192.168.1.100:8096",
                    emby_api_key="EMBY_KEY_TEST",
                    db_path=db_p,
                    title_hint="Dune Part Two (2024)",
                )
            self.assertTrue(res["ok"])
            self.assertEqual(res["strm_created"], 1)
            self.assertTrue(res["emby_refreshed"])
            self.assertEqual(len(emby_hits), 1)
            strm_file = os.path.join(sroot, res["strm_paths"][0])
            self.assertTrue(os.path.isfile(strm_file))
            with open(strm_file, encoding="utf-8") as sf:
                strm_body = sf.read().strip()
            self.assertIn("pickcode=pc1234567890", strm_body)
            self.assertIn("sig=", strm_body)

            # 校验超期死链清理
            import sqlite3 as _sq
            import time as _t
            conn = _sq.connect(db_p)
            try:
                conn.execute(
                    "INSERT INTO pan115_intel_items (share_code, alive_status, verified_at) VALUES ('swdeadold', 'dead', ?)",
                    (int(_t.time()) - 40 * 86400,),
                )
                conn.commit()
            finally:
                conn.close()
            self.assertEqual(prune_stale_dead_intel_items(db_p, 30), 1)

    def test_v018_tg_inline_callbacks_menu_sync_resumable_backfill_and_ai_subtitles(self) -> None:
        from app.services.tg_poster_bot import (
            DEFAULT_TG_BOT_COMMANDS,
            poll_telegram_bot_commands_once,
            sync_telegram_bot_commands,
        )
        from app.services.subtitle_engine import (
            convert_ass_to_srt,
            list_translatable_local_subtitles,
            translate_live_utterance_with_llm,
            translate_local_subtitle_file,
        )
        from app.services.pan115_intel_hub import (
            ensure_intel_tables,
            harvest_channels_backfill,
            upsert_intel_channel,
        )

        # 1. sync_telegram_bot_commands clears old scopes and registers live commands
        tg_calls = []

        def fake_tg_post(bot_token, method, payload, proxy_url="", timeout=12):
            tg_calls.append((method, payload))
            return {"ok": True, "result": True}

        with patch("app.services.tg_poster_bot._tg_api_post_json", side_effect=fake_tg_post):
            sync_res = sync_telegram_bot_commands("BOT_TK")
        self.assertTrue(sync_res["ok"])
        self.assertEqual([m for m, _ in tg_calls[:3]], ["deleteMyCommands", "deleteMyCommands", "deleteMyCommands"])
        self.assertEqual(tg_calls[3][0], "setMyCommands")
        self.assertEqual(len(tg_calls[3][1]["commands"]), len(DEFAULT_TG_BOT_COMMANDS))

        # 2. TG callback_query inline save button: authorized succeeds, unauthorized blocked
        answered = []
        sent_replies = []
        saved_codes = []

        def fake_poll_urlopen(req, timeout=10):
            payload = {
                "ok": True,
                "result": [
                    {
                        "update_id": 9101,
                        "callback_query": {
                            "id": "cb_bad",
                            "from": {"id": 999999},
                            "message": {"chat": {"id": 123456}},
                            "data": "save:swinline01",
                        },
                    },
                    {
                        "update_id": 9102,
                        "callback_query": {
                            "id": "cb_ok",
                            "from": {"id": 123456},
                            "message": {"chat": {"id": 123456}},
                            "data": "save:swinline01",
                        },
                    },
                ],
            }
            resp = MagicMock()
            resp.__enter__.return_value = resp
            resp.read.return_value = json.dumps(payload).encode("utf-8")
            return resp

        with tempfile.TemporaryDirectory() as td:
            db_p = os.path.join(td, "tg_cb.db")
            ensure_intel_tables(db_p)
            import sqlite3 as _sq
            conn = _sq.connect(db_p)
            try:
                conn.execute(
                    "INSERT INTO pan115_intel_items (share_code, receive_code, share_url, clean_title) VALUES ('swinline01', 'ab12', 'https://115cdn.com/s/swinline01?password=ab12', '测试大片 4K')"
                )
                conn.commit()
            finally:
                conn.close()

            with patch("urllib.request.urlopen", side_effect=fake_poll_urlopen), \
                 patch("app.services.tg_poster_bot._tg_api_post_json", side_effect=lambda tk, method, payload, *a, **kw: answered.append((method, payload.get("callback_query_id"), payload.get("text"))) or {"ok": True}), \
                 patch("app.services.tg_poster_bot.send_telegram_photo_or_text", side_effect=lambda tk, cid, txt, *a, **kw: sent_replies.append((cid, txt))), \
                 patch("app.services.pan115_intel_hub.save_115_share_and_sync_emby", side_effect=lambda **kw: (saved_codes.append(kw["share_code"]) or {"ok": True, "strm_created": 2, "emby_refreshed": True, "target_cid": "0"})):
                handled = poll_telegram_bot_commands_once(
                    "BOT_TK",
                    "123456",
                    db_p,
                    "UID=1",
                    commands_enabled=True,
                    allow_save_command=True,
                    allowed_user_ids=["123456"],
                )
        self.assertEqual(handled, 1)
        self.assertEqual(saved_codes, ["swinline01"])
        self.assertTrue(any(cid == "cb_bad" and "无权限" in (txt or "") for _, cid, txt in answered))
        self.assertTrue(any("一键转存成功" in txt for _, txt in sent_replies))

        # 3. ASS -> SRT conversion, local foreign subtitle discovery, translation + path traversal guard
        ass_sample = (
            "[Events]\n"
            "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
            "Dialogue: 0,0:00:01.00,0:00:03.50,Default,,0,0,0,,{\\an8}Hello world\\NSecond line\n"
        )
        srt_conv = convert_ass_to_srt(ass_sample)
        self.assertIn("00:00:01,000 --> 00:00:03,500", srt_conv)
        self.assertIn("Hello world", srt_conv)
        self.assertNotIn("\\an8", srt_conv)

        with tempfile.TemporaryDirectory() as td:
            sub_dir = os.path.join(td, "Movies", "TestFilm")
            os.makedirs(sub_dir, exist_ok=True)
            en_sub = os.path.join(sub_dir, "TestFilm.en.srt")
            with open(en_sub, "w", encoding="utf-8") as f:
                f.write("1\n00:00:01,000 --> 00:00:03,000\nGood morning.\n")
            scan = list_translatable_local_subtitles(td, limit=20)
            self.assertEqual(scan["count"], 1)
            self.assertEqual(scan["items"][0]["rel_path"], "Movies/TestFilm/TestFilm.en.srt")

            fake_llm_resp = MagicMock()
            fake_llm_resp.__enter__.return_value = fake_llm_resp
            fake_llm_resp.read.return_value = json.dumps({
                "choices": [{"message": {"content": json.dumps(["早上好。"])}}]
            }).encode("utf-8")

            with patch("urllib.request.urlopen", return_value=fake_llm_resp):
                tr = translate_local_subtitle_file(
                    strm_root=td,
                    rel_sub_path="Movies/TestFilm/TestFilm.en.srt",
                    api_base="https://api.deepseek.com/v1",
                    api_key="sk-test-fake",
                    model="deepseek-chat",
                    bilingual=True,
                )
            self.assertTrue(tr["ok"])
            self.assertEqual(tr["output_rel_path"], "Movies/TestFilm/TestFilm.zh.srt")
            self.assertTrue(os.path.isfile(os.path.join(sub_dir, "TestFilm.zh.srt")))
            with self.assertRaises(ValueError):
                translate_local_subtitle_file(
                    strm_root=td,
                    rel_sub_path="../escape.srt",
                    api_base="https://api.deepseek.com/v1",
                    api_key="sk-test",
                    model="deepseek-chat",
                )

            fake_live_resp = MagicMock()
            fake_live_resp.__enter__.return_value = fake_live_resp
            fake_live_resp.read.return_value = json.dumps({
                "choices": [{"message": {"content": "欢迎来到新世界。"}}]
            }).encode("utf-8")
            with patch("urllib.request.urlopen", return_value=fake_live_resp):
                lv = translate_live_utterance_with_llm(
                    "Welcome to the new world.",
                    api_base="https://api.deepseek.com/v1",
                    api_key="sk-test-fake",
                    model="deepseek-chat",
                )
            self.assertTrue(lv["ok"])
            self.assertEqual(lv["translated"], "欢迎来到新世界。")

        # 4. Resumable harvest_channels_backfill tracks oldest_message_id and marks backfill_done
        with tempfile.TemporaryDirectory() as td:
            db_b = os.path.join(td, "backfill.db")
            ensure_intel_tables(db_b)
            # 停用默认频道，仅保留测试频道
            import sqlite3 as _sq
            conn = _sq.connect(db_b)
            try:
                conn.execute("UPDATE pan115_intel_channels SET enabled = 0")
                conn.commit()
            finally:
                conn.close()
            upsert_intel_channel(db_b, "test115ch", "Test115", True)

            seen_urls = []

            class _FakeOpener:
                def open(self, req, timeout=14):
                    url = req.full_url
                    seen_urls.append(url)
                    if "before=" not in url:
                        body = (
                            '<div class="tgme_widget_message" data-post="test115ch/500">'
                            '<div class="tgme_widget_message_text">电影一 4K https://115cdn.com/s/swpage1a?password=1111</div></div>'
                            '<div class="tgme_widget_message" data-post="test115ch/400"></div>'
                        )
                    elif "before=400" in url:
                        body = (
                            '<div class="tgme_widget_message" data-post="test115ch/300">'
                            '<div class="tgme_widget_message_text">电影二 4K https://115cdn.com/s/swpage2b?password=2222</div></div>'
                            '<div class="tgme_widget_message" data-post="test115ch/200"></div>'
                        )
                    else:
                        body = "<html><body>no more messages</body></html>"
                    resp = MagicMock()
                    resp.__enter__.return_value = resp
                    resp.read.return_value = body.encode("utf-8")
                    return resp

            with patch("app.services.pan115_intel_hub.build_http_opener", return_value=_FakeOpener()):
                r1 = harvest_channels_backfill(db_b, pages_per_channel=1, max_workers=1, continue_from_oldest=True)
                self.assertEqual(r1["harvested_count"], 1)
                r2 = harvest_channels_backfill(db_b, pages_per_channel=2, max_workers=1, continue_from_oldest=True)
                self.assertEqual(r2["harvested_count"], 1)
            self.assertEqual(len(seen_urls), 3)
            self.assertIn("before=400", seen_urls[1])
            self.assertIn("before=200", seen_urls[2])
            conn = _sq.connect(db_b)
            try:
                row = conn.execute("SELECT last_message_id, oldest_message_id, backfill_done FROM pan115_intel_channels WHERE channel_id='test115ch'").fetchone()
            finally:
                conn.close()
            self.assertEqual(row[0], 500)
            self.assertEqual(row[1], 200)
            self.assertEqual(row[2], 1)

    def test_v019_single_source_ranking_range_search_tmdb_routing_tg_paging_and_danmu_ass(self) -> None:
        from app.services.pan115_intel_hub import (
            _choose_auto_emby_subroot,
            _extract_clean_media_name_and_year,
            parse_intel_search_query,
            rank_and_dedup_intel_items,
            save_115_share_and_sync_emby,
        )
        from app.services.danmu_gateway import convert_canvas_comments_to_ass
        from app.services.tg_poster_bot import _render_tg_search_page

        # 1. Episode / range query parser
        q1 = parse_intel_search_query("黑手党时代 E01-E12")
        self.assertEqual((q1["base_keyword"], q1["ep_start"], q1["ep_end"]), ("黑手党时代", 1, 12))
        q2 = parse_intel_search_query("庆余年 第6-12集")
        self.assertEqual((q2["base_keyword"], q2["ep_start"], q2["ep_end"]), ("庆余年", 6, 12))
        q3 = parse_intel_search_query("黑手党时代 S01E08")
        self.assertEqual((q3["base_keyword"], q3["season"], q3["ep_start"], q3["ep_end"]), ("黑手党时代", 1, 8, 8))

        # 2. Single-source-family OCD priority + fallback ONLY for missing episodes
        candidates = [
            # Primary source (@chA 1080P WEB-DL): covers E01, E02, E04 (missing E03)
            {"share_code": "a1", "channel_id": "chA", "clean_title": "某剧 (2026) S01E01 1080P WEB-DL", "resolution": "1080P", "alive_status": "valid", "updated_at": 100},
            {"share_code": "a2", "channel_id": "chA", "clean_title": "某剧 (2026) S01E02 1080P WEB-DL", "resolution": "1080P", "alive_status": "valid", "updated_at": 101},
            {"share_code": "a4", "channel_id": "chA", "clean_title": "某剧 (2026) S01E04 1080P WEB-DL", "resolution": "1080P", "alive_status": "valid", "updated_at": 102},
            # Secondary source (@chB 4K HDR): covers E02 (duplicate!) and E03 (missing from chA!)
            {"share_code": "b2", "channel_id": "chB", "clean_title": "某剧 (2026) S01E02 4K HDR WEB-DL", "resolution": "4K", "alive_status": "valid", "updated_at": 200},
            {"share_code": "b3", "channel_id": "chB", "clean_title": "某剧 (2026) S01E03 4K HDR WEB-DL", "resolution": "4K", "alive_status": "valid", "updated_at": 201},
        ]
        ranked = rank_and_dedup_intel_items(candidates, ep_start=1, ep_end=4, prefer_single_source=True)
        # Expect E01(a1), E02(a2 from primary @chA, NOT b2!), E03(b3 fallback!), E04(a4)
        self.assertEqual([x["share_code"] for x in ranked], ["a1", "a2", "b3", "a4"])
        self.assertFalse(ranked[1]["_is_fallback_source"])
        self.assertTrue(ranked[2]["_is_fallback_source"])

        # 3. Clean title stripping + TMDB origin_country routing + unified Season 01 folder merging
        cname, cyear = _extract_clean_media_name_and_year("Doctor X：白色黑手党时代 (2026) S01E05 1080P WEB-DL")
        self.assertEqual((cname, cyear), ("Doctor X：白色黑手党时代", "2026"))

        with tempfile.TemporaryDirectory() as td:
            os.makedirs(os.path.join(td, "影视相关", "华语剧集"), exist_ok=True)
            os.makedirs(os.path.join(td, "影视相关", "国外高分剧集"), exist_ok=True)
            sub_jp, is_tv_jp = _choose_auto_emby_subroot(
                td,
                "Doctor X：白色黑手党时代 (2026) S01E05 1080P",
                ["Doctor.X.2026.S01E05.mkv"],
                tmdb_meta={"origin_countries": ["JP"], "original_language": "ja"},
            )
            self.assertEqual((sub_jp, is_tv_jp), ("影视相关/国外高分剧集", True))

            sub_cn, is_tv_cn = _choose_auto_emby_subroot(
                td,
                "庆余年 (2024) S02E05 4K",
                ["Joy.of.Life.S02E05.mkv"],
                tmdb_meta={"origin_countries": ["CN"], "original_language": "zh"},
            )
            self.assertEqual((sub_cn, is_tv_cn), ("影视相关/华语剧集", True))

            # Verify two separately saved episodes merge into the EXACT SAME Season 01 folder
            def fake_save(cookie, sc, pw, target_cid="0"):
                return {"ok": True, "share_code": sc, "target_cid": target_cid}

            seq_ep = {"n": 0}

            def fake_list(cookie, cid):
                seq_ep["n"] += 1
                if seq_ep["n"] == 1:
                    return []
                if seq_ep["n"] == 2:
                    return [{"id": "f1", "name": "庆余年.S01E05.2160p.mkv", "is_dir": False, "pick_code": "pc_ep05"}]
                if seq_ep["n"] == 3:
                    return [{"id": "f1", "name": "庆余年.S01E05.2160p.mkv", "is_dir": False, "pick_code": "pc_ep05"}]
                return [
                    {"id": "f1", "name": "庆余年.S01E05.2160p.mkv", "is_dir": False, "pick_code": "pc_ep05"},
                    {"id": "f2", "name": "庆余年.S01E06.2160p.mkv", "is_dir": False, "pick_code": "pc_ep06"},
                ]

            with patch("app.providers.pan115.list_115_entries", side_effect=fake_list), \
                 patch("app.services.pan115_intel_hub.save_115_share_to_drive", side_effect=fake_save), \
                 patch("app.services.pan115_intel_hub._lookup_tmdb_routing_meta", return_value={"canonical_title": "庆余年", "canonical_year": "2019", "origin_countries": ["CN"], "original_language": "zh"}):
                r_e5 = save_115_share_and_sync_emby(
                    cookie="UID=1", share_code="sw5", receive_code="1111", strm_root=td,
                    strm_proxy_base_url="http://192.168.1.100:18080", strm_play_secret="sec",
                    title_hint="庆余年 S01E05", auto_danmu=False,
                )
                r_e6 = save_115_share_and_sync_emby(
                    cookie="UID=1", share_code="sw6", receive_code="1111", strm_root=td,
                    strm_proxy_base_url="http://192.168.1.100:18080", strm_play_secret="sec",
                    title_hint="庆余年 S01E06", auto_danmu=False,
                )
            self.assertEqual(os.path.dirname(r_e5["strm_paths"][0]), "影视相关/华语剧集/庆余年 (2019)/Season 01")
            self.assertEqual(os.path.dirname(r_e6["strm_paths"][0]), "影视相关/华语剧集/庆余年 (2019)/Season 01")

        # 4. TG pagination + batch-save inline keyboard rendering
        dummy_items = [
            {"share_code": f"sc{i}", "receive_code": "1234", "share_url": f"https://115cdn.com/s/sc{i}", "clean_title": f"测试剧 S01E{i:02d}", "alive_status": "valid", "resolution": "1080P", "total_gb": 2.1}
            for i in range(1, 13)
        ]
        txt_p1, mk_p1 = _render_tg_search_page("abcd1234", "测试剧", "E01-E12", dummy_items, page=1, page_size=6)
        self.assertIn("第 1/2 页 · 共 12 条", txt_p1)
        flat_cb = [btn["callback_data"] for row in mk_p1["inline_keyboard"] for btn in row]
        self.assertIn("pg:abcd1234:2", flat_cb)
        self.assertIn("savepg:abcd1234:1", flat_cb)
        self.assertIn("saveall:abcd1234", flat_cb)

        # 5. Danmu ASS generator produces valid rolling ASS events with BGR color
        ass_out = convert_canvas_comments_to_ass([
            {"time": 12.5, "text": "前方高能！", "color": "#ff0000"},
            {"time": 13.0, "text": "太帅了", "color": "#ffffff"},
        ])
        self.assertIn("[V4+ Styles]", ass_out)
        self.assertIn("\\move(", ass_out)
        self.assertIn("&H000000FF", ass_out)
        self.assertIn("前方高能！", ass_out)

        # 6. /emby302 stream tail filter must allow HLS/subtitles passthrough and only intercept stream/original
        from app.routes.pro_features import _is_direct_video_stream_tail
        self.assertTrue(_is_direct_video_stream_tail("stream.mkv"))
        self.assertTrue(_is_direct_video_stream_tail("original.mp4"))
        self.assertTrue(_is_direct_video_stream_tail("stream"))
        self.assertFalse(_is_direct_video_stream_tail("master.m3u8"))
        self.assertFalse(_is_direct_video_stream_tail("hls1/main/0.ts"))
        self.assertFalse(_is_direct_video_stream_tail("Subtitles/0/Stream.vtt"))

        # 7. Danmu multi-source 6s duplicate dedup & Bilibili settings panel controls
        from app.services.danmu_gateway import EMBY_WEB_INJECT_SNIPPET, parse_dandan_comments_for_canvas
        ded = parse_dandan_comments_for_canvas([
            {"p": "10.0,1,16777215", "m": "谢贤演得确实好"},
            {"p": "10.8,1,16777215", "m": "谢贤演得确实好！"},
            {"p": "18.5,1,16777215", "m": "谢贤演得确实好"},
        ])
        self.assertEqual(len(ded), 2)
        for token in ("mh-dm-size-range", "mh-dm-size-num", "mh-dm-op-range", "mh-dm-op-num", "mh-dm-no-overlap", "allocateTrack"):
            self.assertIn(token, EMBY_WEB_INJECT_SNIPPET)

    def test_v020_bluray_iso_udf250_live_m2ts_proxy(self) -> None:
        import struct
        from app.services.iso_m2ts_proxy import (
            is_iso_download_url,
            map_virtual_range_to_physical_spans,
            parse_bluray_iso_main_m2ts,
            parse_http_range_header,
        )

        self.assertTrue(is_iso_download_url("https://cdn.115cdn.net/abc/Movie%20(2024).iso?k=1"))
        self.assertFalse(is_iso_download_url("https://cdn.115cdn.net/abc/Movie.mkv?k=1"))

        # Build a genuine synthetic UDF 2.50 Blu-ray ISO image in memory (2048-byte sectors)
        SEC = 2048
        img = bytearray(320 * SEC)

        def put_sec(sec_idx, buf):
            img[sec_idx * SEC : sec_idx * SEC + len(buf)] = buf

        def make_fid(name: str, icb_lbn: int, icb_part: int, is_dir: bool) -> bytes:
            fi = bytes([8]) + name.encode("latin1")
            rec = bytearray(38 + len(fi))
            struct.pack_into("<H", rec, 0, 257)  # FID tag
            rec[18] = 0x02 if is_dir else 0x00
            rec[19] = len(fi)
            struct.pack_into("<IIH", rec, 20, SEC, icb_lbn, icb_part)
            struct.pack_into("<H", rec, 36, 0)  # l_iu
            rec[38 : 38 + len(fi)] = fi
            pad = ((len(rec) + 3) & ~3) - len(rec)
            return bytes(rec) + (b"\x00" * pad)

        def make_efe_inline(data: bytes) -> bytes:
            fe = bytearray(SEC)
            struct.pack_into("<H", fe, 0, 266)  # EFE
            struct.pack_into("<H", fe, 34, 3)   # ad_type=3 inline
            struct.pack_into("<Q", fe, 56, len(data))
            struct.pack_into("<II", fe, 208, 0, len(data))
            fe[216 : 216 + len(data)] = data
            return bytes(fe)

        def make_efe_short_ad(info_len: int, short_ads: list) -> bytes:
            fe = bytearray(SEC)
            struct.pack_into("<H", fe, 0, 266)  # EFE
            struct.pack_into("<H", fe, 34, 0)   # ad_type=0 short_ad
            struct.pack_into("<Q", fe, 56, info_len)
            ad_bytes = b"".join(struct.pack("<II", l, p) for l, p in short_ads)
            struct.pack_into("<II", fe, 208, 0, len(ad_bytes))
            fe[216 : 216 + len(ad_bytes)] = ad_bytes
            return bytes(fe)

        # AVDP at sector 256 -> MVDS at sector 32 (len 4 sectors)
        avdp = bytearray(SEC)
        struct.pack_into("<H", avdp, 0, 2)
        struct.pack_into("<II", avdp, 16, 4 * SEC, 32)
        put_sec(256, avdp)

        # Partition Descriptor at sector 32 -> part_start = 260
        pd = bytearray(SEC)
        struct.pack_into("<H", pd, 0, 5)
        struct.pack_into("<II", pd, 188, 260, 60)
        put_sec(32, pd)

        # LVD at sector 33 -> FSD at logical (0, part 1), Metadata Partition Map pointing to meta_file_lbn=0
        lvd = bytearray(SEC)
        struct.pack_into("<H", lvd, 0, 6)
        struct.pack_into("<IIIH", lvd, 248, SEC, 0, 1, 0)  # fsd_len, fsd_lbn=0, fsd_part=1
        pm = bytearray(64)
        pm[0] = 2
        pm[1] = 64
        pm[4 : 4 + len(b"*UDF Metadata Partition")] = b"*UDF Metadata Partition"
        struct.pack_into("<I", pm, 40, 0)  # meta_file_lbn = 0 in partition 0
        struct.pack_into("<II", lvd, 264, len(pm), 1)
        lvd[440 : 440 + len(pm)] = pm
        put_sec(33, lvd)

        # Metadata File Entry at physical sector 260 + 0 -> Metadata data starts at lbn=2 (phys 262), len=10 sectors
        put_sec(260, make_efe_short_ad(10 * SEC, [(10 * SEC, 2)]))

        # Inside Metadata Partition (phys base = 262):
        # lbn 0 (phys 262): FSD -> Root ICB at (lbn=1, part=1)
        fsd = bytearray(SEC)
        struct.pack_into("<H", fsd, 0, 256)
        struct.pack_into("<IIH", fsd, 400, SEC, 1, 1)
        put_sec(262, fsd)

        # lbn 1 (phys 263): Root dir -> BDMV at (lbn=2, part=1)
        put_sec(263, make_efe_inline(make_fid("BDMV", 2, 1, True)))
        # lbn 2 (phys 264): BDMV dir -> STREAM at (lbn=3, part=1)
        put_sec(264, make_efe_inline(make_fid("STREAM", 3, 1, True)))
        # lbn 3 (phys 265): STREAM dir -> 00000.m2ts (small) & 00001.m2ts (large 2-extent main movie!)
        put_sec(265, make_efe_inline(make_fid("00000.m2ts", 4, 1, False) + make_fid("00001.m2ts", 5, 1, False)))
        # lbn 4 (phys 266): 00000.m2ts -> 1 sector at part0 lbn=20 (phys 280)
        put_sec(266, make_efe_short_ad(SEC, [(SEC, 20)]))
        # lbn 5 (phys 267): 00001.m2ts -> 2 contiguous sectors at part0 lbn=25 (phys 285) + lbn=26 (phys 286) = 4096 bytes
        put_sec(267, make_efe_short_ad(2 * SEC, [(SEC, 25), (SEC, 26)]))

        # Write real BDAV 192-byte M2TS sync bytes (0x47 at +4 and +196) at phys 285
        m2ts_data = bytearray(2 * SEC)
        m2ts_data[4] = 0x47
        m2ts_data[4 + 192] = 0x47
        m2ts_data[4 + 384] = 0x47
        put_sec(285, m2ts_data)

        def reader(start: int, length: int) -> bytes:
            return bytes(img[start : start + length])

        parsed = parse_bluray_iso_main_m2ts(reader)
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["m2ts_name"], "00001.m2ts")
        self.assertEqual(parsed["total_size"], 2 * SEC)
        # Adjacent extents (285*2048, 2048) + (286*2048, 2048) coalesced into ONE span!
        self.assertEqual(parsed["extents"], [(285 * SEC, 2 * SEC)])

        # Multi-extent virtual-to-physical range mapping test
        spans = map_virtual_range_to_physical_spans([(1000, 500), (5000, 600)], 400, 799)
        self.assertEqual(spans, [(1400, 1499), (5000, 5299)])
        self.assertEqual(parse_http_range_header("bytes=0-99", 1000), (0, 99))
        self.assertEqual(parse_http_range_header("bytes=-100", 1000), (900, 999))


if __name__ == "__main__":
    unittest.main()
