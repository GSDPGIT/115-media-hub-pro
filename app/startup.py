import asyncio
import logging
import os
import time
from datetime import datetime

from .core import *  # noqa: F401,F403
from .background import start_background_runtime, stop_background_runtime, submit_background
from .memory import release_process_memory
from .services.monitor import queue_monitor_job, retry_pending_manual_rescans
from .services.monitor_changes import (
    cleanup_completed_monitor_change_events,
    recover_monitor_change_events,
    queue_ready_monitor_change_tasks,
)
from .services.resource import (
    is_resource_offline_link_type,
    offline_completion_watcher,
    pending_offline_job_counts_by_monitor,
    poll_offline_resource_jobs_once,
    schedule_resource_job_refresh,
)
from .services.sign115 import refresh_sign115_status, run_sign115_job
from .services.subscription import queue_subscription_job
from .services.scraper import requeue_scraper_jobs_on_startup
from .services.cross_copy_jobs import (
    requeue_cross_copy_jobs_on_startup,
    cleanup_temp_files_on_startup,
    cross_copy_temp_cleanup_watcher,
    prune_cross_copy_job_history,
)
from .services.monitor_runs import (
    cleanup_runs,
    reconcile_waiting_runs,
    recover_interrupted_runs,
    repair_change_event_owners,
    settle_deferred_runs,
)
from .services.subscription_offline_cleanup import (
    run_subscription_offline_staging_cleanup_once,
    subscription_offline_staging_cleanup_watcher,
)
from .services.cross_copy_staging_cleanup import (
    cross_copy_staging_cleanup_watcher,
)
from .services.subscription_cross_copy_organize import (
    cross_copy_organize_watcher,
)
from .services.subscription_cross_copy_progress import (
    cross_copy_progress_watcher,
)
from .services.jys_inventory import jys_inventory_watcher


MEMORY_HOUSEKEEPING_INTERVAL_SECONDS = max(
    60,
    min(3600, int(os.environ.get("MEMORY_HOUSEKEEPING_INTERVAL_SECONDS", 300) or 300)),
)


def _run_prune_step(callback) -> Dict[str, Any]:
    try:
        result = callback()
        return result if isinstance(result, dict) else {"removed": int(result or 0)}
    except Exception as exc:
        return {"error": str(exc)[:180]}


async def _run_inbox_cron_import(task_name: str = "") -> None:
    """接收夹定时整理：只登记请求，实际整理在工作线程里串行执行。"""
    try:
        from .services.quick_import import notify_quick_import

        notify_quick_import("cron", task_name=task_name)
    except Exception:
        logging.exception("接收夹定时整理失败")


def _subscription_finished_should_stop(task: dict, task_name: str) -> bool:
    """TMDB 说完结时，是否真的可以停掉自动查询。

    TMDB 的 status 偶尔会提前标成 Ended（或季集数记着 14、资源只出到 13），
    直接停掉会让最后一集永远补不上。这里只在「本盘确实还差集」时放行继续查：
    读一次状态库，已知集数 > 0 且小于 TMDB 记录的总集数 → 不停。
    读不到状态（新任务）或已经追平 → 按 TMDB 的结论停。
    """
    try:
        if str((task or {}).get("media_type", "movie") or "movie").strip().lower() != "tv":
            return True
        state = load_subscription_task_state(task_name, "tv")
        known_total = resolve_subscription_tv_total_episodes(
            task,
            state_total=max(0, int(state.get("total_episodes", 0) or 0)),
        )
        last_episode = max(0, int(state.get("last_episode", 0) or 0))
    except Exception:
        return True
    if known_total <= 0 or last_episode <= 0:
        return True
    return last_episode >= known_total


def prune_runtime_memory_caches() -> Dict[str, Any]:
    cfg = get_config()
    detail: Dict[str, Any] = {
        "core": _run_prune_step(lambda: prune_core_runtime_memory_caches(cfg)),
    }

    from .providers.pan115 import prune_115_list_cache
    from .providers.quark import prune_quark_share_memory_caches
    from .providers.tmdb import prune_tmdb_runtime_cache
    from .routes.pages import prune_page_runtime_caches
    from .routes.resource import prune_resource_image_cache
    from .routes.strm import prune_strm_runtime_caches
    from .services.emby_302_proxy import GLOBAL_302_CACHE
    from .services.notify import prune_notify_runtime_caches

    detail["pan115"] = _run_prune_step(prune_115_list_cache)
    detail["quark"] = _run_prune_step(prune_quark_share_memory_caches)
    detail["tmdb"] = _run_prune_step(lambda: prune_tmdb_runtime_cache(cfg))
    detail["pages"] = _run_prune_step(prune_page_runtime_caches)
    detail["resource_image"] = _run_prune_step(prune_resource_image_cache)
    detail["strm"] = _run_prune_step(prune_strm_runtime_caches)
    detail["emby302_cache"] = _run_prune_step(GLOBAL_302_CACHE.prune_expired)
    detail["notify"] = _run_prune_step(prune_notify_runtime_caches)
    return detail


@app.on_event("startup")
async def startup() -> None:
    bind_ui_event_loop()
    start_background_runtime()
    ensure_db()
    recover_interrupted_runs()
    try:
        if cleanup_legacy_tree_config_file():
            await write_log("已清理 settings.json 中的旧目录树配置字段（trees/sync_mode/check_hash/cron_hour/last_hash）", "info")
    except Exception:
        pass
    # Reconcile mutations left between the remote operation and local STRM
    # processing before normal schedulers start issuing scans.
    recover_monitor_change_events(cfg=get_config())
    reconcile_waiting_runs()
    try:
        resettled = settle_deferred_runs()
        if resettled.get("change") or resettled.get("inbox"):
            logging.info(
                "Resettled %s change runs and %s inbox runs whose follow-up sync finished later",
                resettled.get("change", 0),
                resettled.get("inbox", 0),
            )
    except Exception:
        logging.exception("Failed to resettle runs whose follow-up sync finished later")
    try:
        repaired = repair_change_event_owners()
        if repaired:
            logging.info("Repaired %s monitor change events without a run owner", repaired)
    except Exception:
        logging.exception("Failed to repair monitor change event owners")
    try:
        requeue_scraper_jobs_on_startup()
    except Exception:
        logging.exception("Failed to requeue scraper jobs on startup")
    try:
        requeue_cross_copy_jobs_on_startup()
    except Exception:
        logging.exception("Failed to requeue cross-copy jobs on startup")
    try:
        # 上次被杀时留下的半截临时文件没人认领，启动时扫一遍
        cleanup_temp_files_on_startup()
    except Exception:
        logging.exception("Failed to clean cross-copy temp files on startup")
    try:
        # 任务记录兜底裁剪：手动清空之外的第二道闸，防止表无限增长
        prune_cross_copy_job_history()
    except Exception:
        logging.exception("Failed to prune cross-copy job history on startup")
    os.makedirs(LOG_DIR, exist_ok=True)
    restore_runtime_logs_from_files()

    for job in list_resource_jobs(limit=200):
        if job.get("status") == "submitted" and job.get("auto_refresh") and not str(job.get("last_triggered_at", "")).strip():
            if is_resource_offline_link_type(job.get("link_type", "")):
                submit_background(poll_offline_resource_jobs_once, label="offline-watch-recover")
            else:
                submit_background(schedule_resource_job_refresh, int(job["id"]), label="resource-refresh-recover")
    submit_background(refresh_sign115_status, force_remote=False, trigger="startup", label="sign115-startup-status")

    last_monitor_run_cleanup_day = ""

    async def monitor_scheduler() -> None:
        nonlocal last_monitor_run_cleanup_day
        await asyncio.sleep(5)
        while True:
            now = time.time()
            cfg = get_config()
            retention = cfg.get("monitor_run_retention") if isinstance(cfg.get("monitor_run_retention"), dict) else {}
            cleanup_day = datetime.now().date().isoformat()
            if retention.get("mode") == "days" and cleanup_day != last_monitor_run_cleanup_day:
                try:
                    await asyncio.to_thread(cleanup_runs, scope="expired", days=max(1, int(retention.get("days", 30) or 30)))
                except Exception:
                    logging.exception("Failed to clean expired monitor runs")
                last_monitor_run_cleanup_day = cleanup_day
            prev_next_runs = dict(monitor_next_run)
            tasks = cfg.get("monitor_tasks", [])
            active_names = {task.get("name", "") for task in tasks if task.get("name")}
            has_cron_task = any(
                int(task.get("cron_minutes", 0) or 0) > 0 for task in tasks if task.get("name")
            )
            pending_offline_counts = (
                pending_offline_job_counts_by_monitor() if has_cron_task else {}
            )

            for dead_name in list(monitor_last_run.keys()):
                if dead_name not in active_names:
                    monitor_last_run.pop(dead_name, None)
                    monitor_next_run.pop(dead_name, None)

            for task in tasks:
                name = task.get("name", "")
                cron_minutes = int(task.get("cron_minutes", 0) or 0)
                if not name:
                    continue
                if task.get("enabled") is False:
                    # 任务被显式停用：不跑定时（手动运行仍然可用，方便排查）。
                    monitor_next_run.pop(name, None)
                    continue
                if cron_minutes <= 0:
                    monitor_next_run.pop(name, None)
                    continue
                is_inbox = normalize_task_type(task.get("task_type")) == MONITOR_TASK_TYPE_INBOX

                if name not in monitor_last_run:
                    monitor_last_run[name] = now
                next_ts = monitor_last_run[name] + (cron_minutes * 60)
                monitor_next_run[name] = datetime.fromtimestamp(next_ts).strftime("%H:%M:%S")
                if now >= next_ts:
                    if is_inbox:
                        # 接收夹任务的“定时执行”= 周期整理并分发一次（手动拖进接收夹的文件也能被收拾）。
                        monitor_last_run[name] = now
                        asyncio.create_task(_run_inbox_cron_import(name))
                    elif pending_offline_counts.get(name, 0) > 0:
                        monitor_last_run[name] = now
                        monitor_next_run[name] = datetime.fromtimestamp(
                            now + (cron_minutes * 60)
                        ).strftime("%H:%M:%S")
                        await write_monitor_log(
                            f"存在 {pending_offline_counts[name]} 个未完成的 115 离线导入任务，"
                            "本次定时扫描顺延至下载完成后自动触发",
                            "warn",
                        )
                    else:
                        queue_monitor_job(name, "cron")
            queue_ready_monitor_change_tasks(cfg=cfg)
            try:
                retried = retry_pending_manual_rescans(cfg)
                if retried.get("queued"):
                    logging.info("Queued %s pending auto-rescan directories", retried.get("queued"))
            except Exception:
                logging.exception("Failed to retry pending auto-rescan directories")
            if monitor_next_run != prev_next_runs:
                schedule_ui_state_push(0)
            await asyncio.sleep(5)

    async def subscription_scheduler() -> None:
        await asyncio.sleep(5)
        while True:
            now_dt = datetime.now()
            now_ts = now_dt.timestamp()
            cfg = get_config()
            prev_next_runs = dict(subscription_next_run)
            tasks = [normalize_subscription_task(task or {}) for task in cfg.get("subscription_tasks", []) or []]
            active_names = {task.get("name", "") for task in tasks if task.get("name")}

            for dead_name in list(subscription_last_run.keys()):
                if dead_name not in active_names:
                    subscription_last_run.pop(dead_name, None)
                    subscription_next_run.pop(dead_name, None)
                    subscription_cooldown_until.pop(dead_name, None)

            for task in tasks:
                name = str(task.get("name", "")).strip()
                if not name:
                    continue
                if not task.get("enabled", True):
                    subscription_next_run.pop(name, None)
                    subscription_cooldown_until.pop(name, None)
                    continue

                # 已完结只认 TMDB 的明确标记（集数追平不算）：停止自动查询，手动运行仍可用。
                # 例外：TMDB 标记完结但本盘还差集（TMDB 集数落后 / 资源晚出），继续按间隔
                # 查询，否则最后一集会永远补不上（2026-11-25 用户实测 14 集只到 13 集）。
                if is_subscription_task_finished(task) and _subscription_finished_should_stop(task, name):
                    subscription_next_run.pop(name, None)
                    subscription_cooldown_until.pop(name, None)
                    continue

                window_meta = compute_subscription_schedule_window_meta(
                    weekdays=task.get("schedule_weekdays", []),
                    start_time=task.get("schedule_start_time", "00:00"),
                    end_time=task.get("schedule_end_time", "23:59"),
                    now=now_dt,
                )
                if not bool(window_meta.get("valid", False)):
                    subscription_next_run.pop(name, None)
                    subscription_cooldown_until.pop(name, None)
                    continue

                interval_minutes = normalize_subscription_schedule_interval_minutes(
                    task.get("schedule_interval_minutes", 120),
                    fallback=120,
                )
                interval_seconds = max(60, interval_minutes * 60)
                cooldown_mode = normalize_subscription_hit_cooldown_mode(task.get("hit_cooldown_mode", ""))
                if cooldown_mode == "off":
                    subscription_cooldown_until[name] = 0.0

                if name not in subscription_last_run:
                    state = load_subscription_task_state(name, task.get("media_type", "movie"))
                    last_run_at = parse_resource_datetime_to_timestamp(str(state.get("last_run_at", "") or "").strip())
                    subscription_last_run[name] = last_run_at if last_run_at > 0 else 0.0
                    last_hit_ts = parse_resource_datetime_to_timestamp(
                        str(state.get("last_success_at", "") or "").strip()
                    )
                    subscription_cooldown_until[name] = compute_subscription_cooldown_until(
                        now_ts=now_ts,
                        last_hit_ts=last_hit_ts,
                        task=task,
                    )

                if bool(window_meta.get("in_window", False)):
                    previous_run_ts = float(subscription_last_run.get(name, 0.0) or 0.0)
                    due_ts = compute_subscription_next_due_ts(
                        now_ts=now_ts,
                        last_run_ts=previous_run_ts,
                        interval_seconds=interval_seconds,
                        cooldown_until=float(subscription_cooldown_until.get(name, 0.0) or 0.0),
                    )
                    if now_ts >= due_ts and cooldown_mode != "off":
                        # 只有真正到期时才读一次库（每个间隔最多一次主键查询）：
                        # 上一轮命中会把 last_success_at 推后，冷却终点要跟着顺延。
                        state = load_subscription_task_state(name, task.get("media_type", "movie"))
                        last_hit_ts = parse_resource_datetime_to_timestamp(
                            str(state.get("last_success_at", "") or "").strip()
                        )
                        refreshed_until = compute_subscription_cooldown_until(
                            now_ts=now_ts,
                            last_hit_ts=last_hit_ts,
                            task=task,
                        )
                        subscription_cooldown_until[name] = refreshed_until
                        due_ts = compute_subscription_next_due_ts(
                            now_ts=now_ts,
                            last_run_ts=previous_run_ts,
                            interval_seconds=interval_seconds,
                            cooldown_until=refreshed_until,
                        )
                    if now_ts >= due_ts:
                        queue_subscription_job(name, "cron")
                        # 乐观占位：任务可能要排在其它任务之后才真正开始，
                        # 否则这期间每 5 秒都会重复判定到期、重复读库。
                        subscription_last_run[name] = now_ts
                        due_ts = now_ts + interval_seconds

                    display_ts = due_ts
                    active_end = window_meta.get("active_end")
                    active_end_ts = active_end.timestamp() if isinstance(active_end, datetime) else 0.0
                    if active_end_ts > 0 and due_ts >= active_end_ts:
                        next_window_start = window_meta.get("next_window_start")
                        if isinstance(next_window_start, datetime):
                            display_ts = max(due_ts, next_window_start.timestamp())
                    if display_ts > 0:
                        subscription_next_run[name] = format_subscription_schedule_next_run(
                            datetime.fromtimestamp(display_ts)
                        )
                    else:
                        subscription_next_run.pop(name, None)
                    continue

                next_window_start = window_meta.get("next_window_start")
                if isinstance(next_window_start, datetime):
                    subscription_next_run[name] = format_subscription_schedule_next_run(next_window_start)
                else:
                    subscription_next_run.pop(name, None)

            if subscription_next_run != prev_next_runs:
                schedule_ui_state_push(0)
            await asyncio.sleep(5)

    async def sign115_scheduler() -> None:
        await asyncio.sleep(8)
        while True:
            cfg = get_config()
            enabled = bool(cfg.get("sign115_enabled", False))
            cron_time = normalize_sign115_cron_time(cfg.get("sign115_cron_time", "09:00"))
            hour, minute = [int(part) for part in cron_time.split(":", 1)]
            now = datetime.now()
            today = now.strftime("%Y-%m-%d")
            scheduled_today = now.replace(hour=hour, minute=minute, second=0, microsecond=0)

            if enabled and str(cfg.get("cookie_115", "")).strip():
                if sign115_runtime.get("last_auto_date", "") != today and now >= scheduled_today:
                    sign115_runtime["last_auto_date"] = today
                    submit_background(run_sign115_job, "cron", label="sign115-cron")
            await asyncio.sleep(20)

    async def memory_housekeeper() -> None:
        await asyncio.sleep(MEMORY_HOUSEKEEPING_INTERVAL_SECONDS)
        while True:
            await asyncio.to_thread(prune_runtime_memory_caches)
            await asyncio.to_thread(cleanup_completed_monitor_change_events)
            await asyncio.to_thread(release_process_memory, "runtime-housekeeping")
            await asyncio.sleep(MEMORY_HOUSEKEEPING_INTERVAL_SECONDS)

    async def resource_jobs_housekeeper() -> None:
        await asyncio.sleep(5)
        while True:
            await asyncio.to_thread(_run_prune_step, prune_resource_jobs_if_due)
            await asyncio.sleep(RESOURCE_JOB_PRUNE_INTERVAL_SECONDS)

    async def pro_temp_play_housekeeper() -> None:
        from .services.emby_302_proxy import (
            GLOBAL_TEMP_PLAY,
            delete_115_temp_records_to_recycle,
            retry_pending_share_revocations,
        )

        GLOBAL_TEMP_PLAY.bind_state_file(os.path.join(os.path.dirname(os.path.abspath(DB_PATH)), "temp_play_records.json"))
        await asyncio.sleep(15)
        while True:
            try:
                cfg = get_config()
                pro = cfg.get("pro_suite") if isinstance(cfg.get("pro_suite"), dict) else {}
                main_ck = str(cfg.get("cookie_115") or "").strip()
                sub_ck = str(pro.get("sub_cookie_115") or "").strip()
                expired = GLOBAL_TEMP_PLAY.collect_expired()
                if expired:
                    if main_ck or sub_ck:
                        _deleted, failed = await asyncio.to_thread(
                            delete_115_temp_records_to_recycle,
                            main_ck,
                            expired,
                            sub_ck,
                        )
                        if failed:
                            GLOBAL_TEMP_PLAY.restore_failed_records(failed)
                    else:
                        GLOBAL_TEMP_PLAY.restore_failed_records(expired)
                if main_ck:
                    await asyncio.to_thread(retry_pending_share_revocations, main_ck)
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception("Failed to recycle expired pro temp_play copies")
            await asyncio.sleep(300)

    async def pro_intel_daily_harvester() -> None:
        from .services.pan115_intel_hub import ensure_intel_tables, harvest_channels_incremental

        await asyncio.to_thread(ensure_intel_tables, DB_PATH)
        await asyncio.sleep(25)
        while True:
            try:
                cfg = get_config()
                pro = cfg.get("pro_suite") if isinstance(cfg.get("pro_suite"), dict) else {}
                if pro.get("intel_auto_harvest", True):
                    proxy_u = ""
                    if cfg.get("tg_proxy_enabled") and cfg.get("tg_proxy_host") and cfg.get("tg_proxy_port"):
                        proxy_u = f"{cfg.get('tg_proxy_protocol', 'http')}://{cfg.get('tg_proxy_host')}:{cfg.get('tg_proxy_port')}"
                    await asyncio.to_thread(harvest_channels_incremental, DB_PATH, proxy_u, 2, 5)
                    from .services.pan115_intel_hub import harvest_channels_backfill, prune_stale_dead_intel_items

                    # 若仍有活跃频道未完成历史搬空，后台温和断点续爬 25 页，持续把几万条全历史搬入本地库
                    await asyncio.to_thread(harvest_channels_backfill, DB_PATH, proxy_u, 25, 4, 14, True)
                    await asyncio.to_thread(prune_stale_dead_intel_items, DB_PATH, 30)
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception("Failed in periodic 115 intel channel harvest")
            cfg_now = get_config()
            pro_now = cfg_now.get("pro_suite") if isinstance(cfg_now.get("pro_suite"), dict) else {}
            try:
                hours = max(1, min(48, int(pro_now.get("intel_harvest_hours") or 6)))
            except (TypeError, ValueError):
                hours = 6
            await asyncio.sleep(hours * 3600)

    async def pro_tg_bot_command_watcher() -> None:
        from .services.tg_poster_bot import poll_telegram_bot_commands_once, sync_telegram_bot_commands

        await asyncio.sleep(18)
        synced_token = ""
        while True:
            try:
                cfg = get_config()
                pro = cfg.get("pro_suite") if isinstance(cfg.get("pro_suite"), dict) else {}
                cmds_on = bool(pro.get("tg_bot_commands_enabled", False))
                tk = str(pro.get("tg_bot_token") or "").strip()
                cid = str(pro.get("tg_chat_id") or "").strip()
                if cmds_on and tk and cid:
                    raw_uids = pro.get("tg_allowed_user_ids") or ""
                    if isinstance(raw_uids, list):
                        allow_uids = [str(u).strip() for u in raw_uids if str(u).strip()]
                    else:
                        allow_uids = [u.strip() for u in str(raw_uids).split(",") if u.strip()]
                    proxy_u = ""
                    if cfg.get("tg_proxy_enabled") and cfg.get("tg_proxy_host") and cfg.get("tg_proxy_port"):
                        proxy_u = f"{cfg.get('tg_proxy_protocol', 'http')}://{cfg.get('tg_proxy_host')}:{cfg.get('tg_proxy_port')}"
                    if tk != synced_token:
                        try:
                            await asyncio.to_thread(sync_telegram_bot_commands, tk, proxy_u)
                            synced_token = tk
                        except Exception:
                            pass
                    from .services.emby_302_proxy import resolve_emby_server_config

                    e_url, e_key = resolve_emby_server_config(pro, cfg)
                    await asyncio.to_thread(
                        poll_telegram_bot_commands_once,
                        tk,
                        cid,
                        DB_PATH,
                        str(cfg.get("cookie_115") or ""),
                        str(pro.get("default_save_cid") or "0"),
                        True,
                        bool(pro.get("tg_bot_allow_save", False)),
                        allow_uids,
                        3,
                        10,
                        proxy_u,
                        os.environ.get("STRM_DIR") or STRM_ROOT,
                        str(cfg.get("strm_proxy_base_url") or ""),
                        str(cfg.get("strm_play_secret") or ""),
                        e_url,
                        e_key,
                        str(cfg.get("tmdb_api_key") or ""),
                        str(pro.get("danmu_api_base") or ""),
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.debug("TG bot poll error", exc_info=True)
            await asyncio.sleep(8)

    _STARTUP_ASYNC_TASKS.clear()
    for _coro in (
        monitor_scheduler(),
        offline_completion_watcher(),
        subscription_offline_staging_cleanup_watcher(),
        cross_copy_staging_cleanup_watcher(),
        cross_copy_organize_watcher(),
        cross_copy_progress_watcher(),
        cross_copy_temp_cleanup_watcher(),
        jys_inventory_watcher(),
        subscription_scheduler(),
        sign115_scheduler(),
        memory_housekeeper(),
        resource_jobs_housekeeper(),
        pro_temp_play_housekeeper(),
        pro_intel_daily_harvester(),
        pro_tg_bot_command_watcher(),
    ):
        _STARTUP_ASYNC_TASKS.append(asyncio.create_task(_coro))


_STARTUP_ASYNC_TASKS: list = []


@app.on_event("shutdown")
async def shutdown_background_runtime() -> None:
    tasks = [t for t in _STARTUP_ASYNC_TASKS if not t.done()]
    for t in tasks:
        t.cancel()
    if tasks:
        await asyncio.gather(*tasks, return_exceptions=True)
    _STARTUP_ASYNC_TASKS.clear()
    stop_background_runtime()
