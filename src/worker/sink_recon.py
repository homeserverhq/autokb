"""SINK reconciliation engine — orchestrates file-to-remote sync for a subscription.

Called by the worker from two paths:
  1. At the end of a FULL subscription run (after debounce + re-eval).
  2. Directly from a SINK_ONLY queue operation.
"""

import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from utils.constants import (
    STATE_DELETED,
    STATE_DISABLED,
    STATE_ENABLED,
    STATE_ENQUEUED,
    STATE_ERROR,
    STATE_IN_PROGRESS,
    TARGET_DF_DUPLICATE_BLOCKED,
    TARGET_DF_FAILED,
    TARGET_DF_PENDING,
    TARGET_DF_PENDING_STALE_SECONDS,
    TARGET_DF_SYNCED,
)
from utils.database import DatabaseManager
from utils.sink_registry import SinkRegistry
from utils.sink_base import compute_file_hash
from utils.misc_utils import (
    DecryptionError,
    SinkCancelledError,
    SinkDuplicateContent,
    get_logger,
)


LOG_FILE = "/logs/worker.log"
_MTIME_TOLERANCE = 0.001  # 1 ms
_SINK_HEARTBEAT_INTERVAL = 15.0  # seconds between heartbeat/lock refreshes during long passes
_MAX_CONSECUTIVE_FILE_FAILURES = 5  # per-file remote failures before a target flips to ERROR


def _make_cancel_check(db: DatabaseManager, sub_id: str, target_id: str, queue, state: Dict[str, int]):
    """Build the cancellation + heartbeat callback for one target's recon pass.

    ``state`` is a mutable ``{"n": ...}`` counter the recon loop bumps per
    file; the callback uses it for the heartbeat progress value.

    The returned closure is installed on the sink via ``set_cancel_check``
    and consulted by ``_check_cancel`` at every checkpoint. It re-reads the
    target-subscription link and subscription status from the DB on every
    call (cheap SELECTs) and returns a ``SinkCancelledError`` kind when the
    link/sub is no longer active:

      * ``"link_removed"``  — link row gone or DELETED
      * ``"link_disabled"`` — link row DISABLED
      * ``"sub_gone"``      — subscription gone or DELETED
      * ``"sub_disabled"``  — subscription DISABLED

    It also refreshes the sub lock + heartbeat, throttled to
    ``_SINK_HEARTBEAT_INTERVAL``, so a long single-target upload pass stays
    alive for the watchdog without spamming SSE updates.
    """
    last_refresh = {"ts": 0.0}

    def _check() -> Optional[str]:
        now = time.time()
        if now - last_refresh["ts"] >= _SINK_HEARTBEAT_INTERVAL:
            last_refresh["ts"] = now
            try:
                db.update_heartbeat_and_progress(sub_id, state.get("n", 0) % 100)
            except Exception:
                pass
            if queue:
                try:
                    queue.refresh_lock(sub_id)
                except Exception:
                    pass
        try:
            link = db.get_target_subscription(target_id, sub_id)
        except Exception:
            link = None
        if link is None or link.status == STATE_DELETED:
            return "link_removed"
        if link.status == STATE_DISABLED:
            return "link_disabled"
        try:
            cur = db.get_subscription(sub_id)
        except Exception:
            cur = None
        if cur is None or cur.status == STATE_DELETED:
            return "sub_gone"
        if cur.status == STATE_DISABLED:
            return "sub_disabled"
        return None

    return _check


def _hb(db: DatabaseManager, sub_id: str, queue, pct: int, message: str = None) -> None:
    """Best-effort heartbeat + lock refresh; never blocks the recon flow.

    A transient DB error here must not escape into ``reconcile_subscription_targets``
    and strand the sub IN_PROGRESS until the watchdog clears it.
    """
    try:
        db.update_heartbeat_and_progress(sub_id, pct)
    except Exception:
        pass
    if message:
        try:
            db.update_last_message(sub_id, message)
        except Exception:
            pass
    if queue:
        try:
            queue.refresh_lock(sub_id)
        except Exception:
            pass


def _send_error_email(sub_name: str, target_name: str, error: str) -> None:
    from worker.execution_engine import _send_smtp_for_worker
    try:
        _send_smtp_for_worker(
            subject=f"[AutoKB] SINK target error: {target_name}",
            body=(
                f"Subscription: {sub_name}\n"
                f"Target: {target_name}\n"
                f"Error: {error}"
            ),
        )
    except Exception:
        pass


def _send_duplicate_summary_email(sub_name: str, target_name: str, items: list) -> None:
    """Send one aggregated duplicate-blocked notification for a target/KB."""
    from worker.execution_engine import _send_smtp_for_worker
    lines = [
        f"Subscription: {sub_name}",
        f"Target/KB: {target_name}",
        f"Blocked documents: {len(items)}",
        "",
        "AutoKB could not add the following document(s) because OpenWebUI",
        "reported duplicate content that has no linked file in the knowledge base:",
        "",
    ]
    for item in items:
        lines.append(f"- {item.get('path')}")
        lines.append(f"  content hash: {item.get('content_hash') or 'unknown'}")
        lines.append(f"  reason: {item.get('reason') or 'duplicate_content'}")
        if item.get("file_id"):
            lines.append(f"  uploaded file id (unlinked): {item.get('file_id')}")
    lines.extend([
        "",
        "The target link remains ENABLED; other documents continue to sync.",
        "To recover: reset the knowledge base in OpenWebUI, then press Update",
        "on this target in AutoKB to retry the blocked document(s).",
    ])
    try:
        _send_smtp_for_worker(
            subject=f"[AutoKB] Duplicate content blocked {len(items)} file(s) in {target_name}",
            body="\n".join(lines),
        )
    except Exception:
        pass


def _send_failed_summary_email(sub_name: str, target_name: str, items: list) -> None:
    """Send one aggregated upload-failure notification for a target/KB."""
    from worker.execution_engine import _send_smtp_for_worker
    lines = [
        f"Subscription: {sub_name}",
        f"Target/KB: {target_name}",
        f"Failed documents: {len(items)}",
        "",
        "AutoKB uploaded the following document(s), but OpenWebUI reported that",
        "processing failed. They will NOT be retried automatically:",
        "",
    ]
    for item in items:
        lines.append(f"- {item.get('path')}")
        lines.append(f"  error: {(item.get('error') or 'unknown')[:500]}")
        if item.get("remote_datafile_id"):
            lines.append(f"  uploaded file id: {item.get('remote_datafile_id')}")
    lines.extend([
        "",
        "The target link remains ENABLED; other documents continue to sync.",
        "To recover: press Update on this target in AutoKB. That removes the",
        "failed upload and uploads the document again.",
    ])
    try:
        _send_smtp_for_worker(
            subject=f"[AutoKB] Upload failed for {len(items)} file(s) in {target_name}",
            body="\n".join(lines),
        )
    except Exception:
        pass


# Mtime matching helpers
def _fs_mtime(path: str) -> float:
    return os.path.getmtime(path)


def _mtimes_match(fs_mtime: float, db_mtime_dt) -> bool:
    if db_mtime_dt is None:
        return False
    if not db_mtime_dt.tzinfo:
        db_ts = db_mtime_dt.replace(tzinfo=timezone.utc).timestamp()
    else:
        db_ts = db_mtime_dt.timestamp()
    return abs(fs_mtime - db_ts) < _MTIME_TOLERANCE


def _file_matches_db(path: str, df) -> bool:
    try:
        fs_stat = os.stat(path)
    except OSError:
        return False
    if fs_stat.st_size != df.size:
        return False
    return _mtimes_match(fs_stat.st_mtime, df.mtime)


def _blocked_unchanged(ds_df, df, path: str) -> bool:
    """True when a duplicate-blocked row has not changed since its last attempt.

    Pass II refreshes ``akb_datafile.hash``/``mtime`` even when an update was
    blocked, so comparing hashes alone would retry every pass. The file mtime
    versus ``last_attempt`` is the stable signal: content modified after the
    block is retried, unchanged content is skipped.
    """
    if ds_df is None or ds_df.state != TARGET_DF_DUPLICATE_BLOCKED:
        return False
    if df is None or not _file_matches_db(path, df):
        return False
    last_attempt = ds_df.last_attempt
    if last_attempt is None:
        return True
    df_mtime = df.mtime
    if df_mtime.tzinfo is None:
        df_mtime = df_mtime.replace(tzinfo=timezone.utc)
    if last_attempt.tzinfo is None:
        last_attempt = last_attempt.replace(tzinfo=timezone.utc)
    return df_mtime <= last_attempt


_DUPLICATE_ERROR_MARKER = "Duplicate content detected"


def _is_duplicate_error(error) -> bool:
    """True when a remote error message is OpenWebUI's duplicate-content block."""
    return bool(error) and _DUPLICATE_ERROR_MARKER in str(error)


def _pending_is_stale(t_df, now: datetime) -> bool:
    """True when a PENDING row has been unconfirmed for longer than the limit.

    Protects against remote background tasks that are lost (e.g. the remote
    process restarted) and would otherwise stay "processing" forever.
    """
    last = getattr(t_df, "last_attempt", None)
    if last is None:
        return False
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return (now - last).total_seconds() >= TARGET_DF_PENDING_STALE_SECONDS


def _should_skip_row(ds_df, df, path: str) -> bool:
    """True when Pass I must not upload/update this row in this pass.

    * PENDING  — the remote is still processing; the pre-pass owns confirmation.
    * FAILED   — terminal until an explicit target Update resets it.
    * DUPLICATE_BLOCKED — skipped only while the local file is unchanged.
    """
    if ds_df is None:
        return False
    if ds_df.state in (TARGET_DF_PENDING, TARGET_DF_FAILED):
        return True
    return _blocked_unchanged(ds_df, df, path)


def reconcile_subscription_targets(
    sub, db: DatabaseManager, sink_registry: "SinkRegistry",
    queue=None, log=None,
) -> None:
    """Run SINK reconciliation for *all* targets linked to this subscription.

    ``sub`` — the Subscription row object (must have .id, .name, .plugin_id).
    ``queue`` — optional QueueManager for lock refresh heartbeats.
    ``log`` — optional logger.
    """
    if log is None:
        log = get_logger("sink_recon", LOG_FILE)
    sub_id = sub.id
    sub_name = sub.name

    # Gather target_subscriptions for this sub
    ds_links = db.list_targets_for_subscription(sub_id)
    if not ds_links:
        return  # no downstream targets

    # Mark active (ENABLED/ENQUEUED) links IN_PROGRESS so the parent target
    # immediately reflects a pending sync via SSE. DISABLED/ERROR/DELETED
    # links are untouched. The per-target pass below sets each link back to
    # ENABLED on completion.
    for link in ds_links:
        if link.status in (STATE_ENABLED, STATE_ENQUEUED):
            try:
                updated = db.set_target_subscription_status(
                    link.target_id, sub_id, STATE_IN_PROGRESS,
                    allowed_from=(STATE_ENABLED, STATE_ENQUEUED),
                )
                if updated:
                    link.status = STATE_IN_PROGRESS
            except Exception:
                pass

    output_dir = os.path.join("/output", sub.plugin_id, sub_name)

    # Collect FS files (recursive, one row per file)
    fs_files: Dict[str, os.stat_result] = {}
    if os.path.isdir(output_dir):
        for root, _dirs, fnames in os.walk(output_dir):
            for fname in fnames:
                fpath = os.path.join(root, fname)
                try:
                    st = os.stat(fpath)
                    fs_files[fpath] = st
                except OSError:
                    pass

    add_count = 0
    update_count = 0
    remove_count = 0
    error_ds_names = []
    prog = 0
    # per-link Pass I result summaries, finalized only after Pass III (so the
    # link reflects the whole recon — including blocking batch upserts and any
    # healing — instead of reporting "done" prematurely).
    summaries = {}
    # {target_id: [duplicate outcome dicts]} — aggregated for one email per KB.
    blocked_by_target = {}
    # {target_id: [failure outcome dicts]} — one email per KB per run.
    failed_by_target = {}

    for ds_link in ds_links:
        ds_status = ds_link.status
        target_id = ds_link.target_id

        if ds_status in (STATE_DISABLED, STATE_ERROR):
            continue

        if ds_status == STATE_DELETED:
            # Remove this subscription's target_datafile rows for the deleted link
            remove_count += _remove_deleted_link(
                ds_link, target_id, sub_id, db, sink_registry, log,
                sub_name, error_ds_names, queue,
            )
            continue

        # --- ENABLED / ENQUEUED: full reconcile ---
        state = {"n": 0}
        try:
            # 1. Ensure remote_target_id exists
            ds_row = db.get_target(target_id)
            if ds_row is None:
                continue
            svc = _get_service(ds_row, db, sink_registry, log)
            if svc is None:
                continue
            # 1b. Install the cancellation + heartbeat callback so the sink can
            # abort mid-pass (and keep the lock/heartbeat alive) if the user
            # removes/disables the link or the subscription mid-recon.
            svc.set_cancel_check(_make_cancel_check(db, sub_id, target_id, queue, state))
            # The remote target must have been provisioned synchronously at
            # target create/update time (manager._ensure_target_remote). Recon
            # NEVER creates the remote target — it only reads the id from the
            # DB. If it is missing here, the link transitions to ERROR so the
            # user is notified and can re-provision via Update.
            if not svc.remote_target_id:
                log.warning(
                    "remote_target_missing", sub_id=sub_id, name=sub_name,
                    target_id=target_id, service=svc.name,
                    action="error", result="remote_target_id null; mark link ERROR",
                )
                _transition_ds_error(
                    ds_link, target_id, sub_id, db, log,
                    sub_name, ds_row.name,
                    "Remote target not provisioned (remote_target_id is null). "
                    "Re-create or Update this target to provision the remote resource.",
                    error_ds_names,
                )
                continue

            pass1_count = _reconcile_pass1(
                fs_files, ds_link, target_id, sub_id, db, svc, queue, log, state,
            )
            add_count += pass1_count[0]
            update_count += pass1_count[1]
            remove_count += pass1_count[2]
            if pass1_count[3]:
                blocked_by_target.setdefault(target_id, []).extend(pass1_count[3])
            if pass1_count[5]:
                failed_by_target.setdefault(target_id, []).extend(pass1_count[5])
            prog += 1
            _hb(db, sub_id, queue, prog % 100)
            summaries[target_id] = (
                pass1_count[0], pass1_count[1], pass1_count[2], pass1_count[4],
            )

        except SinkCancelledError as exc:
            # The link/sub was removed or disabled mid-recon — this is NOT an
            # error, so never transition to ERROR or send the notification email.
            abort_all = _handle_recon_cancel(
                exc.kind, ds_link, target_id, sub_id, db, sink_registry, log,
                sub_name, error_ds_names, queue,
            )
            if abort_all:
                log.info(
                    "sink_recon_aborted",
                    sub_id=sub_id, name=sub_name, target_id=target_id, reason=exc.kind,
                )
                return  # sub-level cancel — stop everything, leave link statuses
            continue

        except Exception as exc:
            _transition_ds_error(
                ds_link, target_id, sub_id, db, log,
                sub_name,
                (ds_row.name if ds_row else target_id),
                str(exc), error_ds_names,
            )

    # --- Pass II: update akb_datafile stats for the subscription ---
    try:
        _pass2_akb_datafiles(sub, db, output_dir, fs_files, log)
    except Exception as exc:
        log.error("sink_pass2_failed", sub_id=sub_id, error=str(exc))
        try:
            db.update_status(sub_id, STATE_ERROR, last_error=f"Sink pass 2 failed: {exc}",
                             guard="error_safe")
        except Exception:
            pass

    # --- Pass III: heal remote drift — DB rows missing on the remote ---
    abort_all = False
    try:
        healed_map, abort_all = _pass3_heal_remote(
            sub, ds_links, db, sink_registry, queue, log, error_ds_names,
            blocked_by_target,
        )
    except Exception as exc:
        healed_map = {}
        log.error("sink_pass3_failed", sub_id=sub_id, error=str(exc))

    if abort_all:
        log.info(
            "sink_recon_aborted", sub_id=sub_id, name=sub_name,
            target_id=None, reason="pass3_cancel",
        )
        return

    healed_total = sum(healed_map.values())
    _finalize_link_statuses(
        db, sub_id, summaries, healed_map, error_ds_names, blocked_by_target,
        failed_by_target, log,
    )
    _send_duplicate_emails(
        sub_name, blocked_by_target, error_ds_names, sub_id, db, log,
    )
    _send_failed_emails(
        sub_name, failed_by_target, error_ds_names, sub_id, db, log,
    )

    log.info(
        "sink_recon_complete",
        sub_id=sub_id, name=sub_name,
        added=add_count, updated=update_count + healed_total, removed=remove_count,
        healed=healed_total, errors=len(error_ds_names),
        blocked=sum(len(v) for v in blocked_by_target.values()),
        pending=sum(c[3] for c in summaries.values()),
        failed=sum(len(v) for v in failed_by_target.values()),
    )


def _finalize_link_statuses(db, sub_id, summaries, healed_map, error_ds_names,
                            blocked_by_target, failed_by_target, log) -> None:
    """Write each processed link back to ENABLED with its final Reconciled message.

    Called only after the entire recon (including blocking batch upserts and any
    Pass III healing) has finished, so the link never reports success early.
    Healed files are reported as "updated" (merged count), per product intent.

    The write is conditional on the link still being active, so a link disabled
    or deleted mid-pass is never flipped back to ENABLED. Links that errored
    earlier in this pass are left in ERROR.
    """
    for tid, counts in summaries.items():
        if f"{tid}_{sub_id}" in error_ds_names:
            continue  # leave ERROR links untouched
        add_n, upd_n, rem_n, pend_n = counts
        upd_n += healed_map.get(tid, 0)
        msg = f"Reconciled: +{add_n} added, ~{upd_n} updated, -{rem_n} removed"
        blocked_n = len(blocked_by_target.get(tid, []))
        if blocked_n:
            msg += f", {blocked_n} blocked (duplicate content)"
        if pend_n:
            msg += f", {pend_n} awaiting remote confirmation"
        failed_n = len(failed_by_target.get(tid, []))
        if failed_n:
            msg += f", {failed_n} failed (see notification email)"
        try:
            db.set_target_subscription_status(
                tid, sub_id, STATE_ENABLED, message=msg,
                allowed_from=(STATE_ENABLED, STATE_ENQUEUED, STATE_IN_PROGRESS),
            )
        except Exception as exc:  # noqa: BLE001
            log.error("sink_finalize_failed", target_id=tid, error=str(exc))


def _send_duplicate_emails(sub_name, blocked_by_target, error_ds_names, sub_id,
                           db, log) -> None:
    """Send at most one duplicate summary per target/KB for this recon run."""
    for tid, items in blocked_by_target.items():
        if not items:
            continue
        if f"{tid}_{sub_id}" in error_ds_names:
            # The generic error email already covered this target in this run.
            continue
        try:
            cur = db.get_target_subscription(tid, sub_id)
        except Exception:
            cur = None
        if cur is None or cur.status in (STATE_DISABLED, STATE_DELETED):
            # Operator paused/removed the link mid-pass; do not email.
            continue
        target = db.get_target(tid)
        target_name = target.name if target else tid
        _send_duplicate_summary_email(sub_name, target_name, items)
        log.warning(
            "sink_duplicate_blocked",
            target_id=tid, sub_id=sub_id,
            blocked=len(items), target_name=target_name,
        )


def _send_failed_emails(sub_name, failed_by_target, error_ds_names, sub_id,
                        db, log) -> None:
    """Send at most one upload-failure summary per target/KB for this run."""
    for tid, items in failed_by_target.items():
        if not items:
            continue
        if f"{tid}_{sub_id}" in error_ds_names:
            # The generic error email already covered this target in this run.
            continue
        try:
            cur = db.get_target_subscription(tid, sub_id)
        except Exception:
            cur = None
        if cur is None or cur.status in (STATE_DISABLED, STATE_DELETED):
            # Operator paused/removed the link mid-pass; do not email.
            continue
        target = db.get_target(tid)
        target_name = target.name if target else tid
        _send_failed_summary_email(sub_name, target_name, items)
        log.warning(
            "sink_upload_failed",
            target_id=tid, sub_id=sub_id,
            failed=len(items), target_name=target_name,
        )


def _get_service(ds_row, db, sink_registry, log):
    """Get service name and instantiate the SINK service for a target."""
    svc_row = db.get_sink(ds_row.service_id)
    if svc_row is None:
        log.warning("sink_service_not_found", target_id=ds_row.id, service_id=ds_row.service_id)
        return None
    try:
        api_key = db.decrypt_target_api_key(ds_row)
    except DecryptionError as exc:
        log.error("sink_key_decrypt_failed", target_id=ds_row.id, service_id=ds_row.service_id, error=str(exc))
        return None
    # We need to pass decrypted api_key to the service instance.
    # Temporarily patch the row's api_key attribute.
    import copy
    patched = copy.copy(ds_row)
    patched.api_key = api_key
    svc = sink_registry.load_service_for_recon(svc_row.name, patched, db)
    if svc is None:
        log.warning("sink_class_not_found", target_id=ds_row.id, service=svc_row.name)
    return svc


def _resolve_pending(rows, target_id, sub_id, db, svc, log, failed, blocked) -> int:
    """Confirm or fail rows whose remote upload is still in flight.

    Runs before Pass I.a/I.b. Each PENDING row is advanced from the remote's
    reported state:

    * ``completed``            → SYNCED
    * ``missing``              → row deleted (Pass I.b re-adds it this pass)
    * ``failed`` + duplicate   → adopt the linked owner (SYNCED), discard upload
    * ``failed`` (other)       → FAILED + one email (terminal until Update)
    * ``pending``              → left PENDING, unless stale → FAILED
    * stale but already linked → SYNCED (crash after link, before status write)

    Returns the number of rows still awaiting confirmation.
    """
    still_pending = 0
    now = datetime.now(timezone.utc)
    for t_df in rows:
        if t_df.state != TARGET_DF_PENDING:
            continue
        svc._check_cancel()
        df = db.get_datafile(t_df.datafile_id)
        if df is None:
            continue
        remote_id = t_df.remote_datafile_id
        if not remote_id:
            # Marked pending with nothing uploaded — forget it so Pass I re-adds.
            db.delete_target_datafile(target_id, t_df.datafile_id)
            continue

        try:
            remote_state, error = svc.poll_datafile(remote_id)
        except SinkCancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — transient read failure
            log.warning(
                "sink_pending_poll_failed", target_id=target_id, sub_id=sub_id,
                datafile_id=t_df.datafile_id, remote_id=remote_id, error=str(exc),
            )
            still_pending += 1
            continue

        if remote_state == "completed":
            db.update_target_datafile_state(
                target_id, t_df.datafile_id, TARGET_DF_SYNCED, last_error=None,
            )
            log.info(
                "sink_pending_completed", target_id=target_id, sub_id=sub_id,
                datafile_id=t_df.datafile_id, remote_id=remote_id,
            )
            continue

        if remote_state == "missing":
            # The remote dropped it; forget the row and let Pass I re-add now.
            db.delete_target_datafile(target_id, t_df.datafile_id)
            log.warning(
                "sink_pending_missing", target_id=target_id, sub_id=sub_id,
                datafile_id=t_df.datafile_id, remote_id=remote_id,
            )
            continue

        if remote_state == "failed":
            if _is_duplicate_error(error):
                try:
                    owner_id = svc.recover_duplicate(df.path, remote_id)
                except SinkDuplicateContent as exc:
                    db.upsert_target_datafile(
                        target_id, t_df.datafile_id,
                        remote_id=exc.remote_datafile_id,
                        datafile_hash=t_df.hash,
                        state=TARGET_DF_DUPLICATE_BLOCKED,
                        last_error=str(exc),
                    )
                    blocked.append(_duplicate_outcome(exc, df.path, df))
                    log.warning(
                        "sink_duplicate_blocked", target_id=target_id,
                        path=df.path, hash=exc.content_hash, reason=exc.reason,
                    )
                    continue
                except SinkCancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001 — lookup is retryable
                    log.warning(
                        "sink_pending_duplicate_lookup_failed", target_id=target_id,
                        datafile_id=t_df.datafile_id, error=str(exc),
                    )
                    still_pending += 1
                    continue

                if owner_id and owner_id != remote_id:
                    db.upsert_target_datafile(
                        target_id, t_df.datafile_id, owner_id, t_df.hash,
                        state=TARGET_DF_SYNCED,
                    )
                    # The failed upload was never linked; drop it so the repo
                    # does not keep a full-size rejected copy.
                    try:
                        svc.remove_datafile(remote_id)
                    except SinkCancelledError:
                        raise
                    except Exception:  # noqa: BLE001 — best effort only
                        pass
                    log.info(
                        "sink_duplicate_reused", target_id=target_id,
                        datafile_id=t_df.datafile_id, file_id=remote_id,
                        owner_id=owner_id,
                    )
                    continue

            message = (error or "remote processing failed")[:500]
            db.update_target_datafile_state(
                target_id, t_df.datafile_id, TARGET_DF_FAILED, last_error=message,
            )
            failed.append({
                "path": df.path,
                "datafile_id": t_df.datafile_id,
                "remote_datafile_id": remote_id,
                "error": message,
            })
            log.error(
                "sink_pending_failed", target_id=target_id, sub_id=sub_id,
                datafile_id=t_df.datafile_id, remote_id=remote_id, error=message,
            )
            continue

        # Still pending, or an unknown state: verify it is not a stale task.
        if _pending_is_stale(t_df, now):
            linked = None
            try:
                linked = svc.remote_datafile_exists(remote_id)
            except SinkCancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — keep waiting next pass
                log.warning(
                    "sink_pending_link_check_failed", target_id=target_id,
                    datafile_id=t_df.datafile_id, error=str(exc),
                )
                still_pending += 1
                continue
            if linked:
                db.update_target_datafile_state(
                    target_id, t_df.datafile_id, TARGET_DF_SYNCED, last_error=None,
                )
                log.info(
                    "sink_pending_linked_late", target_id=target_id,
                    datafile_id=t_df.datafile_id, remote_id=remote_id,
                )
                continue
            message = "remote processing did not finish within the expected window"
            db.update_target_datafile_state(
                target_id, t_df.datafile_id, TARGET_DF_FAILED, last_error=message,
            )
            failed.append({
                "path": df.path,
                "datafile_id": t_df.datafile_id,
                "remote_datafile_id": remote_id,
                "error": message,
            })
            log.error(
                "sink_pending_stale", target_id=target_id, sub_id=sub_id,
                datafile_id=t_df.datafile_id, remote_id=remote_id,
            )
            continue

        still_pending += 1
    return still_pending


def _reconcile_pass1(
    fs_files, ds_link, target_id, sub_id, db, svc, queue, log, state=None,
) -> tuple:
    """Pass I.1 (FS→target) and I.2 (target→FS removal).

    Per-file remote failures are tolerated: a flaky file doesn't abort the
    whole target pass or flip the link to ERROR. Only after
    ``_MAX_CONSECUTIVE_FILE_FAILURES`` consecutive failures (a persistent
    problem, not a blip) does the pass abort so the outer handler marks the
    link ERROR and notifies. Cancellation is never swallowed.

    Returns ``(added, updated, removed, blocked, pending, failed)``.
    """
    add_count = 0
    update_count = 0
    remove_count = 0
    fail_streak = 0
    blocked = []
    failed = []
    ds_df_rows = db.list_datafiles_for_target_subscription(target_id, sub_id)

    # Pass I.0 — confirm uploads the remote accepted on an earlier pass.
    pending_count = _resolve_pending(
        ds_df_rows, target_id, sub_id, db, svc, log, failed, blocked,
    )
    # Re-read: confirmation may have advanced or deleted rows.
    ds_df_rows = db.list_datafiles_for_target_subscription(target_id, sub_id)
    ds_df_by_datafile = {r.datafile_id: r for r in ds_df_rows}

    # Pass I.a — Remove from remote files that no longer exist on the FS.
    for ds_df in ds_df_rows:
        svc._check_cancel()
        df = db.get_datafile(ds_df.datafile_id)
        if df is None or df.path not in fs_files:
            try:
                svc.base_remove_datafile(ds_df.datafile_id)
                remove_count += 1
                fail_streak = 0
            except SinkCancelledError:
                raise
            except Exception as exc:
                fail_streak += 1
                log.error("sink_remove_failed", datafile_id=ds_df.datafile_id, error=str(exc))
                if fail_streak >= _MAX_CONSECUTIVE_FILE_FAILURES:
                    raise

    # Pass I.b — Add / update files that are on the FS.
    planned = 0
    for fpath in fs_files:
        df = db.get_datafile_by_path(fpath)
        ds_df = ds_df_by_datafile.get(df.id) if df else None
        if _should_skip_row(ds_df, df, fpath):
            continue  # pending/failed/blocked-unchanged — do not re-upload
        if df is None or ds_df is None:
            planned += 1  # add
        elif _file_matches_db(fpath, df):
            if ds_df.hash != df.hash:
                planned += 1  # update
        else:
            planned += 1  # remote hash drift -> update

    if planned > 0:
        def _progress(done, in_flight):
            shown = min(done + in_flight, planned)
            db.set_target_subscription_status(
                target_id, sub_id, STATE_IN_PROGRESS,
                message=f"Upserting {shown} of {planned} to remote sink...",
                allowed_from=(STATE_ENABLED, STATE_ENQUEUED, STATE_IN_PROGRESS),
            )
        svc.set_progress_callback(_progress)

    for fpath, st in fs_files.items():
        svc._check_cancel()
        svc._check_schedule()
        if state is not None:
            state["n"] += 1
        size = st.st_size
        mtime = st.st_mtime

        df = db.get_datafile_by_path(fpath)
        ds_df = ds_df_by_datafile.get(df.id) if df else None
        if _should_skip_row(ds_df, df, fpath):
            continue  # pending/failed/blocked-unchanged — do not re-upload
        if df is None or ds_df is None:
            try:
                if df is not None and _file_matches_db(fpath, df):
                    svc.base_add_datafile(sub_id, fpath, known_hash=df.hash)
                else:
                    svc.base_add_datafile(sub_id, fpath)
                add_count += 1
                fail_streak = 0
            except SinkCancelledError:
                raise
            except SinkDuplicateContent as exc:
                blocked.append(_duplicate_outcome(exc, fpath, df))
                log.warning(
                    "sink_duplicate_blocked", target_id=target_id, path=fpath,
                    hash=exc.content_hash, reason=exc.reason,
                )
            except Exception as exc:
                fail_streak += 1
                log.error("sink_add_failed", path=fpath, error=str(exc))
                if fail_streak >= _MAX_CONSECUTIVE_FILE_FAILURES:
                    raise
            continue

        if _file_matches_db(fpath, df):
            if ds_df and ds_df.hash != df.hash:
                try:
                    svc.base_update_datafile(df.id, df.hash)
                    update_count += 1
                    fail_streak = 0
                except SinkCancelledError:
                    raise
                except SinkDuplicateContent as exc:
                    blocked.append(_duplicate_outcome(exc, fpath, df))
                    log.warning(
                        "sink_duplicate_blocked", target_id=target_id, path=fpath,
                        hash=exc.content_hash, reason=exc.reason,
                    )
                except Exception as exc:
                    fail_streak += 1
                    log.error("sink_update_failed", datafile_id=df.id, error=str(exc))
                    if fail_streak >= _MAX_CONSECUTIVE_FILE_FAILURES:
                        raise
            continue

        try:
            real_hash = compute_file_hash(fpath)
        except Exception as exc:
            log.error("sink_hash_failed", path=fpath, error=str(exc))
            raise

        if real_hash == df.hash:
            if ds_df and ds_df.hash != df.hash:
                try:
                    svc.base_update_datafile(df.id, df.hash)
                    update_count += 1
                    fail_streak = 0
                except SinkCancelledError:
                    raise
                except SinkDuplicateContent as exc:
                    blocked.append(_duplicate_outcome(exc, fpath, df))
                    log.warning(
                        "sink_duplicate_blocked", target_id=target_id, path=fpath,
                        hash=exc.content_hash, reason=exc.reason,
                    )
                except Exception as exc:
                    fail_streak += 1
                    log.error("sink_update_failed", datafile_id=df.id, error=str(exc))
                    if fail_streak >= _MAX_CONSECUTIVE_FILE_FAILURES:
                        raise
        else:
            try:
                svc.base_update_datafile(df.id, real_hash)
                update_count += 1
                fail_streak = 0
            except SinkCancelledError:
                raise
            except SinkDuplicateContent as exc:
                blocked.append(_duplicate_outcome(exc, fpath, df))
                log.warning(
                    "sink_duplicate_blocked", target_id=target_id, path=fpath,
                    hash=exc.content_hash, reason=exc.reason,
                )
            except Exception as exc:
                fail_streak += 1
                log.error("sink_update_failed", datafile_id=df.id, hash=real_hash, error=str(exc))
                if fail_streak >= _MAX_CONSECUTIVE_FILE_FAILURES:
                    raise

    # Flush any batched upsert that never crossed its size threshold (and any
    # leftover after the removal loop). No-op for sinks that do not batch.
    svc.flush()

    if getattr(svc, "deferred_confirmation", False):
        pending_count += add_count + update_count

    return add_count, update_count, remove_count, blocked, pending_count, failed


def _duplicate_outcome(exc: SinkDuplicateContent, fpath: str, df) -> dict:
    return {
        "path": fpath,
        "file_id": exc.file_id,
        "content_hash": exc.content_hash,
        "reason": exc.reason,
        "remote_datafile_id": exc.remote_datafile_id,
        "datafile_id": getattr(df, "id", None),
    }


def _remove_deleted_link(ds_link, target_id, sub_id, db, sink_registry, log,
                         sub_name, error_ds_names, queue=None) -> int:
    """Remove a deleted target-subscription link: remote files + join rows + link row.

    Shared by the top-of-loop ``STATE_DELETED`` branch and the mid-recon
    cancellation handler, so already-uploaded files are cleaned up promptly
    in both cases. Returns the number of files removed.
    """
    remove_count = 0
    prog = 0
    ds_df_rows = db.list_datafiles_for_target_subscription(target_id, sub_id)
    for ds_df in ds_df_rows:
        remove_count += 1
        _invoke_remove(
            ds_link, target_id, ds_df, db, sink_registry, log, sub_name, error_ds_names
        )
        prog += 1
        _hb(db, sub_id, queue, pct=prog % 100)
    db.delete_target_subscription(target_id, sub_id)
    return remove_count


def _handle_recon_cancel(kind, ds_link, target_id, sub_id, db, sink_registry, log,
                         sub_name, error_ds_names, queue=None) -> bool:
    """React to a mid-recon ``SinkCancelledError``.

    Returns True when the WHOLE recon must abort (sub-level cancel); False
    when only this target is affected (link-level cancel).
    """
    if kind == "sub_gone" or kind == "sub_disabled":
        log.warning("sink_recon_cancelled", target_id=target_id, sub_id=sub_id, reason=kind)
        return True
    if kind == "link_removed":
        log.warning("sink_recon_cancelled", target_id=target_id, sub_id=sub_id, reason=kind)
        # Run the deferred-delete cleanup inline so the files already uploaded
        # during this pass are removed from the remote + DB right away.
        cur = db.get_target_subscription(target_id, sub_id)
        if cur is None or cur.status == STATE_DELETED:
            try:
                _remove_deleted_link(
                    ds_link, target_id, sub_id, db, sink_registry, log,
                    sub_name, error_ds_names, queue,
                )
            except Exception as exc:
                log.warning("sink_recon_cancel_cleanup_failed", target_id=target_id, error=str(exc))
        return False
    if kind == "outside_schedule":
        # Upload window is closed. NOT an error — reset the link so it stays
        # ENABLED (files remain pending on the FS) and let the next recon
        # finish the job when the window reopens.
        log.info("sink_recon_deferred", target_id=target_id, sub_id=sub_id,
                 sub_name=sub_name, reason="outside_upload_window")
        cur = db.get_target_subscription(target_id, sub_id)
        if cur and cur.status in (STATE_ENABLED, STATE_ENQUEUED, STATE_IN_PROGRESS):
            try:
                db.set_target_subscription_status(
                    target_id, sub_id, STATE_ENABLED, message="Outside upload window — deferred",
                    allowed_from=(STATE_ENABLED, STATE_ENQUEUED, STATE_IN_PROGRESS),
                )
            except Exception:
                pass
        return False
    # link_disabled — halt uploads for this target; rows already written are
    # kept (the files really are on the remote) and the DISABLED status is
    # left untouched. The next recon finishes the job when re-enabled.
    log.warning("sink_recon_cancelled", target_id=target_id, sub_id=sub_id, reason=kind)
    return False


def _pass2_akb_datafiles(sub, db, output_dir, fs_files, log) -> None:
    """Update akb_datafile stats from the filesystem state."""
    sub_id = sub.id
    checked_at = datetime.now(timezone.utc)

    # Fetch all akb_datafile rows for this sub
    datafiles = db.list_datafiles_for_subscription(sub_id)
    for df in datafiles:
        if df.path not in fs_files:
            # File missing → try delete (swallow FK errors from disabled targets)
            try:
                db.delete_datafile(df.id)
            except Exception:
                pass
            continue
        st = fs_files[df.path]
        if _file_matches_db(df.path, df):
            db.update_datafile_last_checked(df.id, checked_at)
        else:
            try:
                real_hash = compute_file_hash(df.path)
            except Exception as exc:
                log.error("sink_pass2_hash_failed", path=df.path, error=str(exc))
                raise
            db.update_datafile_stats(df.id, st.st_size, st.st_mtime, real_hash, checked_at)


def _pass3_heal_remote(sub, ds_links, db, sink_registry, queue, log,
                       error_ds_names, blocked_by_target) -> tuple:
    """Pass III — reconcile our DB against the remote target.

    For every tracked datafile whose remote copy is missing on the remote
    (regardless of *why* it drifted — external deletion, a cross-KB ``DELETE``,
    a crash mid-pass), re-push it so both sides agree again. Returns
    ``({target_id: files_healed}, abort_all)``.

    Link state is re-read from the DB per target so a disable/removal that
    happened during Pass I cannot be processed with a stale IN_PROGRESS object.
    Cancel exceptions are never treated as remote errors.
    """
    sub_id = sub.id
    sub_name = sub.name
    healed_map = {}

    for ds_link in ds_links:
        target_id = ds_link.target_id
        # Fresh read: ds_links was captured before Pass I and may be stale.
        try:
            cur = db.get_target_subscription(target_id, sub_id)
        except Exception:
            cur = None
        if cur is None or cur.status not in (STATE_ENABLED, STATE_IN_PROGRESS, STATE_ENQUEUED):
            continue
        ds_link.status = cur.status

        ds_row = db.get_target(target_id)
        if ds_row is None:
            continue
        svc = _get_service(ds_row, db, sink_registry, log)
        if svc is None or not svc.remote_target_id:
            continue
        svc.set_cancel_check(_make_cancel_check(db, sub_id, target_id, queue, {"n": 0}))

        rows = db.list_datafiles_for_target_subscription(target_id, sub_id)
        if not rows:
            continue

        # Only sinks that can enumerate their remote target are healable.
        if not callable(getattr(svc, "_kb_files", None)):
            continue

        try:
            # Snapshot of remote file ids for this KB (one read per target).
            remote_ids = {f.get("id") for f in svc._kb_files(svc.remote_target_id)}
        except SinkCancelledError as exc:
            abort_all = _handle_recon_cancel(
                exc.kind, ds_link, target_id, sub_id, db, sink_registry, log,
                sub_name, error_ds_names, queue,
            )
            if abort_all:
                return healed_map, True
            continue
        except Exception as exc:
            log.error("sink_pass3_remote_read_failed", target_id=target_id, error=str(exc))
            _transition_ds_error(
                ds_link, target_id, sub_id, db, log,
                sub_name, ds_row.name, str(exc), error_ds_names,
            )
            continue

        link_healed = 0
        try:
            for t_df in rows:
                svc._check_cancel()
                df = db.get_datafile(t_df.datafile_id)
                if df is None:
                    continue  # Pass II already removed the datafile
                if not os.path.exists(df.path):
                    continue  # missing on FS — Pass I.a / Pass II handle it
                if t_df.state != TARGET_DF_SYNCED:
                    continue  # blocked/failed row — Pass I owns retries
                if not t_df.remote_datafile_id:
                    continue  # no remote counterpart
                if t_df.remote_datafile_id in remote_ids:
                    continue  # present on remote — already reconciled
                try:
                    # Re-push the current content; the sink's duplicate-content
                    # recovery rewrites the remote to point at the fresh id.
                    db.set_target_subscription_status(
                        target_id, sub_id, STATE_IN_PROGRESS,
                        message=f"Healing {t_df.datafile_id}...",
                        allowed_from=(STATE_ENABLED, STATE_ENQUEUED, STATE_IN_PROGRESS),
                    )
                    svc.base_update_datafile(df.id, df.hash)
                    link_healed += 1
                except SinkCancelledError:
                    raise
                except SinkDuplicateContent as exc:
                    blocked_by_target.setdefault(target_id, []).append(
                        _duplicate_outcome(exc, df.path, df)
                    )
                    log.warning(
                        "sink_duplicate_blocked", target_id=target_id,
                        path=df.path, hash=exc.content_hash, reason=exc.reason,
                    )
                except Exception as exc:
                    log.error("sink_pass3_heal_failed", datafile_id=df.id, target_id=target_id, error=str(exc))
                    _transition_ds_error(
                        ds_link, target_id, sub_id, db, log,
                        sub_name, ds_row.name, str(exc), error_ds_names,
                    )
                    break
        except SinkCancelledError as exc:
            abort_all = _handle_recon_cancel(
                exc.kind, ds_link, target_id, sub_id, db, sink_registry, log,
                sub_name, error_ds_names, queue,
            )
            if abort_all:
                return healed_map, True
            continue
        healed_map[target_id] = link_healed

        # Send any heal upserts the sink buffered (no-op for the non-batching
        # sinks; LightRAG batches page-bounded upserts until flush()).
        svc.flush()
    return healed_map, False


def _invoke_remove(ds_link, target_id, ds_df, db, sink_registry, log, sub_name, error_ds_names):
    """Remove a single target_datafile row (caller owns exception handling)."""
    ds_row = db.get_target(target_id)
    if ds_row is None:
        return
    svc = _get_service(ds_row, db, sink_registry, log)
    if svc is None:
        return
    try:
        svc.base_remove_datafile(ds_df.datafile_id)
    except Exception as exc:
        _transition_ds_error(
            ds_link, target_id, ds_link.subscription_id, db, log,
            sub_name, ds_row.name, str(exc), error_ds_names,
        )


def _transition_ds_error(ds_link, target_id, sub_id, db, log,
                          sub_name, ds_name, error, error_ds_names) -> None:
    """Set a target_subscription to ERROR and send one email on transition.

    Never overrides DISABLED/DELETED and never re-emails an already-ERROR row.
    """
    if f"{target_id}_{sub_id}" in error_ds_names:
        return  # already handled this pass
    try:
        cur = db.get_target_subscription(target_id, sub_id)
    except Exception:
        cur = None
    if cur is not None and cur.status in (STATE_DISABLED, STATE_DELETED, STATE_ERROR):
        log.warning(
            "sink_ds_error_suppressed", target_id=target_id, sub_id=sub_id,
            status=cur.status, error=error,
        )
        return
    try:
        updated = db.set_target_subscription_status(
            target_id, sub_id, STATE_ERROR, message=error,
            allowed_from=(STATE_ENABLED, STATE_ENQUEUED, STATE_IN_PROGRESS),
        )
    except Exception:
        updated = False
    if updated:
        try:
            _send_error_email(sub_name, ds_name, error)
        except Exception:
            pass
        error_ds_names.append(f"{target_id}_{sub_id}")

    log.warning("sink_ds_error", target_id=target_id, sub_id=sub_id, error=error)


def reset_terminal_target_datafiles(target_id: str, db: DatabaseManager,
                                    sink_registry: SinkRegistry, log) -> dict:
    """Delete FAILED rows (and stale PENDING rows) for an explicit target Update.

    A failed upload cannot be resumed, so recovery is a fresh add. The remote
    copy is removed best-effort first (to avoid orphans), then the row is
    deleted so the next recon pass re-adds the file. Rows whose remote copy
    cannot be cleaned up are left in place when the sink is unavailable, so a
    later Update can try again.
    """
    ds_row = db.get_target(target_id)
    if ds_row is None:
        return {"failed": 0, "stale_pending": 0}

    failed_rows = db.list_target_datafiles_by_state(target_id, state=TARGET_DF_FAILED)
    now = datetime.now(timezone.utc)
    stale_pending = [
        r for r in db.list_target_datafiles_by_state(target_id, state=TARGET_DF_PENDING)
        if _pending_is_stale(r, now)
    ]
    rows = failed_rows + stale_pending
    if not rows:
        return {"failed": 0, "stale_pending": 0}

    svc = _get_service(ds_row, db, sink_registry, log)
    reset = {"failed": 0, "stale_pending": 0}
    for row, bucket in (
        [(r, "failed") for r in failed_rows]
        + [(r, "stale_pending") for r in stale_pending]
    ):
        if row.remote_datafile_id and svc is None:
            # Cannot remove the remote copy; keep the row so a later Update
            # can retry the cleanup instead of orphaning the upload.
            continue
        if row.remote_datafile_id:
            try:
                svc.remove_datafile(row.remote_datafile_id)
            except Exception as exc:  # noqa: BLE001 — best effort only
                log.warning(
                    "sink_reset_remote_delete_failed", target_id=target_id,
                    remote_id=row.remote_datafile_id, error=str(exc),
                )
        db.delete_target_datafile(target_id, row.datafile_id)
        reset[bucket] += 1

    log.info("sink_terminal_reset", target_id=target_id, **reset)
    return reset


def _remove_orphan_target(target_id: str, db: DatabaseManager,
                              sink_registry: SinkRegistry, log) -> None:
    """Force-delete a target and its remote resource.

    Used only by the Manager's explicit force-delete path. Subscription
    cleanup no longer calls this: Targets (and their remote KB objects)
    outlive their subscriptions.
    """
    ds_row = db.get_target(target_id)
    if ds_row is None:
        return
    svc = _get_service(ds_row, db, sink_registry, log)
    if svc and svc.remote_target_id:
        try:
            svc.remove_target()
        except Exception as exc:
            log.warning("sink_remove_target_failed", target_id=target_id, error=str(exc))
    db.delete_target_datafiles_for_target(target_id)
    db.delete_target_row(target_id)


def _remove_remote_target_strict(target_id: str, db: DatabaseManager,
                                 sink_registry: SinkRegistry, log) -> None:
    """Remove the remote dataset; raises on any failure.

    Does NOT delete local rows — the caller deletes them only after this
    returns without error, so a transient remote failure leaves the target
    intact for a later retry (or a force delete).
    """
    ds_row = db.get_target(target_id)
    if ds_row is None:
        return
    svc = _get_service(ds_row, db, sink_registry, log)
    if svc is None:
        raise RuntimeError("Sink service unavailable")
    if svc.remote_target_id:
        svc.remove_target()
