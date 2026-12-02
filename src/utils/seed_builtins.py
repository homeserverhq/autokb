"""Seed built-in plugins/sinks into the live (mounted) directories.

At runtime the container's ``/src/plugins`` and ``/src/sinks`` are host bind
mounts, so the built-in files baked into the image at ``/src/builtin_plugins``
and ``/src/builtin_sinks`` are invisible there. On startup this module copies
built-in files into the live directories.

Historically a file was copied only when missing, which meant a rebuilt image
could never ship an updated plugin/sink without clobbering user changes. The
seeder now uses content hashes:

* missing target                     → copy the built-in
* target == current built-in         → leave it alone
* target == any *tagged* built-in    → overwrite (the user never touched it)
* anything else                      → preserve (a user modification)

The set of tagged versions is shipped in ``/src/builtin_manifest.json`` (see
``scripts/generate_builtin_manifest.py``). If the manifest is missing or
unusable the seeder falls back to the old never-overwrite behaviour, so a bad
manifest can never destroy user files.
"""

import hashlib
import json
import os
import shutil
import tempfile

MANIFEST_NAME = "builtin_manifest.json"
_MANIFEST_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    MANIFEST_NAME,
)
_HASH_CHUNK = 1 << 20  # 1 MiB


def _sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            buf = f.read(_HASH_CHUNK)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def _load_manifest(log, manifest_path: str = _MANIFEST_PATH) -> dict:
    """Load the tagged-version hash manifest; return ``{}`` on any problem."""
    try:
        with open(manifest_path, "r", encoding="utf-8") as f:
            manifest = json.load(f)
    except FileNotFoundError:
        log.info(
            "builtin_manifest_missing", path=manifest_path,
            action="seed", result="fallback_never_overwrite",
        )
        return {}
    except Exception as exc:  # noqa: BLE001 — corrupt manifest must be safe
        log.warning(
            "builtin_manifest_invalid", path=manifest_path,
            error=str(exc), action="seed", result="fallback_never_overwrite",
        )
        return {}
    if not isinstance(manifest, dict):
        log.warning(
            "builtin_manifest_invalid", path=manifest_path,
            error="top-level value is not an object",
            action="seed", result="fallback_never_overwrite",
        )
        return {}
    return manifest


def _known_hashes(group_values: dict, filename: str) -> set:
    if not isinstance(group_values, dict):
        return set()
    hashes = group_values.get(filename)
    if not isinstance(hashes, list):
        return set()
    return {value for value in hashes if isinstance(value, str)}


def _atomic_copy(src: str, dst: str) -> None:
    """Copy *src* to *dst* atomically (temp file in the target dir)."""
    directory = os.path.dirname(dst) or "."
    fd, tmp_path = tempfile.mkstemp(
        dir=directory, prefix=f".{os.path.basename(dst)}.", suffix=".tmp"
    )
    os.close(fd)
    try:
        shutil.copyfile(src, tmp_path)
        shutil.copymode(src, tmp_path)
        os.replace(tmp_path, dst)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def _seed_dir(target_dir: str, source_dir: str, known: dict, log) -> dict:
    """Copy/update built-in files in *target_dir* using *known* hashes.

    *known* maps filename → iterable of previously tagged built-in hashes
    (the manifest's per-group section). Returns a counts dict.
    """
    counts = {"copied": 0, "updated": 0, "skipped": 0, "unchanged": 0, "failed": 0}
    if not os.path.isdir(source_dir):
        log.info("builtin_source_missing", source_dir=source_dir, target_dir=target_dir)
        return counts

    os.makedirs(target_dir, exist_ok=True)
    try:
        entries = sorted(os.listdir(source_dir))
    except OSError as exc:
        log.error(
            "builtin_source_unreadable", source_dir=source_dir, error=str(exc),
        )
        return counts

    for fname in entries:
        if fname.startswith(".") or not fname.endswith(".py"):
            continue
        src_path = os.path.join(source_dir, fname)
        if not os.path.isfile(src_path):
            continue
        dst_path = os.path.join(target_dir, fname)

        try:
            new_hash = _sha256_file(src_path)
        except OSError as exc:
            counts["failed"] += 1
            log.error(
                "builtin_hash_failed", file=fname, source_dir=source_dir,
                error=str(exc),
            )
            continue

        if not os.path.exists(dst_path):
            try:
                _atomic_copy(src_path, dst_path)
            except Exception as exc:  # noqa: BLE001 — never abort the whole seed
                counts["failed"] += 1
                log.error(
                    "builtin_copy_failed", file=fname, target_dir=target_dir,
                    error=str(exc),
                )
                continue
            counts["copied"] += 1
            log.info("builtin_seeded", file=fname, target_dir=target_dir)
            continue

        try:
            current_hash = _sha256_file(dst_path)
        except OSError as exc:
            counts["failed"] += 1
            log.error(
                "builtin_hash_failed", file=fname, target_dir=target_dir,
                error=str(exc),
            )
            continue

        if current_hash == new_hash:
            counts["unchanged"] += 1
            continue

        allowed = _known_hashes(known, fname) | {new_hash}
        if current_hash in allowed:
            try:
                _atomic_copy(src_path, dst_path)
            except Exception as exc:  # noqa: BLE001 — never abort the whole seed
                counts["failed"] += 1
                log.error(
                    "builtin_copy_failed", file=fname, target_dir=target_dir,
                    error=str(exc),
                )
                continue
            counts["updated"] += 1
            log.info(
                "builtin_updated", file=fname, target_dir=target_dir,
                previous_hash=current_hash[:12], new_hash=new_hash[:12],
            )
            continue

        counts["skipped"] += 1
        log.info(
            "builtin_skipped_user_modified", file=fname, target_dir=target_dir,
            current_hash=current_hash[:12], builtin_hash=new_hash[:12],
        )

    log.info(
        "builtin_seed_done", target_dir=target_dir,
        copied=counts["copied"], updated=counts["updated"],
        skipped=counts["skipped"], unchanged=counts["unchanged"],
        failed=counts["failed"],
    )
    return counts


def seed_builtins(log, manifest_path: str = _MANIFEST_PATH) -> None:
    """Seed built-in plugins and sinks into the live (mounted) directories."""
    manifest = _load_manifest(log, manifest_path)
    plugins = _seed_dir(
        "/src/plugins", "/src/builtin_plugins",
        manifest.get("plugins", {}), log,
    )
    sinks = _seed_dir(
        "/src/sinks", "/src/builtin_sinks",
        manifest.get("sinks", {}), log,
    )
    log.info(
        "builtin_seed_complete",
        copied=plugins["copied"] + sinks["copied"],
        updated=plugins["updated"] + sinks["updated"],
        skipped=plugins["skipped"] + sinks["skipped"],
        unchanged=plugins["unchanged"] + sinks["unchanged"],
        failed=plugins["failed"] + sinks["failed"],
    )


__all__ = ["seed_builtins"]
