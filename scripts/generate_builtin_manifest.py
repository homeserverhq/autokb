#!/usr/bin/env python3
"""Generate/validate the built-in plugin/sink hash manifest.

The runtime seeder (``src/utils/seed_builtins.py``) copies built-in files into
the live ``/src/plugins`` and ``/src/sinks`` volumes. It only overwrites a live
file when that file's content matches a previously *tagged* built-in version, so
user modifications are never clobbered.

This script builds that history from commits reachable from ``v*`` tags only.
Intermediate commits between two tags are included (they were part of a
released history); unreleased branches and the working tree are not.

Usage:
    python scripts/generate_builtin_manifest.py            # rewrite the file
    python scripts/generate_builtin_manifest.py --check    # validate committed
    python scripts/generate_builtin_manifest.py --strict   # exact freshness

``--check`` verifies that every recorded hash is a real tagged version of the
named file. ``--strict`` additionally requires the committed set to equal the
current tag history (it will fail right after a new tag until the manifest is
regenerated, so it is intended for release tooling, not every PR).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MANIFEST_PATH = os.path.join(ROOT, "src", "builtin_manifest.json")
GROUPS = {
    "plugins": os.path.join(ROOT, "src", "builtin_plugins"),
    "sinks": os.path.join(ROOT, "src", "builtin_sinks"),
}
FORMAT_VERSION = 1
_ZERO_SHA = "0" * 40


def _git(args: list[str], check: bool = True) -> subprocess.CompletedProcess:
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True)
    if check and result.returncode != 0:
        detail = result.stderr.decode("utf-8", "replace").strip()
        raise RuntimeError(f"git {' '.join(args)} failed: {detail}")
    return result


def _builtin_files(group_dir: str) -> list[str]:
    if not os.path.isdir(group_dir):
        return []
    return sorted(
        name for name in os.listdir(group_dir)
        if not name.startswith(".") and name.endswith(".py")
        and os.path.isfile(os.path.join(group_dir, name))
    )


def _blob_sha256(blob: str) -> str:
    result = _git(["cat-file", "blob", blob])
    return hashlib.sha256(result.stdout).hexdigest()


def _tagged_hashes(relpath: str) -> set[str]:
    """Return SHA-256 of every version of *relpath* in tagged history.

    ``--follow`` tracks renames, and the raw diff exposes blob ids directly, so
    this also captures versions that lived at an older path.
    """
    result = _git([
        "log", "--tags", "--follow", "--format=%H", "--raw", "--no-abbrev",
        "--", relpath,
    ])
    output = result.stdout.decode("utf-8", "replace")
    blobs: set[str] = set()
    for line in output.splitlines():
        if not line.startswith(":"):
            continue
        parts = line.split()
        if len(parts) < 5:
            continue
        # :<old_mode> <new_mode> <old_sha> <new_sha> <status>\t<path>
        if parts[1] == "160000":  # submodule entry, not a blob
            continue
        for blob in (parts[2], parts[3]):
            if len(blob) == 40 and blob != _ZERO_SHA:
                blobs.add(blob)
    return {_blob_sha256(blob) for blob in blobs}


def build_manifest(extra_names: dict[str, set[str]] | None = None) -> dict:
    """Build the manifest from tagged history.

    *extra_names* adds filenames that only exist in the committed manifest, so
    ``--check`` can still validate entries for files that were deleted from the
    working tree.
    """
    extra_names = extra_names or {}
    manifest: dict = {"format": FORMAT_VERSION}
    for group, group_dir in GROUPS.items():
        current = set(_builtin_files(group_dir))
        names = current | set(extra_names.get(group, set()))
        entries: dict[str, list[str]] = {}
        for name in sorted(names):
            relpath = os.path.relpath(os.path.join(group_dir, name), ROOT)
            relpath = relpath.replace(os.sep, "/")
            hashes = _tagged_hashes(relpath)
            if not hashes and name not in current:
                continue  # a stale manifest entry with no history: drop it
            entries[name] = sorted(hashes)
        manifest[group] = entries
    return manifest


def load_manifest(path: str = MANIFEST_PATH) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _validate_committed(committed: dict, generated: dict, strict: bool) -> list[str]:
    errors: list[str] = []
    if committed.get("format") != FORMAT_VERSION:
        errors.append(f"format is {committed.get('format')!r}, expected {FORMAT_VERSION}")
    for group in GROUPS:
        c_group = committed.get(group, {})
        g_group = generated.get(group, {})
        if not isinstance(c_group, dict):
            errors.append(f"{group!r} must be an object")
            continue
        for name, hashes in c_group.items():
            if not isinstance(hashes, list):
                errors.append(f"{group}/{name}: hashes must be a list")
                continue
            known = set(g_group.get(name, []))
            for value in hashes:
                if not isinstance(value, str) or len(value) != 64 or any(
                    c not in "0123456789abcdef" for c in value
                ):
                    errors.append(f"{group}/{name}: invalid hash {value!r}")
                elif value not in known:
                    errors.append(
                        f"{group}/{name}: hash {value[:12]} is not a tagged version"
                    )
            if strict and known != set(hashes):
                missing = sorted(known - set(hashes))
                errors.append(
                    f"{group}/{name}: manifest is stale ({len(missing)} tagged "
                    f"version(s) missing, e.g. {missing[0][:12] if missing else '?'})"
                )
    if strict:
        for group in GROUPS:
            for name, hashes in generated.get(group, {}).items():
                if name not in committed.get(group, {}):
                    errors.append(f"{group}/{name}: missing from manifest")
    return errors


def _write_manifest(manifest: dict, path: str = MANIFEST_PATH) -> None:
    payload = json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory, prefix=".builtin_manifest.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, path)
    except Exception:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check", action="store_true",
        help="validate the committed manifest instead of rewriting it",
    )
    parser.add_argument(
        "--strict", action="store_true",
        help="with --check, also require exact freshness against tag history",
    )
    args = parser.parse_args(argv)

    try:
        if args.check:
            committed = load_manifest()
            extra = {
                group: set(committed.get(group, {}).keys())
                for group in GROUPS
            }
            generated = build_manifest(extra)
            errors = _validate_committed(committed, generated, args.strict)
            if errors:
                for error in errors:
                    print(f"ERROR: {error}", file=sys.stderr)
                print(f"builtin manifest check FAILED ({len(errors)} error(s))", file=sys.stderr)
                return 1
            total = sum(len(v) for group in GROUPS for v in committed.get(group, {}).values())
            print(f"builtin manifest OK ({total} tagged version hash(es))")
            return 0

        manifest = build_manifest()
        _write_manifest(manifest)
        total = sum(len(v) for group in GROUPS for v in manifest.get(group, {}).values())
        print(f"wrote {MANIFEST_PATH} ({total} tagged version hash(es))")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"builtin manifest generation failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
