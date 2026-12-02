"""Built-in seeding regression tests (hash-based overwrite policy).

Runnable directly:
    python /src/testing/unit_tests/test_seed_builtins.py
"""

import hashlib
import json
import os
import shutil
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, SRC)

from utils import seed_builtins as seeder


class _Log:
    def __init__(self):
        self.events = []

    def _record(self, event, **kwargs):
        self.events.append((event, kwargs))

    def info(self, event, **kwargs):
        self._record(event, **kwargs)

    def warning(self, event, **kwargs):
        self._record(event, **kwargs)

    def error(self, event, **kwargs):
        self._record(event, **kwargs)

    def has(self, event):
        return any(name == event for name, _ in self.events)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _write(path: str, data: bytes) -> None:
    with open(path, "wb") as f:
        f.write(data)


def _read(path: str) -> bytes:
    with open(path, "rb") as f:
        return f.read()


def _case(source_data=b"v2", target_data=None, known=None):
    root = tempfile.mkdtemp(prefix="autokb-seed-")
    source_dir = os.path.join(root, "builtin")
    target_dir = os.path.join(root, "live")
    os.makedirs(source_dir)
    os.makedirs(target_dir)
    _write(os.path.join(source_dir, "Foo.py"), source_data)
    if target_data is not None:
        _write(os.path.join(target_dir, "Foo.py"), target_data)
    log = _Log()
    counts = seeder._seed_dir(target_dir, source_dir, known or {}, log)
    return root, target_dir, log, counts


def _cleanup(root: str) -> None:
    shutil.rmtree(root, ignore_errors=True)


def test_missing_target_seeded():
    root, target_dir, log, counts = _case()
    try:
        assert counts["copied"] == 1
        assert _read(os.path.join(target_dir, "Foo.py")) == b"v2"
        assert log.has("builtin_seeded")
    finally:
        _cleanup(root)


def test_identical_target_untouched():
    root, target_dir, log, counts = _case(source_data=b"v2", target_data=b"v2")
    try:
        assert counts["unchanged"] == 1
        assert counts["updated"] == 0
        assert _read(os.path.join(target_dir, "Foo.py")) == b"v2"
    finally:
        _cleanup(root)


def test_tagged_old_version_overwritten():
    root, target_dir, log, counts = _case(
        source_data=b"v2", target_data=b"v1",
        known={"Foo.py": [_sha(b"v1")]},
    )
    try:
        assert counts["updated"] == 1
        assert _read(os.path.join(target_dir, "Foo.py")) == b"v2"
        assert log.has("builtin_updated")
    finally:
        _cleanup(root)


def test_modified_target_preserved():
    root, target_dir, log, counts = _case(
        source_data=b"v2", target_data=b"my custom code",
        known={"Foo.py": [_sha(b"v1")]},
    )
    try:
        assert counts["skipped"] == 1
        assert counts["updated"] == 0
        assert _read(os.path.join(target_dir, "Foo.py")) == b"my custom code"
        assert log.has("builtin_skipped_user_modified")
    finally:
        _cleanup(root)


def test_unknown_file_preserved():
    root, target_dir, log, counts = _case(source_data=b"v2", target_data=b"v1", known={})
    try:
        assert counts["skipped"] == 1
        assert _read(os.path.join(target_dir, "Foo.py")) == b"v1"
    finally:
        _cleanup(root)


def test_missing_manifest_is_safe():
    root = tempfile.mkdtemp(prefix="autokb-seed-")
    try:
        log = _Log()
        manifest = seeder._load_manifest(log, os.path.join(root, "nope.json"))
        assert manifest == {}
        assert log.has("builtin_manifest_missing")
    finally:
        _cleanup(root)


def test_invalid_manifest_is_safe():
    root = tempfile.mkdtemp(prefix="autokb-seed-")
    try:
        path = os.path.join(root, "manifest.json")
        _write(path, b"{not json")
        log = _Log()
        assert seeder._load_manifest(log, path) == {}
        assert log.has("builtin_manifest_invalid")
    finally:
        _cleanup(root)


def test_manifest_lookup():
    root = tempfile.mkdtemp(prefix="autokb-seed-")
    try:
        path = os.path.join(root, "manifest.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"plugins": {"Foo.py": ["abc"]}, "sinks": {}}, f)
        manifest = seeder._load_manifest(_Log(), path)
        assert seeder._known_hashes(manifest.get("plugins", {}), "Foo.py") == {"abc"}
        assert seeder._known_hashes(manifest.get("plugins", {}), "Bar.py") == set()
        assert seeder._known_hashes({}, "Foo.py") == set()
    finally:
        _cleanup(root)


def test_non_py_and_hidden_files_ignored():
    root = tempfile.mkdtemp(prefix="autokb-seed-")
    source_dir = os.path.join(root, "builtin")
    target_dir = os.path.join(root, "live")
    os.makedirs(source_dir)
    os.makedirs(target_dir)
    _write(os.path.join(source_dir, "notes.txt"), b"x")
    _write(os.path.join(source_dir, ".hidden.py"), b"x")
    try:
        counts = seeder._seed_dir(target_dir, source_dir, {}, _Log())
        assert counts["copied"] == 0
        assert os.listdir(target_dir) == []
    finally:
        _cleanup(root)


def main():
    for fn in (
        test_missing_target_seeded,
        test_identical_target_untouched,
        test_tagged_old_version_overwritten,
        test_modified_target_preserved,
        test_unknown_file_preserved,
        test_missing_manifest_is_safe,
        test_invalid_manifest_is_safe,
        test_manifest_lookup,
        test_non_py_and_hidden_files_ignored,
    ):
        fn()
        print(f"  ok: {fn.__name__}")
    print("test_seed_builtins.py: ALL PASSED")


if __name__ == "__main__":
    main()
