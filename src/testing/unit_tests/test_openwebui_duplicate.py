"""OpenWebUI sink regression tests (deferred confirmation + duplicates).

Runnable directly:
    python /src/testing/unit_tests/test_openwebui_duplicate.py
"""

import os
import sys
import types

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, SRC)

try:
    import requests  # noqa: F401
except ImportError:
    requests_stub = types.ModuleType("requests")

    class RequestException(Exception):
        pass

    class HTTPError(RequestException):
        pass

    class Response:
        status_code = 200
        text = ""
        headers = {}

        def json(self):
            return {}

    requests_stub.RequestException = RequestException
    requests_stub.HTTPError = HTTPError
    requests_stub.Response = Response
    requests_stub.get = lambda *args, **kwargs: None
    requests_stub.post = lambda *args, **kwargs: None
    requests_stub.delete = lambda *args, **kwargs: None
    sys.modules["requests"] = requests_stub

import builtin_sinks.openWebUISink as owui_module
from builtin_sinks.openWebUISink import OpenWebUISink
from utils.misc_utils import SinkDuplicateContent


class _FakeDB:
    def __init__(self, refs=0):
        self.refs = refs
        self.deleted = []

    def count_remote_datafile_references(self, remote_id, **kwargs):
        return self.refs


class _Target:
    id = "target-1"
    service_id = "svc-1"
    name = "DevTarget"
    api_url = "http://openwebui"
    api_key = "key"
    remote_target_id = "kb-1"
    target_extra_params = {}
    include_path_in_filename = False
    access_level = "PRIVATE"
    schedule_start = None
    schedule_end = None


class _Resp:
    def __init__(self, status_code=200, payload=None, text=""):
        self.status_code = status_code
        self._payload = payload or {}
        self.text = text

    def json(self):
        return self._payload


def _sink(db=None, refs=0):
    sink = OpenWebUISink(_Target(), db or _FakeDB(refs))
    sink._log = types.SimpleNamespace(
        info=lambda *a, **k: None,
        warning=lambda *a, **k: None,
        error=lambda *a, **k: None,
    )
    return sink


def test_find_owner_matches_hash():
    sink = _sink()
    sink._content_hash = lambda file_id: "hash-1"
    sink._kb_files = lambda kb: [
        {"id": "new-file", "hash": "hash-1"},
        {"id": "owner-file", "hash": "hash-1"},
    ]
    owner, content_hash = sink._find_duplicate_owner("new-file")
    assert owner == "owner-file"
    assert content_hash == "hash-1"


def test_add_uploads_with_knowledge_id():
    sink = _sink()
    calls = []

    def _upload(path, knowledge_id=None):
        calls.append((path, knowledge_id))
        return "new-file"

    sink._upload_file = _upload
    assert sink.add_datafile("/tmp/doc.md") == "new-file"
    assert calls == [("/tmp/doc.md", "kb-1")]


def test_poll_completed():
    sink = _sink()
    original = owui_module.requests
    owui_module.requests = types.SimpleNamespace(
        get=lambda *a, **k: _Resp(payload={"data": {"status": "completed"}})
    )
    try:
        assert sink.poll_datafile("file-1") == ("completed", None)
    finally:
        owui_module.requests = original


def test_poll_failed_carries_error():
    sink = _sink()
    original = owui_module.requests
    owui_module.requests = types.SimpleNamespace(
        get=lambda *a, **k: _Resp(payload={
            "data": {
                "status": "failed",
                "error": "Duplicate content detected. Please provide unique content to proceed.",
            }
        })
    )
    try:
        state, error = sink.poll_datafile("file-1")
        assert state == "failed"
        assert "Duplicate content detected" in error
    finally:
        owui_module.requests = original


def test_poll_pending():
    sink = _sink()
    original = owui_module.requests
    owui_module.requests = types.SimpleNamespace(
        get=lambda *a, **k: _Resp(payload={"data": {"status": "processing"}})
    )
    try:
        assert sink.poll_datafile("file-1") == ("pending", None)
    finally:
        owui_module.requests = original


def test_poll_missing_on_404():
    sink = _sink()
    original = owui_module.requests
    owui_module.requests = types.SimpleNamespace(
        get=lambda *a, **k: _Resp(status_code=404)
    )
    try:
        assert sink.poll_datafile("file-1") == ("missing", None)
    finally:
        owui_module.requests = original


def test_recover_duplicate_returns_owner():
    sink = _sink()
    sink._find_duplicate_owner = lambda fid: ("owner-file", "hash-1")
    assert sink.recover_duplicate("/tmp/doc.md", "new-file") == "owner-file"


def test_recover_duplicate_raises_when_orphan():
    sink = _sink()
    sink._find_duplicate_owner = lambda fid: (None, "orphan-hash")
    try:
        sink.recover_duplicate("/tmp/doc.md", "new-file")
    except SinkDuplicateContent as exc:
        assert exc.reason == "orphan_vectors"
        assert exc.content_hash == "orphan-hash"
        return
    raise AssertionError("expected SinkDuplicateContent")


def main():
    for fn in (
        test_find_owner_matches_hash,
        test_add_uploads_with_knowledge_id,
        test_poll_completed,
        test_poll_failed_carries_error,
        test_poll_pending,
        test_poll_missing_on_404,
        test_recover_duplicate_returns_owner,
        test_recover_duplicate_raises_when_orphan,
    ):
        fn()
        print(f"  ok: {fn.__name__}")
    print("test_openwebui_duplicate.py: ALL PASSED")


if __name__ == "__main__":
    main()
