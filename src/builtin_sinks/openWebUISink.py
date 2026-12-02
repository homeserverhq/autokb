"""OpenWebUI Sink service — syncs files to an Open WebUI Knowledge Base.

Implements the six abstract ``BaseSink`` methods against the Open WebUI
REST API (``{api_url}/api/v1``). The upload/link lifecycle mirrors the legacy
``owui_sync`` flow:

  * A Knowledge Base (``AutoKB_{target}``) is the remote target.
  * Files are uploaded to the global file repository with the knowledge base
    id in the upload metadata, so OpenWebUI links and indexes them itself after
    extraction. That happens in the background and can take many minutes for
    large PDFs, so the sink never waits: it records the upload as PENDING and
    the recon engine confirms it on a later pass via ``poll_datafile``.
  * Updates replace the old version (delete, then upload the new one, since
    OpenWebUI links uploads itself). Deletes are idempotent (404 == success).
"""

import hashlib
import json
import os

import requests

from utils.misc_utils import (
    SinkDuplicateContent,
    get_logger,
    guess_content_type,
    sanitize_name,
)
from utils.sink_base import BaseSink


class OpenWebUISink(BaseSink):
    metadata = {
        "name": "openWebUISink",
        "display_name": "Open WebUI Knowledge Base",
        "description": (
            "Synchronizes AutoKB output files into an Open WebUI Knowledge "
            "Base. Each Data Target creates its own knowledge base "
            "(AutoKB_{target}); data files are uploaded to the file "
            "repository and OpenWebUI links, extracts and indexes them in the "
            "background. Updates replace the previous version."
        ),
    }
    default_api_url = "http://openwebui-app:8080"
    api_key_env_var = "OPENWEBUI_API_KEY"
    # OpenWebUI keeps every uploaded file in ONE global file repo and links it
    # into per-target knowledge bases, so a file can be referenced by several
    # targets at once. Removal must never delete a still-shared file.
    shared_file_store = True
    # OpenWebUI extracts/indexes uploads in the background. The sink records a
    # PENDING row and confirms it on a later recon pass instead of blocking.
    deferred_confirmation = True

    def __init__(self, target_row, db):
        super().__init__(target_row, db)
        self.api_url = (self.api_url or self.default_api_url).rstrip("/")
        self.api_key = self.api_key or (os.environ.get(self.api_key_env_var, "") if self.api_key_env_var else "")
        self._api_root = self.api_url + "/api/v1"
        # Short timeout for metadata/list/delete calls; uploads can legitimately
        # take longer for large documents.
        self._timeout = 60
        self._operation_timeout = 300
        self._log = get_logger("openWebUISink")

    # ---- HTTP helpers ----

    def _headers(self):
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Accept": "application/json",
        }

    def _url(self, endpoint: str) -> str:
        return f"{self._api_root}/{endpoint.lstrip('/')}"

    def _check(self, resp: requests.Response, action: str) -> None:
        if resp.status_code >= 400:
            body = resp.text[:500]
            raise RuntimeError(f"openWebUI {action} failed: HTTP {resp.status_code}: {body}")

    def _kb_name(self) -> str:
        return f"AutoKB_{self.name}"

    def _remote_file_name(self, path: str) -> str:
        return self.remote_file_name(path)

    def _paginated_get(self, endpoint: str):
        items = []
        page = 1
        while True:
            self._check_cancel()
            resp = requests.get(
                self._url(endpoint),
                params={"page": page},
                headers=self._headers(),
                timeout=self._timeout,
            )
            self._check(resp, f"list {endpoint}")
            data = resp.json()
            batch = data.get("items") if isinstance(data, dict) else data
            if not batch:
                break
            items.extend(batch)
            page += 1
        return items

    def _upload_file(self, path: str, knowledge_id: str = None) -> str:
        """Upload *path* to the global file repo and return its id.

        When *knowledge_id* is given, OpenWebUI links and indexes the file into
        that knowledge base itself, in the background, once extraction finishes.
        This returns immediately; completion is tracked via ``poll_datafile``.
        """
        self._check_cancel()
        fname = self._remote_file_name(path)
        data = {"metadata": json.dumps({"knowledge_id": knowledge_id})} if knowledge_id else None
        with open(path, "rb") as f:
            files = {"file": (fname, f, guess_content_type(path))}
            resp = requests.post(
                self._url("files/"),
                headers=self._headers(),
                files=files,
                data=data,
                timeout=self._operation_timeout,
            )
        self._check(resp, "upload file")
        file_id = resp.json().get("id")
        if not file_id:
            raise RuntimeError("openWebUI upload returned no file id")
        return file_id

    def _delete_file(self, file_id: str) -> None:
        self._check_cancel()
        resp = requests.delete(
            self._url(f"files/{file_id}"),
            headers=self._headers(),
            timeout=self._timeout,
        )
        if resp.status_code == 404:
            return  # already gone → idempotent
        self._check(resp, f"delete file {file_id}")

    def _delete_kb(self, kb_id: str) -> None:
        resp = requests.delete(
            self._url(f"knowledge/{kb_id}/delete"),
            headers=self._headers(),
            timeout=self._timeout,
        )
        if resp.status_code == 404:
            return
        self._check(resp, f"delete KB {kb_id}")

    def _kb_files(self, kb_id: str):
        return self._paginated_get(f"knowledge/{kb_id}/files")

    def _content_hash(self, file_id: str) -> str:
        """Content hash of a processed file, computed exactly like OpenWebUI's
        ``calculate_sha256_string`` (sha256 of the extracted UTF-8 text). The
        dedup logic stores this hash in ``metadata.hash`` / ``file.hash``, so a
        match against the KB file listing identifies the file holding the same
        content under a different id.
        """
        resp = requests.get(
            self._url(f"files/{file_id}/data/content"),
            headers=self._headers(),
            timeout=self._timeout,
        )
        self._check(resp, f"get content for {file_id}")
        payload = resp.json() if isinstance(resp.json(), dict) else {}
        content = payload.get("content", "")
        if not isinstance(content, str) or not content:
            raise RuntimeError(f"openWebUI file {file_id} has no retrievable content")
        return hashlib.sha256(content.encode("utf-8")).hexdigest()

    def _find_duplicate_owner(self, new_file_id: str):
        """Return ``(owner_id, content_hash)`` for a duplicate rejection.

        ``owner_id`` is the currently linked file that owns the same content,
        or ``None`` when the content hash is held only by state we cannot see
        (e.g. orphaned OpenWebUI vectors). Lookup errors propagate so the
        caller can treat them as transient rather than permanently blocked.
        """
        content_hash = self._content_hash(new_file_id)
        kb_files = self._kb_files(self.remote_target_id)
        for f in kb_files:
            if f.get("id") != new_file_id and f.get("hash") == content_hash:
                return f.get("id"), content_hash
        self._log.error(
            "sink_duplicate_unrecoverable",
            target_id=self.target_id,
            file_id=new_file_id,
            content_hash=content_hash,
            kb_files=len(kb_files),
            reason="no_linked_owner",
        )
        return None, content_hash

    def _create_kb(self, name: str) -> str:
        payload = {"name": name, "description": f"AutoKB sync: {name}"}
        if self.access_level == "PUBLIC":
            payload["access_grants"] = [
                {"principal_type": "user", "principal_id": "*", "permission": "read"}
            ]
        resp = requests.post(
            self._url("knowledge/create"),
            headers=self._headers(),
            json=payload,
            timeout=self._timeout,
        )
        self._check(resp, "create KB")
        return resp.json().get("id")

    # ---- abstract methods ----

    def add_datafile(self, path: str) -> str:
        """Upload *path* and let OpenWebUI link it into the KB itself.

        The KB id travels in the upload metadata, so extraction, linking and
        indexing all happen in OpenWebUI's background task. The upload returns
        immediately; ``poll_datafile`` reports when it is actually done.
        """
        return self._upload_file(path, self.remote_target_id)

    def update_datafile(self, remote_datafile_id: str, path: str,
                        previous_hash: str = None, new_hash: str = None,
                        datafile_id: str = None) -> str:
        """Upload a new version of *path* and return its id.

        Deferred-confirmation sinks replace through ``BaseSink`` (which removes
        the old version first, because OpenWebUI's duplicate check would
        otherwise reject the new upload). This direct path is only a plain
        re-upload for callers that have already handled the old version.
        """
        return self._upload_file(path, self.remote_target_id)

    def remove_datafile(self, remote_datafile_id: str) -> None:
        self._delete_file(remote_datafile_id)

    # ---- deferred confirmation hooks ----

    def poll_datafile(self, remote_datafile_id: str):
        """Return ``(state, error)`` for a background upload.

        ``GET /files/{id}`` carries both the processing ``status`` and, on
        failure, the error text in ``data.error`` (the ``/process/status``
        endpoint only reports the status).
        """
        self._check_cancel()
        resp = requests.get(
            self._url(f"files/{remote_datafile_id}"),
            headers=self._headers(),
            timeout=self._timeout,
        )
        if resp.status_code == 404:
            return "missing", None
        self._check(resp, f"get file {remote_datafile_id}")
        payload = resp.json() if isinstance(resp.json(), dict) else {}
        data = payload.get("data") or {}
        status = data.get("status") if isinstance(data, dict) else None
        error = data.get("error") if isinstance(data, dict) else None
        error = error or payload.get("error") or ""
        if status == "completed":
            return "completed", None
        if status == "failed":
            return "failed", error or "remote processing failed"
        return "pending", None

    def recover_duplicate(self, path: str, remote_datafile_id: str) -> str:
        """Return the linked file that already owns this content.

        Called when OpenWebUI fails the background job with its duplicate-content
        error. The fresh upload was never linked, so it can be discarded by the
        caller once the owner is known.
        """
        owner_id, content_hash = self._find_duplicate_owner(remote_datafile_id)
        if owner_id:
            self._log.info(
                "sink_duplicate_reused",
                target_id=self.target_id,
                file_id=remote_datafile_id,
                owner_id=owner_id,
                content_hash=content_hash,
            )
            return owner_id
        raise SinkDuplicateContent(
            path=path,
            file_id=remote_datafile_id,
            content_hash=content_hash,
            reason="orphan_vectors",
        )

    def remote_datafile_exists(self, remote_datafile_id: str):
        """Whether *remote_datafile_id* is already linked in this KB."""
        self._check_cancel()
        return any(
            f.get("id") == remote_datafile_id
            for f in self._kb_files(self.remote_target_id)
        )

    def add_target(self) -> str:
        kb_id = self._create_kb(self._kb_name())
        if not kb_id:
            raise RuntimeError("openWebUI create KB returned no id")
        return kb_id

    def remove_target(self) -> None:
        kb_id = self.remote_target_id
        if not kb_id:
            return
        for f in self._kb_files(kb_id):
            if f.get("id"):
                self._delete_file(f["id"])
        self._delete_kb(kb_id)

    def clear_target(self) -> None:
        kb_id = self.remote_target_id
        if not kb_id:
            return
        for f in self._kb_files(kb_id):
            if f.get("id"):
                self._delete_file(f["id"])


__all__ = ["OpenWebUISink"]
