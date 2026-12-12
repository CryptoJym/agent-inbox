"""HTTP client with idempotent request IDs and honest failure handling.

Never reports an unconfirmed write as delivered. Read-only operations never journal to
the local outbox; mutations generate a stable `request_id` so retries deduplicate cleanly.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any
import urllib.error
import urllib.request
import uuid

READ_ONLY_OPERATIONS = frozenset(
    {
        "agents.list",
        "messages.list",
        "messages.get",
        "messages.authority_snapshot",
        "discoveries.search",
        "grants.list",
        "grants.get",
        "assignments.list",
        "assignments.get",
        "roles.list",
        "roles.get",
        "roles.checkpoint",
        "owner.snapshot",
        "authorize",
    }
)


class ClientError(Exception):
    def __init__(self, code: str, message: str, status: int | None = None, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details


class RemoteHubError(ClientError):
    """The inbox server answered with an explicit structured rejection (4xx/5xx)."""


class TransportUnavailable(ClientError):
    """The inbox server could not be reached or timed out before confirming."""


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise TransportUnavailable("redirect_forbidden", "Redirects are refused by agent-inbox client", status=code)


class Outbox:
    """Minimal local retry journal for mutations while a caller retries with the same request_id."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _load(self) -> dict[str, dict[str, Any]]:
        if not self.path.is_file():
            return {}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("entries"), dict):
                return data["entries"]
        except (OSError, ValueError):
            pass
        return {}

    def _save(self, entries: dict[str, dict[str, Any]]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + f".{os.getpid()}.tmp")
        tmp.write_text(json.dumps({"entries": entries}, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        os.replace(tmp, self.path)

    def put(self, request_id: str, operation: str, params: dict[str, Any]) -> None:
        entries = self._load()
        entries[request_id] = {"operation": operation, "params": params}
        self._save(entries)

    def remove(self, request_id: str) -> None:
        entries = self._load()
        if request_id in entries:
            entries.pop(request_id, None)
            self._save(entries)


class InboxClient:
    """Authenticated HTTP client for agent-inbox `/v1/call`."""

    def __init__(
        self,
        endpoint: str,
        credential_file: str | os.PathLike[str],
        *,
        config_path: Path | None = None,
        config: dict[str, Any] | None = None,
        timeout: float = 10.0,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.credential_file = Path(credential_file).expanduser().resolve()
        self.config_path = config_path
        self.config = dict(config or {})
        self.timeout = float(timeout)
        self.outbox = Outbox(self.credential_file.with_suffix(".outbox.json"))
        self._opener = urllib.request.build_opener(_NoRedirectHandler)

    @classmethod
    def from_config(cls, path: str | os.PathLike[str], *, timeout: float = 10.0) -> "InboxClient":
        cfg_path = Path(path).expanduser().resolve()
        try:
            cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ClientError("config_unavailable", f"Cannot read client config {cfg_path}: {exc}") from exc
        if not isinstance(cfg, dict):
            raise ClientError("invalid_config", "Client config must be an object")
        endpoint = str(cfg.get("endpoint") or "").strip()
        cred = str(cfg.get("credential_file") or "").strip()
        if not endpoint or not cred:
            raise ClientError("invalid_config", "Client config requires 'endpoint' and 'credential_file'")
        cred_path = Path(cred).expanduser()
        if not cred_path.is_absolute():
            cred_path = (cfg_path.parent / cred_path).resolve()
        return cls(endpoint, cred_path, config_path=cfg_path, config=cfg, timeout=timeout)

    def _read_token(self) -> str:
        try:
            data = json.loads(self.credential_file.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                raise ValueError("expected a credential object")
            if data.get("agent_id") and self.config.get("agent_id") and data["agent_id"] != self.config["agent_id"]:
                raise ClientError("credential_mismatch", "Credential identity differs from the enrolled client")
            tok = str(data.get("token") or "").strip()
            if not tok:
                raise ValueError("empty token")
            return tok
        except (OSError, ValueError) as exc:
            raise ClientError("credential_unavailable", f"Cannot read token from {self.credential_file}: {exc}") from exc

    def health(self) -> dict[str, Any]:
        req = urllib.request.Request(f"{self.endpoint}/health", method="GET")
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as exc:
            raise TransportUnavailable("hub_unavailable", f"Inbox health check failed: {exc}") from exc

    def call(
        self,
        operation: str,
        params: dict[str, Any],
        request_id: str | None = None,
        *,
        queue_on_transport_error: bool = False,
    ) -> dict[str, Any]:
        if not isinstance(operation, str) or not operation:
            raise ClientError("invalid_request", "operation is required")
        if not isinstance(params, dict):
            raise ClientError("invalid_params", "params must be a JSON object")
        is_read = operation in READ_ONLY_OPERATIONS
        req_id = request_id or (None if is_read else f"req_{uuid.uuid4().hex[:16]}")
        payload = {"operation": operation, "params": params}
        if req_id:
            payload["request_id"] = req_id

        token = self._read_token()
        raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            f"{self.endpoint}/v1/call",
            data=raw,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Authorization": f"Bearer {token}",
            },
            method="POST",
        )
        try:
            with self._opener.open(req, timeout=self.timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                raw_err = exc.read().decode("utf-8", errors="replace")
            finally:
                exc.close()
            try:
                err_obj = json.loads(raw_err).get("error") or {}
            except Exception:
                err_obj = {}
            code = str(err_obj.get("code") or f"http_{exc.code}")
            msg = str(err_obj.get("message") or raw_err or f"HTTP {exc.code}")
            details = err_obj.get("details") if isinstance(err_obj.get("details"), dict) else None
            # The facade may have committed to the spine before losing the reply.
            # Preserve the same request ID across CLI attempts just as for a timeout.
            if not is_read and queue_on_transport_error and req_id and exc.code >= 500:
                self.outbox.put(req_id, operation, params)
                return {"queued": True, "request_id": req_id, "operation": operation, "error": msg}
            if req_id and not is_read and exc.code < 500:
                self.outbox.remove(req_id)
            raise RemoteHubError(code, msg, status=exc.code, details=details) from exc
        except Exception as exc:
            if not is_read and queue_on_transport_error and req_id:
                self.outbox.put(req_id, operation, params)
                return {"queued": True, "request_id": req_id, "operation": operation, "error": str(exc)}
            raise TransportUnavailable("hub_unavailable", f"Inbox transport unavailable: {exc}") from exc

        if not isinstance(data, dict) or not data.get("ok"):
            err = (data or {}).get("error") if isinstance(data, dict) else {}
            raise RemoteHubError(
                str((err or {}).get("code") or "request_failed"),
                str((err or {}).get("message") or "Inbox request failed"),
                status=(err or {}).get("status"),
                details=(err or {}).get("details"),
            )
        if req_id and not is_read:
            self.outbox.remove(req_id)
        return data.get("result") or {}
