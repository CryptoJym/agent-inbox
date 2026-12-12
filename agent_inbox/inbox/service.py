"""Authenticated HTTP transport for the agent-inbox thin facade.

Binds loopback (`127.0.0.1`) and optionally an explicit private/Tailscale IPv4 address.
Refuses wildcard binds (`0.0.0.0`, `::`, `*`) so the inbox never accidentally exposes on LAN/WAN.
"""

from __future__ import annotations

from collections.abc import Mapping
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import time
from typing import Any
from urllib.parse import urlparse

from .auth import (
    CredentialStore,
    DEFAULT_CREDENTIALS_NAME,
    DEFAULT_ENDPOINT,
    DEFAULT_HUBD_URL,
    DEFAULT_OWNER_ACTOR,
    DEFAULT_PORT,
    InMemoryCredentialStore,
    enroll_agent,
    initialize_state,
    load_service_config,
    service_config_path,
    utc_now,
)
from .errors import HubError
from .store import HubdFacadeStore

MAX_REQUEST_BYTES = 128 * 1024


class _InboxHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, host: str, port: int, service: "HubService") -> None:
        self.service = service
        super().__init__((host, port), _InboxHandler)


class _InboxHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, payload: Mapping[str, Any]) -> None:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(raw)

    def _bearer(self) -> str | None:
        hdr = self.headers.get("Authorization", "")
        if hdr.startswith("Bearer "):
            return hdr[7:].strip() or None
        return None

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path == "/health":
            svc: HubService = self.server.service  # type: ignore[attr-defined]
            return self._send_json(
                200,
                {
                    "status": "ok",
                    "service": "agent-inbox",
                    "version": 1,
                    "backend": f"hubd:{svc.store.hubd_url}",
                    "projection": svc.store.projection_status(),
                    "generated_at": utc_now(),
                    "uptime_seconds": round(time.monotonic() - svc.started_at, 1),
                },
            )
        return self._send_json(404, {"ok": False, "error": {"code": "not_found", "message": f"Unknown path: {path}"}})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        if path != "/v1/call":
            return self._send_json(404, {"ok": False, "error": {"code": "not_found", "message": f"Unknown path: {path}"}})
        svc: HubService = self.server.service  # type: ignore[attr-defined]
        token = self._bearer()
        actor = svc.authenticate(token or "")
        if not actor:
            return self._send_json(
                401,
                {"ok": False, "error": {"code": "unauthorized", "message": "Valid Bearer token is required"}},
            )
        try:
            length = int(self.headers.get("Content-Length", "0") or "0")
        except ValueError:
            return self._send_json(400, {"ok": False, "error": {"code": "invalid_request", "message": "Invalid Content-Length"}})
        if length < 0 or length > MAX_REQUEST_BYTES:
            return self._send_json(
                413,
                {"ok": False, "error": {"code": "payload_too_large", "message": f"Request exceeds {MAX_REQUEST_BYTES} bytes"}},
            )
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            envelope = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return self._send_json(400, {"ok": False, "error": {"code": "invalid_json", "message": "Request body must be valid JSON"}})
        if not isinstance(envelope, dict):
            return self._send_json(400, {"ok": False, "error": {"code": "invalid_request", "message": "JSON object required"}})

        operation = envelope.get("operation")
        params = envelope.get("params", {})
        request_id = envelope.get("request_id")
        try:
            result = svc.store.call(actor, operation, params, request_id)
            return self._send_json(200, {"ok": True, "result": result, "request_id": request_id})
        except HubError as exc:
            return self._send_json(exc.status, {"ok": False, "error": exc.to_dict(), "request_id": request_id})
        except Exception:
            return self._send_json(
                500,
                {"ok": False, "error": {"code": "internal_error", "message": "Internal service error"}, "request_id": request_id},
            )


class HubService:
    """Thin authenticated HTTP facade backed by `HubdFacadeStore`."""

    def __init__(
        self,
        *,
        state_dir: str | os.PathLike[str] | None = None,
        store: HubdFacadeStore | None = None,
        credentials: CredentialStore | InMemoryCredentialStore | Mapping[str, str] | None = None,
        hubd_url: str | None = None,
    ) -> None:
        self.state_dir = Path(state_dir).expanduser().resolve() if state_dir is not None else None
        self.config: dict[str, Any] = {}
        if self.state_dir is not None:
            cfg_path = service_config_path(self.state_dir)
            if cfg_path.is_file():
                self.config = load_service_config(cfg_path)
            if store is None:
                resolved_hubd = hubd_url or os.environ.get("INBOX_HUBD_URL") or self.config.get("hubd_url") or DEFAULT_HUBD_URL
                store = HubdFacadeStore(
                    hubd_url=str(resolved_hubd),
                    state_dir=self.state_dir,
                    owner_actor=str(self.config.get("owner_actor") or DEFAULT_OWNER_ACTOR),
                )
            if credentials is None:
                cred_path = self.config.get("credentials_path") or (self.state_dir / DEFAULT_CREDENTIALS_NAME)
                credentials = CredentialStore(cred_path)
        if isinstance(credentials, Mapping):
            credentials = InMemoryCredentialStore(credentials)
        if store is None:
            raise HubError("core_unavailable", "A HubdFacadeStore is required", 503)
        if credentials is None:
            raise HubError("credentials_unavailable", "A CredentialStore is required", 503)
        self.store = store
        self.credentials = credentials
        self.owner_actor = str(self.config.get("owner_actor") or DEFAULT_OWNER_ACTOR)
        self.started_at = time.monotonic()

    def authenticate(self, token: str) -> str | None:
        return self.credentials.authenticate(token)

    def make_server(self, host: str = "127.0.0.1", port: int = DEFAULT_PORT) -> _InboxHTTPServer:
        if host.strip() in {"0.0.0.0", "::", "*"}:
            raise HubError("invalid_host", "Wildcard bind 0.0.0.0/:: is forbidden; bind 127.0.0.1 and/or explicit private IP.", 400)
        return _InboxHTTPServer(host, port, self)

    def close(self) -> None:
        self.store.close()


__all__ = [
    "DEFAULT_ENDPOINT",
    "DEFAULT_HUBD_URL",
    "DEFAULT_OWNER_ACTOR",
    "DEFAULT_PORT",
    "HubService",
    "MAX_REQUEST_BYTES",
    "enroll_agent",
    "initialize_state",
    "load_service_config",
]
