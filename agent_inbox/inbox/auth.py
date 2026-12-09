"""Token authentication, enrollment, and atomic state initialization for agent-inbox.

Raw bearer tokens are written only to the caller's 0600 credential file. The hub's own
registry stores SHA-256 digests (`token_hash`) and compares them in constant time.
"""

from __future__ import annotations

from collections.abc import Mapping
import datetime as dt
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
from typing import Any

from .errors import HubError

DEFAULT_ENDPOINT = "http://127.0.0.1:8795"
DEFAULT_HUBD_URL = "http://127.0.0.1:7701"
DEFAULT_PORT = 8795
DEFAULT_OWNER_ACTOR = "owner"
DEFAULT_CREDENTIALS_NAME = "credentials.json"
DEFAULT_CONFIG_NAME = "service.config.json"

_PRINCIPAL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}$")


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def credential_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def validate_principal(principal: str) -> str:
    if not isinstance(principal, str) or not _PRINCIPAL_RE.match(principal.strip()):
        raise HubError("invalid_principal", "Principal name contains unsupported characters", 400)
    return principal.strip()


def atomic_write_json(path: Path, payload: Mapping[str, Any], *, mode: int = 0o600) -> None:
    path = Path(path).expanduser()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
    raw = (json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def load_json_file(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise HubError("config_unavailable", f"Unable to read JSON file {path}: {exc}", 503) from exc
    if not isinstance(data, dict):
        raise HubError("invalid_config", f"Expected JSON object in {path}", 400)
    return data


class CredentialStore:
    """File-backed SHA-256 credential store with advisory file locking."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path).expanduser()

    def _lock_path(self) -> Path:
        return self.path.with_suffix(self.path.suffix + ".lock")

    def _read_locked(self) -> dict[str, Any]:
        if not self.path.is_file():
            return {"version": 1, "credentials": {}}
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("credentials"), dict):
                return data
        except (OSError, ValueError):
            pass
        return {"version": 1, "credentials": {}}

    def register(self, principal: str, token: str | None = None, *, metadata: dict[str, Any] | None = None) -> tuple[str, dict[str, Any]]:
        principal = validate_principal(principal)
        raw_token = token or f"ibx_{secrets.token_urlsafe(32)}"
        digest = credential_digest(raw_token)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_file = self._lock_path()
        with open(lock_file, "a+", encoding="utf-8") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                data = self._read_locked()
                record = {
                    "principal": principal,
                    "token_hash": digest,
                    "issued_at": utc_now(),
                    "revoked_at": None,
                    "metadata": dict(metadata or {}),
                }
                data["credentials"][principal] = record
                atomic_write_json(self.path, data, mode=0o600)
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
        return raw_token, record

    def revoke(self, principal: str) -> bool:
        principal = validate_principal(principal)
        if not self.path.is_file():
            return False
        lock_file = self._lock_path()
        with open(lock_file, "a+", encoding="utf-8") as lf:
            fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
            try:
                data = self._read_locked()
                rec = data["credentials"].get(principal)
                if not rec:
                    return False
                rec["revoked_at"] = utc_now()
                atomic_write_json(self.path, data, mode=0o600)
                return True
            finally:
                fcntl.flock(lf.fileno(), fcntl.LOCK_UN)

    def authenticate(self, token: str) -> str | None:
        if not isinstance(token, str) or not token.strip():
            return None
        digest = credential_digest(token.strip())
        data = self._read_locked()
        for principal, rec in data.get("credentials", {}).items():
            if not isinstance(rec, dict) or rec.get("revoked_at"):
                continue
            stored = str(rec.get("token_hash") or "")
            if stored and hmac.compare_digest(stored, digest):
                return str(rec.get("principal") or principal)
        return None

    def list_principals(self) -> list[dict[str, Any]]:
        data = self._read_locked()
        out = []
        for principal, rec in sorted(data.get("credentials", {}).items()):
            if isinstance(rec, dict):
                out.append({
                    "principal": principal,
                    "issued_at": rec.get("issued_at"),
                    "revoked_at": rec.get("revoked_at"),
                    "metadata": rec.get("metadata") or {},
                })
        return out


class InMemoryCredentialStore:
    """In-memory credential store for unit tests."""

    def __init__(self, tokens: Mapping[str, str]) -> None:
        self._by_digest: dict[str, str] = {
            credential_digest(tok): validate_principal(principal)
            for principal, tok in tokens.items()
        }

    def authenticate(self, token: str) -> str | None:
        if not isinstance(token, str) or not token.strip():
            return None
        digest = credential_digest(token.strip())
        for stored, principal in self._by_digest.items():
            if hmac.compare_digest(stored, digest):
                return principal
        return None


def service_config_path(state_dir: str | os.PathLike[str]) -> Path:
    return Path(state_dir).expanduser() / DEFAULT_CONFIG_NAME


def load_service_config(path: str | os.PathLike[str]) -> dict[str, Any]:
    p = Path(path).expanduser()
    if p.is_dir():
        p = p / DEFAULT_CONFIG_NAME
    return load_json_file(p)


def initialize_state(
    state_dir: str | os.PathLike[str],
    *,
    owner_actor: str = DEFAULT_OWNER_ACTOR,
    endpoint: str = DEFAULT_ENDPOINT,
    hubd_url: str = DEFAULT_HUBD_URL,
) -> dict[str, Any]:
    """Initialize a fresh agent-inbox state directory and issue the owner credential."""
    root = Path(state_dir).expanduser().resolve()
    root.mkdir(parents=True, exist_ok=True)
    owner_actor = validate_principal(owner_actor)
    creds_path = root / DEFAULT_CREDENTIALS_NAME
    cfg_path = root / DEFAULT_CONFIG_NAME

    cfg = {
        "version": 1,
        "state_dir": str(root),
        "owner_actor": owner_actor,
        "endpoint": endpoint.rstrip("/"),
        "hubd_url": hubd_url.rstrip("/"),
        "credentials_path": str(creds_path),
        "initialized_at": utc_now(),
    }
    atomic_write_json(cfg_path, cfg, mode=0o600)

    store = CredentialStore(creds_path)
    owner_token, _ = store.register(owner_actor, metadata={"role": "owner"})
    owner_cred_file = root / f"{owner_actor}.credential.json"
    owner_cfg_file = root / f"{owner_actor}.credential.config.json"
    atomic_write_json(owner_cred_file, {"agent_id": owner_actor, "token": owner_token}, mode=0o600)
    atomic_write_json(
        owner_cfg_file,
        {
            "agent_id": owner_actor,
            "endpoint": cfg["endpoint"],
            "credential_file": str(owner_cred_file),
        },
        mode=0o600,
    )
    return {
        "state_dir": str(root),
        "config_path": str(cfg_path),
        "owner_actor": owner_actor,
        "owner_config": str(owner_cfg_file),
        "endpoint": cfg["endpoint"],
        "hubd_url": cfg["hubd_url"],
    }


def enroll_agent(
    state_dir: str | os.PathLike[str],
    agent_id: str,
    runtime: str,
    machine: str,
    credential_file: str | os.PathLike[str],
    *,
    display_name: str | None = None,
    capabilities: list[str] | None = None,
    endpoint: str | None = None,
) -> dict[str, Any]:
    """Enroll an agent principal and write its 0600 credential + client config files."""
    root = Path(state_dir).expanduser().resolve()
    cfg = load_service_config(root)
    agent_id = validate_principal(agent_id)
    creds = CredentialStore(cfg.get("credentials_path") or (root / DEFAULT_CREDENTIALS_NAME))
    token, _ = creds.register(
        agent_id,
        metadata={
            "runtime": runtime,
            "machine": machine,
            "display_name": display_name or agent_id,
            "capabilities": list(capabilities or []),
        },
    )
    cred_path = Path(credential_file).expanduser().resolve()
    config_path = cred_path.with_suffix(".config.json") if cred_path.suffix == ".json" else Path(str(cred_path) + ".config.json")
    resolved_endpoint = (endpoint or cfg.get("endpoint") or DEFAULT_ENDPOINT).rstrip("/")
    atomic_write_json(
        cred_path,
        {
            "agent_id": agent_id,
            "token": token,
            "runtime": runtime,
            "machine": machine,
        },
        mode=0o600,
    )
    atomic_write_json(
        config_path,
        {
            "agent_id": agent_id,
            "runtime": runtime,
            "machine": machine,
            "display_name": display_name or agent_id,
            "endpoint": resolved_endpoint,
            "credential_file": str(cred_path),
        },
        mode=0o600,
    )
    return {
        "agent_id": agent_id,
        "runtime": runtime,
        "machine": machine,
        "credential_file": str(cred_path),
        "client_config": str(config_path),
        "endpoint": resolved_endpoint,
    }
