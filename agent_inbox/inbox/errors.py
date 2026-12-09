"""Structured error types for the agent-inbox transport and store."""

from __future__ import annotations

from typing import Any


class HubError(Exception):
    """Error raised by the inbox facade or HTTP service with a stable machine code and HTTP status."""

    def __init__(
        self,
        code: str,
        message: str,
        status: int = 400,
        *,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = int(status)
        self.details = dict(details) if details else None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "status": self.status,
        }
        if self.details:
            out["details"] = self.details
        return out
