"""Choose an enrolled connection from host-supplied MCP transport metadata."""

from __future__ import annotations

import json
from pathlib import Path

from .client import ClientError, InboxClient


class ThreadClients:
    """A single local stdio process serving several explicitly enrolled threads.

    The launcher owns the map. This transport convention requires a trusted
    host that controls params._meta independently of tool arguments.
    """

    def __init__(self, path: str | Path):
        path = Path(path).expanduser().resolve()
        data = json.loads(path.read_bytes())
        if not isinstance(data, dict) or data.get("schema") != "inbox-thread-bindings/v1":
            raise ClientError("invalid_config", "Expected inbox-thread-bindings/v1")
        threads = data.get("threads")
        if not isinstance(threads, dict) or not threads:
            raise ClientError("invalid_config", "Thread bindings require a nonempty threads object")
        self.clients: dict[str, InboxClient] = {}
        agents = set()
        credentials = set()
        for thread_id, filename in threads.items():
            if not thread_id.strip() or not isinstance(filename, str) or not filename.strip():
                raise ClientError("invalid_config", "Each thread needs an enrolled client config")
            client = InboxClient.from_config(path.parent / Path(filename).expanduser())
            actor = client.config.get("agent_id")
            if (
                not isinstance(actor, str)
                or not actor
                or actor in agents
                or client.credential_file in credentials
            ):
                raise ClientError("invalid_config", "Each thread needs its own enrolled identity")
            agents.add(actor)
            credentials.add(client.credential_file)
            self.clients[thread_id] = client

    def for_call(self, metadata: object) -> InboxClient:
        key = metadata.get("threadId") if isinstance(metadata, dict) else None
        if not isinstance(key, str) or key not in self.clients:
            raise ClientError("thread_unbound", "No enrolled connection for this host thread")
        return self.clients[key]
