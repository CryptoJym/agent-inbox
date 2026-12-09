"""Layer 2: Thin agent-inbox facade backed by M* hubd (HTTP + MCP stdio + CLI)."""

from .client import ClientError, InboxClient, RemoteHubError, TransportUnavailable
from .errors import HubError
from .service import HubService, enroll_agent, initialize_state
from .store import HubdFacadeStore

__all__ = [
    "ClientError",
    "HubError",
    "HubService",
    "HubdFacadeStore",
    "InboxClient",
    "RemoteHubError",
    "TransportUnavailable",
    "enroll_agent",
    "initialize_state",
]
