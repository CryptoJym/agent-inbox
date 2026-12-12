#!/usr/bin/env python3
"""Unified CLI for agent-inbox: init, enroll, serve, call, and MCP stdio.

One-shot `call` never reports an unconfirmed write as delivered: on transport outage it
retries the same `request_id` after 1, 2, and 4 seconds, then removes its outbox entry,
prints a structured `unconfirmed` JSON payload with the `request_id`, and exits 75 (EX_TEMPFAIL).
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import json
from pathlib import Path
import signal
import sys
import threading
import time
from typing import Any

from .auth import DEFAULT_ENDPOINT, DEFAULT_HUBD_URL, DEFAULT_OWNER_ACTOR, DEFAULT_PORT
from .client import ClientError, InboxClient
from .errors import HubError
from .mcp_server import run_stdio
from .procedures import ProcedureWatch
from .thread_clients import ThreadClients
from .service import HubService, enroll_agent, initialize_state

CALL_RETRY_DELAYS = (1, 2, 4)
EX_TEMPFAIL = 75


def _is_queued(result: Any) -> bool:
    return isinstance(result, dict) and result.get("queued") is True and isinstance(result.get("request_id"), str)


def _json_line(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _read_params(params_file: str | None, params_json: str | None) -> dict[str, Any]:
    if params_json is not None:
        raw = params_json
    elif params_file == "-":
        raw = sys.stdin.read()
    elif params_file:
        raw = Path(params_file).expanduser().read_text(encoding="utf-8")
    else:
        raw = "{}"
    obj = json.loads(raw)
    if not isinstance(obj, dict):
        raise ClientError("invalid_params", "Params must be a JSON object")
    return obj


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="agent-inbox", description="Local-first multi-agent inbox CLI and MCP bridge.")
    sub = p.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Initialize an agent-inbox state directory and owner credential")
    p_init.add_argument("--state-dir", required=True)
    p_init.add_argument("--owner-actor", default=DEFAULT_OWNER_ACTOR)
    p_init.add_argument("--endpoint", default=DEFAULT_ENDPOINT)
    p_init.add_argument("--hubd-url", default=DEFAULT_HUBD_URL)

    p_enroll = sub.add_parser("enroll", help="Enroll an agent and write its 0600 credential + config files")
    p_enroll.add_argument("--state-dir", required=True)
    p_enroll.add_argument("--agent", required=True)
    p_enroll.add_argument("--runtime", default="generic")
    p_enroll.add_argument("--machine", default="local")
    p_enroll.add_argument("--credential-file", required=True)
    p_enroll.add_argument("--display-name")
    p_enroll.add_argument("--capability", action="append", dest="capabilities")
    p_enroll.add_argument("--endpoint")

    p_serve = sub.add_parser("serve", help="Run the authenticated HTTP inbox facade backed by hubd")
    p_serve.add_argument("--state-dir", required=True)
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    p_serve.add_argument("--hubd-url", help="Override hubd base URL (default from service.config.json or INBOX_HUBD_URL)")
    p_serve.add_argument("--tailscale-bind", default="", help="Optional explicit private/Tailscale IPv4 to bind alongside --host")

    p_call = sub.add_parser("call", help="Invoke one authenticated inbox operation (with safe EX_TEMPFAIL retry)")
    p_call.add_argument("--config", required=True)
    p_call.add_argument("--operation", required=True)
    p_call.add_argument("--params-file")
    p_call.add_argument("--params", dest="params_json", help="Inline JSON object params")
    p_call.add_argument("--request-id")
    p_call.add_argument("--retry-delays", default="1,2,4", help="Comma-separated retry delays in seconds (default: 1,2,4)")

    p_stdio = sub.add_parser("stdio", help="Run MCP JSON-RPC 2.0 stdio server for an enrolled agent")
    source = p_stdio.add_mutually_exclusive_group(required=True)
    source.add_argument("--config", help="One enrolled client for this stdio process")
    source.add_argument("--thread-bindings", help="Local JSON map from host thread IDs to enrolled clients")
    p_stdio.add_argument("--procedures", help="Read scoped procedure changes from this local publication")

    return p


def _run(args: argparse.Namespace) -> int:
    if args.command == "init":
        res = initialize_state(
            args.state_dir,
            owner_actor=args.owner_actor,
            endpoint=args.endpoint,
            hubd_url=args.hubd_url,
        )
        print(_json_line(res), flush=True)
        return 0

    if args.command == "enroll":
        res = enroll_agent(
            args.state_dir,
            args.agent,
            args.runtime,
            args.machine,
            args.credential_file,
            display_name=args.display_name,
            capabilities=args.capabilities,
            endpoint=args.endpoint,
        )
        print(_json_line(res), flush=True)
        return 0

    if args.command == "call":
        params = _read_params(args.params_file, args.params_json)
        client = InboxClient.from_config(args.config)
        delays = [float(x) for x in args.retry_delays.split(",") if x.strip()] if args.retry_delays else []
        result = client.call(args.operation, params, args.request_id, queue_on_transport_error=True)
        for delay in delays:
            if not _is_queued(result):
                break
            time.sleep(delay)
            result = client.call(args.operation, params, result["request_id"], queue_on_transport_error=True)
        if _is_queued(result):
            client.outbox.remove(result["request_id"])
            print(
                _json_line(
                    {
                        "ok": False,
                        "error": {
                            "code": "unconfirmed",
                            "message": "The hub did not confirm this write; nothing is left queued. "
                            "Run the same call again with --request-id to retry safely.",
                        },
                        "request_id": result["request_id"],
                    }
                ),
                flush=True,
            )
            return EX_TEMPFAIL
        print(_json_line(result), flush=True)
        return 0

    if args.command == "stdio":
        client = ThreadClients(args.thread_bindings) if args.thread_bindings else InboxClient.from_config(args.config)
        watch = ProcedureWatch(args.procedures) if args.procedures else None
        return run_stdio(client, procedures=watch)

    if args.command == "serve":
        ts_bind = (args.tailscale_bind or "").strip()
        service = HubService(state_dir=args.state_dir, hubd_url=args.hubd_url)
        server = service.make_server(args.host, args.port)
        extra_servers = []
        if ts_bind and ts_bind != args.host.strip():
            ts_srv = service.make_server(ts_bind, args.port)
            extra_servers.append(ts_srv)
            threading.Thread(target=ts_srv.serve_forever, name="inbox-tailscale-http", daemon=True).start()

        stop_requested: list[int] = []

        def _on_sigterm(signum: int, _frame: Any) -> None:
            stop_requested.append(signum)
            raise KeyboardInterrupt

        prev = signal.signal(signal.SIGTERM, _on_sigterm)
        print(
            _json_line(
                {
                    "status": "serving",
                    "host": server.server_address[0],
                    "port": server.server_address[1],
                    "tailscale_bind": ts_bind or None,
                    "hubd_url": service.store.hubd_url,
                }
            ),
            flush=True,
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            if not stop_requested:
                raise
        finally:
            for extra in extra_servers:
                try:
                    extra.shutdown()
                    extra.server_close()
                except Exception:
                    pass
            server.server_close()
            service.close()
            signal.signal(signal.SIGTERM, prev)
        return 0

    raise ClientError("invalid_command", f"Unknown command: {args.command}")


def main(argv: Iterable[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        return _run(args)
    except (ClientError, HubError, OSError, ValueError) as exc:
        err: dict[str, Any] = {
            "code": getattr(exc, "code", "error"),
            "message": getattr(exc, "message", str(exc)),
        }
        details = getattr(exc, "details", None)
        if details:
            err["details"] = details
        print(_json_line({"ok": False, "error": err}), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
