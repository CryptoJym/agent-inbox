#!/usr/bin/env python3
"""hubd.py — M* containment membrane hub daemon (OS user: hub, sole writer of hub.db).

Binds directly to the host's Tailscale IP (NOT behind `tailscale serve`) so TCP
`getpeername()` yields the authentic tailnet peer IP for `session.principal`.
Python stdlib only. Requires Python 3.11+ (SQLite 3.37+ for STRICT tables and RETURNING).
"""
import argparse, ipaddress, json, os, sqlite3, sys, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

try:
    from . import core
except ImportError:
    HERE = os.path.dirname(os.path.abspath(__file__))
    if HERE not in sys.path:
        sys.path.insert(0, HERE)
    import core

MAX_BODY_BYTES = 256 * 1024
MAX_TTL_MS = 300_000
DEFAULT_TTL_MS = 60_000


def _is_loopback(host):
    if host in ("localhost", "127.0.0.1", "::1"):
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _parse_json_maybe(body):
    if body is None:
        return None
    try:
        val = json.loads(body)
        return val if isinstance(val, dict) else None
    except (ValueError, TypeError):
        return None


def _row_to_event(r):
    data = _parse_json_maybe(r["body"])
    return {
        "seq": r["seq"], "ts": r["ts"], "sid": r["sid"], "kind": r["kind"],
        "ref": r["ref"], "body": r["body"], "data": data,
        "dedup_key": r["dedup_key"], "legible": r["legible"], "hash": r["hash"],
    }


def _event_matches(ev, kind_prefix=None, area=None):
    if kind_prefix and not ev["kind"].startswith(kind_prefix):
        return False
    if area:
        d = ev.get("data") or {}
        if d.get("area") != area:
            return False
    return True


class HubServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, host, port, db_path, peers=None, allow_loopback=False):
        if not allow_loopback and _is_loopback(host):
            raise ValueError("refusing loopback bind without --allow-loopback (bind direct Tailscale IP in prod, never tailscale serve)")
        self.db_path = db_path
        self.peers = dict(peers or {})
        self.allow_loopback = allow_loopback
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self.hub = core.connect(db_path, "hub.sql", check_same_thread=False)
        super().__init__((host, port), HubHandler)

    def derive_principal(self, peer_ip):
        """Derive principal strictly from TCP peer IP, ignoring any request headers or body."""
        if not self.allow_loopback and _is_loopback(peer_ip):
            raise core.Refused("loopback peer rejected (possible tailscale serve proxy; connect directly via Tailscale IP)")
        return self.peers.get(peer_ip, f"peer:{peer_ip}")

    def query_events(self, since=0, kind_prefix=None, area=None, limit=200):
        fetch_limit = max(1, min(limit * 4, 2000)) if area else max(1, min(limit, 2000))
        with self.lock:
            head = self.hub.execute("SELECT COALESCE(MAX(seq), 0) FROM log").fetchone()[0]
            if kind_prefix:
                hi = kind_prefix[:-1] + chr(ord(kind_prefix[-1]) + 1)
                rows = self.hub.execute(
                    "SELECT seq, ts, sid, kind, ref, body, dedup_key, legible, hash FROM log "
                    "WHERE seq > ? AND kind >= ? AND kind < ? ORDER BY seq LIMIT ?",
                    (since, kind_prefix, hi, fetch_limit),
                ).fetchall()
            else:
                rows = self.hub.execute(
                    "SELECT seq, ts, sid, kind, ref, body, dedup_key, legible, hash FROM log WHERE seq > ? ORDER BY seq LIMIT ?",
                    (since, fetch_limit),
                ).fetchall()
        events = []
        for r in rows:
            ev = _row_to_event(r)
            if _event_matches(ev, kind_prefix=kind_prefix, area=area):
                events.append(ev)
                if len(events) >= limit:
                    break
        return head, events

    def server_close(self):
        with self.cond:
            self.cond.notify_all()
        super().server_close()
        with self.lock:
            self.hub.close()


class HubHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass  # silent by default; structured audit lives in hub.db

    def _bearer(self):
        hdr = self.headers.get("Authorization", "")
        return hdr[7:].strip() if hdr.startswith("Bearer ") else None

    def _read_json(self):
        n = int(self.headers.get("Content-Length", "0") or "0")
        if n > MAX_BODY_BYTES:
            raise core.Refused(f"body exceeds {MAX_BODY_BYTES} bytes")
        raw = self.rfile.read(n) if n > 0 else b"{}"
        try:
            obj = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise core.Refused(f"invalid JSON body: {exc}")
        if not isinstance(obj, dict):
            raise core.Refused("JSON body must be an object")
        return obj

    def _send_json(self, code, obj):
        payload = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        self.close_connection = True
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

    def _peer_ip(self):
        return self.client_address[0]

    def do_GET(self):
        parsed = urlparse(self.path)
        path, qs = parsed.path, parse_qs(parsed.query)
        try:
            if path == "/health":
                with self.server.lock:
                    now = core.now_ms()
                    head = self.server.hub.execute("SELECT COALESCE(MAX(seq),0) FROM log").fetchone()[0]
                    sess = self.server.hub.execute("SELECT COUNT(*) FROM session WHERE revoked_at IS NULL").fetchone()[0]
                    leases = self.server.hub.execute("SELECT COUNT(*) FROM lease WHERE holder IS NOT NULL AND expires_at>?", (now,)).fetchone()[0]
                    ver = self.server.hub.execute("SELECT sqlite_version()").fetchone()[0]
                return self._send_json(200, {
                    "ok": True, "service": "hubd",
                    "bind": f"{self.server.server_address[0]}:{self.server.server_address[1]}",
                    "sqlite": ver, "head_seq": head, "sessions": sess, "open_leases": leases,
                })

            if path == "/sessions/me":
                with self.server.lock:
                    s = dict(core.whoami(self.server.hub, self._bearer()))
                s.pop("token_hash", None)
                return self._send_json(200, s)

            if path == "/log":
                since = int(qs.get("since", ["0"])[0])
                kind = qs.get("kind", [None])[0]
                area = qs.get("area", [None])[0]
                limit = max(1, min(int(qs.get("limit", ["200"])[0]), 1000))
                head, entries = self.server.query_events(since=since, kind_prefix=kind, area=area, limit=limit)
                return self._send_json(200, {"head": head, "entries": entries})

            if path == "/events":
                return self._handle_events(qs)

            if path == "/needs":
                area = qs.get("area", [None])[0]
                state = qs.get("state", ["all"])[0]
                since = int(qs.get("since", ["0"])[0])
                limit = int(qs.get("limit", ["500"])[0])
                max_bytes = int(qs.get("max_bytes", ["0"])[0])
                with self.server.lock:
                    res = core.materialize_needs(self.server.hub, area=area, state=state, since=since)
                truncated = False
                if len(res["needs"]) > limit:
                    res["needs"] = res["needs"][:limit]
                    truncated = True
                if max_bytes > 0:
                    kept, used = [], 128
                    for it in res["needs"]:
                        sz = len(json.dumps(it, separators=(",", ":")).encode("utf-8")) + 2
                        if kept and used + sz > max_bytes:
                            truncated = True
                            break
                        kept.append(it)
                        used += sz
                    res["needs"] = kept
                res["truncated"] = truncated
                return self._send_json(200, res)

            if path == "/leases":
                now = core.now_ms()
                with self.server.lock:
                    rows = self.server.hub.execute("SELECT resource, holder, gen, expires_at FROM lease ORDER BY resource").fetchall()
                leases = [dict(r, active=bool(r["holder"] and r["expires_at"] > now)) for r in rows]
                return self._send_json(200, {"leases": leases})

            return self._send_json(404, {"error": f"unknown route: {path}"})
        except core.Refused as exc:
            return self._send_json(403, {"error": str(exc)})
        except Exception as exc:
            return self._send_json(400, {"error": str(exc)})

    def _handle_events(self, qs):
        since = int(qs.get("since", ["0"])[0])
        kind = qs.get("kind", [None])[0]
        area = qs.get("area", [None])[0]
        limit = max(1, min(int(qs.get("limit", ["100"])[0]), 500))
        timeout = max(0.0, min(float(qs.get("timeout", ["25"])[0]), 60.0))
        fmt = qs.get("format", [""])[0].lower()
        want_sse = fmt == "sse" or (fmt != "json" and "text/event-stream" in self.headers.get("Accept", ""))

        if not want_sse:
            deadline = core.now_ms() + int(timeout * 1000)
            while True:
                head, events = self.server.query_events(since=since, kind_prefix=kind, area=area, limit=limit)
                if events or core.now_ms() >= deadline:
                    return self._send_json(200, {"head": head, "events": events})
                rem = max(0.01, (deadline - core.now_ms()) / 1000.0)
                with self.server.cond:
                    self.server.cond.wait(timeout=rem)

        # SSE streaming mode
        self.close_connection = True
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Connection", "close")
        self.end_headers()
        cursor = since
        max_events = int(qs.get("max_events", ["0"])[0])
        sent = 0
        try:
            while True:
                _, events = self.server.query_events(since=cursor, kind_prefix=kind, area=area, limit=limit)
                for ev in events:
                    cursor = max(cursor, ev["seq"])
                    chunk = f"id: {ev['seq']}\nevent: {ev['kind']}\ndata: {json.dumps(ev, separators=(',', ':'))}\n\n".encode("utf-8")
                    self.wfile.write(chunk)
                    self.wfile.flush()
                    sent += 1
                    if max_events and sent >= max_events:
                        return
                with self.server.cond:
                    woke = self.server.cond.wait(timeout=min(timeout, 15.0) if timeout else 15.0)
                if not woke:
                    self.wfile.write(b": keepalive\n\n")
                    self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, OSError):
            return

    def do_POST(self):
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
            if path == "/sessions":
                peer_ip = self._peer_ip()
                principal = self.server.derive_principal(peer_ip)
                tok_hdr = self._bearer()
                with self.server.lock:
                    parent = body.get("parent")
                    if not parent and tok_hdr:
                        parent = core.whoami(self.server.hub, tok_hdr)["sid"]
                    sid, token = core.session_start(
                        self.server.hub, principal,
                        kind=body.get("kind", "agent"), parent=parent,
                        unit=body.get("unit"), harness=body.get("harness"),
                        model=body.get("model"), cwd=body.get("cwd"),
                        epoch=int(body.get("epoch", 0)),
                    )
                    row = dict(self.server.hub.execute("SELECT sid, parent, root, unit, n, principal, kind, arm, epoch FROM session WHERE sid=?", (sid,)).fetchone())
                row["token"] = token
                row["peer_ip"] = peer_ip
                return self._send_json(201, row)

            if path.startswith("/sessions/") and path.endswith("/revoke"):
                target_sid = path.split("/")[2]
                with self.server.lock:
                    caller = core.whoami(self.server.hub, self._bearer())
                    if caller["sid"] != target_sid and caller["kind"] not in ("human", "kernel"):
                        raise core.Refused("only self, human, or kernel may revoke a session")
                    rev_at = core.session_revoke(self.server.hub, target_sid)
                return self._send_json(200, {"sid": target_sid, "revoked_at": rev_at})

            if path == "/log":
                kind = body.get("kind")
                if not kind:
                    raise core.Refused("kind is required")
                raw_body = body.get("body", "")
                text_body = json.dumps(raw_body, sort_keys=True, separators=(",", ":")) if isinstance(raw_body, (dict, list)) else str(raw_body)
                with self.server.cond:
                    s = core.whoami(self.server.hub, self._bearer())
                    self.server.hub.execute("UPDATE session SET last_seen=? WHERE sid=?", (core.now_ms(), s["sid"]))
                    seq, h, deduped, ts, leg = core.log_append_idempotent(
                        self.server.hub, s["sid"], kind, text_body,
                        ref=body.get("ref"), sig=body.get("sig"), dedup_key=body.get("dedup_key"),
                        unless_key=body.get("unless_key"), request_key=body.get("request_key"),
                    )
                    if not deduped:
                        self.server.cond.notify_all()
                return self._send_json(200 if deduped else 201, {
                    "seq": seq, "hash": h, "deduped": deduped, "ts": ts, "legible": leg,
                })

            if path == "/leases/acquire":
                res = body.get("resource")
                if not res:
                    raise core.Refused("resource is required")
                ttl = max(1000, min(int(body.get("ttl_ms", DEFAULT_TTL_MS)), MAX_TTL_MS))
                now = core.now_ms()
                with self.server.lock:
                    s = core.whoami(self.server.hub, self._bearer())
                    gen = core.lease_acquire(self.server.hub, res, s["sid"], ttl, now=now)
                    cur = dict(self.server.hub.execute("SELECT resource, holder, gen, expires_at FROM lease WHERE resource=?", (res,)).fetchone())
                if gen is None:
                    cur["acquired"] = False
                    return self._send_json(409, cur)
                cur["acquired"] = True
                return self._send_json(200, cur)

            if path == "/leases/renew":
                res, gen = body.get("resource"), int(body.get("gen", 0))
                ttl = max(1000, min(int(body.get("ttl_ms", DEFAULT_TTL_MS)), MAX_TTL_MS))
                now = core.now_ms()
                with self.server.lock:
                    s = core.whoami(self.server.hub, self._bearer())
                    ok = core.lease_renew(self.server.hub, res, s["sid"], gen, ttl, now=now)
                if not ok:
                    return self._send_json(409, {"renewed": False, "error": "stale fence or expired"})
                return self._send_json(200, {"renewed": True, "resource": res, "gen": gen, "expires_at": now + ttl})

            if path == "/leases/release":
                res, gen = body.get("resource"), int(body.get("gen", 0))
                with self.server.lock:
                    s = core.whoami(self.server.hub, self._bearer())
                    core.lease_release(self.server.hub, res, s["sid"], gen)
                return self._send_json(200, {"released": True, "resource": res, "gen": gen})

            return self._send_json(404, {"error": f"unknown route: {path}"})
        except core.RequestConflict:
            return self._send_json(409, {"error": "request_conflict"})
        except core.VersionConflict:
            return self._send_json(409, {"error": "version_conflict"})
        except core.Refused as exc:
            return self._send_json(403, {"error": str(exc)})
        except sqlite3.IntegrityError as exc:
            return self._send_json(409, {"error": str(exc)})
        except Exception as exc:
            return self._send_json(400, {"error": str(exc)})


def main():
    ap = argparse.ArgumentParser(description="M* hubd daemon (sole writer of hub.db)")
    ap.add_argument("--host", required=True, help="Direct Tailscale IP (or 127.0.0.1 with --allow-loopback)")
    ap.add_argument("--port", type=int, default=7701)
    ap.add_argument("--db", required=True, help="Path to hub.db")
    ap.add_argument("--peers-file", help="Optional JSON mapping tailnet IP -> hostname")
    ap.add_argument("--allow-loopback", action="store_true", help="Allow loopback bind/clients (tests only)")
    args = ap.parse_args()
    peers = json.load(open(args.peers_file)) if args.peers_file else {}
    srv = HubServer(args.host, args.port, args.db, peers=peers, allow_loopback=args.allow_loopback)
    print(f"hubd listening on http://{args.host}:{args.port} (db={args.db}, sqlite={sqlite3.sqlite_version})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
