"""Recovery, handoff and live reader contracts against an isolated in-process log."""

from __future__ import annotations

import copy
import json
import tempfile
import threading
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from agent_inbox.inbox.store import HubdFacadeStore
from agent_inbox.inbox.errors import HubError


class IsolatedLog:
    def __init__(self):
        self.rows = []
        self.index = {}
        self.lock = threading.Lock()
        self.down = False
        self.lost = False
        self.barrier = None

    def append(self, body):
        if self.barrier and body["kind"] == "inbox.assignment" and body["body"]["version"] == 2:
            self.barrier.wait(timeout=4)
        with self.lock:
            k = body.get("dedup_key")
            if k in self.index:
                return 200, dict(seq=self.index[k], deduped=True)
            seq = len(self.rows) + 1
            if k:
                self.index[k] = seq
            self.rows.append(
                dict(
                    seq=seq,
                    kind=body["kind"],
                    data=copy.deepcopy(body["body"]),
                    dedup_key=k,
                )
            )
            if self.lost:
                self.lost = False
                raise HubError("hub_unavailable", "Lost reply", 503)
            return 201, dict(seq=seq, deduped=False)


class Reader(HubdFacadeStore):
    def __init__(self, db, state):
        self.db = db
        super().__init__(hubd_url="http://fixture.invalid", state_dir=state, start_tail=False)

    def _http_json(self, method, path, body=None, **kwargs):
        if method == "POST" and path == "/log":
            return self.db.append(body)
        if method == "GET" and path.startswith("/log?"):
            if self.db.down:
                return 503, {}
            q = parse_qs(urlsplit(path).query)
            start = int(q["since"][0])
            limit = int(q["limit"][0])
            with self.db.lock:
                return 200, dict(
                    head=len(self.db.rows),
                    entries=copy.deepcopy(self.db.rows[start : start + limit]),
                )
        raise AssertionError("Only in-process log calls")


class Handoffs(unittest.TestCase):
    def setUp(self):
        self.db = IsolatedLog()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.a = self.reader()

    def reader(self):
        item = Reader(self.db, Path(self.tmp.name))
        self.addCleanup(item.close)
        return item

    def send(self, key, recipient="reader", kind="request", actor="author", **kw):
        params = dict(kind=kind, to=recipient, body=key)
        params.update(kw)
        return self.a.call(actor, "messages.send", params, key)["message"]["id"]

    def test_retry_after_lost_reply_and_rebuild(self):
        self.db.lost = True
        with self.assertRaises(HubError):
            self.send("one")
        expected = self.db.rows[0]["data"]["message_id"]
        self.assertEqual(self.send("one"), expected)
        self.a.call("reader", "messages.ack", dict(message_id=expected), "incorporated")
        self.a = self.reader()
        self.assertEqual(self.send("one"), expected)
        self.assertEqual(self.a.call("reader", "messages.poll", {})["messages"], [])
        self.assertEqual(len(self.db.rows), 2)
        with self.assertRaises(HubError) as conflict:
            self.send("one", body="a different job")
        self.assertEqual(conflict.exception.code, "request_conflict")

    def test_distinct_actors_have_distinct_retry_namespaces(self):
        self.assertNotEqual(self.send("same", actor="x"), self.send("same", actor="y"))

    def test_competing_versions_and_old_release(self):
        import concurrent.futures

        self.a.call("ops", "assignments.assign", dict(work_id="w", assignee="alpha"), "start")
        b = self.reader()
        self.db.barrier = threading.Barrier(2)

        def attempt(store, name):
            try:
                return store.call(
                    "ops",
                    "assignments.reassign",
                    dict(work_id="w", assignee=name, expected_version=1),
                    name,
                )["assignment"]["assignee"]
            except HubError as exc:
                return exc.code

        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            f1 = pool.submit(attempt, self.a, "beta")
            f2 = pool.submit(attempt, b, "gamma")
            results = [f1.result(), f2.result()]
        winner = self.db.rows[-1]["data"]["assignee"]
        self.assertCountEqual(results, [winner, "version_conflict"])
        self.assertEqual(self.a._assignments, b._assignments)
        self.db.barrier = None
        with self.assertRaises(HubError) as stale:
            b.call(
                "ops",
                "assignments.release",
                dict(work_id="w", expected_version=1),
                "old-release",
            )
        self.assertEqual(stale.exception.code, "version_conflict")
        self.assertEqual(len(self.db.rows), 2)

    def test_route_retry_after_transfer(self):
        job = dict(work_id="w", assignee="alpha")
        self.a.call("ops", "assignments.assign", job, "set")
        send = dict(
            to_current_owner=True,
            work_id="w",
            expected_assignment_version=1,
            kind="request",
        )
        mid = self.a.call("desk", "messages.send", send, "deliver")["message"]["id"]
        self.a.call(
            "ops",
            "assignments.reassign",
            dict(job, assignee="beta", expected_version=1),
            "move",
        )
        b = self.reader()
        self.assertEqual(b.call("ops", "assignments.assign", job, "set")["assignment"]["version"], 1)
        self.assertEqual(b.call("desk", "messages.send", send, "deliver")["message"]["id"], mid)
        with self.assertRaises(HubError) as old:
            b.call("desk", "messages.send", send, "different")
        self.assertEqual(old.exception.code, "version_conflict")
        self.assertEqual(len(self.db.rows), 3)
        data = b.call("alpha", "messages.get", dict(message_id=mid))
        self.assertEqual(data["current_assignment"]["assignee"], "beta")
        self.assertEqual(data["current_assignment"]["state"], "ownership_changed")
        self.assertEqual(data["current_assignment"]["work_effect"], "preserve_current")

    def test_later_corrections_are_scoped_to_recipient_and_job(self):
        original = self.send("a", work_id="draft", scope="/project/a")
        later = self.send("b", kind="instruction", work_id="draft", scope="/project")
        self.send("c", kind="instruction", work_id="other", scope="/project")
        self.send("d", kind="instruction", work_id="draft", scope="/project/aa")
        self.send("e", recipient="else", kind="instruction", scope="/")
        got = self.a.call("reader", "messages.get", dict(message_id=original))
        self.assertEqual([v["message_id"] for v in got["later_instruction_refs"]], [later])
        self.assertFalse(got["later_instructions_truncated"])
        self.assertEqual(
            self.a.call("else", "messages.get", dict(message_id=original))["later_instruction_refs"],
            [],
        )
        for n in range(9):
            self.send(f"change-{n}", kind="instruction", scope="/")
        got = self.reader().call("reader", "messages.get", dict(message_id=original))
        self.assertEqual(len(got["later_instruction_refs"]), 8)
        self.assertTrue(got["later_instructions_truncated"])

    def test_active_checkpoint_no_lease_and_exact_session(self):
        user = "session-0123456789abcdef0123456789abcdef"
        mid = self.send("a", recipient=user)
        self.send("b", recipient=user, kind="instruction")
        self.send("private", recipient="session-0123456789abcdef1111111111111111")

        def check(limit):
            return self.a.call(user, "messages.list", dict(view="pending_metadata", limit=limit))

        observed = check(1)
        self.assertEqual(observed["schema"], "inbox-pending/v1")
        self.assertEqual(observed["recipient"], user)
        self.assertEqual(observed["counts"]["ready"], 2)
        self.assertEqual(observed["counts"]["instructions"], 1)
        self.assertTrue(observed["coverage"]["ids_truncated"])
        self.assertNotIn("body", observed["messages"][0])
        self.assertEqual(observed["digest"], check(25)["digest"])
        self.assertTrue(all(row["attempts"] == 0 for row in check(10)["messages"]))
        poll = self.a.call(user, "messages.poll", dict(reconcile=True))
        self.assertFalse(poll["lease_supported"])
        self.assertEqual(len(poll["messages"]), 2)
        self.assertEqual(observed["digest"], check(5)["digest"])
        self.a.call(user, "messages.ack", dict(message_id=mid), "ack1")
        self.assertNotEqual(observed["digest"], check(5)["digest"])
        self.db.down = True
        self.a._sync_from_hub()
        self.assertFalse(check(1)["coverage"]["complete"])
        self.assertEqual(check(1)["state"], "PARTIAL")
        self.db.down = False
        self.a._sync_from_hub()
        self.assertEqual(check(1)["state"], "OK")

    def test_outcome_and_nested_reply_after_restart(self):
        request = self.send("root")
        reply = self.send("middle", kind="information", reply_to=request)
        result = self.send("end", kind="result", reply_to=reply)
        self.a.call("reader", "messages.ack", dict(message_id=request, state="resolved"), "r1")
        self.a.call(
            "reader",
            "messages.ack",
            dict(message_id=request, state="resolved", work_outcome_ref="fixture/check/1"),
            "r2",
        )
        self.a.call("reader", "messages.ack", dict(message_id=request), "late-ack")
        c = self.reader()
        got = c.call("reader", "messages.get", dict(message_id=request))
        self.assertEqual(got["delivery"]["state"], "resolved")
        self.assertEqual(got["delivery"]["work_outcome_ref"], "fixture/check/1")
        self.assertEqual(got["message"]["result_message_ids"], [result])
        self.assertEqual(
            c.call("reader", "messages.get", dict(message_id=result))["message"]["request_message_id"],
            request,
        )

    def test_large_backlog_page_and_fresh_read(self):
        peer = self.reader()
        for i in range(103):
            self.send("id%d" % i, kind="information", wakeable=i == 102)
        query = dict(view="pending_metadata", reconcile=True, limit=100, compact=True)
        first = peer.call("reader", "messages.list", query)
        last = peer.call("reader", "messages.list", dict(query, offset=first["next_offset"]))
        self.assertEqual(first["digest"], last["digest"])
        self.assertIsNone(last["next_offset"])
        rows = first["messages"] + last["messages"]
        self.assertEqual(len({m["id"] for m in rows}), 103)
        self.assertEqual(sum(m["wakeable"] for m in rows), 1)
        self.assertFalse(any("body" in m or "subject" in m for m in rows))

    def test_snapshot_for_original_request_and_offline_ownership(self):
        self.a.call("ops", "assignments.assign", dict(work_id="draft", assignee="reader"), "set")
        mid = self.send("first", work_id="draft", scope="/a")
        peer = self.reader()
        later = self.send("amend", kind="instruction", work_id="draft", scope="/a")
        self.send("unrelated", kind="instruction", work_id="draft", scope="/b")
        data = peer.call(
            "reader", "messages.authority_snapshot", dict(message_ids=[mid, later], work_ids=["draft"])
        )
        self.assertEqual([ref["message_id"] for ref in data["later_instruction_refs"]], [later])
        self.assertFalse(next(m for m in data["messages"] if m["id"] == later)["authority"]["allowed"])
        self.assertTrue(data["snapshot"]["complete"])
        self.db.down = True
        view = peer.call("reader", "messages.get", dict(message_id=mid, reconcile=True))
        self.assertEqual(view["current_assignment"]["state"], "unconfirmed")
        self.assertIsNone(view["current_assignment"]["assignee"])
        self.assertTrue(peer.call("reader", "messages.poll", {})["offline"])
        self.db.down = False
        view = peer.call("reader", "messages.get", dict(message_id=mid))
        self.assertEqual(view["current_assignment"]["state"], "current")

    def test_catch_up_before_local_commit(self):
        b = self.reader()
        mid = self.send("a")
        b.call("peer", "messages.send", dict(to="someone"), "peer-send")
        self.assertEqual(b.call("reader", "messages.get", dict(message_id=mid))["message"]["id"], mid)
        self.assertEqual(b.projection_status()["cursor_seq"], 2)

    def test_legacy_receipt_keys_and_metadata(self):
        actor = "team:one"
        mid = self.send("legacy", actor=actor, subject="Update")
        old = self.a.call(actor, "discoveries.publish", {"title": "News"}, "info")["discovery"]["id"]
        # First release log entries carried no fingerprint and used unescaped actor IDs.
        self.db.index.clear()
        for row, key in zip(self.db.rows, ("inbox:req:team:one:legacy", "inbox:disc:info")):
            row["data"].pop("_request")
            row["dedup_key"] = key
            self.db.index[key] = row["seq"]
        peer = self.reader()
        original = dict(kind="request", to="reader", body="legacy", subject="Update")
        self.assertEqual(peer.call(actor, "messages.send", original, "legacy")["message"]["id"], mid)
        self.assertEqual(
            peer.call(actor, "discoveries.publish", {"title": "News"}, "info")["discovery"]["id"], old
        )
        self.assertEqual(len(self.db.rows), 2)
        self.assertNotEqual(
            peer.call("other", "discoveries.publish", {"title": "News"}, "info")["discovery"]["id"], old
        )
        rows = peer.call("reader", "messages.list", dict(view="pending_metadata"))["messages"]
        self.assertEqual(rows[0]["subject"], "Update")
        self.assertNotIn("body", rows[0])
        with self.assertRaises(HubError) as err:
            self.reader().call(actor, "messages.send", dict(original, body="changed"), "legacy")
        self.assertEqual(err.exception.code, "request_conflict")

    def test_scoped_grant_archive_and_revocation(self):
        root = dict(
            grant_id="base", issuer="owner", grantee="owner", actions=["*"], scope="/", delegable=True
        )
        team = dict(
            grant_id="team",
            issuer="owner",
            grantee="lead",
            scope="/book",
            actions=["instructions.*"],
            delegable=True,
            parent_grant_id="base",
        )
        data = dict(
            schema="agent-inbox-grants-seed/v1",
            owner_actor="owner",
            seed_grant_id="base",
            grants=[root, team],
        )
        path = Path(self.tmp.name) / "grants_seed.json"
        path.write_text(json.dumps(data))
        self.a = self.reader()
        opts = {k: v for k, v in team.items() if k != "issuer"}
        self.assertEqual(self.a.call("owner", "grants.issue", opts, "import")["source"], "archive")
        with self.assertRaises(HubError) as err:
            self.a.call("owner", "grants.issue", dict(opts, grantee="other"), "different")
        self.assertEqual(err.exception.code, "request_conflict")
        self.assertFalse(self.db.rows)
        child = dict(
            grantee="author", actions=["instructions.issue"], scope="/book/one", parent_grant_id="team"
        )
        grant = self.a.call("lead", "grants.issue", child, "share")["grant"]["grant_id"]
        self.assertEqual(
            self.reader().call("lead", "grants.issue", child, "share")["grant"]["grant_id"], grant
        )
        mid = self.send("write", kind="instruction", scope="/book/one/notes")

        def authority(mid):
            return self.reader().call("reader", "messages.get", {"message_id": mid})["message"]["authority"]

        info = authority(mid)
        self.assertEqual([g["grant_id"] for g in info["evidence"][0]["chain"]], ["base", "team", grant])
        for location in ("/book/one-more", "/book/one/../two", "/other"):
            outside = self.send(location, kind="instruction", scope=location, authority_grant_id=grant)
            self.assertFalse(authority(outside)["allowed"])
        self.a.call("owner", "grants.revoke", dict(grant_id="team"), "stop")
        self.assertFalse(authority(mid)["allowed"])
        self.assertTrue(
            self.reader().call("lead", "grants.get", dict(grant_id="team"))["grant"]["revoked_at"]
        )

    def test_unproven_grants_are_never_evidence(self):
        base = dict(actions=["instructions.issue"], scope="/book", grantee="lead", grant_id="parent")
        self.a.call("owner", "grants.issue", base, "issue")
        for i, (issuer, overrides) in enumerate(
            [
                ("author", {}),
                ("lead", dict(parent_grant_id="parent")),
                ("owner", dict(expires_at="2001-01-01T00:00:00Z")),
                ("owner", dict(expires_at="invalid")),
                ("owner", dict(parent_grant_id="missing")),
                ("owner", dict(parent_grant_id="loop", grant_id="loop", delegable=True)),
            ]
        ):
            opts = dict(actions=["instructions.issue"], scope="/book", grantee="author", **overrides)
            self.a.call(issuer, "grants.issue", opts, f"trial-{i}")
        query = dict(scope="/book", action="instructions.issue")
        self.assertEqual(self.reader().call("author", "authorize", query)["evidence"], [])
        self.a.call(
            "owner",
            "grants.issue",
            dict(grantee="author", actions=["instructions.issue"], scope="/book"),
            "allow",
        )
        self.assertEqual(len(self.a.call("author", "authorize", query)["evidence"]), 1)
        self.db.down = True
        self.assertEqual(self.a.call("author", "authorize", query)["evidence"], [])

    def test_empty_page_with_an_advancing_head_is_not_empty_mail(self):
        from unittest.mock import patch

        with patch.object(self.a, "_http_json", return_value=(200, {"entries": [], "head": 100})):
            res = self.a.call("reader", "messages.list", dict(view="pending_metadata", reconcile=True))
        self.assertEqual(res["state"], "PARTIAL")
        self.assertIsNone(res["counts"])
        self.assertFalse(res["coverage"]["complete"])
