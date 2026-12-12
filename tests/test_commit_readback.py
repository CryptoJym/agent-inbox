"""Exercise recovery through separate writers and the real HTTP transport."""

import concurrent.futures
from contextlib import redirect_stdout
from io import StringIO
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch

from agent_inbox.inbox import cli
from agent_inbox.inbox.client import InboxClient, RemoteHubError
from agent_inbox.inbox.errors import HubError
from agent_inbox.inbox.service import HubService, initialize_state, enroll_agent
from agent_inbox.inbox.store import HubdFacadeStore
from agent_inbox.spine import hubd, core


class CommitReadback(unittest.TestCase):
    def serve(self, server):
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()
        return f"http://127.0.0.1:{server.server_port}"

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.state = Path(tmp.name)
        self.server = hubd.HubServer("127.0.0.1", 0, str(self.state / "hub.db"), allow_loopback=True)
        self.addCleanup(self.server.hub.close)
        self.url = self.serve(self.server)
        initialize_state(self.state, hubd_url=self.url)
        self.files = {
            name: enroll_agent(self.state, name, "generic", "local", self.state / f"{name}.credential.json")[
                "client_config"
            ]
            for name in ("sender", "one", "two")
        }
        self.a = self.facade()
        self.b = self.facade()

    def facade(self):
        store = HubdFacadeStore(hubd_url=self.url, state_dir=self.state, start_tail=False)
        svc = HubService(store=store, state_dir=self.state)
        self.addCleanup(svc.close)
        url = self.serve(svc.make_server("127.0.0.1", 0))
        clients = {}
        for actor, path in self.files.items():
            client = InboxClient.from_config(path)
            client.endpoint = url
            clients[actor] = client
        return store, clients

    def test_concurrent_allocation_and_dropped_reply(self):
        a, first = self.a
        b, second = self.b
        first["sender"].call("assignments.assign", {"work_id": "job", "assignee": "one"}, "initial")
        b._sync_from_hub()
        common = {"kind": "request", "work_id": "job", "to_current_owner": True, "body": "inspect"}
        started = threading.Event()
        resume = threading.Event()
        real_append = a._append_hub

        def pause(*args, **kwargs):
            started.set()
            if not resume.wait(5):
                raise RuntimeError("Transfer did not finish")
            return real_append(*args, **kwargs)

        with (
            patch.object(a, "_append_hub", side_effect=pause),
            concurrent.futures.ThreadPoolExecutor(1) as pool,
        ):
            future = pool.submit(first["sender"].call, "messages.send", common, "race")
            try:
                self.assertTrue(started.wait(5))
                second["sender"].call(
                    "assignments.reassign", dict(work_id="job", expected_version=1, assignee="two"), "move"
                )
            finally:
                resume.set()
            with self.assertRaises(RemoteHubError) as stale:
                future.result()
            self.assertEqual(stale.exception.code, "version_conflict")
        self.assertEqual(self.server.query_events(kind_prefix="inbox.message")[1], [])

        def drop(*args, **kwargs):
            real_append(*args, **kwargs)
            raise HubError("hub_unavailable", "Test dropped response", 503)

        with patch.object(a, "_append_hub", side_effect=drop):
            with self.assertRaises(RemoteHubError):
                first["sender"].call("messages.send", common, "lost")
        committed = self.server.query_events(kind_prefix="inbox.message")[1][0]["data"]
        self.assertEqual(committed["to"], ["two"])
        mid = committed["message_id"]
        for client in (first["sender"], second["sender"], self.facade()[1]["sender"]):
            self.assertEqual(client.call("messages.send", common, "lost")["message"]["id"], mid)
        self.assertEqual(len(self.server.query_events(kind_prefix="inbox.message")[1]), 1)
        second["two"].call("messages.ack", dict(message_id=mid, state="resolved"))
        self.assertEqual(first["two"].call("messages.poll", dict(reconcile=True))["messages"], [])
        self.assertEqual(first["sender"].health()["projection"]["state"], "current")
        with self.server.lock:
            self.assertTrue(core.log_verify(self.server.hub)[0])

    def test_delayed_instructions_and_results(self):
        _, first = self.a
        _, second = self.b
        send = first["sender"].call
        read = second["one"].call
        for i in range(5):
            opts = dict(to="one", kind="request", scope="/demo", body="report", work_id=f"job-{i}")
            root = send("messages.send", opts, f"msg-{i}")["message"]["id"]
            correction = send("messages.send", dict(opts, kind="instruction", body="revised"))["message"][
                "id"
            ]
            view = read("messages.get", dict(message_id=root, reconcile=True))
            self.assertEqual([r["message_id"] for r in view["later_instruction_refs"]], [correction])
            info = read("messages.send", dict(to="sender", kind="information", reply_to=root))["message"][
                "id"
            ]
            outcome = read("messages.send", dict(to="sender", kind="result", reply_to=info))["message"]
            self.assertEqual(outcome["request_message_id"], root)
            original = send("messages.get", dict(message_id=root, reconcile=True))
            self.assertEqual(original["message"]["result_message_ids"], [outcome["id"]])

    def test_cross_writer_retries_keep_original_receipts(self):
        _, first = self.a
        _, second = self.b
        options = dict(to="two", kind="request", scope="/first")
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            sends = [pool.submit(c["one"].call, "messages.send", options, "both") for c in (first, second)]
            responses = [f.result() for f in sends]
        self.assertEqual({r["deduped"] for r in responses}, {True, False})
        self.assertEqual(len({r["message"]["id"] for r in responses}), 1)
        for c in [first, second]:
            view = c["two"].call("messages.list", dict(view="pending_metadata", reconcile=True))
            self.assertEqual(view["counts"]["pending"], 1)
        other = self.facade()[1]
        with self.assertRaises(RemoteHubError) as reused:
            other["one"].call("messages.send", dict(options, scope="/else"), "both")
        self.assertEqual(reused.exception.code, "request_conflict")
        a = first["one"].call("discoveries.publish", {"title": "original"}, "discover")
        b = other["one"].call("discoveries.publish", {"title": "original"}, "discover")
        self.assertEqual(a["discovery"]["id"], b["discovery"]["id"])

    def test_retrying_cli_preserves_the_id_after_an_ambiguous_503(self):
        store, clients = self.a
        path = Path(self.files["sender"])
        config = json.loads(path.read_text())
        path.write_text(json.dumps(dict(config, endpoint=clients["sender"].endpoint)))
        args = ["call", "--config", str(path), "--operation", "messages.send", "--params", '{"to":"one"}']
        real = store._append_hub

        def drop(*args, **kwargs):
            real(*args, **kwargs)
            raise HubError("hub_unavailable", "Lost confirmation", 503)

        output = StringIO()
        with patch.object(store, "_append_hub", side_effect=drop), redirect_stdout(output):
            self.assertEqual(cli.main([*args, "--retry-delays", ""]), 75)
        failed = json.loads(output.getvalue())
        self.assertEqual(failed["error"]["code"], "unconfirmed")
        self.assertEqual(clients["sender"].outbox._load(), {})
        retried = StringIO()
        with redirect_stdout(retried):
            self.assertEqual(cli.main([*args, "--request-id", failed["request_id"]]), 0)
        events = self.server.query_events(kind_prefix="inbox.message")[1]
        self.assertEqual(len(events), 1)
        self.assertEqual(json.loads(retried.getvalue())["message"]["id"], events[0]["data"]["message_id"])
        again = StringIO()
        with patch.object(store, "_append_hub", side_effect=drop), redirect_stdout(again):
            self.assertEqual(cli.main([*args, "--retry-delays", "0.001"]), 0)
        self.assertTrue(json.loads(again.getvalue())["deduped"])
        self.assertEqual(len(self.server.query_events(kind_prefix="inbox.message")[1]), 2)

    def test_request_id_across_operations_on_stale_writers(self):
        # Both projections start empty. No tail thread can mask the race.
        _, first = self.a
        _, second = self.b
        first["sender"].call("messages.send", dict(to="one"), "same")
        with self.assertRaises(RemoteHubError) as err:
            second["sender"].call("discoveries.publish", dict(title="different"), "same")
        self.assertEqual(err.exception.code, "request_conflict")
        self.assertEqual(self.server.query_events(kind_prefix="inbox.discovery")[1], [])
        self.assertTrue(
            second["one"].call("discoveries.publish", dict(title="other actor"), "same")["discovery"]["id"]
        )

    def test_real_stdio_host_interleaves_two_clients(self):
        from agent_inbox.inbox.receipts import digest

        _, clients = self.a
        for key in ("one", "two"):
            path = Path(self.files[key])
            config = json.loads(path.read_text())
            path.write_text(json.dumps(dict(config, endpoint=clients[key].endpoint)))
        bindings = self.state / "bindings.json"
        bindings.write_text(
            json.dumps(
                dict(
                    schema="inbox-thread-bindings/v1",
                    threads={key: Path(self.files[key]).name for key in ("one", "two")},
                )
            )
        )
        document = {
            "rulings": [
                {
                    "id": "P1",
                    "status": "active",
                    "instruction": {"scope": {"agents": ["one"]}, "text": "Check the version."},
                }
            ]
        }
        rules = self.state / "procedures.json"
        rules.write_text(
            json.dumps(
                {
                    "schema": "scoped-instruction-publication/v1",
                    "document": document,
                    "document_sha256": digest(document),
                }
            )
        )
        mid = clients["sender"].call(
            "messages.send", dict(to="one", subject="Confidential", body="Internal content")
        )["message"]["id"]

        def call(n, thread, tool="inbox_checkpoint", **args):
            params = {"name": tool, "arguments": args}
            if thread is not None:
                params["_meta"] = {"threadId": thread}
            return json.dumps({"jsonrpc": "2.0", "id": n, "method": "tools/call", "params": params})

        requests = [
            call(1, "one"),
            call(2, "two"),
            call(3, None, threadId="one"),
            call(4, "missing"),
            call(5, "one"),
            call(6, "two", "inbox_procedure", id="P1"),
            call(7, "one", "inbox_procedure", id="P1"),
            call(
                8,
                "one",
                "messages.send",
                to="sender",
                body="Hi",
                client_config=self.files["two"],
                request_id="same",
            ),
            call(
                9,
                "two",
                "inbox_call",
                operation="messages.send",
                params={"to": "sender", "body": "Hi"},
                request_id="same",
            ),
            call(10, "one", "messages.poll"),
            call(11, "two", "messages.poll"),
        ]
        output = StringIO()
        with patch("sys.stdin", StringIO("\n".join(requests) + "\n")), redirect_stdout(output):
            self.assertEqual(
                cli.main(["stdio", "--thread-bindings", str(bindings), "--procedures", str(rules)]), 0
            )
        results = {r["id"]: r["result"] for r in map(json.loads, output.getvalue().splitlines())}
        self.assertEqual(len(results), len(requests))
        self.assertNotIn(str(self.state), output.getvalue())

        def view(n):
            return results[n]["structuredContent"]

        self.assertEqual([view(i)["actor"] for i in (1, 2, 5)], ["one", "two", "one"])
        self.assertEqual(view(1)["pending_metadata"]["ids"], [mid])
        self.assertEqual(view(2)["pending_metadata"]["ids"], [])
        self.assertNotIn("Confidential", str(results[1]))
        self.assertNotIn("Internal content", str(results[1]))
        self.assertEqual(view(1)["procedure_changes"]["updated"], ["P1"])
        self.assertEqual(view(2)["procedure_changes"]["updated"], [])
        self.assertNotIn("procedure_changes", view(5))
        for i in (3, 4, 6):
            self.assertTrue(results[i]["isError"])
        self.assertEqual(view(7)["text"], "Check the version.")
        self.assertEqual([view(i)["message"]["from"] for i in (8, 9)], ["one", "two"])
        self.assertEqual(view(10)["deliveries"][0]["attempts"], 1)
        self.assertEqual(view(11)["messages"], [])
