"""Optional procedure changes stay scoped, bounded and local."""

from pathlib import Path
import json
import tempfile
import unittest

from agent_inbox.inbox.client import InboxClient, ClientError
from agent_inbox.inbox.procedures import ProcedureWatch
from agent_inbox.inbox.receipts import digest
from agent_inbox.inbox.thread_clients import ThreadClients


class ProcedureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "current.json"
        self.watch = ProcedureWatch(self.path)
        self.client = InboxClient(
            "http://example.invalid", self.root / "token", config=dict(agent_id="reader", runtime="local")
        )
        self.row = {
            "id": "P1",
            "status": "active",
            "instruction": {"text": "Original", "scope": {"global": True}},
        }

    def publish(self, *rows, bad=False):
        doc = dict(rulings=rows)
        packet = dict(
            schema="scoped-instruction-publication/v1",
            document=doc,
            document_sha256="wrong" if bad else digest(doc),
        )
        self.path.write_text(json.dumps(packet))

    def test_notices_and_failed_publication_do_not_lose_changes(self):
        self.publish(self.row)
        self.assertEqual(self.watch.changes(self.client)["updated"], ["P1"])
        self.assertIsNone(self.watch.changes(self.client))
        self.row["instruction"]["text"] = "Revised"
        self.publish(self.row, bad=True)
        self.assertEqual(self.watch.changes(self.client)["state"], "unavailable")
        with self.assertRaises(ClientError):
            self.watch.get(self.client, "P1")
        self.publish(self.row)
        notice = self.watch.changes(self.client)
        self.assertEqual(notice["state"], "recovered")
        self.assertEqual(notice["updated"], ["P1"])
        self.assertEqual(self.watch.get(self.client, "P1")["text"], "Revised")
        self.publish(dict(self.row, status="retired"))
        self.assertEqual(self.watch.changes(self.client)["no_longer_active"], ["P1"])
        self.assertIsNone(self.watch.changes(self.client))
        with self.assertRaises(ClientError):
            self.watch.get(self.client, "P1")

    def test_audience_and_pagination(self):
        def scoped(name, **terms):
            return dict(self.row, id=name, instruction=dict(scope=terms, text="Example"))

        rows = [scoped(f"P{n}", agents=["reader"], runtimes=["local"]) for n in range(14)]
        self.publish(
            *rows,
            scoped("else", agents=["other"]),
            scoped("mismatch", agents=["reader"], runtimes=["other"]),
            scoped("unknown", groups=["local"]),
        )
        notices = [self.watch.changes(self.client) for _ in range(3)]
        self.assertEqual([r["remaining"] for r in notices], [8, 2, 0])
        self.assertEqual({key for r in notices for key in r["updated"]}, {r["id"] for r in rows})
        self.assertIsNone(self.watch.changes(self.client))
        self.publish(self.row, self.row)
        self.assertEqual(self.watch.changes(self.client)["state"], "unavailable")

    def test_duplicate_thread_identity_and_mismatched_credentials(self):
        config = self.root / "client.json"
        config.write_text(
            json.dumps(dict(agent_id="reader", credential_file="token", endpoint="http://example.invalid"))
        )
        path = self.root / "threads.json"
        path.write_text(
            json.dumps(
                {
                    "schema": "inbox-thread-bindings/v1",
                    "threads": {"one": "client.json", "two": "client.json"},
                }
            )
        )
        with self.assertRaises(ClientError):
            ThreadClients(path)
        (self.root / "token").write_text(json.dumps(dict(agent_id="different", token="fixture")))
        with self.assertRaises(ClientError) as error:
            InboxClient.from_config(config).call("roles.checkpoint", {})
        self.assertEqual(error.exception.code, "credential_mismatch")
