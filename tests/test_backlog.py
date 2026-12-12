"""All-age pending mail and the independent, time-bounded bell."""

from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from agent_inbox.wake import inbox_wait as bell


def message(seq, age_hours=0, to=("worker",)):
    created = (
        (datetime.now(timezone.utc) - timedelta(hours=age_hours)).isoformat()
        if age_hours is not None
        else "?"
    )
    return {
        "seq": seq,
        "kind": "inbox.message",
        "data": {
            "message_id": f"m{seq}",
            "to": list(to),
            "from": "sender",
            "kind": "request",
            "subject": f"private-{seq}",
            "created_at": created,
            "body": "message text",
            "wakeable": True,
        },
    }


def ack(seq, mid, recipient):
    return dict(seq=seq, kind="inbox.ack", data=dict(message_id=mid, actor="worker", recipient=recipient))


class Backlog(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.state = Path(temp.name) / "bells"
        self.args = ["--as", "worker", "--hubd-url", "http://example.invalid", "--state-dir", str(self.state)]

    def invoke(self, name="backlog", expected=0):
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(bell.main([name, *self.args]), expected)
        return json.loads(output.getvalue())

    def test_all_ages_without_subjects_or_side_effects(self):
        pages = [
            dict(head=6, entries=[message(1, 48), message(2), dict(seq=3, kind="note")]),
            dict(head=6, entries=[message(4, None), message(5, to=["other"]), message(6, 100)]),
        ]
        with patch.object(bell, "_http_json", side_effect=pages * 2):
            result = self.invoke()
            status = self.invoke("status")
        self.assertEqual(result["cursor_seq"], 6)
        self.assertEqual((result["pending"], result["older"], result["outside_window_unknown"]), (4, 2, 1))
        self.assertEqual([m["message_id"] for m in result["messages"]], ["m1", "m2", "m4", "m6"])
        self.assertNotIn("private", str(result))
        self.assertNotIn("message text", str(result))
        self.assertEqual((status["unread_due"], status["pending_total"], status["older"]), (1, 4, 2))
        self.assertFalse(self.state.exists())

    def test_one_receipt_per_address(self):
        ids = {"worker", "role:desk"}
        rows = [message(1, to=ids), ack(2, "m1", "role:desk"), ack(3, "m1", "else")]
        self.assertEqual(len(bell.materialize_unread(rows, ids, 0)), 1)
        self.assertEqual(bell.materialize_unread(rows + [ack(4, "m1", "worker")], ids, 0), [])
        self.assertEqual(bell.materialize_unread([rows[0], ack(2, "m1", None)], ids, 0), [])

    def test_failed_or_partial_reads_do_not_report_zero(self):
        for bad in (OSError("offline"), {"head": 2, "entries": []}, {"head": 2, "entries": [message(2)]}, {}):
            with patch.object(bell, "_http_json", side_effect=[bad]):
                output = self.invoke(expected=75)
                self.assertEqual(output["state"], "unconfirmed")
                self.assertNotIn("pending", output)

    def test_paged_long_poll_reads_through_ack_before_ringing(self):
        first = message(1)
        pages = [
            dict(head=0, entries=[]),
            dict(head=3, events=[first]),
            dict(head=3, entries=[first, ack(2, "m1", "worker"), message(3)]),
        ]
        output = StringIO()
        with patch.object(bell, "_http_json", side_effect=pages):
            rc = bell.wait_for_mail(
                "worker",
                hubd_url="http://example.invalid",
                state_dir=self.state,
                max_wait=1,
                output_stream=output,
            )
        self.assertEqual(rc, 0)
        self.assertNotIn("private-1", output.getvalue())
        self.assertIn("private-3", output.getvalue())
