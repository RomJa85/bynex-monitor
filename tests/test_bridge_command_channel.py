import os
import sqlite3
import tempfile
import unittest

from bridge_command_channel import (
    BridgeCommandStore,
    BridgeTicketStore,
    encode_websocket_text,
    websocket_accept_value,
)


class BridgeCommandChannelTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.database = os.path.join(self.temp_dir.name, "commands.db")
        self.store = BridgeCommandStore(self.database)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_only_diagnostics_ping_can_be_queued(self):
        command = self.store.enqueue()
        self.assertEqual(command["command_type"], "diagnostics.ping")
        self.assertEqual(command["status"], "queued")
        self.assertEqual(command["attempt"], 1)
        with self.assertRaises(ValueError):
            self.store.enqueue("orders.cancel", {"order_id": "123"})
        with self.assertRaises(ValueError):
            self.store.enqueue("diagnostics.ping", {"unexpected": True})

    def test_command_lifecycle_is_persisted(self):
        command = self.store.enqueue()
        command_id = command["command_id"]
        self.assertEqual([item["command_id"] for item in self.store.pending()], [command_id])

        self.store.mark_sent(command_id)
        self.assertEqual(self.store.get(command_id)["status"], "sent")
        self.store.apply_ack(command_id, "received")
        self.assertEqual(self.store.get(command_id)["status"], "received")
        self.store.apply_status(command_id, "running")
        self.assertEqual(self.store.get(command_id)["status"], "running")

        result = {"page_present": True, "bridge_running": True}
        self.store.apply_result(command_id, "succeeded", result=result)
        saved = self.store.get(command_id)
        self.assertEqual(saved["status"], "succeeded")
        self.assertEqual(saved["result"], result)
        self.assertEqual(self.store.pending(), [])

    def test_expired_commands_are_not_pending(self):
        command = self.store.enqueue(ttl_seconds=5)
        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (command["command_id"],),
            )
            connection.commit()
        finally:
            connection.close()
        self.assertEqual(self.store.pending(), [])
        self.assertEqual(self.store.get(command["command_id"])["status"], "expired")

    def test_ticket_is_short_lived_and_single_use(self):
        tickets = BridgeTicketStore()
        ticket = tickets.issue()
        self.assertTrue(tickets.consume(ticket))
        self.assertFalse(tickets.consume(ticket))
        self.assertFalse(tickets.consume("not-a-ticket"))

    def test_server_and_admin_entrypoints_compile(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        for relative_path in ("server.py", "setup.py"):
            path = os.path.join(root, relative_path)
            with open(path, "r", encoding="utf-8") as source_file:
                source = source_file.read()
            compile(source, path, "exec")

    def test_rfc6455_accept_value(self):
        self.assertEqual(
            websocket_accept_value("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
        )

    def test_websocket_text_frame_is_unmasked_server_frame(self):
        frame = encode_websocket_text({"type": "ping"})
        self.assertEqual(frame[0], 0x81)
        self.assertEqual(frame[1] & 0x80, 0)
        self.assertIn(b'"type":"ping"', frame)

    def test_expired_running_command_is_not_pending(self):
        command = self.store.enqueue(ttl_seconds=5)
        command_id = command["command_id"]

        self.store.mark_sent(command_id)
        self.store.apply_ack(command_id, "received")
        self.store.apply_status(command_id, "running")

        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (command_id,),
            )
            connection.commit()
        finally:
            connection.close()

        self.assertEqual(self.store.pending(), [])
        self.assertEqual(self.store.get(command_id)["status"], "expired")
    def test_apply_result_reports_successful_persistence(self):
        command = self.store.enqueue()
        result = {"page_present": True}
        saved = self.store.apply_result(command["command_id"], "succeeded", result=result)
        self.assertIs(saved, True)

    def test_apply_result_confirms_identical_terminal_result(self):
        command = self.store.enqueue()
        result = {"page_present": True}
        self.store.apply_result(command["command_id"], "succeeded", result=result)
        saved = self.store.apply_result(command["command_id"], "succeeded", result=result)
        self.assertIs(saved, True)

    def test_apply_result_rejects_conflicting_terminal_result(self):
        command = self.store.enqueue()
        self.store.apply_result(command["command_id"], "succeeded", result={"ok": True})
        saved = self.store.apply_result(command["command_id"], "failed", error="conflict")
        self.assertIs(saved, False)
        self.assertEqual(self.store.get(command["command_id"])["status"], "succeeded")

    def test_apply_result_rejects_unknown_command(self):
        saved = self.store.apply_result("unknown-command-id", "succeeded", result={"ok": True})
        self.assertIs(saved, False)

if __name__ == "__main__":
    unittest.main()
