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

    def test_diagnostics_ping_and_order_cancel_are_explicitly_allowed(self):
        command = self.store.enqueue()
        self.assertEqual(command["command_type"], "diagnostics.ping")
        self.assertEqual(command["status"], "queued")
        self.assertEqual(command["attempt"], 1)
        with self.assertRaises(ValueError):
            self.store.enqueue("orders.cancel", {
                "exchange_name": "Bynex",
                "order_id": "123",
                "source": "manual",
            })
        with self.assertRaises(ValueError):
            self.store.enqueue("diagnostics.ping", {"unexpected": True})

    def test_arbitrage_balance_check_uses_stable_command_id(self):
        first = self.store.enqueue_order_balance(
            "USDT-BYN", source="arbitrage",
            request_id="arb-balance-check-request-123",
        )
        second = self.store.enqueue_order_balance(
            "USDT-BYN", source="arbitrage",
            request_id="arb-balance-check-request-123",
        )

        self.assertEqual(first["command_type"], "orders.balance")
        self.assertEqual(first["params"], {
            "pair": "USDT-BYN", "source": "arbitrage",
        })
        self.assertEqual(first["command_id"], second["command_id"])

    def test_order_cancel_is_deduplicated_by_exchange_and_order_id(self):
        first = self.store.enqueue_order_cancel("Bynex", "5852669117", "manual")
        second = self.store.enqueue_order_cancel("Bynex", "5852669117", "monitor_event")

        self.assertTrue(first["created"])
        self.assertFalse(second["created"])
        self.assertEqual(
            first["operation"]["command_id"],
            second["operation"]["command_id"],
        )
        self.assertEqual(first["command"]["command_type"], "orders.cancel")
        self.assertEqual(first["command"]["params"], {
            "exchange_name": "Bynex",
            "order_id": "5852669117",
            "source": "manual",
        })
        self.assertEqual(len(self.store.pending()), 1)

    def test_unresolved_order_cancel_remains_deduplicated(self):
        first = self.store.enqueue_order_cancel("Bynex", "5852669117", "manual")
        self.store.update_order_close_state("Bynex", "5852669117", "uncertain")
        second = self.store.enqueue_order_cancel("Bynex", "5852669117", "monitor_event")

        self.assertFalse(second["created"])
        self.assertEqual(second["operation"]["state"], "uncertain")
        self.assertEqual(first["operation"]["command_id"], second["operation"]["command_id"])
        self.assertEqual(self.store.pending(), [first["command"]])

    def test_order_cancel_validates_exchange_order_and_source(self):
        with self.assertRaises(ValueError):
            self.store.enqueue_order_cancel("Other", "123", "manual")
        with self.assertRaises(ValueError):
            self.store.enqueue_order_cancel("Bynex", "abc", "manual")
        with self.assertRaises(ValueError):
            self.store.enqueue_order_cancel("Bynex", "123", "unknown")

    def test_order_close_state_can_be_confirmed_and_read(self):
        self.store.enqueue_order_cancel("Bynex", "123", "manual")
        self.assertTrue(self.store.update_order_close_state("Bynex", "123", "confirmed"))
        operation = self.store.get_order_close_operation("Bynex", "123")
        self.assertEqual(operation["state"], "confirmed")
        self.assertFalse(self.store.update_order_close_state("Bynex", "missing", "confirmed"))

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

    def test_late_bridge_result_cannot_overwrite_history_confirmation(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = operation["operation"]["command_id"]
        self.store.apply_status(command_id, "running")
        self.store.update_order_close_state("Bynex", "123", "confirmed")

        self.store.apply_result(
            command_id, "succeeded",
            result={"outcome": "request_sent", "delete_http_status": 202},
        )
        self.store.apply_status(command_id, "running")
        self.store.apply_ack(command_id, "rejected", reason="late rejection")

        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "confirmed",
        )

    def test_late_rejected_ack_cannot_override_sent_cancel_request(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = operation["operation"]["command_id"]
        self.store.apply_ack(command_id, "received")
        self.store.apply_status(command_id, "running")
        self.store.apply_result(
            command_id, "succeeded",
            result={"outcome": "request_sent", "delete_http_status": 202},
        )
        self.store.apply_ack(command_id, "rejected", reason="late rejection")

        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "awaiting_verification",
        )

    def test_uncertain_cancel_result_does_not_claim_verification(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = operation["operation"]["command_id"]
        self.store.apply_ack(command_id, "received")
        self.store.apply_status(command_id, "running")
        self.store.apply_result(
            command_id, "succeeded",
            result={"outcome": "uncertain", "delete_http_status": None},
        )

        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "uncertain",
        )

    def test_pre_delete_auth_failure_is_rejected_and_can_be_retried(self):
        first = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        first_id = first["operation"]["command_id"]
        self.store.apply_ack(first_id, "received")
        self.store.apply_status(first_id, "running")

        self.assertTrue(self.store.apply_result(
            first_id, "failed", error="auth_token_unavailable"
        ))
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "rejected",
        )

        second = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        self.assertTrue(second["created"])
        self.assertNotEqual(second["operation"]["command_id"], first_id)
        self.assertEqual(second["operation"]["state"], "queued")
        self.assertEqual(self.store.get(first_id)["status"], "failed")
        self.assertEqual(
            [item["command_id"] for item in self.store.pending()],
            [second["operation"]["command_id"]],
        )

    def test_existing_auth_preflight_failure_is_reconciled_to_rejected(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = operation["operation"]["command_id"]
        self.store.apply_result(
            command_id, "failed", error="auth_token_unavailable"
        )

        # Simulate a row written by the previous implementation, which stored
        # this known preflight failure as uncertain.
        connection = sqlite3.connect(self.database)
        try:
            connection.execute("""
                UPDATE bridge_order_close_operations
                SET state = 'uncertain'
                WHERE exchange_name = 'Bynex' AND order_id = '123'
            """)
            connection.commit()
        finally:
            connection.close()

        recovered = self.store.get_order_close_operation("Bynex", "123")
        self.assertEqual(recovered["state"], "rejected")
        # The server entry point reads the operation before enqueueing a retry.
        retry = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        self.assertTrue(retry["created"])
        self.assertNotEqual(retry["operation"]["command_id"], command_id)

    def test_transport_failure_after_command_start_remains_uncertain_and_deduplicated(self):
        first = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = first["operation"]["command_id"]
        self.store.apply_ack(command_id, "received")
        self.store.apply_status(command_id, "running")

        self.assertTrue(self.store.apply_result(
            command_id, "failed", error="Receiving end does not exist"
        ))
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "uncertain",
        )
        retry = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        self.assertFalse(retry["created"])
        self.assertEqual(retry["operation"]["command_id"], command_id)
        self.assertEqual(self.store.pending(), [])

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

    def test_expired_unacknowledged_cancel_command_becomes_retryable(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = operation["operation"]["command_id"]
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
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "retryable",
        )

    def test_expired_unacknowledged_cancel_can_be_requeued_with_new_id(self):
        first = self.store.enqueue_order_cancel("Bynex", "123", "arbitrage")
        old_id = first["operation"]["command_id"]
        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (old_id,),
            )
            connection.commit()
        finally:
            connection.close()

        self.store.pending()
        retry = self.store.enqueue_order_cancel("Bynex", "123", "arbitrage")
        self.assertTrue(retry["created"])
        self.assertNotEqual(retry["operation"]["command_id"], old_id)
        self.assertEqual(retry["operation"]["state"], "queued")
        self.assertEqual(self.store.get(old_id)["status"], "expired")
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["command_id"],
            retry["operation"]["command_id"],
        )

    def test_expired_acknowledged_cancel_remains_uncertain(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "arbitrage")
        command_id = operation["operation"]["command_id"]
        self.store.apply_ack(command_id, "received")
        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (command_id,),
            )
            connection.commit()
        finally:
            connection.close()
        self.store.pending()
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "uncertain",
        )
        retry = self.store.enqueue_order_cancel("Bynex", "123", "arbitrage")
        self.assertFalse(retry["created"])
        self.assertEqual(retry["operation"]["command_id"], command_id)

    def test_late_ack_after_expiry_revokes_retryability(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "arbitrage")
        command_id = operation["operation"]["command_id"]
        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (command_id,),
            )
            connection.commit()
        finally:
            connection.close()
        self.store.pending()
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "retryable",
        )

        self.store.apply_ack(command_id, "received")
        self.assertIsNotNone(self.store.get(command_id)["received_at"])
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "uncertain",
        )

    def test_late_cancel_result_after_expiry_is_saved_for_ack(self):
        operation = self.store.enqueue_order_cancel("Bynex", "123", "manual")
        command_id = operation["operation"]["command_id"]
        connection = sqlite3.connect(self.database)
        try:
            connection.execute(
                "UPDATE bridge_commands SET expires_at = 0 WHERE command_id = ?",
                (command_id,),
            )
            connection.commit()
        finally:
            connection.close()

        self.store.pending()
        saved = self.store.apply_result(
            command_id, "succeeded",
            result={"outcome": "request_sent", "delete_http_status": 202},
        )

        self.assertTrue(saved)
        self.assertEqual(self.store.get(command_id)["status"], "expired")
        self.assertEqual(
            self.store.get_order_close_operation("Bynex", "123")["state"],
            "awaiting_verification",
        )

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
