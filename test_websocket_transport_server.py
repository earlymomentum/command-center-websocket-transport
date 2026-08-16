import json
import sys
import types
import unittest


# Exercise the message contract with the real runtime package when available,
# while retaining an isolated fallback for the bundled verification runtime.
try:
    import websockets  # noqa: F401
except ModuleNotFoundError:
    websockets_stub = types.ModuleType("websockets")
    websockets_stub.serve = None
    exceptions_stub = types.ModuleType("websockets.exceptions")
    exceptions_stub.ConnectionClosed = type("ConnectionClosed", (Exception,), {})
    websockets_stub.exceptions = exceptions_stub
    sys.modules["websockets"] = websockets_stub
    sys.modules["websockets.exceptions"] = exceptions_stub

from websocket_transport_server import (
    PHASE2_RECEIPT_SCHEMA_VERSION,
    WebSocketTransportServer,
    allowed_channels_from_env,
)


class FakeWebSocket:
    def __init__(self):
        self.messages = []

    async def send(self, payload):
        self.messages.append(json.loads(payload))


class ChannelConfigurationTests(unittest.TestCase):
    def test_phase2_receipts_survive_legacy_production_allowlist(self):
        configured = allowed_channels_from_env(
            "market_leaders,raw_ignition,attention_events,attention_audio_events"
        )
        self.assertIn("phase2_receipts", configured)
        self.assertIn("market_leaders", configured)


class RenderAckTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.transport = WebSocketTransportServer()
        self.publisher = type("Client", (), {})()
        self.publisher.websocket = FakeWebSocket()
        self.publisher.client_id = "publisher"
        self.publisher.subscribed_channels = set()
        self.renderer = type("Client", (), {})()
        self.renderer.websocket = FakeWebSocket()
        self.renderer.client_id = "renderer"
        self.renderer.subscribed_channels = {"attention_events"}
        self.transport.clients.update({self.publisher, self.renderer})

    async def test_matching_dom_ack_is_forwarded_to_publisher(self):
        await self.transport.publish(
            self.publisher,
            {
                "channel": "attention_events",
                "session_date": "2026-08-12",
                "payload_version": "ems_attention_visual_v1_local_audio",
                "payload": {"render_ack_request": {"render_event_id": "render-1"}},
                "require_render_ack": True,
                "render_event_id": "render-1",
                "source_event_id": "source-1",
                "render_ack_surface": "INNOVATION_LAB_MOMENTUM_INTELLIGENCE",
            },
        )

        self.assertEqual(self.renderer.websocket.messages[-1]["type"], "feed_update")
        self.assertEqual(self.publisher.websocket.messages[-1]["type"], "publish_ack")

        await self.transport.render_ack(
            self.renderer,
            {
                "channel": "attention_events",
                "render_event_id": "render-1",
                "source_event_id": "source-1",
                "surface": "INNOVATION_LAB_MOMENTUM_INTELLIGENCE",
                "session_date": "2026-08-12",
                "dom_committed_ts": "2026-08-12T13:00:00Z",
                "row_state": "QUALIFIED_PENDING_FEED",
            },
        )

        forwarded = self.publisher.websocket.messages[-1]
        self.assertEqual(forwarded["type"], "render_ack")
        self.assertEqual(forwarded["render_event_id"], "render-1")
        self.assertEqual(forwarded["source_event_id"], "source-1")
        self.assertEqual(forwarded["row_state"], "QUALIFIED_PENDING_FEED")
        self.assertIn("render-1", self.transport.pending_render_acks)
        self.assertTrue(self.transport.pending_render_acks["render-1"].dom_committed)
        self.assertEqual(self.transport.diagnostics.render_acks_forwarded, 1)

        await self.transport.render_dwell_ack(
            self.renderer,
            {
                "channel": "attention_events",
                "render_event_id": "render-1",
                "source_event_id": "source-1",
                "surface": "INNOVATION_LAB_MOMENTUM_INTELLIGENCE",
                "session_date": "2026-08-12",
                "dwell_completed_ts": "2026-08-12T13:00:30Z",
                "active_until_ts": "2026-08-12T13:00:30Z",
                "dwell_elapsed_ms": 30012,
                "browser_visible_ms": 30001,
                "row_present": False,
                "row_state": None,
            },
        )
        dwell = self.publisher.websocket.messages[-1]
        self.assertEqual(dwell["type"], "render_dwell_ack")
        self.assertEqual(dwell["dwell_elapsed_ms"], 30012)
        self.assertEqual(dwell["browser_visible_ms"], 30001)
        self.assertNotIn("render-1", self.transport.pending_render_acks)
        self.assertEqual(self.transport.diagnostics.render_dwell_acks_forwarded, 1)

    async def test_wrong_surface_cannot_release_audio_gate(self):
        await self.transport.publish(
            self.publisher,
            {
                "channel": "attention_events",
                "payload": {},
                "require_render_ack": True,
                "render_event_id": "render-2",
                "source_event_id": "source-2",
                "render_ack_surface": "INNOVATION_LAB_MOMENTUM_INTELLIGENCE",
            },
        )
        publisher_count = len(self.publisher.websocket.messages)

        await self.transport.render_ack(
            self.renderer,
            {
                "channel": "attention_events",
                "render_event_id": "render-2",
                "source_event_id": "source-2",
                "surface": "FOUNDING_MEMBERS_MOMENTUM_INTELLIGENCE",
            },
        )

        self.assertEqual(len(self.publisher.websocket.messages), publisher_count)
        self.assertEqual(
            self.renderer.websocket.messages[-1]["code"],
            "RENDER_ACK_NOT_PENDING",
        )
        self.assertIn("render-2", self.transport.pending_render_acks)


class Phase2ReceiptTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.transport = WebSocketTransportServer()
        self.renderer = type("Client", (), {})()
        self.renderer.websocket = FakeWebSocket()
        self.renderer.client_id = "renderer-phase2"
        self.renderer.subscribed_channels = {"raw_ignition"}
        self.transport.clients.add(self.renderer)

    async def register(self, *, page="INNOVATION_LAB", surface="INNOVATION_RAW_IGNITION", browser="browser-1"):
        await self.transport.renderer_presence_message(
            self.renderer,
            {"page": page, "surface": surface, "browser_instance_id": browser, "renderer_version": "raw_renderer_phase2_v2", "session_date": "2099-01-05", "timestamps": {"present_at": "2099-01-05T09:00:00-07:00"}},
        )

    async def register_controller(self, *, page="INNOVATION_LAB", surface="INNOVATION_AUDIBLE_CONTROLLER", browser="browser-1"):
        await self.transport.renderer_presence_message(
            self.renderer,
            {"page": page, "surface": surface, "browser_instance_id": browser, "renderer_version": "audible_controller_phase2_v2", "session_date": "2099-01-05", "timestamps": {"present_at": "2099-01-05T09:00:01-07:00"}},
        )

    @staticmethod
    def highlight(*, page="INNOVATION_LAB", surface="INNOVATION_RAW_IGNITION", browser="browser-1", unified="fixture-1", payload_hash=None):
        return {"channel": "raw_ignition", "receipt_type": "IGNITION_HIGHLIGHT_COMMITTED", "session_date": "2099-01-05", "page": page, "surface": surface, "browser_instance_id": browser, "renderer_version": "raw_renderer_phase2_v2", "source_event_id": "jd_hh_v1_fixture", "unified_event_id": unified, "symbol": "ZZTEST", "payload_hash": payload_hash or "a" * 64, "alert_class": "IGNITION", "timestamps": {"highlight_committed_at": "2099-01-05T09:00:05-07:00"}}

    @staticmethod
    def audio(*, page="INNOVATION_LAB", browser="browser-1", unified="fixture-1", payload_hash=None, started="2099-01-05T09:00:06-07:00"):
        return {"channel": "attention_audio_events", "receipt_type": "IGNITION_AUDIO_STARTED", "session_date": "2099-01-05", "page": page, "surface": "INNOVATION_AUDIBLE_CONTROLLER", "browser_instance_id": browser, "controller_version": "audible_controller_phase2_v2", "source_event_id": "jd_hh_v1_fixture", "unified_event_id": unified, "symbol": "ZZTEST", "payload_hash": payload_hash or "a" * 64, "alert_class": "IGNITION", "timestamps": {"started_at": started}}

    async def test_presence_and_exact_highlight_create_versioned_receipts(self):
        await self.register()
        await self.transport.presentation_receipt(self.renderer, self.highlight())
        self.assertEqual(PHASE2_RECEIPT_SCHEMA_VERSION, self.transport.receipt_history[-1]["schema_version"])
        self.assertEqual("IGNITION_HIGHLIGHT_COMMITTED", self.transport.receipt_history[-1]["receipt_type"])
        self.assertEqual("SUCCESS", self.transport.receipt_history[-1]["result"])
        self.assertEqual("presentation_receipt_ack", self.renderer.websocket.messages[-1]["type"])

    async def test_wrong_page_cannot_use_other_page_presence(self):
        await self.register(page="FOUNDING_MEMBERS_COMMAND_CENTER", surface="FOUNDERS_RAW_IGNITION", browser="founders-1")
        await self.transport.presentation_receipt(self.renderer, self.highlight())
        self.assertEqual("FAILED", self.transport.receipt_history[-1]["result"])
        self.assertEqual("PRESENTATION_RECEIPT_REJECTED", self.renderer.websocket.messages[-1]["code"])

    async def test_audio_without_exact_highlight_is_suppressed(self):
        await self.transport.audio_controller_receipt(self.renderer, self.audio())
        receipt = self.transport.receipt_history[-1]
        self.assertEqual("SUPPRESSED", receipt["result"])
        self.assertEqual("AUDIO_SUPPRESSED_PRESENTATION_UNCONFIRMED", receipt["reason_code"])

    async def test_audio_after_same_page_exact_highlight_passes(self):
        await self.register()
        await self.register_controller()
        await self.transport.presentation_receipt(self.renderer, self.highlight())
        await self.transport.audio_controller_receipt(self.renderer, self.audio())
        receipt = self.transport.receipt_history[-1]
        self.assertEqual("SUCCESS", receipt["result"])
        self.assertEqual("IGNITION_AUDIO_STARTED", receipt["receipt_type"])

    async def test_founders_highlight_cannot_release_innovation_audio(self):
        await self.register(page="FOUNDING_MEMBERS_COMMAND_CENTER", surface="FOUNDERS_RAW_IGNITION", browser="founders-1")
        await self.transport.presentation_receipt(self.renderer, self.highlight(page="FOUNDING_MEMBERS_COMMAND_CENTER", surface="FOUNDERS_RAW_IGNITION", browser="founders-1"))
        await self.transport.audio_controller_receipt(self.renderer, self.audio())
        self.assertEqual("SUPPRESSED", self.transport.receipt_history[-1]["result"])

    async def test_hash_mismatch_suppresses_audio(self):
        await self.register()
        await self.transport.presentation_receipt(self.renderer, self.highlight(payload_hash="a" * 64))
        await self.transport.audio_controller_receipt(self.renderer, self.audio(payload_hash="b" * 64))
        self.assertEqual("SUPPRESSED", self.transport.receipt_history[-1]["result"])

    async def test_audio_timestamp_before_highlight_is_suppressed(self):
        await self.register()
        await self.register_controller()
        await self.transport.presentation_receipt(self.renderer, self.highlight())
        await self.transport.audio_controller_receipt(self.renderer, self.audio(started="2099-01-05T09:00:04-07:00"))
        self.assertEqual("SUPPRESSED", self.transport.receipt_history[-1]["result"])

    async def test_invalid_highlight_timestamp_is_rejected(self):
        await self.register()
        invalid = self.highlight()
        invalid["timestamps"] = {"highlight_committed_at": "not-a-timestamp"}
        await self.transport.presentation_receipt(self.renderer, invalid)
        self.assertEqual("FAILED", self.transport.receipt_history[-1]["result"])
        self.assertEqual("INVALID_HIGHLIGHT_COMMIT_TIMESTAMP", self.transport.receipt_history[-1]["reason_code"])

    async def test_expired_presence_rejects_render_receipt(self):
        await self.register()
        presence = self.transport.renderer_presence[("INNOVATION_LAB", "INNOVATION_RAW_IGNITION", "browser-1")]
        presence.observed_at -= 60
        await self.transport.presentation_receipt(self.renderer, self.highlight())
        self.assertEqual("FAILED", self.transport.receipt_history[-1]["result"])

    async def test_duplicate_browser_instance_is_explicit(self):
        await self.register()
        second = type("Client", (), {})()
        second.websocket = FakeWebSocket()
        second.client_id = "second"
        second.subscribed_channels = {"raw_ignition"}
        self.transport.clients.add(second)
        await self.transport.renderer_presence_message(second, {"page": "INNOVATION_LAB", "surface": "INNOVATION_RAW_IGNITION", "browser_instance_id": "browser-1", "renderer_version": "raw_renderer_phase2_v2", "session_date": "2099-01-05", "timestamps": {"present_at": "2099-01-05T09:00:01-07:00"}})
        self.assertEqual("DUPLICATE_BROWSER_INSTANCE_REPLACED", self.transport.receipt_history[-1]["reason_code"])

    async def test_batch_routes_each_receipt(self):
        await self.register()
        item = self.highlight()
        await self.transport.batch_render_receipts(self.renderer, {"receipts": [item, {**item, "receipt_type": "RAW_BROWSER_ROW_RENDERED", "timestamps": {"dom_committed_at": "2099-01-05T09:00:04-07:00"}}]})
        self.assertEqual("RAW_BROWSER_ROW_RENDERED", self.transport.receipt_history[-1]["receipt_type"])

    async def test_server_restart_changes_instance_identity(self):
        second = WebSocketTransportServer()
        self.assertNotEqual(self.transport.server_instance_id, second.server_instance_id)

    async def test_v1_publish_contract_remains_valid(self):
        publisher = type("Client", (), {})()
        publisher.websocket = FakeWebSocket()
        publisher.client_id = "publisher-v1"
        publisher.subscribed_channels = set()
        self.transport.clients.add(publisher)
        await self.transport.publish(publisher, {"channel": "market_leaders", "session_date": "2099-01-05", "payload_version": "market_leaders_http_payload_v1", "payload": {"leaders": []}})
        self.assertEqual("publish_ack", publisher.websocket.messages[-1]["type"])
        self.assertEqual(1, publisher.websocket.messages[-1]["sequence"])


if __name__ == "__main__":
    unittest.main()
