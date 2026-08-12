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

from websocket_transport_server import WebSocketTransportServer


class FakeWebSocket:
    def __init__(self):
        self.messages = []

    async def send(self, payload):
        self.messages.append(json.loads(payload))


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


if __name__ == "__main__":
    unittest.main()
