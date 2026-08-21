import asyncio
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
    LatestPayload,
    PHASE2_RECEIPT_SCHEMA_VERSION,
    RELEASE_LEASE_TTL_SECONDS,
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
        self.assertIn("attention_state_sync", configured)
        self.assertIn("market_leaders", configured)


class AttentionRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.transport = WebSocketTransportServer()
        self.client = type("Client", (), {})()
        self.client.websocket = FakeWebSocket()
        self.client.client_id = "recovery-client"
        self.client.subscribed_channels = {"attention_state_sync"}

    def add(self, channel, sequence, payload):
        item = LatestPayload(
            channel=channel,
            sequence=sequence,
            session_date="2099-01-05",
            payload_version="test",
            payload=payload,
            received_ts="2099-01-05T09:00:00Z",
        )
        self.transport.cache.set(item)
        self.transport.sequences._sequences[channel] = sequence
        if channel == "attention_events":
            self.transport.replay.append(item)

    async def recover(self):
        await self.transport.attention_recovery_request(
            self.client,
            {
                "request_id": "request-1",
                "session_date": "2099-01-05",
                "page": "INNOVATION_LAB",
                "surface": "RAW",
                "browser_instance_id": "browser-1",
                "last_event_sequence": 9,
            },
        )
        return self.client.websocket.messages[-1]

    async def test_snapshot_plus_contiguous_suffix(self):
        self.add(
            "attention_state_sync",
            1,
            {
                "session_date": "2099-01-05",
                "snapshot_watermark": 10,
                "snapshot_v2": {"lifecycles": {}, "hod_milestones": {}, "raw_local_highlights": {}},
            },
        )
        self.add("attention_events", 11, {"message_kind": "STATE_DELTA"})
        self.add("attention_events", 12, {"message_kind": "STATE_DELTA"})
        message = await self.recover()
        self.assertEqual("attention_recovery_bundle", message["type"])
        self.assertEqual([11, 12], [item["sequence"] for item in message["events"]])
        self.assertEqual(12, message["high_watermark"])

    async def test_gap_fails_closed(self):
        self.add(
            "attention_state_sync",
            1,
            {
                "session_date": "2099-01-05",
                "snapshot_watermark": 10,
                "snapshot_v2": {"lifecycles": {}, "hod_milestones": {}, "raw_local_highlights": {}},
            },
        )
        self.add("attention_events", 12, {"message_kind": "STATE_DELTA"})
        message = await self.recover()
        self.assertEqual("attention_recovery_unavailable", message["type"])
        self.assertEqual("RECOVERY_GAP", message["reason_code"])

    async def test_recovery_transmission_cannot_block_live_event_delivery(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        class SlowRecoveryWebSocket(FakeWebSocket):
            async def send(self, payload):
                entered.set()
                await release.wait()
                await super().send(payload)

        self.client.websocket = SlowRecoveryWebSocket()
        self.add(
            "attention_state_sync",
            1,
            {
                "session_date": "2099-01-05",
                "snapshot_watermark": 0,
                "snapshot_v2": {
                    "lifecycles": {f"S{index}|1": {"payload": "x" * 2048} for index in range(256)},
                    "hod_milestones": {},
                    "raw_local_highlights": {},
                },
            },
        )
        recovery_task = asyncio.create_task(self.recover())
        await asyncio.wait_for(entered.wait(), timeout=1.0)

        publisher = type("Client", (), {})()
        publisher.websocket = FakeWebSocket()
        publisher.client_id = "publisher"
        publisher.subscribed_channels = set()
        renderer = type("Client", (), {})()
        renderer.websocket = FakeWebSocket()
        renderer.client_id = "live-renderer"
        renderer.subscribed_channels = {"attention_events"}
        self.transport.clients.update({self.client, publisher, renderer})
        await asyncio.wait_for(
            self.transport.publish(
                publisher,
                {
                    "channel": "attention_events",
                    "session_date": "2099-01-05",
                    "payload_version": "bounded-live-test",
                    "payload": {"message_kind": "STATE_DELTA"},
                },
            ),
            timeout=0.1,
        )
        self.assertEqual("feed_update", renderer.websocket.messages[-1]["type"])
        release.set()
        await asyncio.wait_for(recovery_task, timeout=1.0)


class RenderAckTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.transport = WebSocketTransportServer(lease_authority_key="test-lease-authority-key")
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


class ReleaseBrowserLeaseTests(unittest.IsolatedAsyncioTestCase):
    SESSION = "2099-01-05"
    PAGE = "INNOVATION_LAB"
    RELEASE_SURFACE = "INNOVATION_LOCAL_AUDIO_RELEASE"
    RENDER_SURFACE = "INNOVATION_LAB_MOMENTUM_INTELLIGENCE"
    VERIFIER = "a" * 64

    async def asyncSetUp(self):
        self.transport = WebSocketTransportServer(lease_authority_key="test-lease-authority-key")
        self.publisher = type("Client", (), {})()
        self.publisher.websocket = FakeWebSocket()
        self.publisher.client_id = "lease-authority"
        self.publisher.subscribed_channels = set()
        self.browser = type("Client", (), {})()
        self.browser.websocket = FakeWebSocket()
        self.browser.client_id = "local-operator"
        self.browser.subscribed_channels = {"attention_events"}
        self.transport.clients.update({self.publisher, self.browser})

    async def challenge(self, challenge_id="challenge-1", verifier=None):
        await self.transport.release_lease_challenge_create(
            self.publisher,
            {
                "challenge_id": challenge_id,
                "publish_key": "test-lease-authority-key",
                "challenge_salt": "salt-1",
                "challenge_verifier_sha256": verifier or self.VERIFIER,
                "session_date_mt": self.SESSION,
                "release_page": self.PAGE,
                "release_surface": self.RELEASE_SURFACE,
                "role": "LOCAL_OPERATOR",
            },
        )

    async def acquire(self, browser=None, challenge_id="challenge-1", response=None, browser_id="browser-operator-1"):
        target = browser or self.browser
        await self.transport.release_lease_acquire(
            target,
            {
                "challenge_id": challenge_id,
                "challenge_response_sha256": response or self.VERIFIER,
                "session_date_mt": self.SESSION,
                "release_page": self.PAGE,
                "release_surface": self.RELEASE_SURFACE,
                "role": "LOCAL_OPERATOR",
                "release_browser_instance_id": browser_id,
                "renderer_version": "audible_controller_phase2_v2_lease_v1_1_b",
            },
        )
        return target.websocket.messages[-1]

    async def active_lease(self):
        await self.challenge()
        grant = await self.acquire()
        scope = (self.SESSION, self.PAGE, self.RELEASE_SURFACE)
        return self.transport.release_browser_leases[scope], grant

    @staticmethod
    def lease_message(lease, grant):
        return {
            "session_date_mt": lease.session_date_mt,
            "release_page": lease.release_page,
            "release_surface": lease.release_surface,
            "release_lease_id": lease.release_lease_id,
            "release_lease_generation": lease.release_lease_generation,
            "release_browser_instance_id": lease.release_browser_instance_id,
            "lease_token": grant["lease_token"],
        }

    async def test_explicit_challenge_acquires_single_private_lease(self):
        lease, grant = await self.active_lease()
        self.assertEqual("release_lease_grant", grant["type"])
        self.assertTrue(lease.active)
        self.assertEqual("LOCAL_OPERATOR", lease.role)
        challenge_broadcast = next(message for message in self.browser.websocket.messages if message["type"] == "release_lease_challenge")
        self.assertNotIn("challenge_verifier_sha256", challenge_broadcast)
        self.assertNotIn("lease_token", self.publisher.websocket.messages[-1])

    async def test_wrong_response_does_not_consume_challenge(self):
        await self.challenge()
        rejected = await self.acquire(response="b" * 64)
        self.assertEqual("LEASE_CHALLENGE_RESPONSE_REJECTED", rejected["code"])
        self.assertFalse(self.transport.release_lease_challenges["challenge-1"].consumed)
        grant = await self.acquire()
        self.assertEqual("release_lease_grant", grant["type"])

    async def test_unauthenticated_authority_cannot_create_challenge(self):
        await self.transport.release_lease_challenge_create(
            self.publisher,
            {
                "challenge_id": "unauthorized",
                "challenge_salt": "salt",
                "challenge_verifier_sha256": self.VERIFIER,
                "session_date_mt": self.SESSION,
                "release_page": self.PAGE,
                "release_surface": self.RELEASE_SURFACE,
                "role": "LOCAL_OPERATOR",
            },
        )
        self.assertEqual("UNAUTHORIZED_LEASE_AUTHORITY", self.publisher.websocket.messages[-1]["code"])
        self.assertNotIn("unauthorized", self.transport.release_lease_challenges)

    async def test_expired_and_replayed_challenge_fail_closed(self):
        await self.challenge("expired")
        self.transport.release_lease_challenges["expired"].expires_at -= 61
        expired = await self.acquire(challenge_id="expired")
        self.assertEqual("LEASE_CHALLENGE_NOT_ACTIVE", expired["code"])

        await self.challenge("single-use")
        first = await self.acquire(challenge_id="single-use")
        self.assertEqual("release_lease_grant", first["type"])
        replay = await self.acquire(challenge_id="single-use")
        self.assertEqual("LEASE_CHALLENGE_NOT_ACTIVE", replay["code"])

    async def test_public_mobile_and_standby_roles_cannot_acquire(self):
        for index, role in enumerate(("PUBLIC", "MOBILE", "STANDBY"), start=1):
            challenge_id = f"role-{index}"
            await self.challenge(challenge_id)
            await self.transport.release_lease_acquire(
                self.browser,
                {
                    "challenge_id": challenge_id,
                    "challenge_response_sha256": self.VERIFIER,
                    "session_date_mt": self.SESSION,
                    "release_page": self.PAGE,
                    "release_surface": self.RELEASE_SURFACE,
                    "role": role,
                    "release_browser_instance_id": f"browser-{role.lower()}",
                },
            )
            self.assertEqual("LEASE_CHALLENGE_RESPONSE_REJECTED", self.browser.websocket.messages[-1]["code"])
            self.assertFalse(self.transport.release_lease_challenges[challenge_id].consumed)

    async def test_second_tab_cannot_steal_active_lease(self):
        await self.active_lease()
        second = type("Client", (), {})()
        second.websocket = FakeWebSocket()
        second.client_id = "duplicate-tab"
        second.subscribed_channels = {"attention_events"}
        self.transport.clients.add(second)
        await self.challenge("challenge-2", "b" * 64)
        result = await self.acquire(second, "challenge-2", "b" * 64, "browser-operator-2")
        self.assertEqual("RELEASE_LEASE_ALREADY_HELD", result["code"])
        scope = (self.SESSION, self.PAGE, self.RELEASE_SURFACE)
        self.assertIs(self.browser, self.transport.release_browser_leases[scope].browser_client)

    async def test_heartbeat_renews_without_phase2_receipt(self):
        lease, grant = await self.active_lease()
        before = lease.expires_at
        receipt_count = len(self.transport.receipt_history)
        lease.expires_at -= 20
        await self.transport.release_lease_heartbeat(self.browser, self.lease_message(lease, grant))
        self.assertEqual("release_lease_heartbeat_ack", self.browser.websocket.messages[-1]["type"])
        self.assertGreater(lease.expires_at, before - 1)
        self.assertEqual(receipt_count, len(self.transport.receipt_history))

    async def test_socket_close_revokes_then_exact_browser_rebinds_with_incremented_generation(self):
        lease, grant = await self.active_lease()
        await self.transport._revoke_release_leases_for_client(self.browser, "SOCKET_CLOSED")
        self.transport.clients.discard(self.browser)
        self.assertFalse(lease.active)
        replacement = type("Client", (), {})()
        replacement.websocket = FakeWebSocket()
        replacement.client_id = "operator-refresh"
        replacement.subscribed_channels = {"attention_events"}
        self.transport.clients.add(replacement)
        message = self.lease_message(lease, grant)
        await self.transport.release_lease_rebind(replacement, message)
        self.assertEqual("release_lease_rebind_ack", replacement.websocket.messages[-1]["type"])
        self.assertTrue(lease.active)
        self.assertEqual(2, lease.release_lease_generation)
        self.assertIs(replacement, lease.browser_client)

    async def test_wrong_browser_cannot_rebind(self):
        lease, grant = await self.active_lease()
        await self.transport._revoke_release_leases_for_client(self.browser, "SOCKET_CLOSED")
        self.transport.clients.discard(self.browser)
        replacement = type("Client", (), {})()
        replacement.websocket = FakeWebSocket()
        replacement.client_id = "wrong-browser"
        replacement.subscribed_channels = {"attention_events"}
        self.transport.clients.add(replacement)
        message = self.lease_message(lease, grant)
        message["release_browser_instance_id"] = "browser-attacker"
        await self.transport.release_lease_rebind(replacement, message)
        self.assertEqual("RELEASE_LEASE_REBIND_REJECTED", replacement.websocket.messages[-1]["code"])
        self.assertFalse(lease.active)

    async def test_expiry_and_explicit_release_fail_closed(self):
        lease, grant = await self.active_lease()
        lease.expires_at -= RELEASE_LEASE_TTL_SECONDS + 1
        await self.transport.release_lease_heartbeat(self.browser, self.lease_message(lease, grant))
        self.assertEqual("RELEASE_LEASE_HEARTBEAT_REJECTED", self.browser.websocket.messages[-1]["code"])
        self.assertFalse(lease.active)

        await self.challenge("challenge-release", "c" * 64)
        new_grant = await self.acquire(challenge_id="challenge-release", response="c" * 64)
        new_lease = self.transport.release_browser_leases[(self.SESSION, self.PAGE, self.RELEASE_SURFACE)]
        await self.transport.release_lease_release(self.browser, self.lease_message(new_lease, new_grant))
        self.assertEqual("release_lease_release_ack", self.browser.websocket.messages[-1]["type"])
        self.assertFalse(new_lease.active)

    async def test_session_rollover_revokes_prior_session(self):
        lease, _grant = await self.active_lease()
        await self.transport.release_lease_challenge_create(
            self.publisher,
            {
                "publish_key": "test-lease-authority-key",
                "challenge_id": "next-session",
                "challenge_salt": "salt-next",
                "challenge_verifier_sha256": "f" * 64,
                "session_date_mt": "2099-01-06",
                "release_page": self.PAGE,
                "release_surface": self.RELEASE_SURFACE,
                "role": "LOCAL_OPERATOR",
            },
        )
        self.assertFalse(lease.active)
        self.assertEqual("SESSION_ROLLOVER", lease.revoked_reason)

    async def publish_lease_required(self, render_event_id="render-lease-1"):
        await self.transport.publish(
            self.publisher,
            {
                "channel": "attention_events",
                "session_date": self.SESSION,
                "payload_version": "ems_attention_visual_v1_local_audio",
                "payload": {},
                "require_render_ack": True,
                "release_lease_required": True,
                "render_event_id": render_event_id,
                "source_event_id": "source-lease-1",
                "unified_event_id": "unified-lease-1",
                "render_ack_surface": self.RENDER_SURFACE,
                "session_date_mt": self.SESSION,
                "release_page": self.PAGE,
                "release_surface": self.RELEASE_SURFACE,
                "canonical_payload_hash": "d" * 64,
                "renderer_version": "mi_renderer_phase2_v2_lease_v1_1_b",
                "presentation_attempt": 1,
            },
        )

    def valid_render_ack(self, lease, grant, render_event_id="render-lease-1"):
        return {
            "channel": "attention_events",
            "render_event_id": render_event_id,
            "source_event_id": "source-lease-1",
            "unified_event_id": "unified-lease-1",
            "surface": self.RENDER_SURFACE,
            "session_date": self.SESSION,
            "session_date_mt": self.SESSION,
            "release_page": self.PAGE,
            "release_surface": self.RELEASE_SURFACE,
            "canonical_payload_hash": "d" * 64,
            "renderer_version": "mi_renderer_phase2_v2_lease_v1_1_b",
            "presentation_attempt": 1,
            "dom_committed_ts": "2099-01-05T16:00:00Z",
            "browser_received_ts": "2099-01-05T15:59:59.950Z",
            "row_state": {"state": "QUALIFIED_ACTIVE", "row_present": True},
            **self.lease_message(lease, grant),
        }

    async def test_invalid_ack_does_not_consume_pending_then_exact_ack_forwards_without_token(self):
        lease, grant = await self.active_lease()
        await self.publish_lease_required()
        invalid = self.valid_render_ack(lease, grant)
        invalid["canonical_payload_hash"] = "e" * 64
        await self.transport.render_ack(self.browser, invalid)
        self.assertEqual("RENDER_ACK_LEASE_REJECTED", self.browser.websocket.messages[-1]["code"])
        self.assertFalse(self.transport.pending_render_acks["render-lease-1"].dom_committed)

        await self.transport.render_ack(self.browser, self.valid_render_ack(lease, grant))
        forwarded = self.publisher.websocket.messages[-1]
        self.assertEqual("render_ack", forwarded["type"])
        self.assertTrue(forwarded["release_lease_validated"])
        self.assertEqual(self.SESSION, forwarded["session_date_mt"])
        self.assertEqual("d" * 64, forwarded["canonical_payload_hash"])
        self.assertNotIn("lease_token", forwarded)
        self.assertTrue(self.transport.pending_render_acks["render-lease-1"].dom_committed)

    async def test_public_unleased_ack_cannot_release_and_pending_survives(self):
        await self.publish_lease_required("render-public")
        message = {
            "channel": "attention_events",
            "render_event_id": "render-public",
            "source_event_id": "source-lease-1",
            "surface": self.RENDER_SURFACE,
            "session_date": self.SESSION,
        }
        await self.transport.render_ack(self.browser, message)
        self.assertEqual("RENDER_ACK_LEASE_REJECTED", self.browser.websocket.messages[-1]["code"])
        self.assertFalse(self.transport.pending_render_acks["render-public"].dom_committed)

    async def test_wrong_generation_page_surface_and_renderer_are_rejected_without_consuming_pending(self):
        lease, grant = await self.active_lease()
        for index, mutation in enumerate((
            {"release_lease_generation": 99},
            {"release_page": "FOUNDING_MEMBERS_COMMAND_CENTER"},
            {"release_surface": "OTHER_RELEASE_SURFACE"},
            {"renderer_version": "wrong-renderer"},
        ), start=1):
            render_id = f"render-negative-{index}"
            await self.publish_lease_required(render_id)
            message = self.valid_render_ack(lease, grant, render_id)
            message.update(mutation)
            await self.transport.render_ack(self.browser, message)
            self.assertEqual("RENDER_ACK_LEASE_REJECTED", self.browser.websocket.messages[-1]["code"])
            self.assertFalse(self.transport.pending_render_acks[render_id].dom_committed)

    async def test_malformed_generation_fails_closed_without_handler_exception(self):
        lease, grant = await self.active_lease()
        await self.publish_lease_required("render-malformed-generation")
        message = self.valid_render_ack(lease, grant, "render-malformed-generation")
        message["release_lease_generation"] = "not-an-integer"
        await self.transport.render_ack(self.browser, message)
        self.assertEqual("RENDER_ACK_LEASE_REJECTED", self.browser.websocket.messages[-1]["code"])
        self.assertFalse(self.transport.pending_render_acks["render-malformed-generation"].dom_committed)

    async def test_ack_after_650_ms_deadline_cannot_authorize_release(self):
        lease, grant = await self.active_lease()
        await self.publish_lease_required("render-late")
        pending = self.transport.pending_render_acks["render-late"]
        pending.created_at -= 0.651
        await self.transport.render_ack(self.browser, self.valid_render_ack(lease, grant, "render-late"))
        self.assertEqual("RENDER_ACK_LEASE_DEADLINE", self.browser.websocket.messages[-1]["code"])
        self.assertFalse(pending.dom_committed)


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
