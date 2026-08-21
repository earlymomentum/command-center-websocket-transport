"""
Command Center WebSocket Transport Server - Milestone 1

Standalone transport infrastructure only. This server does not import or call
any certified screener, bridge, renderer, Wix endpoint, or trading logic.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import os
import secrets
import signal
import uuid
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, Optional, Set
from zoneinfo import ZoneInfo

import websockets
from websockets.exceptions import ConnectionClosed


PROTOCOL_VERSION = "websocket_protocol_v1"
TRANSPORT_VERSION = "transport_m2_railway_ready"
PHASE2_RECEIPT_SCHEMA_VERSION = "ems_unified_lifecycle_receipt_v2"
PHASE2_TRANSPORT_VERSION = "transport_phase2_v2_event_recovery_candidate_v1_3ai"
DEFAULT_HOST = os.environ.get("HOST", "127.0.0.1")
DEFAULT_PORT = int(os.environ.get("PORT", "8765"))
HEARTBEAT_SECONDS = 15
RENDER_ACK_TTL_SECONDS = 45.0
RELEASE_RENDER_ACK_DEADLINE_SECONDS = 0.650
RELEASE_CHALLENGE_TTL_SECONDS = 60.0
RELEASE_LEASE_HEARTBEAT_SECONDS = 15.0
RELEASE_LEASE_TTL_SECONDS = 75.0
PUBLISH_KEY = os.environ.get("EMS_WS_PUBLISH_KEY", "").strip()
ALLOWED_CHANNELS_ENV = os.environ.get("EMS_WS_ALLOWED_CHANNELS", "").strip()


CHANNELS: Dict[str, Dict[str, str]] = {
    "market_leaders": {"authority": "Tier 2 / Market Leaders"},
    "market_leaders_ws_shadow": {"authority": "Tier 2 Polygon WebSocket Market Leaders shadow"},
    "raw_ignition": {"authority": "Jump Detector / Filtered Jump Detector delivery path"},
    "ignition_continuation": {"authority": "Momentum Engine"},
    "momentum_watchlist": {"authority": "Higher High Quality Filter"},
    "high_of_day": {"authority": "High-of-Day Intelligence"},
    "vwap": {"authority": "VWAP Intelligence"},
    "ems_attention_dev": {"authority": "EMS Attention synthetic development only"},
    "ems_attention_stage": {"authority": "EMS Attention real-source internal validation only"},
    "attention_events": {"authority": "EMS Attention production lifecycle authority"},
    "attention_state_sync": {"authority": "EMS Attention bounded recovery-state authority"},
    "attention_audio_events": {"authority": "EMS Attention browser audio mirror authority"},
    "phase2_receipts": {"authority": "EMS Unified Lifecycle Phase 2 transport receipts"},
}


def allowed_channels_from_env(value: str) -> Set[str]:
    allowed_channels = {
        channel.strip()
        for channel in value.split(",")
        if channel.strip()
    }
    # Phase 2 receipts are additive transport evidence, not a feed that may be
    # disabled by the legacy production allowlist.
    allowed_channels.add("phase2_receipts")
    # Recovery state is an additive Phase 2 control plane.  It remains
    # available when a legacy deployment allowlist predates this channel.
    allowed_channels.add("attention_state_sync")
    return allowed_channels


if ALLOWED_CHANNELS_ENV:
    allowed_channels = allowed_channels_from_env(ALLOWED_CHANNELS_ENV)
    CHANNELS = {
        channel: metadata
        for channel, metadata in CHANNELS.items()
        if channel in allowed_channels
    }


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def phase2_timestamp(value: Any) -> Optional[datetime]:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            return None
        return parsed
    except (TypeError, ValueError):
        return None


def ems_session_date() -> str:
    current = datetime.now(ZoneInfo("America/Denver"))
    if current.hour < 2:
        current = current.replace(tzinfo=None) - timedelta(days=1)
    return current.date().isoformat()


def encode(message: Dict[str, Any]) -> str:
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False)


@dataclass
class LatestPayload:
    channel: str
    sequence: int
    session_date: str
    payload_version: str
    payload: Any
    received_ts: str


@dataclass
class TransportDiagnostics:
    active_connections: int = 0
    messages_received: int = 0
    messages_sent: int = 0
    malformed_messages: int = 0
    unknown_channels: int = 0
    duplicate_subscriptions: int = 0
    payload_updates: int = 0
    subscribe_requests: int = 0
    unsubscribe_requests: int = 0
    heartbeat_sent: int = 0
    reconnect_count: int = 0
    render_ack_requests: int = 0
    render_acks_forwarded: int = 0
    render_acks_rejected: int = 0
    render_dwell_acks_forwarded: int = 0
    render_dwell_acks_rejected: int = 0
    release_challenges_created: int = 0
    release_leases_acquired: int = 0
    release_leases_rebound: int = 0
    release_leases_released: int = 0
    release_leases_expired: int = 0
    release_lease_messages_rejected: int = 0
    lease_render_acks_forwarded: int = 0
    lease_render_acks_rejected: int = 0
    latest_sequence: Dict[str, int] = field(default_factory=dict)
    latest_payload_ts: Dict[str, str] = field(default_factory=dict)

    def snapshot(self) -> Dict[str, Any]:
        return {
            "active_connections": self.active_connections,
            "messages_received": self.messages_received,
            "messages_sent": self.messages_sent,
            "malformed_messages": self.malformed_messages,
            "unknown_channels": self.unknown_channels,
            "duplicate_subscriptions": self.duplicate_subscriptions,
            "payload_updates": self.payload_updates,
            "subscribe_requests": self.subscribe_requests,
            "unsubscribe_requests": self.unsubscribe_requests,
            "heartbeat_sent": self.heartbeat_sent,
            "reconnect_count": self.reconnect_count,
            "render_ack_requests": self.render_ack_requests,
            "render_acks_forwarded": self.render_acks_forwarded,
            "render_acks_rejected": self.render_acks_rejected,
            "render_dwell_acks_forwarded": self.render_dwell_acks_forwarded,
            "render_dwell_acks_rejected": self.render_dwell_acks_rejected,
            "release_challenges_created": self.release_challenges_created,
            "release_leases_acquired": self.release_leases_acquired,
            "release_leases_rebound": self.release_leases_rebound,
            "release_leases_released": self.release_leases_released,
            "release_leases_expired": self.release_leases_expired,
            "release_lease_messages_rejected": self.release_lease_messages_rejected,
            "lease_render_acks_forwarded": self.lease_render_acks_forwarded,
            "lease_render_acks_rejected": self.lease_render_acks_rejected,
            "latest_sequence": dict(self.latest_sequence),
            "latest_payload_ts": dict(self.latest_payload_ts),
        }


class ChannelRegistry:
    def __init__(self, channels: Dict[str, Dict[str, str]]) -> None:
        self._channels = dict(channels)

    def exists(self, channel: str) -> bool:
        return channel in self._channels

    def all_channels(self) -> Dict[str, Dict[str, str]]:
        return dict(self._channels)

    def validate_many(self, channels: Iterable[str]) -> tuple[list[str], list[str]]:
        valid: list[str] = []
        invalid: list[str] = []
        for channel in channels:
            if self.exists(channel):
                valid.append(channel)
            else:
                invalid.append(channel)
        return valid, invalid


class SequenceManager:
    def __init__(self) -> None:
        self._sequences: Dict[str, int] = {channel: 0 for channel in CHANNELS}

    def next(self, channel: str) -> int:
        self._sequences[channel] = self._sequences.get(channel, 0) + 1
        return self._sequences[channel]

    def snapshot(self) -> Dict[str, int]:
        return dict(self._sequences)


class LatestPayloadCache:
    def __init__(self) -> None:
        self._payloads: Dict[str, LatestPayload] = {}

    def set(self, payload: LatestPayload) -> None:
        self._payloads[payload.channel] = payload

    def get(self, channel: str) -> Optional[LatestPayload]:
        return self._payloads.get(channel)

    def snapshot(self) -> Dict[str, Dict[str, Any]]:
        return {
            channel: {
                "sequence": item.sequence,
                "session_date": item.session_date,
                "payload_version": item.payload_version,
                "received_ts": item.received_ts,
            }
            for channel, item in self._payloads.items()
        }


class SequencedReplayBuffer:
    """Bounded, exact-sequence recovery authority for small live envelopes."""

    def __init__(self, max_items: int = 4096) -> None:
        self._items: deque[LatestPayload] = deque(maxlen=max_items)

    def append(self, payload: LatestPayload) -> None:
        self._items.append(payload)

    def range_after(
        self,
        channel: str,
        watermark: int,
        high_watermark: int,
    ) -> tuple[list[LatestPayload], bool]:
        if high_watermark <= watermark:
            return [], True
        selected = [
            item
            for item in self._items
            if item.channel == channel and watermark < item.sequence <= high_watermark
        ]
        selected.sort(key=lambda item: item.sequence)
        expected = list(range(watermark + 1, high_watermark + 1))
        return selected, [item.sequence for item in selected] == expected

    def snapshot(self) -> Dict[str, Any]:
        by_channel: Dict[str, list[int]] = {}
        for item in self._items:
            by_channel.setdefault(item.channel, []).append(item.sequence)
        return {
            channel: {
                "count": len(sequences),
                "first_sequence": sequences[0],
                "last_sequence": sequences[-1],
            }
            for channel, sequences in by_channel.items()
        }


@dataclass(eq=False)
class ClientConnection:
    websocket: Any
    client_id: str
    subscribed_channels: Set[str] = field(default_factory=set)


@dataclass
class PendingRenderAck:
    publisher: ClientConnection
    channel: str
    render_event_id: str
    source_event_id: str
    surface: str
    created_at: float
    dom_committed: bool = False
    release_lease_required: bool = False
    session_date_mt: str = ""
    release_page: str = ""
    release_surface: str = ""
    canonical_payload_hash: str = ""
    unified_event_id: str = ""
    renderer_version: str = ""
    presentation_attempt: int = 1


@dataclass
class ReleaseLeaseChallenge:
    challenge_id: str
    challenge_salt: str
    verifier_sha256: str
    session_date_mt: str
    release_page: str
    release_surface: str
    role: str
    publisher: ClientConnection
    created_at: float
    expires_at: float
    consumed: bool = False


@dataclass
class ReleaseBrowserLease:
    release_lease_id: str
    token_sha256: str
    release_lease_generation: int
    release_browser_instance_id: str
    release_page: str
    release_surface: str
    session_date_mt: str
    role: str
    browser_client: ClientConnection
    authority_publisher: ClientConnection
    acquired_at: float
    last_renewed_at: float
    expires_at: float
    active: bool = True
    revoked_reason: str = ""


@dataclass
class RendererPresence:
    page: str
    surface: str
    browser_instance_id: str
    renderer_version: str
    client: ClientConnection
    observed_at: float


@dataclass
class HighlightCommit:
    page: str
    surface: str
    browser_instance_id: str
    source_event_id: str
    unified_event_id: str
    payload_hash: str
    alert_class: str
    committed_at: str
    observed_at: float


class WebSocketTransportServer:
    def __init__(self, *, lease_authority_key: Optional[str] = None) -> None:
        self.registry = ChannelRegistry(CHANNELS)
        self.sequences = SequenceManager()
        self.cache = LatestPayloadCache()
        self.replay = SequencedReplayBuffer()
        self.diagnostics = TransportDiagnostics()
        self.clients: Set[ClientConnection] = set()
        self.pending_render_acks: Dict[str, PendingRenderAck] = {}
        self.server_instance_id = f"railway_{uuid.uuid4().hex}"
        self.source_file_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        self.renderer_presence: Dict[tuple[str, str, str], RendererPresence] = {}
        self.highlight_commits: Dict[tuple[str, str, str, str, str], HighlightCommit] = {}
        self.receipt_history: deque[Dict[str, Any]] = deque(maxlen=10000)
        self.release_lease_challenges: Dict[str, ReleaseLeaseChallenge] = {}
        self.release_browser_leases: Dict[tuple[str, str, str], ReleaseBrowserLease] = {}
        self.lease_authority_key = PUBLISH_KEY if lease_authority_key is None else lease_authority_key

    async def handler(self, websocket: Any) -> None:
        client = ClientConnection(websocket=websocket, client_id=f"client-{id(websocket)}")
        self.clients.add(client)
        self.diagnostics.active_connections = len(self.clients)
        self.diagnostics.reconnect_count += 1
        await self.send(client, {"type": "connection_ack", "server_ts": utc_now(), "channels": self.registry.all_channels(), "server_instance_id": self.server_instance_id, "phase2_transport_version": PHASE2_TRANSPORT_VERSION})

        heartbeat_task = asyncio.create_task(self.heartbeat_loop(client))
        try:
            async for raw_message in websocket:
                self.diagnostics.messages_received += 1
                await self.process_message(client, raw_message)
        except ConnectionClosed:
            pass
        finally:
            heartbeat_task.cancel()
            await self._revoke_release_leases_for_client(client, "SOCKET_CLOSED")
            self.clients.discard(client)
            self.pending_render_acks = {
                event_id: pending
                for event_id, pending in self.pending_render_acks.items()
                if pending.publisher is not client
            }
            self.diagnostics.active_connections = len(self.clients)

    async def process_message(self, client: ClientConnection, raw_message: str) -> None:
        try:
            message = json.loads(raw_message)
        except json.JSONDecodeError:
            self.diagnostics.malformed_messages += 1
            await self.send_error(client, "MALFORMED_MESSAGE", "Message was not valid JSON.")
            return

        message_type = message.get("type")
        if message_type == "subscribe":
            await self.subscribe(client, message.get("channels", []))
        elif message_type == "unsubscribe":
            await self.unsubscribe(client, message.get("channels", []))
        elif message_type == "publish":
            await self.publish(client, message)
        elif message_type == "render_ack":
            await self.render_ack(client, message)
        elif message_type == "render_dwell_ack":
            await self.render_dwell_ack(client, message)
        elif message_type == "release_lease_challenge_create":
            await self.release_lease_challenge_create(client, message)
        elif message_type == "release_lease_acquire":
            await self.release_lease_acquire(client, message)
        elif message_type == "release_lease_heartbeat":
            await self.release_lease_heartbeat(client, message)
        elif message_type == "release_lease_rebind":
            await self.release_lease_rebind(client, message)
        elif message_type == "release_lease_release":
            await self.release_lease_release(client, message)
        elif message_type == "renderer_presence":
            await self.renderer_presence_message(client, message)
        elif message_type == "presentation_receipt":
            await self.presentation_receipt(client, message)
        elif message_type == "audio_controller_receipt":
            await self.audio_controller_receipt(client, message)
        elif message_type == "batch_render_receipts":
            await self.batch_render_receipts(client, message)
        elif message_type == "get_phase2_receipts":
            await self.send(client, {"type": "phase2_receipt_batch", "server_instance_id": self.server_instance_id, "receipts": list(self.receipt_history), "server_ts": utc_now()})
        elif message_type == "get_diagnostics":
            await self.send(client, {"type": "diagnostics", "server_ts": utc_now(), "metrics": self.diagnostics.snapshot(), "cache": self.cache.snapshot()})
        elif message_type == "get_latest":
            await self.send_latest(client, message.get("channel"))
        elif message_type == "attention_recovery_request":
            await self.attention_recovery_request(client, message)
        else:
            self.diagnostics.malformed_messages += 1
            await self.send_error(client, "UNKNOWN_MESSAGE_TYPE", f"Unsupported message type: {message_type}")

    async def subscribe(self, client: ClientConnection, channels: Any) -> None:
        self.diagnostics.subscribe_requests += 1
        if not isinstance(channels, list):
            await self.send_error(client, "MALFORMED_MESSAGE", "Subscribe requires a channels list.")
            return

        valid, invalid = self.registry.validate_many(str(channel) for channel in channels)
        if invalid:
            self.diagnostics.unknown_channels += len(invalid)

        duplicates = [channel for channel in valid if channel in client.subscribed_channels]
        self.diagnostics.duplicate_subscriptions += len(duplicates)
        client.subscribed_channels.update(valid)

        await self.send(
            client,
            {
                "type": "subscription_ack",
                "channels": sorted(client.subscribed_channels),
                "invalid_channels": invalid,
                "server_ts": utc_now(),
            },
        )

        for channel in valid:
            await self.send_latest(client, channel)

    async def unsubscribe(self, client: ClientConnection, channels: Any) -> None:
        self.diagnostics.unsubscribe_requests += 1
        if not isinstance(channels, list):
            await self.send_error(client, "MALFORMED_MESSAGE", "Unsubscribe requires a channels list.")
            return

        for channel in channels:
            client.subscribed_channels.discard(str(channel))

        await self.send(client, {"type": "unsubscribe_ack", "channels": sorted(client.subscribed_channels), "server_ts": utc_now()})

    async def publish(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        channel = str(message.get("channel", ""))
        if not self.registry.exists(channel):
            self.diagnostics.unknown_channels += 1
            await self.send_error(client, "CHANNEL_NOT_FOUND", f"Unknown channel: {channel}", channel=channel)
            return

        if PUBLISH_KEY and message.get("publish_key") != PUBLISH_KEY:
            self.diagnostics.malformed_messages += 1
            await self.send_error(client, "UNAUTHORIZED_PUBLISH", "Publish key was missing or invalid.", channel=channel)
            return

        self.expire_render_acks()
        require_render_ack = message.get("require_render_ack") is True
        ack_request = message.get("payload", {}).get("render_ack_request") if isinstance(message.get("payload"), dict) else None
        if not isinstance(ack_request, dict):
            ack_request = {}
        render_event_id = str(message.get("render_event_id") or "")
        source_event_id = str(message.get("source_event_id") or "")
        render_ack_surface = str(message.get("render_ack_surface") or "")
        if require_render_ack and not all(
            (render_event_id, source_event_id, render_ack_surface)
        ):
            self.diagnostics.malformed_messages += 1
            await self.send_error(
                client,
                "MALFORMED_RENDER_ACK_REQUEST",
                "Render acknowledgement requires render_event_id, source_event_id, and render_ack_surface.",
                channel=channel,
            )
            return

        release_lease_required = message.get("release_lease_required") is True
        session_date_mt = str(message.get("session_date_mt") or message.get("session_date") or ack_request.get("session_date_mt") or "")
        release_page = str(message.get("release_page") or ack_request.get("release_page") or "")
        release_surface = str(message.get("release_surface") or ack_request.get("release_surface") or "")
        canonical_payload_hash = str(message.get("canonical_payload_hash") or ack_request.get("canonical_payload_hash") or "")
        unified_event_id = str(message.get("unified_event_id") or ack_request.get("unified_event_id") or source_event_id)
        renderer_version = str(message.get("renderer_version") or ack_request.get("renderer_version") or "")
        presentation_attempt_raw = message.get("presentation_attempt") or ack_request.get("presentation_attempt") or 1
        presentation_attempt = self._safe_int(presentation_attempt_raw, default=0)
        if release_lease_required and (
            not all((session_date_mt, release_page, release_surface, canonical_payload_hash, unified_event_id, renderer_version))
            or presentation_attempt < 1
        ):
            self.diagnostics.malformed_messages += 1
            await self.send_error(
                client,
                "MALFORMED_RELEASE_LEASE_RENDER_REQUEST",
                "Lease-required rendering requires session, release page/surface, canonical hash, unified event ID, and renderer version.",
                channel=channel,
            )
            return

        sequence = self.sequences.next(channel)
        received_ts = utc_now()
        payload = LatestPayload(
            channel=channel,
            sequence=sequence,
            session_date=str(message.get("session_date") or utc_now()[:10]),
            payload_version=str(message.get("payload_version") or "existing_feed_schema"),
            payload=message.get("payload"),
            received_ts=received_ts,
        )
        self.cache.set(payload)
        if channel == "attention_events":
            self.replay.append(payload)
        self.diagnostics.payload_updates += 1
        self.diagnostics.latest_sequence[channel] = sequence
        self.diagnostics.latest_payload_ts[channel] = payload.received_ts

        envelope = self.feed_envelope(payload, delivery_mode="LIVE_UPDATE")
        if require_render_ack:
            self.pending_render_acks[render_event_id] = PendingRenderAck(
                publisher=client,
                channel=channel,
                render_event_id=render_event_id,
                source_event_id=source_event_id,
                surface=render_ack_surface,
                created_at=asyncio.get_running_loop().time(),
                release_lease_required=release_lease_required,
                session_date_mt=session_date_mt,
                release_page=release_page,
                release_surface=release_surface,
                canonical_payload_hash=canonical_payload_hash,
                unified_event_id=unified_event_id,
                renderer_version=renderer_version,
                presentation_attempt=presentation_attempt,
            )
            self.diagnostics.render_ack_requests += 1
        await self.send(
            client,
            {
                "type": "publish_ack",
                "channel": channel,
                "sequence": sequence,
                "received_ts": received_ts,
                "payload_version": payload.payload_version,
                "render_ack_required": require_render_ack,
                "render_event_id": render_event_id or None,
                "release_lease_required": release_lease_required,
            },
        )
        # The publisher waits for publish_ack before it starts waiting for the
        # browser render_ack. Enqueue publish_ack first so a very fast browser
        # cannot race the two acknowledgements and have its render_ack skipped.
        await self.broadcast(channel, envelope)

    async def attention_recovery_request(
        self,
        client: ClientConnection,
        message: Dict[str, Any],
    ) -> None:
        """Return one deterministic snapshot plus its contiguous live suffix.

        A partial suffix is never returned as success.  Clients therefore
        cannot silently converge to a state with an event-shaped hole.
        """
        request_id = str(message.get("request_id") or "")
        session_date = str(message.get("session_date") or "")
        page = str(message.get("page") or "")
        surface = str(message.get("surface") or "")
        browser_instance_id = str(message.get("browser_instance_id") or "")
        last_event_sequence = self._safe_int(message.get("last_event_sequence"), default=-1)
        if (
            not all((request_id, session_date, page, surface, browser_instance_id))
            or last_event_sequence < 0
            or "attention_state_sync" not in client.subscribed_channels
        ):
            await self.send_error(
                client,
                "MALFORMED_ATTENTION_RECOVERY_REQUEST",
                "Recovery requires exact request, session, page, surface, browser, cursor, and the recovery subscription.",
                channel="attention_state_sync",
            )
            return

        snapshot_payload = self.cache.get("attention_state_sync")
        high_watermark = self.sequences.snapshot().get("attention_events", 0)
        if snapshot_payload is None or not isinstance(snapshot_payload.payload, dict):
            await self.send(
                client,
                {
                    "type": "attention_recovery_unavailable",
                    "request_id": request_id,
                    "reason_code": "RECOVERY_SNAPSHOT_UNAVAILABLE",
                    "high_watermark": high_watermark,
                    "server_instance_id": self.server_instance_id,
                    "server_ts": utc_now(),
                },
            )
            return

        recovery_payload = snapshot_payload.payload
        snapshot_session = str(recovery_payload.get("session_date") or snapshot_payload.session_date)
        snapshot_watermark = self._safe_int(recovery_payload.get("snapshot_watermark"), default=-1)
        if snapshot_session != session_date or snapshot_watermark < 0 or snapshot_watermark > high_watermark:
            await self.send(
                client,
                {
                    "type": "attention_recovery_unavailable",
                    "request_id": request_id,
                    "reason_code": "RECOVERY_SNAPSHOT_IDENTITY_OR_WATERMARK_INVALID",
                    "snapshot_session_date": snapshot_session,
                    "snapshot_watermark": snapshot_watermark,
                    "high_watermark": high_watermark,
                    "server_instance_id": self.server_instance_id,
                    "server_ts": utc_now(),
                },
            )
            return

        events, contiguous = self.replay.range_after(
            "attention_events",
            snapshot_watermark,
            high_watermark,
        )
        if not contiguous:
            await self.send(
                client,
                {
                    "type": "attention_recovery_unavailable",
                    "request_id": request_id,
                    "reason_code": "RECOVERY_GAP",
                    "snapshot_watermark": snapshot_watermark,
                    "high_watermark": high_watermark,
                    "available_replay": self.replay.snapshot().get("attention_events"),
                    "server_instance_id": self.server_instance_id,
                    "server_ts": utc_now(),
                },
            )
            return

        bundle = {
            "type": "attention_recovery_bundle",
            "request_id": request_id,
            "session_date": session_date,
            "page": page,
            "surface": surface,
            "browser_instance_id": browser_instance_id,
            "server_instance_id": self.server_instance_id,
            "snapshot_sequence": snapshot_payload.sequence,
            "snapshot_watermark": snapshot_watermark,
            "high_watermark": high_watermark,
            "request_cursor": last_event_sequence,
            "snapshot_payload_hash": hashlib.sha256(
                self._phase2_canonical_json(recovery_payload).encode("utf-8")
            ).hexdigest(),
            "snapshot": recovery_payload,
            "events": [self.feed_envelope(item, delivery_mode="SNAPSHOT_REPLAY") for item in events],
            "server_ts": utc_now(),
        }
        # Recovery serialization is deliberately outside the transport event
        # loop so a large recovery body cannot delay a small live publish.
        await self.send_preencoded(client, await asyncio.to_thread(encode, bundle))

    def expire_render_acks(self) -> None:
        now = asyncio.get_running_loop().time()
        self.pending_render_acks = {
            event_id: pending
            for event_id, pending in self.pending_render_acks.items()
            if now - pending.created_at <= RENDER_ACK_TTL_SECONDS
            and pending.publisher in self.clients
        }

    @staticmethod
    def _sha256_text(value: str) -> str:
        return hashlib.sha256(value.encode("utf-8")).hexdigest()

    @staticmethod
    def _lease_scope(session_date_mt: str, release_page: str, release_surface: str) -> tuple[str, str, str]:
        return (session_date_mt, release_page, release_surface)

    @staticmethod
    def _valid_sha256(value: str) -> bool:
        return len(value) == 64 and all(char in "0123456789abcdef" for char in value.lower())

    @staticmethod
    def _safe_int(value: Any, default: int = 0) -> int:
        try:
            return int(value)
        except (TypeError, ValueError, OverflowError):
            return default

    def _expire_release_state(self) -> None:
        now = asyncio.get_running_loop().time()
        self.release_lease_challenges = {
            challenge_id: challenge
            for challenge_id, challenge in self.release_lease_challenges.items()
            if not challenge.consumed and challenge.expires_at > now and challenge.publisher in self.clients
        }
        for lease in self.release_browser_leases.values():
            if lease.active and lease.expires_at <= now:
                lease.active = False
                lease.revoked_reason = "LEASE_EXPIRED"
                self.diagnostics.release_leases_expired += 1

    async def _lease_error(self, client: ClientConnection, code: str, detail: str) -> None:
        self.diagnostics.release_lease_messages_rejected += 1
        await self.send_error(client, code, detail, channel="attention_events")

    async def _revoke_release_leases_for_client(self, client: ClientConnection, reason: str) -> None:
        now = asyncio.get_running_loop().time()
        for lease in self.release_browser_leases.values():
            if lease.active and lease.browser_client is client:
                lease.active = False
                lease.revoked_reason = reason
                lease.last_renewed_at = now
                if lease.authority_publisher in self.clients:
                    await self.send(lease.authority_publisher, {
                        "type": "release_lease_state",
                        "state": "REVOKED",
                        "reason_code": reason,
                        "release_lease_id": lease.release_lease_id,
                        "release_lease_generation": lease.release_lease_generation,
                        "release_browser_instance_id": lease.release_browser_instance_id,
                        "release_page": lease.release_page,
                        "release_surface": lease.release_surface,
                        "session_date_mt": lease.session_date_mt,
                        "server_ts": utc_now(),
                    })

    async def release_lease_challenge_create(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        self._expire_release_state()
        if not self.lease_authority_key or message.get("publish_key") != self.lease_authority_key:
            await self._lease_error(client, "UNAUTHORIZED_LEASE_AUTHORITY", "Publish key was missing or invalid.")
            return
        challenge_id = str(message.get("challenge_id") or "")
        salt = str(message.get("challenge_salt") or "")
        verifier = str(message.get("challenge_verifier_sha256") or "").lower()
        session = str(message.get("session_date_mt") or "")
        page = str(message.get("release_page") or "")
        surface = str(message.get("release_surface") or "")
        role = str(message.get("role") or "")
        if not all((challenge_id, salt, session, page, surface)) or role != "LOCAL_OPERATOR" or not self._valid_sha256(verifier):
            await self._lease_error(client, "MALFORMED_LEASE_CHALLENGE", "Challenge scope, LOCAL_OPERATOR role, and verifier are required.")
            return
        now = asyncio.get_running_loop().time()
        for lease in self.release_browser_leases.values():
            if lease.active and lease.release_page == page and lease.release_surface == surface and lease.session_date_mt != session:
                lease.active = False
                lease.revoked_reason = "SESSION_ROLLOVER"
        challenge = ReleaseLeaseChallenge(challenge_id, salt, verifier, session, page, surface, role, client, now, now + RELEASE_CHALLENGE_TTL_SECONDS)
        self.release_lease_challenges[challenge_id] = challenge
        self.diagnostics.release_challenges_created += 1
        await self.send(client, {"type": "release_lease_challenge_create_ack", "challenge_id": challenge_id, "expires_in_seconds": RELEASE_CHALLENGE_TTL_SECONDS, "server_ts": utc_now()})
        await self.broadcast("attention_events", {"type": "release_lease_challenge", "challenge_id": challenge_id, "challenge_salt": salt, "session_date_mt": session, "release_page": page, "release_surface": surface, "role": role, "expires_in_seconds": RELEASE_CHALLENGE_TTL_SECONDS, "server_ts": utc_now()})

    async def release_lease_acquire(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        self._expire_release_state()
        challenge_id = str(message.get("challenge_id") or "")
        challenge = self.release_lease_challenges.get(challenge_id)
        response = str(message.get("challenge_response_sha256") or "").lower()
        session = str(message.get("session_date_mt") or "")
        page = str(message.get("release_page") or "")
        surface = str(message.get("release_surface") or "")
        role = str(message.get("role") or "")
        browser = str(message.get("release_browser_instance_id") or "")
        if challenge is None or challenge.consumed:
            await self._lease_error(client, "LEASE_CHALLENGE_NOT_ACTIVE", "Challenge is missing, expired, or already used.")
            return
        if not all((browser, response)) or role != "LOCAL_OPERATOR" or (session, page, surface, role) != (challenge.session_date_mt, challenge.release_page, challenge.release_surface, challenge.role) or not hmac.compare_digest(response, challenge.verifier_sha256):
            await self._lease_error(client, "LEASE_CHALLENGE_RESPONSE_REJECTED", "Challenge response or exact scope was invalid.")
            return
        scope = self._lease_scope(session, page, surface)
        prior = self.release_browser_leases.get(scope)
        if prior is not None and prior.active:
            await self._lease_error(client, "RELEASE_LEASE_ALREADY_HELD", "An active local-operator lease already exists for this scope.")
            return
        challenge.consumed = True
        now = asyncio.get_running_loop().time()
        token = secrets.token_urlsafe(32)
        lease = ReleaseBrowserLease(
            release_lease_id=f"release_lease_{uuid.uuid4().hex}",
            token_sha256=self._sha256_text(token),
            release_lease_generation=1,
            release_browser_instance_id=browser,
            release_page=page,
            release_surface=surface,
            session_date_mt=session,
            role=role,
            browser_client=client,
            authority_publisher=challenge.publisher,
            acquired_at=now,
            last_renewed_at=now,
            expires_at=now + RELEASE_LEASE_TTL_SECONDS,
        )
        self.release_browser_leases[scope] = lease
        self.diagnostics.release_leases_acquired += 1
        await self.send(client, {"type": "release_lease_grant", "release_lease_id": lease.release_lease_id, "release_lease_generation": 1, "release_browser_instance_id": browser, "release_page": page, "release_surface": surface, "session_date_mt": session, "role": role, "lease_token": token, "heartbeat_seconds": RELEASE_LEASE_HEARTBEAT_SECONDS, "expires_in_seconds": RELEASE_LEASE_TTL_SECONDS, "server_ts": utc_now()})
        if challenge.publisher in self.clients:
            await self.send(challenge.publisher, {"type": "release_lease_state", "state": "ACQUIRED", "release_lease_id": lease.release_lease_id, "release_lease_generation": 1, "release_browser_instance_id": browser, "release_page": page, "release_surface": surface, "session_date_mt": session, "role": role, "server_ts": utc_now()})

    def _match_lease_message(self, client: ClientConnection, message: Dict[str, Any], *, allow_disconnected_rebind: bool = False) -> Optional[ReleaseBrowserLease]:
        self._expire_release_state()
        scope = self._lease_scope(str(message.get("session_date_mt") or ""), str(message.get("release_page") or ""), str(message.get("release_surface") or ""))
        lease = self.release_browser_leases.get(scope)
        token = str(message.get("lease_token") or "")
        generation = self._safe_int(message.get("release_lease_generation"), default=0)
        browser = str(message.get("release_browser_instance_id") or "")
        if lease is None or lease.release_lease_id != str(message.get("release_lease_id") or "") or lease.release_lease_generation != generation or lease.release_browser_instance_id != browser or not token or not hmac.compare_digest(lease.token_sha256, self._sha256_text(token)):
            return None
        if allow_disconnected_rebind:
            if lease.active or lease.revoked_reason != "SOCKET_CLOSED" or lease.browser_client in self.clients:
                return None
        elif not lease.active or lease.browser_client is not client:
            return None
        return lease

    async def release_lease_heartbeat(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        lease = self._match_lease_message(client, message)
        if lease is None:
            await self._lease_error(client, "RELEASE_LEASE_HEARTBEAT_REJECTED", "Lease identity, generation, token, connection, or expiry was invalid.")
            return
        now = asyncio.get_running_loop().time()
        lease.last_renewed_at = now
        lease.expires_at = now + RELEASE_LEASE_TTL_SECONDS
        await self.send(client, {"type": "release_lease_heartbeat_ack", "release_lease_id": lease.release_lease_id, "release_lease_generation": lease.release_lease_generation, "expires_in_seconds": RELEASE_LEASE_TTL_SECONDS, "server_ts": utc_now()})

    async def release_lease_rebind(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        lease = self._match_lease_message(client, message, allow_disconnected_rebind=True)
        if lease is None:
            await self._lease_error(client, "RELEASE_LEASE_REBIND_REJECTED", "Only the disconnected exact browser instance with the active token may rebind.")
            return
        now = asyncio.get_running_loop().time()
        lease.release_lease_generation += 1
        lease.browser_client = client
        lease.last_renewed_at = now
        lease.expires_at = now + RELEASE_LEASE_TTL_SECONDS
        lease.active = True
        lease.revoked_reason = ""
        self.diagnostics.release_leases_rebound += 1
        await self.send(client, {"type": "release_lease_rebind_ack", "release_lease_id": lease.release_lease_id, "release_lease_generation": lease.release_lease_generation, "release_browser_instance_id": lease.release_browser_instance_id, "expires_in_seconds": RELEASE_LEASE_TTL_SECONDS, "server_ts": utc_now()})
        if lease.authority_publisher in self.clients:
            await self.send(lease.authority_publisher, {"type": "release_lease_state", "state": "REBOUND", "release_lease_id": lease.release_lease_id, "release_lease_generation": lease.release_lease_generation, "release_browser_instance_id": lease.release_browser_instance_id, "release_page": lease.release_page, "release_surface": lease.release_surface, "session_date_mt": lease.session_date_mt, "server_ts": utc_now()})

    async def release_lease_release(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        lease = self._match_lease_message(client, message)
        if lease is None:
            await self._lease_error(client, "RELEASE_LEASE_RELEASE_REJECTED", "Only the exact active lease holder may release.")
            return
        lease.active = False
        lease.revoked_reason = "EXPLICIT_RELEASE"
        self.diagnostics.release_leases_released += 1
        await self.send(client, {"type": "release_lease_release_ack", "release_lease_id": lease.release_lease_id, "release_lease_generation": lease.release_lease_generation, "server_ts": utc_now()})
        if lease.authority_publisher in self.clients:
            await self.send(lease.authority_publisher, {"type": "release_lease_state", "state": "RELEASED", "reason_code": "EXPLICIT_RELEASE", "release_lease_id": lease.release_lease_id, "release_lease_generation": lease.release_lease_generation, "release_browser_instance_id": lease.release_browser_instance_id, "release_page": lease.release_page, "release_surface": lease.release_surface, "session_date_mt": lease.session_date_mt, "server_ts": utc_now()})

    async def render_ack(
        self,
        client: ClientConnection,
        message: Dict[str, Any],
    ) -> None:
        self.expire_render_acks()
        channel = str(message.get("channel") or "")
        render_event_id = str(message.get("render_event_id") or "")
        source_event_id = str(message.get("source_event_id") or "")
        surface = str(message.get("surface") or "")
        pending = self.pending_render_acks.get(render_event_id)
        if (
            pending is None
            or pending.dom_committed
            or channel not in client.subscribed_channels
            or channel != pending.channel
            or source_event_id != pending.source_event_id
            or surface != pending.surface
        ):
            self.diagnostics.render_acks_rejected += 1
            await self.send_error(
                client,
                "RENDER_ACK_NOT_PENDING",
                "No matching live render acknowledgement request is pending.",
                channel=channel or None,
            )
            return

        lease: Optional[ReleaseBrowserLease] = None
        if pending.release_lease_required:
            acknowledgement_age = asyncio.get_running_loop().time() - pending.created_at
            if acknowledgement_age > RELEASE_RENDER_ACK_DEADLINE_SECONDS:
                self.diagnostics.render_acks_rejected += 1
                self.diagnostics.lease_render_acks_rejected += 1
                await self.send_error(
                    client,
                    "RENDER_ACK_LEASE_DEADLINE",
                    "Lease-required acknowledgement exceeded the 650 ms release deadline and cannot authorize audio.",
                    channel=channel or None,
                )
                return
            lease_message = {
                "session_date_mt": message.get("session_date_mt"),
                "release_page": message.get("release_page"),
                "release_surface": message.get("release_surface"),
                "release_lease_id": message.get("release_lease_id"),
                "release_lease_generation": message.get("release_lease_generation"),
                "release_browser_instance_id": message.get("release_browser_instance_id"),
                "lease_token": message.get("lease_token"),
            }
            lease = self._match_lease_message(client, lease_message)
            exact_presentation = (
                str(message.get("session_date_mt") or "") == pending.session_date_mt
                and str(message.get("release_page") or "") == pending.release_page
                and str(message.get("release_surface") or "") == pending.release_surface
                and str(message.get("canonical_payload_hash") or "") == pending.canonical_payload_hash
                and str(message.get("unified_event_id") or "") == pending.unified_event_id
                and str(message.get("renderer_version") or "") == pending.renderer_version
                and self._safe_int(message.get("presentation_attempt"), default=0) == pending.presentation_attempt
                and phase2_timestamp(message.get("dom_committed_ts")) is not None
            )
            if lease is None or not exact_presentation:
                self.diagnostics.render_acks_rejected += 1
                self.diagnostics.lease_render_acks_rejected += 1
                await self.send_error(client, "RENDER_ACK_LEASE_REJECTED", "Exact active lease and complete PresentationIdentity are required; pending acknowledgement remains available.", channel=channel or None)
                return

        acknowledgement = {
            "type": "render_ack",
            "channel": channel,
            "render_event_id": render_event_id,
            "source_event_id": source_event_id,
            "surface": surface,
            "session_date": message.get("session_date"),
            "session_date_mt": message.get("session_date_mt"),
            "dom_committed_ts": message.get("dom_committed_ts"),
            "browser_received_ts": message.get("browser_received_ts"),
            "server_received_ts": message.get("server_received_ts"),
            "row_state": message.get("row_state"),
            "unified_event_id": message.get("unified_event_id"),
            "canonical_payload_hash": message.get("canonical_payload_hash"),
            "release_lease_validated": bool(lease),
            "release_lease_id": lease.release_lease_id if lease else None,
            "release_lease_generation": lease.release_lease_generation if lease else None,
            "release_browser_instance_id": lease.release_browser_instance_id if lease else message.get("release_browser_instance_id"),
            "release_page": lease.release_page if lease else message.get("release_page"),
            "release_surface": lease.release_surface if lease else message.get("release_surface"),
            "renderer_version": message.get("renderer_version"),
            "presentation_attempt": message.get("presentation_attempt"),
            "server_ts": utc_now(),
        }
        await self.send(pending.publisher, acknowledgement)
        await self.send(
            client,
            {
                "type": "render_ack_receipt",
                "channel": channel,
                "render_event_id": render_event_id,
                "server_ts": utc_now(),
            },
        )
        pending.dom_committed = True
        self.diagnostics.render_acks_forwarded += 1
        if lease is not None:
            self.diagnostics.lease_render_acks_forwarded += 1

    async def render_dwell_ack(
        self,
        client: ClientConnection,
        message: Dict[str, Any],
    ) -> None:
        self.expire_render_acks()
        channel = str(message.get("channel") or "")
        render_event_id = str(message.get("render_event_id") or "")
        source_event_id = str(message.get("source_event_id") or "")
        surface = str(message.get("surface") or "")
        pending = self.pending_render_acks.get(render_event_id)
        if (
            pending is None
            or not pending.dom_committed
            or channel not in client.subscribed_channels
            or channel != pending.channel
            or source_event_id != pending.source_event_id
            or surface != pending.surface
        ):
            self.diagnostics.render_dwell_acks_rejected += 1
            await self.send_error(
                client,
                "RENDER_DWELL_ACK_NOT_PENDING",
                "No matching committed render acknowledgement is pending.",
                channel=channel or None,
            )
            return

        acknowledgement = {
            "type": "render_dwell_ack",
            "channel": channel,
            "render_event_id": render_event_id,
            "source_event_id": source_event_id,
            "surface": surface,
            "session_date": message.get("session_date"),
            "dwell_completed_ts": message.get("dwell_completed_ts"),
            "active_until_ts": message.get("active_until_ts"),
            "dwell_elapsed_ms": message.get("dwell_elapsed_ms"),
            "browser_visible_ms": message.get("browser_visible_ms"),
            "row_present": message.get("row_present"),
            "row_state": message.get("row_state"),
            "server_ts": utc_now(),
        }
        await self.send(pending.publisher, acknowledgement)
        await self.send(
            client,
            {
                "type": "render_dwell_ack_receipt",
                "channel": channel,
                "render_event_id": render_event_id,
                "server_ts": utc_now(),
            },
        )
        self.pending_render_acks.pop(render_event_id, None)
        self.diagnostics.render_dwell_acks_forwarded += 1

    @staticmethod
    def _phase2_canonical_json(value: Any) -> str:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)

    @staticmethod
    def _phase2_lane(channel: str, alert_class: str = "") -> str:
        if channel == "market_leaders":
            return "MARKET_LEADERS"
        if channel in {"raw_ignition", "ignition_continuation"} or alert_class == "IGNITION":
            return "RAW"
        if channel == "momentum_watchlist" or alert_class == "RUNNER":
            return "MI"
        if channel == "high_of_day" or alert_class == "HIGH_OF_DAY":
            return "HOD"
        return "SYSTEM"

    def _expire_phase2_state(self) -> None:
        now = asyncio.get_running_loop().time()
        self.renderer_presence = {key: value for key, value in self.renderer_presence.items() if now - value.observed_at <= RENDER_ACK_TTL_SECONDS and value.client in self.clients}
        self.highlight_commits = {key: value for key, value in self.highlight_commits.items() if now - value.observed_at <= RENDER_ACK_TTL_SECONDS}

    def _make_phase2_receipt(self, receipt_type: str, message: Dict[str, Any], *, result: str = "SUCCESS", reason_code: str = "ACCEPTED") -> Dict[str, Any]:
        timestamps = message.get("timestamps") if isinstance(message.get("timestamps"), dict) else {"accepted_at": utc_now()}
        source_id = message.get("source_event_id") or None
        unified_id = message.get("unified_event_id") or source_id
        material = {"receipt_type": receipt_type, "session_date": str(message.get("session_date") or utc_now()[:10]), "writer": PHASE2_TRANSPORT_VERSION, "source_event_id": source_id, "unified_event_id": unified_id, "surface": message.get("surface"), "browser_instance_id": message.get("browser_instance_id"), "payload_hash": message.get("payload_hash"), "timestamps": timestamps}
        return {"schema_version": PHASE2_RECEIPT_SCHEMA_VERSION, "receipt_type": receipt_type, "receipt_id": "lifecycle_receipt_v2_" + hashlib.sha256(self._phase2_canonical_json(material).encode("utf-8")).hexdigest(), "session_date": material["session_date"], "writer": PHASE2_TRANSPORT_VERSION, "writer_version": PHASE2_TRANSPORT_VERSION, "process_id": os.getpid(), "source_file_sha256": self.source_file_sha256, "source_event_id": source_id, "unified_event_id": unified_id, "lane": self._phase2_lane(str(message.get("channel") or ""), str(message.get("alert_class") or "")), "symbol": message.get("symbol"), "tier2_cycle": message.get("tier2_cycle"), "jd_cycle": message.get("jd_cycle"), "payload_hash": message.get("payload_hash") or None, "transport_sequence": message.get("transport_sequence"), "page": message.get("page") or None, "surface": message.get("surface") or None, "browser_instance_id": message.get("browser_instance_id") or None, "source_offset": None, "prior_source_offset": None, "timestamps": timestamps, "visibility": message.get("visibility") if isinstance(message.get("visibility"), dict) else None, "result": result, "reason_code": reason_code, "server_instance_id": self.server_instance_id, "renderer_version": message.get("renderer_version"), "controller_version": message.get("controller_version")}

    async def _record_phase2_receipt(self, receipt: Dict[str, Any]) -> None:
        self.receipt_history.append(receipt)
        print("PHASE2_RECEIPT " + self._phase2_canonical_json(receipt), flush=True)
        targets = [client for client in self.clients if "phase2_receipts" in client.subscribed_channels]
        for target in targets:
            await self.send(target, {"type": "phase2_receipt", "server_ts": utc_now(), "receipt": receipt})

    async def renderer_presence_message(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        self._expire_phase2_state()
        page = str(message.get("page") or "")
        surface = str(message.get("surface") or "")
        browser_instance_id = str(message.get("browser_instance_id") or "")
        renderer_version = str(message.get("renderer_version") or "")
        if not all((page, surface, browser_instance_id, renderer_version)):
            await self.send_error(client, "MALFORMED_RENDERER_PRESENCE", "Renderer presence requires page, surface, browser_instance_id, and renderer_version.")
            return
        key = (page, surface, browser_instance_id)
        prior = self.renderer_presence.get(key)
        reason = "RENDERER_PRESENCE_ACCEPTED"
        if prior is not None and prior.client is not client:
            reason = "DUPLICATE_BROWSER_INSTANCE_REPLACED"
        self.renderer_presence[key] = RendererPresence(page, surface, browser_instance_id, renderer_version, client, asyncio.get_running_loop().time())
        receipt = self._make_phase2_receipt("RENDERER_PRESENCE", message, reason_code=reason)
        await self._record_phase2_receipt(receipt)
        await self.send(client, {"type": "renderer_presence_ack", "page": page, "surface": surface, "browser_instance_id": browser_instance_id, "server_instance_id": self.server_instance_id, "server_ts": utc_now()})

    async def presentation_receipt(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        self._expire_phase2_state()
        receipt_type = str(message.get("receipt_type") or "")
        allowed = {"MARKET_LEADERS_BROWSER_ROW_RENDERED", "RAW_BROWSER_ROW_RENDERED", "MI_BROWSER_ROW_RENDERED", "HOD_BROWSER_ROW_RENDERED", "IGNITION_HIGHLIGHT_COMMITTED", "RUNNER_HIGHLIGHT_COMMITTED", "HOD_HIGHLIGHT_COMMITTED", "MI_BROWSER_ROW_REMOVED", "HOD_BROWSER_ROW_REMOVED", "RAW_BROWSER_ROW_REMOVED"}
        page = str(message.get("page") or "")
        surface = str(message.get("surface") or "")
        browser_instance_id = str(message.get("browser_instance_id") or "")
        required = (receipt_type in allowed and page and surface and browser_instance_id and message.get("source_event_id") and message.get("unified_event_id") and message.get("payload_hash") and isinstance(message.get("timestamps"), dict))
        presence = self.renderer_presence.get((page, surface, browser_instance_id))
        if not required or presence is None or presence.client is not client:
            receipt = self._make_phase2_receipt(receipt_type or "PRESENTATION_RECEIPT_REJECTED", message, result="FAILED", reason_code="WRONG_OR_EXPIRED_PAGE_SURFACE_INSTANCE_ID_OR_HASH")
            await self._record_phase2_receipt(receipt)
            await self.send_error(client, "PRESENTATION_RECEIPT_REJECTED", "No matching live renderer presence or required exact identity/hash is missing.", channel=str(message.get("channel") or "") or None)
            return
        if receipt_type.endswith("HIGHLIGHT_COMMITTED"):
            alert_class = {"IGNITION_HIGHLIGHT_COMMITTED": "IGNITION", "RUNNER_HIGHLIGHT_COMMITTED": "RUNNER", "HOD_HIGHLIGHT_COMMITTED": "HIGH_OF_DAY"}[receipt_type]
            committed_at = str(message["timestamps"].get("highlight_committed_at") or "")
            if phase2_timestamp(committed_at) is None:
                receipt = self._make_phase2_receipt(receipt_type, message, result="FAILED", reason_code="INVALID_HIGHLIGHT_COMMIT_TIMESTAMP")
                await self._record_phase2_receipt(receipt)
                await self.send_error(client, "PRESENTATION_RECEIPT_REJECTED", "Highlight commit timestamp must be an offset-aware ISO-8601 value.", channel=str(message.get("channel") or "") or None)
                return
            key = (page, browser_instance_id, str(message.get("unified_event_id")), str(message.get("payload_hash")), alert_class)
            self.highlight_commits[key] = HighlightCommit(page, surface, browser_instance_id, str(message.get("source_event_id")), str(message.get("unified_event_id")), str(message.get("payload_hash")), alert_class, committed_at, asyncio.get_running_loop().time())
        receipt = self._make_phase2_receipt(receipt_type, message, reason_code="EXACT_PAGE_INSTANCE_DOM_COMMIT_ACCEPTED")
        await self._record_phase2_receipt(receipt)
        await self.send(client, {"type": "presentation_receipt_ack", "receipt_id": receipt["receipt_id"], "server_instance_id": self.server_instance_id, "server_ts": utc_now()})

    async def audio_controller_receipt(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        self._expire_phase2_state()
        receipt_type = str(message.get("receipt_type") or "")
        alert_class = str(message.get("alert_class") or "")
        page = str(message.get("page") or "")
        browser_instance_id = str(message.get("browser_instance_id") or "")
        unified_id = str(message.get("unified_event_id") or "")
        payload_hash = str(message.get("payload_hash") or "")
        valid_types = {"IGNITION_AUDIO_STARTED", "RUNNER_AUDIO_STARTED", "HOD_AUDIO_STARTED", "IGNITION_AUDIO_SOFTWARE_OUTCOME", "RUNNER_AUDIO_SOFTWARE_OUTCOME", "HOD_AUDIO_SOFTWARE_OUTCOME"}
        result = str(message.get("result") or "SUCCESS")
        reason = str(message.get("reason_code") or "SOFTWARE_OUTCOME")
        controller_surface = {"FOUNDING_MEMBERS_COMMAND_CENTER": "FOUNDERS_AUDIBLE_CONTROLLER", "INNOVATION_LAB": "INNOVATION_AUDIBLE_CONTROLLER"}.get(page)
        controller_presence = self.renderer_presence.get((page, controller_surface, browser_instance_id)) if controller_surface else None
        if receipt_type.endswith("AUDIO_STARTED"):
            highlight = self.highlight_commits.get((page, browser_instance_id, unified_id, payload_hash, alert_class))
            start_ts = str((message.get("timestamps") or {}).get("started_at") or "")
            start_time = phase2_timestamp(start_ts)
            highlight_time = phase2_timestamp(highlight.committed_at) if highlight is not None else None
            if controller_presence is None or controller_presence.client is not client or highlight is None or start_time is None or highlight_time is None or start_time < highlight_time:
                result = "SUPPRESSED"
                reason = "AUDIO_SUPPRESSED_PRESENTATION_UNCONFIRMED"
        if receipt_type not in valid_types or not all((page, browser_instance_id, unified_id, payload_hash, alert_class)):
            result = "FAILED"
            reason = "EVIDENCE_PARSE_OR_IDENTITY_FAILURE"
        elif str(message.get("surface") or "") != controller_surface or controller_presence is None or controller_presence.client is not client:
            result = "SUPPRESSED" if receipt_type.endswith("AUDIO_STARTED") else "FAILED"
            reason = "AUDIO_SUPPRESSED_PRESENTATION_UNCONFIRMED" if receipt_type.endswith("AUDIO_STARTED") else "WRONG_OR_EXPIRED_CONTROLLER_PAGE_SURFACE_INSTANCE"
        receipt = self._make_phase2_receipt(receipt_type or "AUDIO_RECEIPT_REJECTED", message, result=result, reason_code=reason)
        await self._record_phase2_receipt(receipt)
        await self.send(client, {"type": "audio_controller_receipt_ack", "receipt_id": receipt["receipt_id"], "result": result, "reason_code": reason, "server_instance_id": self.server_instance_id, "server_ts": utc_now()})

    async def batch_render_receipts(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        receipts = message.get("receipts")
        if not isinstance(receipts, list) or len(receipts) > 100:
            await self.send_error(client, "MALFORMED_BATCH", "Batch render receipts requires a list of at most 100 receipts.")
            return
        for item in receipts:
            if not isinstance(item, dict):
                await self.send_error(client, "MALFORMED_BATCH_ITEM", "Every batch item must be an object.")
                continue
            merged = {**item, "type": "presentation_receipt"}
            await self.presentation_receipt(client, merged)

    async def send_latest(self, client: ClientConnection, channel: Any) -> None:
        if channel is None:
            return
        channel = str(channel)
        if not self.registry.exists(channel):
            self.diagnostics.unknown_channels += 1
            await self.send_error(client, "CHANNEL_NOT_FOUND", f"Unknown channel: {channel}", channel=channel)
            return
        payload = self.cache.get(channel)
        if payload is None:
            await self.send_error(client, "PAYLOAD_UNAVAILABLE", f"No latest payload for channel: {channel}", channel=channel)
            return
        await self.send(client, self.feed_envelope(payload, delivery_mode="SNAPSHOT_REPLAY"))

    def feed_envelope(self, payload: LatestPayload, delivery_mode: str = "LIVE_UPDATE") -> Dict[str, Any]:
        if delivery_mode not in {"LIVE_UPDATE", "SNAPSHOT_REPLAY"}:
            raise ValueError(f"invalid delivery mode: {delivery_mode}")
        return {
            "type": "feed_update",
            "channel": payload.channel,
            "protocol_version": PROTOCOL_VERSION,
            "transport_version": TRANSPORT_VERSION,
            "payload_version": payload.payload_version,
            "session_date": payload.session_date,
            "sequence": payload.sequence,
            "server_ts": utc_now(),
            "received_ts": payload.received_ts,
            "delivery_mode": delivery_mode,
            "payload_hash": hashlib.sha256(self._phase2_canonical_json(payload.payload).encode("utf-8")).hexdigest(),
            "payload": payload.payload,
        }

    async def broadcast(self, channel: str, message: Dict[str, Any]) -> None:
        targets = [client for client in self.clients if channel in client.subscribed_channels]
        encoded: Optional[str] = None
        if channel == "attention_state_sync":
            encoded = await asyncio.to_thread(encode, message)
        for client in targets:
            if encoded is None:
                await self.send(client, message)
            else:
                await self.send_preencoded(client, encoded)
            await asyncio.sleep(0)

    async def send_preencoded(self, client: ClientConnection, message: str) -> None:
        await client.websocket.send(message)
        self.diagnostics.messages_sent += 1

    async def send(self, client: ClientConnection, message: Dict[str, Any]) -> None:
        await client.websocket.send(encode(message))
        self.diagnostics.messages_sent += 1

    async def send_error(self, client: ClientConnection, code: str, message: str, channel: Optional[str] = None) -> None:
        await self.send(
            client,
            {
                "type": "transport_error",
                "channel": channel,
                "code": code,
                "message": message,
                "server_ts": utc_now(),
            },
        )

    async def heartbeat_loop(self, client: ClientConnection) -> None:
        try:
            while True:
                await asyncio.sleep(HEARTBEAT_SECONDS)
                await self.send(client, {"type": "heartbeat", "server_ts": utc_now()})
                self.diagnostics.heartbeat_sent += 1
        except asyncio.CancelledError:
            return


async def run_server(host: str, port: int) -> None:
    transport = WebSocketTransportServer()
    stop_event = asyncio.Event()

    def stop() -> None:
        stop_event.set()

    try:
        asyncio.get_running_loop().add_signal_handler(signal.SIGINT, stop)
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop)
    except NotImplementedError:
        pass

    async with websockets.serve(transport.handler, host, port):
        await transport._record_phase2_receipt(transport._make_phase2_receipt("RAILWAY_WRITER_STARTED", {"session_date": ems_session_date(), "timestamps": {"started_at": utc_now()}}, reason_code="PROCESS_START_OR_RESTART"))
        print(f"[{utc_now()}] WebSocket transport server listening on ws://{host}:{port}")
        print(f"[{utc_now()}] Channels: {', '.join(CHANNELS)}")
        await stop_event.wait()


def self_test() -> None:
    registry = ChannelRegistry(CHANNELS)
    assert registry.exists("market_leaders")
    assert registry.exists("ems_attention_dev")
    assert registry.exists("ems_attention_stage")
    assert registry.exists("attention_events")
    valid, invalid = registry.validate_many(["market_leaders", "bad_channel"])
    assert valid == ["market_leaders"]
    assert invalid == ["bad_channel"]

    sequences = SequenceManager()
    assert sequences.next("market_leaders") == 1
    assert sequences.next("market_leaders") == 2
    assert sequences.next("vwap") == 1

    cache = LatestPayloadCache()
    payload = LatestPayload(
        channel="market_leaders",
        sequence=1,
        session_date="2026-07-12",
        payload_version="test",
        payload={"rows": []},
        received_ts=utc_now(),
    )
    cache.set(payload)
    assert cache.get("market_leaders") is payload

    transport = WebSocketTransportServer()
    envelope = transport.feed_envelope(payload, delivery_mode="LIVE_UPDATE")
    assert envelope["channel"] == "market_leaders"
    assert envelope["payload"] == {"rows": []}
    assert envelope["sequence"] == 1
    assert envelope["delivery_mode"] == "LIVE_UPDATE"
    replay = transport.feed_envelope(payload, delivery_mode="SNAPSHOT_REPLAY")
    assert replay["delivery_mode"] == "SNAPSHOT_REPLAY"
    print("SELF TEST PASS")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Command Center WebSocket Transport Server - Milestone 1")
    parser.add_argument("--host", default=DEFAULT_HOST, help="Host to bind. Default is localhost only.")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Port to bind.")
    parser.add_argument("--self-test", action="store_true", help="Run internal transport component checks and exit.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.self_test:
        self_test()
        return
    asyncio.run(run_server(args.host, args.port))


if __name__ == "__main__":
    main()
