"""
Command Center WebSocket Transport Server - Milestone 1

Standalone transport infrastructure only. This server does not import or call
any certified screener, bridge, renderer, Wix endpoint, or trading logic.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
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
PHASE2_TRANSPORT_VERSION = "transport_phase2_v2"
DEFAULT_HOST = os.environ.get("HOST", "127.0.0.1")
DEFAULT_PORT = int(os.environ.get("PORT", "8765"))
HEARTBEAT_SECONDS = 15
RENDER_ACK_TTL_SECONDS = 45.0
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
    def __init__(self) -> None:
        self.registry = ChannelRegistry(CHANNELS)
        self.sequences = SequenceManager()
        self.cache = LatestPayloadCache()
        self.diagnostics = TransportDiagnostics()
        self.clients: Set[ClientConnection] = set()
        self.pending_render_acks: Dict[str, PendingRenderAck] = {}
        self.server_instance_id = f"railway_{uuid.uuid4().hex}"
        self.source_file_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        self.renderer_presence: Dict[tuple[str, str, str], RendererPresence] = {}
        self.highlight_commits: Dict[tuple[str, str, str, str, str], HighlightCommit] = {}
        self.receipt_history: deque[Dict[str, Any]] = deque(maxlen=10000)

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
            },
        )
        # The publisher waits for publish_ack before it starts waiting for the
        # browser render_ack. Enqueue publish_ack first so a very fast browser
        # cannot race the two acknowledgements and have its render_ack skipped.
        await self.broadcast(channel, envelope)

    def expire_render_acks(self) -> None:
        now = asyncio.get_running_loop().time()
        self.pending_render_acks = {
            event_id: pending
            for event_id, pending in self.pending_render_acks.items()
            if now - pending.created_at <= RENDER_ACK_TTL_SECONDS
            and pending.publisher in self.clients
        }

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

        acknowledgement = {
            "type": "render_ack",
            "channel": channel,
            "render_event_id": render_event_id,
            "source_event_id": source_event_id,
            "surface": surface,
            "session_date": message.get("session_date"),
            "dom_committed_ts": message.get("dom_committed_ts"),
            "browser_received_ts": message.get("browser_received_ts"),
            "server_received_ts": message.get("server_received_ts"),
            "row_state": message.get("row_state"),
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
        return {"schema_version": PHASE2_RECEIPT_SCHEMA_VERSION, "receipt_type": receipt_type, "receipt_id": "lifecycle_receipt_v2_" + hashlib.sha256(self._phase2_canonical_json(material).encode("utf-8")).hexdigest(), "session_date": material["session_date"], "writer": PHASE2_TRANSPORT_VERSION, "writer_version": PHASE2_TRANSPORT_VERSION, "process_id": os.getpid(), "source_file_sha256": self.source_file_sha256, "source_event_id": source_id, "unified_event_id": unified_id, "lane": self._phase2_lane(str(message.get("channel") or ""), str(message.get("alert_class") or "")), "symbol": message.get("symbol"), "tier2_cycle": message.get("tier2_cycle"), "jd_cycle": message.get("jd_cycle"), "payload_hash": message.get("payload_hash") or None, "transport_sequence": message.get("transport_sequence"), "page": message.get("page") or None, "surface": message.get("surface") or None, "browser_instance_id": message.get("browser_instance_id") or None, "source_offset": None, "prior_source_offset": None, "timestamps": timestamps, "result": result, "reason_code": reason_code, "server_instance_id": self.server_instance_id, "renderer_version": message.get("renderer_version"), "controller_version": message.get("controller_version")}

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
        for client in targets:
            await self.send(client, message)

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
